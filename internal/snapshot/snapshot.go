// Package snapshot stores the aggregate state together with the log offset it
// covers, so a restart replays only the log after it. Files are written
// atomically, the newest Keep are kept, and a damaged one is skipped in favour
// of the one before it. A missing snapshot only means a full replay.
package snapshot

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// File layout, little-endian:
//
//	magic [8]byte | version u32 | offset i64 | length u64 | crc32c u32 | payload
//
// The CRC covers version, offset, length, and the payload.
const (
	magic      = "STSNAP01"
	version    = 1
	headerSize = 8 + 4 + 8 + 8 + 4

	suffix    = ".snap"
	tmpSuffix = ".tmp"

	// Keep is how many snapshots stay on disk.
	Keep = 2
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

var errDamaged = errors.New("snapshot: damaged file")

// Write stores payload as the snapshot at offset: a temporary file is written
// and fsynced, renamed into place, and the directory is fsynced. Older
// snapshots beyond Keep are removed afterwards.
func Write(dir string, offset int64, payload []byte) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("snapshot: %w", err)
	}
	final := filepath.Join(dir, name(offset))
	tmp := final + tmpSuffix
	if err := writeFile(tmp, encode(offset, payload)); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, final); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("snapshot: %w", err)
	}
	if err := syncDir(dir); err != nil {
		return err
	}
	return prune(dir)
}

// LoadLatest hands the newest usable snapshot to restore and returns its offset.
// A snapshot is skipped when it is damaged, when its offset is above
// maxOffset (the log does not reach it), or when restore rejects it. ok is
// false when none is usable.
func LoadLatest(dir string, maxOffset int64, restore func(offset int64, payload []byte) error) (offset int64, ok bool, err error) {
	offsets, err := list(dir)
	if err != nil {
		return 0, false, err
	}
	for i := len(offsets) - 1; i >= 0; i-- {
		off := offsets[i]
		path := filepath.Join(dir, name(off))
		if off > maxOffset {
			slog.Warn("snapshot is ahead of the log; skipped", "file", path, "log_head", maxOffset)
			continue
		}
		b, err := os.ReadFile(path)
		if err != nil {
			slog.Warn("snapshot unreadable; skipped", "file", path, "err", err)
			continue
		}
		fileOffset, payload, err := decode(b)
		if err == nil && fileOffset != off {
			err = fmt.Errorf("%w: header offset %d", errDamaged, fileOffset)
		}
		if err == nil {
			err = restore(off, payload)
		}
		if err != nil {
			slog.Warn("snapshot rejected; trying an older one", "file", path, "err", err)
			continue
		}
		return off, true, nil
	}
	return 0, false, nil
}

func encode(offset int64, payload []byte) []byte {
	b := make([]byte, 0, headerSize+len(payload))
	b = append(b, magic...)
	b = binary.LittleEndian.AppendUint32(b, version)
	b = binary.LittleEndian.AppendUint64(b, uint64(offset))
	b = binary.LittleEndian.AppendUint64(b, uint64(len(payload)))
	crc := crc32.Update(crc32.Checksum(b[8:], castagnoli), castagnoli, payload)
	b = binary.LittleEndian.AppendUint32(b, crc)
	return append(b, payload...)
}

func decode(b []byte) (int64, []byte, error) {
	if len(b) < headerSize || string(b[:8]) != magic {
		return 0, nil, fmt.Errorf("%w: bad header", errDamaged)
	}
	if v := binary.LittleEndian.Uint32(b[8:]); v != version {
		return 0, nil, fmt.Errorf("%w: version %d", errDamaged, v)
	}
	offset := int64(binary.LittleEndian.Uint64(b[12:]))
	length := binary.LittleEndian.Uint64(b[20:])
	payload := b[headerSize:]
	if uint64(len(payload)) != length {
		return 0, nil, fmt.Errorf("%w: %d payload bytes, header says %d", errDamaged, len(payload), length)
	}
	crc := crc32.Update(crc32.Checksum(b[8:28], castagnoli), castagnoli, payload)
	if crc != binary.LittleEndian.Uint32(b[28:]) {
		return 0, nil, fmt.Errorf("%w: checksum mismatch", errDamaged)
	}
	return offset, payload, nil
}

func name(offset int64) string {
	return fmt.Sprintf("%020d%s", offset, suffix)
}

// list returns the offsets of the snapshots in dir, oldest first. A missing
// dir has none.
func list(dir string) ([]int64, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("snapshot: %w", err)
	}
	var offsets []int64
	for _, e := range entries {
		digits, ok := strings.CutSuffix(e.Name(), suffix)
		if !ok || len(digits) != 20 || e.IsDir() {
			continue
		}
		off, err := strconv.ParseInt(digits, 10, 64)
		if err != nil {
			continue
		}
		offsets = append(offsets, off)
	}
	slices.Sort(offsets)
	return offsets, nil
}

// prune removes all but the newest Keep snapshots and any temporary file a
// crash left behind.
func prune(dir string) error {
	offsets, err := list(dir)
	if err != nil {
		return err
	}
	var errs []error
	for _, off := range offsets[:max(len(offsets)-Keep, 0)] {
		errs = append(errs, os.Remove(filepath.Join(dir, name(off))))
	}
	tmps, _ := filepath.Glob(filepath.Join(dir, "*"+suffix+tmpSuffix))
	for _, tmp := range tmps {
		errs = append(errs, os.Remove(tmp))
	}
	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("snapshot: prune: %w", err)
	}
	return nil
}

func writeFile(path string, b []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("snapshot: %w", err)
	}
	_, err = f.Write(b)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return fmt.Errorf("snapshot: write %s: %w", path, err)
	}
	return nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("snapshot: %w", err)
	}
	err = d.Sync()
	if cerr := d.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return fmt.Errorf("snapshot: sync dir %s: %w", dir, err)
	}
	return nil
}
