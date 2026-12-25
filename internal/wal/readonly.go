package wal

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// ReadDir reads the event records in a segment directory without taking the
// writer lock or modifying any file. It is for verifiers that inspect a log
// after a process has stopped or while no writes are in progress. A partial
// record at the end of the last segment is ignored, as recovery would truncate
// it; damage anywhere else is an error.
func ReadDir(dir string) ([]Record, error) {
	bases, err := listSegments(dir)
	if err != nil {
		return nil, err
	}
	var out []Record
	expected := int64(0)
	if len(bases) > 0 {
		expected = bases[0]
	}
	for i, base := range bases {
		last := i == len(bases)-1
		recs, next, err := readSegmentFile(filepath.Join(dir, segmentName(base)), expected, last)
		if err != nil {
			return nil, err
		}
		out = append(out, recs...)
		expected = next
	}
	return out, nil
}

func readSegmentFile(path string, expected int64, last bool) ([]Record, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, expected, err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return nil, expected, err
	}
	br := bufio.NewReaderSize(f, 256*1024)
	size := info.Size()
	var pos int64
	var out []Record
	truncated := func(err error) bool {
		return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
	}
	for pos < size {
		prefix := make([]byte, prefixSize)
		if _, err := io.ReadFull(br, prefix); err != nil {
			if last && truncated(err) {
				return out, expected, nil
			}
			return nil, expected, fmt.Errorf("wal: read %s at %d: %w", filepath.Base(path), pos, err)
		}
		n, err := recordLength(prefix)
		if err != nil {
			return nil, expected, fmt.Errorf("wal: read %s at %d: %w", filepath.Base(path), pos, err)
		}
		buf := make([]byte, n)
		copy(buf, prefix)
		if _, err := io.ReadFull(br, buf[prefixSize:]); err != nil {
			if last && truncated(err) {
				return out, expected, nil
			}
			return nil, expected, fmt.Errorf("wal: read %s at %d: %w", filepath.Base(path), pos, err)
		}
		fr, _, err := decodeFrame(buf)
		if err != nil {
			return nil, expected, fmt.Errorf("wal: read %s at %d: %w", filepath.Base(path), pos, err)
		}
		if fr.Offset != expected {
			return nil, expected, fmt.Errorf("wal: %s offset %d, want %d", filepath.Base(path), fr.Offset, expected)
		}
		pos += int64(n)
		expected++
		if fr.Kind == kindDeadLetter {
			continue
		}
		ev, err := decodeEvent(fr.Kind, fr.Payload)
		if err != nil {
			return nil, expected, fmt.Errorf("wal: %s offset %d: %w", filepath.Base(path), fr.Offset, err)
		}
		out = append(out, Record{Offset: fr.Offset, ReceivedAt: fr.ReceivedAt, Event: ev})
	}
	return out, expected, nil
}
