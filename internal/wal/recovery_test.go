package wal

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
)

// writeFixture writes n heartbeats with appendN, closes the log, and returns
// the path of the last segment and the byte position where its last record
// starts.
func writeFixture(t *testing.T, dir string, n int) (string, int64) {
	t.Helper()
	d, _, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	appendN(t, d, 0, n-1)
	before := d.s.segments[0].size
	appendN(t, d, int64(n-1), 1)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	return filepath.Join(dir, segmentName(0)), before
}

func copyDir(t *testing.T, src string) string {
	t.Helper()
	dst := t.TempDir()
	entries, err := os.ReadDir(src)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		b, err := os.ReadFile(filepath.Join(src, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dst, e.Name()), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dst
}

// requireRecoversTo opens dir and checks that it holds offsets 0..n-1 and
// that the next append gets offset n.
func requireRecoversTo(t *testing.T, dir string, n int64, truncated int64) {
	t.Helper()
	d, rec, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = d.Close() }()
	if rec.NextOffset != n || rec.TruncatedBytes != truncated {
		t.Fatalf("recovery %+v, want next %d and %d truncated bytes", rec, n, truncated)
	}
	checkRange(t, d, 0, n)
	appendN(t, d, n, 1)
	checkRange(t, d, 0, n+1)
}

func TestRecoveryTruncatedTail(t *testing.T) {
	const n = 5
	src := t.TempDir()
	path, lastStart := writeFixture(t, src, n)
	full, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for cut := lastStart; cut < int64(len(full)); cut++ {
		dir := copyDir(t, src)
		if err := os.Truncate(filepath.Join(dir, segmentName(0)), cut); err != nil {
			t.Fatal(err)
		}
		requireRecoversTo(t, dir, n-1, cut-lastStart)
	}
}

func TestRecoveryCorruptTail(t *testing.T) {
	const n = 5
	src := t.TempDir()
	path, lastStart := writeFixture(t, src, n)
	full, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for pos := lastStart; pos < int64(len(full)); pos++ {
		dir := copyDir(t, src)
		bad := append([]byte(nil), full...)
		bad[pos] ^= 0xff
		if err := os.WriteFile(filepath.Join(dir, segmentName(0)), bad, 0o644); err != nil {
			t.Fatal(err)
		}
		requireRecoversTo(t, dir, n-1, int64(len(full))-lastStart)
	}
}

func TestRecoveryGarbageAfterTail(t *testing.T) {
	src := t.TempDir()
	path, _ := writeFixture(t, src, 3)
	good, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	zeros := copyDir(t, src)
	if err := os.WriteFile(filepath.Join(zeros, segmentName(0)), append(append([]byte(nil), good...), make([]byte, 100)...), 0o644); err != nil {
		t.Fatal(err)
	}
	requireRecoversTo(t, zeros, 3, 100)

	// A length that claims a megabyte when the file ends after a few bytes.
	long := copyDir(t, src)
	tail := binary.LittleEndian.AppendUint32(nil, maxRecordSize-prefixSize)
	tail = append(tail, 1, 2, 3, 4, 5, 6)
	if err := os.WriteFile(filepath.Join(long, segmentName(0)), append(append([]byte(nil), good...), tail...), 0o644); err != nil {
		t.Fatal(err)
	}
	requireRecoversTo(t, long, 3, int64(len(tail)))

	// A complete, valid record whose offset does not follow the last one.
	skip := copyDir(t, src)
	stray := appendFrame(nil, frame{Offset: 7, Kind: kindHeartbeat, Payload: []byte(`{}`)})
	if err := os.WriteFile(filepath.Join(skip, segmentName(0)), append(append([]byte(nil), good...), stray...), 0o644); err != nil {
		t.Fatal(err)
	}
	requireRecoversTo(t, skip, 3, int64(len(stray)))
}

func TestRecoveryEmptyLastSegment(t *testing.T) {
	dir := t.TempDir()
	d, _ := openDisk(t, dir, Options{SegmentSize: 100})
	appendN(t, d, 0, 2)
	appendN(t, d, 2, 2)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	// A crash right after rotation leaves an empty segment behind.
	if err := os.WriteFile(filepath.Join(dir, segmentName(4)), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	requireRecoversTo(t, dir, 4, 0)
}

func TestRecoveryWholeLastSegmentTorn(t *testing.T) {
	dir := t.TempDir()
	d, _ := openDisk(t, dir, Options{SegmentSize: 100})
	appendN(t, d, 0, 2)
	appendN(t, d, 2, 2)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, segmentName(2)), []byte{9, 9, 9}, 0o644); err != nil {
		t.Fatal(err)
	}
	requireRecoversTo(t, dir, 2, 3)
}

func TestRecoveryRefusesDamagedSealedSegment(t *testing.T) {
	dir := t.TempDir()
	d, _ := openDisk(t, dir, Options{SegmentSize: 100})
	appendN(t, d, 0, 2)
	appendN(t, d, 2, 2)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(filepath.Join(dir, segmentName(0)), 10); err != nil {
		t.Fatal(err)
	}
	if _, _, err := Open(dir, Options{}); err == nil {
		t.Fatal("opened a log with a damaged sealed segment")
	}
}

func TestRecoveryRefusesGap(t *testing.T) {
	dir := t.TempDir()
	d, _ := openDisk(t, dir, Options{SegmentSize: 100})
	appendN(t, d, 0, 2)
	appendN(t, d, 2, 2)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(dir, segmentName(2)), filepath.Join(dir, segmentName(3))); err != nil {
		t.Fatal(err)
	}
	if _, _, err := Open(dir, Options{}); err == nil {
		t.Fatal("opened a log with a gap between segments")
	}
}
