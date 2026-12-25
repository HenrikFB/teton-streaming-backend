package wal

import (
	"os"
	"path/filepath"
	"testing"
)

func TestReadDirReadsClosedSegmentsAndIgnoresPartialTail(t *testing.T) {
	dir := t.TempDir()
	d, _ := openDisk(t, dir, Options{SegmentSize: 300})
	appendN(t, d, 0, 12)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	bases, err := listSegments(dir)
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(filepath.Join(dir, segmentName(bases[len(bases)-1])), os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{1, 2, 3}); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	recs, err := ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 12 {
		t.Fatalf("read %d records, want 12", len(recs))
	}
	for i, rec := range recs {
		if rec.Offset != int64(i) || rec.Event.DeviceID == "" {
			t.Fatalf("record %d: %+v", i, rec)
		}
	}
}
