package wal

import (
	"bytes"
	"testing"
	"time"
)

func TestBlobsRoundTrip(t *testing.T) {
	dir := t.TempDir()
	b, _, err := OpenBlobs(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	payloads := [][]byte{[]byte("a"), {}, bytes.Repeat([]byte("z"), 5000)}
	if first, err := b.Append(payloads[:2]); err != nil || first != 0 {
		t.Fatalf("first %d err %v", first, err)
	}
	if first, err := b.Append(payloads[2:]); err != nil || first != 2 {
		t.Fatalf("first %d err %v", first, err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}

	b, rec, err := OpenBlobs(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = b.Close() }()
	if rec.NextOffset != 3 {
		t.Fatalf("%+v", rec)
	}
	it := b.ReadFrom(1)
	var got []Blob
	for {
		blob, ok := it.Next()
		if !ok {
			break
		}
		got = append(got, blob)
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Offset != 1 || len(got[0].Payload) != 0 || got[1].Offset != 2 || !bytes.Equal(got[1].Payload, payloads[2]) {
		t.Fatalf("%+v", got)
	}
}

func TestBlobsRefuseOtherRecords(t *testing.T) {
	dir := t.TempDir()
	d, _ := openDisk(t, dir, Options{})
	appendN(t, d, 0, 1)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	b, _, err := OpenBlobs(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = b.Close() }()
	it := b.ReadFrom(0)
	if _, ok := it.Next(); ok || it.Err() == nil {
		t.Fatal("blob log read an event record")
	}
}

func TestDiskSyncClearsDirty(t *testing.T) {
	d, _ := openDisk(t, t.TempDir(), Options{FsyncInterval: time.Hour})
	appendN(t, d, 0, 1)
	if !d.s.dirty.Load() {
		t.Fatal("append did not mark the segment dirty")
	}
	if err := d.Sync(); err != nil {
		t.Fatal(err)
	}
	if d.s.dirty.Load() {
		t.Fatal("sync left the segment dirty")
	}
}
