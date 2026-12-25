package wal

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"
)

func openDisk(t testing.TB, dir string, opts Options) (*Disk, Recovery) {
	t.Helper()
	d, rec, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	return d, rec
}

func TestDiskContract(t *testing.T) {
	for _, mode := range []string{SyncInterval, SyncAlways} {
		t.Run(mode, func(t *testing.T) {
			RunContract(t, func() Log {
				d, _ := openDisk(t, t.TempDir(), Options{FsyncMode: mode})
				return d
			})
		})
	}
}

func TestDiskContractSmallSegments(t *testing.T) {
	RunContract(t, func() Log {
		d, _ := openDisk(t, t.TempDir(), Options{SegmentSize: 200})
		return d
	})
}

func TestDiskReopen(t *testing.T) {
	dir := t.TempDir()
	d, rec := openDisk(t, dir, Options{})
	if rec.Segments != 1 || rec.NextOffset != 0 {
		t.Fatalf("fresh %+v", rec)
	}
	appendN(t, d, 0, 10)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}

	d, rec = openDisk(t, dir, Options{})
	if rec.NextOffset != 10 || rec.TruncatedBytes != 0 {
		t.Fatalf("reopen %+v", rec)
	}
	first, err := d.Append([]Record{{ReceivedAt: 99, Event: hb("x", 10)}})
	if err != nil || first != 10 {
		t.Fatalf("append after reopen: %d %v", first, err)
	}
	got := readAll(t, d, 0)
	if len(got) != 11 {
		t.Fatalf("len %d", len(got))
	}
	for i, r := range got {
		if r.Offset != int64(i) || r.Event.TsMs != int64(i) {
			t.Fatalf("record %d: %+v", i, r)
		}
	}
	if got[10].ReceivedAt != 99 || got[10].Event.DeviceID != "x" {
		t.Fatalf("%+v", got[10])
	}
}

func TestDiskRotation(t *testing.T) {
	dir := t.TempDir()
	d, _ := openDisk(t, dir, Options{SegmentSize: 256})
	for i := 0; i < 40; i++ {
		appendN(t, d, int64(i), 1)
	}
	appendN(t, d, 40, 20)

	bases, err := listSegments(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(bases) < 5 {
		t.Fatalf("only %d segments", len(bases))
	}
	if bases[0] != 0 {
		t.Fatalf("first segment %d", bases[0])
	}
	for _, base := range bases {
		info, err := os.Stat(filepath.Join(dir, segmentName(base)))
		if err != nil {
			t.Fatal(err)
		}
		// One batch may overshoot; a segment with several batches must not.
		if base < 40 && info.Size() > 256 {
			t.Fatalf("segment %d is %d bytes", base, info.Size())
		}
	}
	checkRange(t, d, 0, 60)
	for _, from := range []int64{1, 13, 39, 40, 59} {
		got := readAll(t, d, from)
		if int64(len(got)) != 60-from || got[0].Offset != from {
			t.Fatalf("from %d: %d records", from, len(got))
		}
	}

	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d, rec := openDisk(t, dir, Options{SegmentSize: 256})
	if rec.Segments != len(bases) || rec.NextOffset != 60 {
		t.Fatalf("reopen %+v, %d segments before", rec, len(bases))
	}
	checkRange(t, d, 0, 60)
}

func TestDiskSparseIndex(t *testing.T) {
	d, _ := openDisk(t, t.TempDir(), Options{})
	appendN(t, d, 0, 2000)
	seg := d.s.segments[0]
	if len(seg.index) < 10 {
		t.Fatalf("index has %d entries", len(seg.index))
	}
	for _, from := range []int64{0, 1, seg.index[3].offset - 1, seg.index[3].offset, seg.index[3].offset + 1, 1999} {
		got := readAll(t, d, from)
		if int64(len(got)) != 2000-from || got[0].Offset != from || got[0].Event.TsMs != from {
			t.Fatalf("from %d: %d records, first %+v", from, len(got), got[0])
		}
	}
}

func TestDiskReadWhileWriting(t *testing.T) {
	d, _ := openDisk(t, t.TempDir(), Options{SegmentSize: 4096})
	const writers, per = 4, 300
	var wg sync.WaitGroup
	wg.Add(writers)
	for w := 0; w < writers; w++ {
		go func(w int) {
			defer wg.Done()
			for i := 0; i < per; i++ {
				if _, err := d.Append([]Record{{Event: hb(strconv.Itoa(w), int64(i))}}); err != nil {
					t.Error(err)
					return
				}
			}
		}(w)
	}
	stop := make(chan struct{})
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		for {
			it := d.ReadFrom(0)
			var want int64
			for {
				rec, ok := it.Next()
				if !ok {
					break
				}
				if rec.Offset != want {
					t.Errorf("offset %d, want %d", rec.Offset, want)
					return
				}
				want++
			}
			if err := it.Err(); err != nil {
				t.Error(err)
				return
			}
			select {
			case <-stop:
				return
			default:
			}
		}
	}()
	wg.Wait()
	close(stop)
	<-readerDone
	checkCount(t, d, writers*per)
}

func TestDiskSecondOpenFails(t *testing.T) {
	dir := t.TempDir()
	openDisk(t, dir, Options{})
	if _, _, err := Open(dir, Options{}); err == nil {
		t.Fatal("second open of the same directory succeeded")
	}
}

func TestDiskClosed(t *testing.T) {
	d, _ := openDisk(t, t.TempDir(), Options{})
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Append([]Record{{Event: hb("d", 1)}}); !errors.Is(err, ErrClosed) {
		t.Fatalf("append after close: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
}

func TestDiskRejectsBadOptionsAndEvents(t *testing.T) {
	if _, _, err := Open(t.TempDir(), Options{FsyncMode: "sometimes"}); err == nil {
		t.Fatal("unknown fsync mode accepted")
	}
	d, _ := openDisk(t, t.TempDir(), Options{})
	if _, err := d.Append([]Record{{Event: hb("d", 1)}, {}}); err == nil {
		t.Fatal("event without type appended")
	}
	checkCount(t, d, 0)
}

func TestDiskFailedLogRejectsAppends(t *testing.T) {
	d, _ := openDisk(t, t.TempDir(), Options{})
	appendN(t, d, 0, 3)
	d.s.fail(errors.New("disk on fire"))
	if _, err := d.Append([]Record{{Event: hb("d", 3)}}); err == nil {
		t.Fatal("append succeeded on a failed log")
	}
	checkRange(t, d, 0, 3)
}

func TestDiskIntervalSync(t *testing.T) {
	d, _ := openDisk(t, t.TempDir(), Options{FsyncInterval: time.Millisecond})
	appendN(t, d, 0, 1)
	deadline := time.Now().Add(2 * time.Second)
	for d.s.dirty.Load() {
		if time.Now().After(deadline) {
			t.Fatal("the syncer never synced")
		}
		time.Sleep(time.Millisecond)
	}
	if err := d.s.failure(); err != nil {
		t.Fatal(err)
	}
}

// appendN appends n heartbeats in one call; heartbeat i has ts first+i.
func appendN(t testing.TB, log Log, first int64, n int) {
	t.Helper()
	recs := make([]Record, n)
	for i := range recs {
		recs[i] = Record{ReceivedAt: first + int64(i), Event: hb("dev", first+int64(i))}
	}
	got, err := log.Append(recs)
	if err != nil {
		t.Fatal(err)
	}
	if got != first {
		t.Fatalf("first offset %d, want %d", got, first)
	}
}

// checkRange checks that the log holds exactly the heartbeats appendN wrote.
func checkRange(t *testing.T, log Log, from, to int64) {
	t.Helper()
	got := readAll(t, log, from)
	if int64(len(got)) != to-from {
		t.Fatalf("len %d, want %d", len(got), to-from)
	}
	for i, r := range got {
		off := from + int64(i)
		if r.Offset != off || r.Event.TsMs != off || r.ReceivedAt != off {
			t.Fatalf("record %d: %+v", off, r)
		}
	}
}

func checkCount(t *testing.T, log Log, n int) {
	t.Helper()
	if got := len(readAll(t, log, 0)); got != n {
		t.Fatalf("log has %d records, want %d", got, n)
	}
}
