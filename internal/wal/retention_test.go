package wal

import (
	"slices"
	"testing"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
)

func appendAt(t *testing.T, d *Disk, at time.Time) {
	t.Helper()
	rec := Record{
		ReceivedAt: at.UnixMilli(),
		Event:      hb("dev_0001", at.UnixMilli()),
	}
	if _, err := d.Append([]Record{rec}); err != nil {
		t.Fatal(err)
	}
}

func segmentBases(t *testing.T, dir string) []int64 {
	t.Helper()
	bases, err := listSegments(dir)
	if err != nil {
		t.Fatal(err)
	}
	return bases
}

// TestRetainAndRecovery appends one record per segment at synthetic times,
// deletes the two segments older than the retention, and reopens the log to
// prove recovery starts at the first surviving segment and appends on.
func TestRetainAndRecovery(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	opts := Options{SegmentSize: 1, Retention: 2 * time.Hour}
	d, _, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	for _, at := range []time.Time{
		now.Add(-3 * time.Hour),             // segment 0: older than retention
		now.Add(-2*time.Hour - time.Minute), // segment 1: older than retention
		now.Add(-30 * time.Minute),          // segment 2: inside retention
		now,                                 // segment 3: active
	} {
		appendAt(t, d, at)
	}
	if got := segmentBases(t, dir); !slices.Equal(got, []int64{0, 1, 2, 3}) {
		t.Fatalf("before retain: segments %v", got)
	}

	removed, err := d.Retain(4, now)
	if err != nil {
		t.Fatal(err)
	}
	if removed != 2 {
		t.Fatalf("removed %d segments, want 2", removed)
	}
	if got := segmentBases(t, dir); !slices.Equal(got, []int64{2, 3}) {
		t.Fatalf("after retain: segments %v", got)
	}
	got := readAll(t, d, 2)
	if len(got) != 2 || got[0].Offset != 2 || got[1].Offset != 3 {
		t.Fatalf("remaining records %+v", got)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}

	d2, rec, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d2.Close() })
	if rec.Segments != 2 || rec.NextOffset != 4 || rec.TruncatedBytes != 0 {
		t.Fatalf("recovery %+v", rec)
	}
	got = readAll(t, d2, 2)
	if len(got) != 2 || got[0].Offset != 2 || got[1].Offset != 3 {
		t.Fatalf("records after reopen %+v", got)
	}
	appendAt(t, d2, now)
	got = readAll(t, d2, 2)
	if len(got) != 3 || got[2].Offset != 4 {
		t.Fatalf("append after reopen %+v", got)
	}
}

func TestRetainRespectsKeepFrom(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	old := now.Add(-3 * time.Hour)
	d, _, err := Open(dir, Options{SegmentSize: 1, Retention: 2 * time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	for range 3 {
		appendAt(t, d, old)
	}

	removed, err := d.Retain(1, now)
	if err != nil {
		t.Fatal(err)
	}
	if removed != 1 {
		t.Fatalf("removed %d, want 1 (segment 1 reaches keepFrom)", removed)
	}
	if got := segmentBases(t, dir); !slices.Equal(got, []int64{1, 2}) {
		t.Fatalf("segments %v", got)
	}
	if got := readAll(t, d, 1); len(got) != 2 || got[0].Offset != 1 || got[1].Offset != 2 {
		t.Fatalf("records %+v", got)
	}
}

func TestRetainRespectsAgeAndActiveSegment(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	d, _, err := Open(dir, Options{SegmentSize: 1, Retention: 2 * time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	appendAt(t, d, now.Add(-3*time.Hour)) // segment 0: old
	appendAt(t, d, now.Add(-time.Hour))   // segment 1: inside retention
	appendAt(t, d, now.Add(-time.Minute)) // segment 2: active

	removed, err := d.Retain(3, now)
	if err != nil {
		t.Fatal(err)
	}
	if removed != 1 {
		t.Fatalf("removed %d, want 1", removed)
	}
	if got := segmentBases(t, dir); !slices.Equal(got, []int64{1, 2}) {
		t.Fatalf("segments %v", got)
	}

	// A single old segment is the active segment and must never be removed.
	dir2 := t.TempDir()
	d2, _, err := Open(dir2, Options{Retention: 2 * time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d2.Close() })
	appendAt(t, d2, now.Add(-24*time.Hour))
	removed, err = d2.Retain(100, now)
	if err != nil || removed != 0 {
		t.Fatalf("active segment removed=%d err=%v", removed, err)
	}
	if got := segmentBases(t, dir2); !slices.Equal(got, []int64{0}) {
		t.Fatalf("segments %v", got)
	}
}

func TestRetainDisabled(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	d, _, err := Open(dir, Options{SegmentSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	appendAt(t, d, now.Add(-3*time.Hour))
	appendAt(t, d, now.Add(-3*time.Hour))
	removed, err := d.Retain(100, now)
	if err != nil || removed != 0 {
		t.Fatalf("retention disabled: removed=%d err=%v", removed, err)
	}
}

// TestRetainKeepsOpenReaderWorking starts an iterator on the oldest segment,
// retains, and checks the iterator still reads every record it was promised
// while new readers only see the surviving segments.
func TestRetainKeepsOpenReaderWorking(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	old := now.Add(-3 * time.Hour)
	d, _, err := Open(dir, Options{SegmentSize: 1, Retention: 2 * time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	for range 3 {
		appendAt(t, d, old)
	}

	it := d.ReadFrom(0)
	first, ok := it.Next()
	if !ok || first.Offset != 0 {
		t.Fatalf("first record %+v ok=%v", first, ok)
	}
	removed, err := d.Retain(3, now)
	if err != nil || removed != 2 {
		t.Fatalf("retain removed=%d err=%v", removed, err)
	}
	if got := segmentBases(t, dir); !slices.Equal(got, []int64{2}) {
		t.Fatalf("segments after retain %v", got)
	}
	for want := int64(1); want <= 2; want++ {
		rec, ok := it.Next()
		if !ok || rec.Offset != want {
			t.Fatalf("open reader offset %d: got %+v ok=%v err=%v", want, rec, ok, it.Err())
		}
	}
	if _, ok := it.Next(); ok || it.Err() != nil {
		t.Fatalf("open reader should end cleanly: ok=%v err=%v", ok, it.Err())
	}

	fresh := d.ReadFrom(0)
	rec, ok := fresh.Next()
	if !ok || rec.Offset != 2 {
		t.Fatalf("fresh reader after retain: %+v ok=%v", rec, ok)
	}
}

func TestRetainIgnoresUnknownAge(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	d, _, err := Open(dir, Options{SegmentSize: 1, Retention: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	// Records without a received_at have unknown age and must not be deleted.
	if _, err := d.Append([]Record{{Event: event.Event{DeviceID: "d", RoomID: "r", Type: event.TypeHeartbeat, TsMs: 1}}}); err != nil {
		t.Fatal(err)
	}
	appendAt(t, d, now)
	removed, err := d.Retain(100, now)
	if err != nil || removed != 0 {
		t.Fatalf("unknown age removed=%d err=%v", removed, err)
	}
}
