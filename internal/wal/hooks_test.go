package wal

import (
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
)

type hookLog struct {
	mu      sync.Mutex
	batches []int
	fsyncs  []time.Duration
}

func (h *hookLog) hooks() *Hooks {
	return &Hooks{
		BatchCommitted: func(records int) {
			h.mu.Lock()
			h.batches = append(h.batches, records)
			h.mu.Unlock()
		},
		Fsync: func(d time.Duration) {
			h.mu.Lock()
			h.fsyncs = append(h.fsyncs, d)
			h.mu.Unlock()
		},
	}
}

func (h *hookLog) snapshot() ([]int, []time.Duration) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.batches), slices.Clone(h.fsyncs)
}

func hookRecords(n int) []Record {
	recs := make([]Record, n)
	for i := range recs {
		recs[i] = Record{
			ReceivedAt: 1779562429123,
			Event: event.Event{
				DeviceID: "dev_0001",
				RoomID:   "room_014",
				Type:     event.TypeHeartbeat,
				TsMs:     1779562429123,
			},
		}
	}
	return recs
}

func TestHooksObserveAlwaysCommit(t *testing.T) {
	h := &hookLog{}
	d, _ := openDisk(t, t.TempDir(), Options{FsyncMode: SyncAlways, Hooks: h.hooks()})
	if _, err := d.Append(hookRecords(3)); err != nil {
		t.Fatal(err)
	}
	batches, fsyncs := h.snapshot()
	if !slices.Equal(batches, []int{3}) {
		t.Fatalf("batches %v", batches)
	}
	if len(fsyncs) != 1 || fsyncs[0] < 0 {
		t.Fatalf("fsyncs %v", fsyncs)
	}
}

func TestHooksObserveIntervalSync(t *testing.T) {
	h := &hookLog{}
	d, _ := openDisk(t, t.TempDir(), Options{
		FsyncMode:     SyncInterval,
		FsyncInterval: time.Hour,
		Hooks:         h.hooks(),
	})
	if _, err := d.Append(hookRecords(1)); err != nil {
		t.Fatal(err)
	}
	if _, fsyncs := h.snapshot(); len(fsyncs) != 0 {
		t.Fatalf("interval append synced: %v", fsyncs)
	}
	if err := d.Sync(); err != nil {
		t.Fatal(err)
	}
	batches, fsyncs := h.snapshot()
	if !slices.Equal(batches, []int{1}) {
		t.Fatalf("batches %v", batches)
	}
	if len(fsyncs) != 1 {
		t.Fatalf("fsyncs %v", fsyncs)
	}
}

func TestHooksObserveRotationSync(t *testing.T) {
	h := &hookLog{}
	d, _ := openDisk(t, t.TempDir(), Options{
		FsyncMode:   SyncAlways,
		SegmentSize: 1,
		Hooks:       h.hooks(),
	})
	if _, err := d.Append(hookRecords(1)); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Append(hookRecords(1)); err != nil {
		t.Fatal(err)
	}
	batches, fsyncs := h.snapshot()
	if !slices.Equal(batches, []int{1, 1}) {
		t.Fatalf("batches %v", batches)
	}
	// First append fsyncs its commit; the second fsyncs the old segment on
	// rotation and the new segment's commit.
	if len(fsyncs) < 3 {
		t.Fatalf("fsyncs %d, want at least 3", len(fsyncs))
	}
}
