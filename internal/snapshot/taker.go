package snapshot

import (
	"context"
	"log/slog"
	"time"
)

// Taker takes a snapshot every interval. Advanced runs on the consumer's
// goroutine, where state and offset agree, and only encodes; Run writes the
// file on its own goroutine, so the consumer never waits for the disk.
type Taker struct {
	dir      string
	interval time.Duration
	encode   func() []byte
	sync     func() error
	now      func() time.Time

	// Written, when set, is called after each successful snapshot with its
	// offset and the time the snapshot took, from log sync through the atomic write.
	Written func(offset int64, d time.Duration)

	last time.Time
	jobs chan job
}

type job struct {
	offset  int64
	payload []byte
}

// NewTaker snapshots into dir every interval. encode returns the state's
// payload. sync makes the log durable up to the offset being snapshotted; it
// runs before each write, so a snapshot never covers records that power loss
// could take back.
func NewTaker(dir string, interval time.Duration, encode func() []byte, sync func() error) *Taker {
	return &Taker{
		dir:      dir,
		interval: interval,
		encode:   encode,
		sync:     sync,
		now:      time.Now,
		last:     time.Now(),
		jobs:     make(chan job, 1),
	}
}

// Advanced is a pipeline.Config.Advanced hook. When interval has passed it
// encodes the state at offset and queues it for Run. If the previous
// snapshot is still being written, this one is skipped.
func (t *Taker) Advanced(offset int64) {
	now := t.now()
	if now.Sub(t.last) < t.interval {
		return
	}
	t.last = now
	select {
	case t.jobs <- job{offset: offset, payload: t.encode()}:
	default:
		slog.Warn("snapshot skipped; the previous one is still being written", "offset", offset)
	}
}

// Run writes queued snapshots until ctx is cancelled.
func (t *Taker) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case j := <-t.jobs:
			start := time.Now()
			if err := t.sync(); err != nil {
				slog.Error("snapshot skipped; log sync failed", "offset", j.offset, "err", err)
				continue
			}
			if err := Write(t.dir, j.offset, j.payload); err != nil {
				slog.Error("snapshot write failed", "offset", j.offset, "err", err)
				continue
			}
			d := time.Since(start)
			if t.Written != nil {
				t.Written(j.offset, d)
			}
			slog.Info("snapshot written", "offset", j.offset, "bytes", len(j.payload), "duration", d)
		}
	}
}
