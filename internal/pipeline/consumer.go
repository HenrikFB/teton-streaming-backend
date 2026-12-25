// Package pipeline runs the consumers that fold the log into state. Each
// consumer handles the records of its own types in offset order. New commits
// come straight from the writer through a bounded channel; a consumer that
// falls behind reads the missing records from the log instead, so a slow
// consumer delays only itself and nothing is dropped.
package pipeline

import (
	"context"
	"log/slog"
	"slices"
	"sync/atomic"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/wal"
)

// Source is a log that publishes its commits. wal.Disk and wal.Memory are
// sources.
type Source interface {
	wal.Log
	Subscribe(types []event.Type, buffer int) *wal.Subscription
	Head() int64
}

const (
	// catchUpChunk is how many log records one apply call covers during
	// catch-up, so a long replay takes the state lock in short turns.
	catchUpChunk = 1024

	retryAfter = time.Second
)

// Config describes one consumer.
type Config struct {
	// Name identifies the consumer in logs.
	Name string
	// Types are the event types Apply gets; nil means every type.
	Types []event.Type
	// Buffer is the channel capacity in commits.
	Buffer int
	// From is the first offset to look at, such as a snapshot's offset.
	From int64
	// Apply gets records of Types in offset order and must not keep the slice.
	Apply func([]wal.Record)
	// Advanced, when set, runs on the consumer goroutine whenever Offset has
	// moved, with the new Offset. State and offset agree there, so it is the
	// place for snapshots and checkpoints.
	Advanced func(offset int64)
}

// Consumer applies the records of its types, and only those, in offset order.
type Consumer struct {
	cfg      Config
	src      Source
	sub      *wal.Subscription
	next     atomic.Int64
	replayed chan struct{}
}

// New subscribes to src at once, so no commit between New and Run is missed.
func New(src Source, cfg Config) *Consumer {
	cfg.Types = slices.Clone(cfg.Types)
	c := &Consumer{
		cfg:      cfg,
		src:      src,
		sub:      src.Subscribe(cfg.Types, cfg.Buffer),
		replayed: make(chan struct{}),
	}
	c.next.Store(max(cfg.From, 0))
	return c
}

// Offset is the next offset the consumer will look at. Every record below it
// has been applied or skipped as another type.
func (c *Consumer) Offset() int64 { return c.next.Load() }

// Lag is how many committed records the consumer has not looked at yet.
func (c *Consumer) Lag() int64 { return max(c.src.Head()-c.Offset(), 0) }

// Replayed is closed once Run has caught up with the log as it was when Run
// started.
func (c *Consumer) Replayed() <-chan struct{} { return c.replayed }

// Run replays the log from Offset and then follows new commits until ctx is
// cancelled.
func (c *Consumer) Run(ctx context.Context) {
	start := time.Now()
	from := c.Offset()
	if !c.catchUp(ctx) {
		return
	}
	slog.Info("replay finished", "consumer", c.cfg.Name, "from", from, "records", c.Offset()-from, "duration", time.Since(start))
	close(c.replayed)
	for {
		select {
		case <-ctx.Done():
			return
		case b := <-c.sub.C:
			// A catch-up reads up to the head, which is always the end of a
			// commit, so a batch is either wholly behind Offset or starts at it
			// or after it.
			next := c.Offset()
			switch {
			case b.To <= next:
				// Already read from the log during a catch-up.
			case b.From > next:
				// A commit was dropped; the log has it and this one.
				if !c.catchUp(ctx) {
					return
				}
			default:
				if len(b.Records) > 0 {
					c.cfg.Apply(b.Records)
				}
				c.advance(b.To)
			}
		case <-c.sub.Overflow:
			if !c.catchUp(ctx) {
				return
			}
		}
	}
}

func (c *Consumer) advance(next int64) {
	if next == c.Offset() {
		return
	}
	c.next.Store(next)
	if c.cfg.Advanced != nil {
		c.cfg.Advanced(next)
	}
}

// catchUp applies everything committed when it starts. A read error is logged
// and the read is retried from where it stopped. It returns false when ctx is
// cancelled.
func (c *Consumer) catchUp(ctx context.Context) bool {
	for {
		err := c.readLog(ctx)
		if ctx.Err() != nil {
			return false
		}
		if err == nil {
			return true
		}
		slog.Error("consumer read failed", "consumer", c.cfg.Name, "offset", c.Offset(), "err", err)
		select {
		case <-ctx.Done():
			return false
		case <-time.After(retryAfter):
		}
	}
}

func (c *Consumer) readLog(ctx context.Context) error {
	next := c.Offset()
	it := c.src.ReadFrom(next)
	chunk := make([]wal.Record, 0, catchUpChunk)
	read := 0
	flush := func() {
		if len(chunk) > 0 {
			c.cfg.Apply(chunk)
			chunk = chunk[:0]
		}
		c.advance(next)
		read = 0
	}
	for {
		rec, ok := it.Next()
		if !ok {
			break
		}
		next = rec.Offset + 1
		if c.wants(rec.Event.Type) {
			chunk = append(chunk, rec)
		}
		if read++; read == catchUpChunk {
			flush()
			if ctx.Err() != nil {
				return ctx.Err()
			}
		}
	}
	flush()
	return it.Err()
}

func (c *Consumer) wants(t event.Type) bool {
	return c.cfg.Types == nil || slices.Contains(c.cfg.Types, t)
}
