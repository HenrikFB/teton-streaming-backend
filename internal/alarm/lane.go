package alarm

import (
	"log/slog"
	"sync/atomic"
	"time"
)

// Journal persists what the lane decides. Log is the journal the service
// uses.
type Journal interface {
	AppendAlarms(alarms []Alarm) error
	AppendCheckpoint(offset int64) error
}

// afterPersist is a test hook that runs between writing alarms and
// publishing them, which is also before the next checkpoint.
var afterPersist func()

// Lane turns falls into alarms: it deduplicates them, persists new alarms,
// and only then publishes them. It runs on one goroutine, in offset order.
type Lane struct {
	store   *Store
	journal Journal

	retryAfter      time.Duration
	checkpointEvery time.Duration
	now             func() time.Time

	checkpointed   atomic.Int64
	checkpointedAt time.Time
}

// NewLane returns a lane over store. A nil journal keeps alarms in memory
// only, as tests that do not restart need.
func NewLane(store *Store, journal Journal) *Lane {
	return &Lane{
		store:           store,
		journal:         journal,
		retryAfter:      time.Second,
		checkpointEvery: time.Second,
		now:             time.Now,
	}
}

// Restore loads what the alarm log held into the empty store and returns the
// offset the lane's consumer starts from. Every fall below the checkpoint has
// been handled, and so has every fall below the newest alarm, because falls
// are handled in offset order and an alarm's ID is its fall's offset.
func (l *Lane) Restore(alarms []Alarm, checkpoint int64) int64 {
	l.store.Restore(alarms)
	from := checkpoint
	if n := len(alarms); n > 0 {
		from = max(from, alarms[n-1].ID+1)
	}
	l.checkpointed.Store(from)
	return from
}

// Apply handles falls in offset order. A failed write is retried until it
// succeeds: the lane stalls and its lag grows, but it never loses a fall and
// never publishes an alarm the log does not hold. It returns the alarms it
// just persisted and published, in ID order, so the caller can fan them out.
func (l *Lane) Apply(falls []Fall) []Alarm {
	var fresh []Alarm
	for _, f := range falls {
		if a, ok := l.store.Admit(f); ok {
			fresh = append(fresh, a)
		}
	}
	if len(fresh) == 0 {
		return nil
	}
	if l.journal != nil {
		for {
			err := l.journal.AppendAlarms(fresh)
			if err == nil {
				break
			}
			slog.Error("alarm log write failed; retrying", "alarms", len(fresh), "first_alarm_id", fresh[0].ID, "err", err)
			time.Sleep(l.retryAfter)
		}
	}
	if afterPersist != nil {
		afterPersist()
	}
	l.store.Publish(fresh)
	return fresh
}

// Checkpoint records that every fall below offset has been handled, at most
// once per checkpointEvery. Call it after Apply has returned for those falls.
// A lost checkpoint only means a longer replay.
func (l *Lane) Checkpoint(offset int64) {
	if l.journal == nil || offset <= l.checkpointed.Load() {
		return
	}
	now := l.now()
	if now.Sub(l.checkpointedAt) < l.checkpointEvery {
		return
	}
	if err := l.journal.AppendCheckpoint(offset); err != nil {
		slog.Warn("alarm checkpoint failed", "offset", offset, "err", err)
		return
	}
	l.checkpointed.Store(offset)
	l.checkpointedAt = now
}

// Checkpointed returns the newest offset the lane has durably recorded as
// handled, either from the alarm log at startup or from a checkpoint write.
func (l *Lane) Checkpointed() int64 {
	return l.checkpointed.Load()
}
