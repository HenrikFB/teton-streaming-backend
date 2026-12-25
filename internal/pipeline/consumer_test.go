package pipeline

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/wal"
)

var (
	aggregateTypes = []event.Type{event.TypeHeartbeat, event.TypePresence}
	alarmTypes     = []event.Type{event.TypeFallWarn}
)

// The aggregate consumer is held up with a one-commit buffer while writers
// keep appending. The alarm lane still sees every fall at once, and once the
// aggregate consumer is released it catches up from disk without losing or
// repeating a record.
func TestSlowConsumerLeavesAlarmLaneUnaffected(t *testing.T) {
	log, _, err := wal.Open(t.TempDir(), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = log.Close() })

	gate := make(chan struct{})
	aggregates := &recorder{gate: gate}
	alarms := &recorder{}
	agg := New(log, Config{Name: "aggregates", Types: aggregateTypes, Buffer: 1, Apply: aggregates.apply})
	lane := New(log, Config{Name: "alarms", Types: alarmTypes, Buffer: 1024, Apply: alarms.apply})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go agg.Run(ctx)
	go lane.Run(ctx)

	const writers, appends, perAppend = 4, 50, 10
	var wg sync.WaitGroup
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for a := range appends {
				recs := make([]wal.Record, perAppend)
				for i := range recs {
					recs[i] = wal.Record{ReceivedAt: 1, Event: mixed(w, a*perAppend+i)}
				}
				if _, err := log.Append(recs); err != nil {
					t.Errorf("append: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if t.Failed() {
		return
	}
	wantAggregates, wantAlarms := offsetsByType(t, log, aggregateTypes), offsetsByType(t, log, alarmTypes)
	if len(wantAlarms) == 0 || len(wantAggregates) == 0 {
		t.Fatalf("%d aggregate and %d alarm records", len(wantAggregates), len(wantAlarms))
	}

	waitFor(t, func() bool { return lane.Lag() == 0 })
	if got := alarms.offsets(); !slices.Equal(got, wantAlarms) {
		t.Fatalf("alarm lane applied %d records, want %d", len(got), len(wantAlarms))
	}
	if agg.Lag() == 0 || len(aggregates.offsets()) != 0 {
		t.Fatalf("held aggregate consumer: lag %d, applied %d", agg.Lag(), len(aggregates.offsets()))
	}

	close(gate)
	waitFor(t, func() bool { return agg.Lag() == 0 })
	if got := aggregates.offsets(); !slices.Equal(got, wantAggregates) {
		t.Fatalf("aggregate consumer applied %d records, want %d in offset order", len(got), len(wantAggregates))
	}
	if agg.Offset() != log.Head() || lane.Offset() != log.Head() {
		t.Fatalf("offsets %d and %d, head %d", agg.Offset(), lane.Offset(), log.Head())
	}
}

func TestReplayThenLive(t *testing.T) {
	log := wal.NewMemory()
	appendEvents(t, log, mixed(0, 0), mixed(0, 1), mixed(0, 2))

	rec := &recorder{}
	c := New(log, Config{Name: "all", Buffer: 8, Apply: rec.apply})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go c.Run(ctx)
	waitFor(t, func() bool { return c.Lag() == 0 })

	appendEvents(t, log, mixed(0, 3))
	appendEvents(t, log, mixed(0, 4))
	waitFor(t, func() bool { return c.Lag() == 0 })
	if got := rec.offsets(); !slices.Equal(got, []int64{0, 1, 2, 3, 4}) {
		t.Fatalf("applied %v", got)
	}
}

// A consumer that starts from a snapshot offset skips what lies below it,
// reports every move of its offset, and closes Replayed once caught up.
func TestFromAdvancedAndReplayed(t *testing.T) {
	log := wal.NewMemory()
	appendEvents(t, log, mixed(0, 0), mixed(0, 1), mixed(0, 2))

	rec := &recorder{}
	var mu sync.Mutex
	var advanced []int64
	c := New(log, Config{Name: "all", Buffer: 8, From: 2, Apply: rec.apply, Advanced: func(offset int64) {
		mu.Lock()
		advanced = append(advanced, offset)
		mu.Unlock()
	}})
	select {
	case <-c.Replayed():
		t.Fatal("replayed before Run")
	default:
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go c.Run(ctx)
	select {
	case <-c.Replayed():
	case <-time.After(5 * time.Second):
		t.Fatal("never replayed")
	}
	appendEvents(t, log, mixed(0, 3))
	waitFor(t, func() bool { return c.Lag() == 0 })

	if got := rec.offsets(); !slices.Equal(got, []int64{2, 3}) {
		t.Fatalf("applied %v", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(advanced, []int64{3, 4}) {
		t.Fatalf("advanced %v", advanced)
	}
}

// The batches are fed by hand: one in order, one after a dropped commit, and
// one the catch-up already covered.
func TestGapAndStaleBatches(t *testing.T) {
	mem := wal.NewMemory()
	feed := make(chan wal.Batch)
	src := &handFedSource{Memory: mem, c: feed}
	rec := &recorder{}
	c := New(src, Config{Name: "all", Apply: rec.apply})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go c.Run(ctx)

	events := []event.Event{mixed(0, 0), mixed(0, 1), mixed(0, 2), mixed(0, 3), mixed(0, 4), mixed(0, 5)}
	recs := make([]wal.Record, len(events))
	for i, ev := range events {
		recs[i] = wal.Record{Offset: int64(i), Event: ev}
	}

	feed <- wal.Batch{From: 0, To: 2, Records: recs[0:2]}
	waitFor(t, func() bool { return c.Offset() == 2 })
	appendEvents(t, mem, events[:5]...)
	feed <- wal.Batch{From: 4, To: 5, Records: recs[4:5]}
	feed <- wal.Batch{From: 3, To: 5, Records: recs[3:5]}
	appendEvents(t, mem, events[5])
	feed <- wal.Batch{From: 5, To: 6, Records: recs[5:6]}
	waitFor(t, func() bool { return c.Offset() == 6 })
	if got := rec.offsets(); !slices.Equal(got, []int64{0, 1, 2, 3, 4, 5}) {
		t.Fatalf("applied %v", got)
	}
}

func TestRetriesAfterReadError(t *testing.T) {
	mem := wal.NewMemory()
	appendEvents(t, mem, mixed(0, 0), mixed(0, 1))
	log := &flakySource{Memory: mem, fail: true}

	rec := &recorder{}
	c := New(log, Config{Name: "all", Buffer: 8, Apply: rec.apply})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go c.Run(ctx)
	waitFor(t, func() bool { return c.Lag() == 0 })
	if got := rec.offsets(); !slices.Equal(got, []int64{0, 1}) {
		t.Fatalf("applied %v", got)
	}
}

// recorder keeps the offsets it was given. With a gate, every apply waits
// until the gate is closed.
type recorder struct {
	gate <-chan struct{}
	mu   sync.Mutex
	seen []int64
}

func (r *recorder) apply(recs []wal.Record) {
	if r.gate != nil {
		<-r.gate
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, rec := range recs {
		r.seen = append(r.seen, rec.Offset)
	}
}

func (r *recorder) offsets() []int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.seen)
}

// flakySource fails its first read.
type flakySource struct {
	*wal.Memory
	mu   sync.Mutex
	fail bool
}

func (s *flakySource) ReadFrom(offset int64) wal.Iterator {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail {
		s.fail = false
		return failingIter{}
	}
	return s.Memory.ReadFrom(offset)
}

// handFedSource reads from Memory, but its subscription only delivers what
// the test sends on c.
type handFedSource struct {
	*wal.Memory
	c chan wal.Batch
}

func (s *handFedSource) Subscribe([]event.Type, int) *wal.Subscription {
	return &wal.Subscription{C: s.c, Overflow: make(chan struct{})}
}

type failingIter struct{}

func (failingIter) Next() (wal.Record, bool) { return wal.Record{}, false }
func (failingIter) Err() error               { return errors.New("disk read failed") }

// mixed is event i of writer w: mostly heartbeats, every fifth a presence
// event, and every seventh a fall, so commits often hold no fall at all.
func mixed(w, i int) event.Event {
	ev := event.Event{DeviceID: "dev_" + strconv.Itoa(w), RoomID: "room_0", Type: event.TypeHeartbeat, TsMs: int64(i)}
	switch {
	case i%7 == 0:
		confidence := 0.9
		ev.Type, ev.Confidence = event.TypeFallWarn, &confidence
	case i%5 == 0:
		inRoom := true
		ev.Type, ev.InRoom = event.TypePresence, &inRoom
	}
	return ev
}

func appendEvents(t *testing.T, log wal.Log, events ...event.Event) {
	t.Helper()
	recs := make([]wal.Record, len(events))
	for i, ev := range events {
		recs[i].Event = ev
	}
	if _, err := log.Append(recs); err != nil {
		t.Fatal(err)
	}
}

// offsetsByType returns the offsets in the log whose type is in types.
func offsetsByType(t *testing.T, log wal.Log, types []event.Type) []int64 {
	t.Helper()
	var out []int64
	it := log.ReadFrom(0)
	for {
		rec, ok := it.Next()
		if !ok {
			break
		}
		if slices.Contains(types, rec.Event.Type) {
			out = append(out, rec.Offset)
		}
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met")
		}
		time.Sleep(time.Millisecond)
	}
}
