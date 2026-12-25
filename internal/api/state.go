// Package api serves the read endpoints from State, which keeps the
// event-time aggregates of section 5: health per device, occupancy per room,
// and deduplicated alarms. Two pipeline consumers fill it: one applies
// AggregateTypes, the other AlarmTypes.
package api

import (
	"sync"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/alarm"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/health"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/obs"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/occupancy"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/snapshot"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/wal"
)

// feedQueue is how many alarms each feed subscriber buffers before the server
// closes its connection and the client resumes with Last-Event-ID.
const feedQueue = 1024

// State is the read model. The health and occupancy trackers are not safe for
// concurrent use, so they share mu. The alarm store has its own lock, so a
// long /alarms response never holds up Apply.
type State struct {
	mu        sync.RWMutex
	health    *health.Tracker
	occupancy *occupancy.Tracker

	alarms  *alarm.Store
	lane    *alarm.Lane
	feed    *alarm.Broadcaster
	feedObs *obs.Feed
	metrics *obs.Metrics

	// now supplies the time ApplyAlarms stamps feed latency with. Tests swap
	// it before the consumer runs; the process leaves it as time.Now.
	now func() time.Time

	// subscribeHook, when set by a test, runs in the stream handler between
	// SubscribeFeed and the head read, exactly the window where an alarm can
	// otherwise be published and then dropped by the cursorless live filter.
	subscribeHook func()
}

// NewState returns an empty read model. dedupWindow is FALL_DEDUP_WINDOW.
// journal persists alarms before they are published; nil keeps them in
// memory only.
func NewState(dedupWindow time.Duration, journal alarm.Journal, metrics ...*obs.Metrics) *State {
	store := alarm.NewStore(dedupWindow)
	var m *obs.Metrics
	if len(metrics) > 0 {
		m = metrics[0]
	}
	return &State{
		health:    health.NewTracker(),
		occupancy: occupancy.NewTracker(),
		alarms:    store,
		lane:      alarm.NewLane(store, journal),
		feed:      alarm.NewBroadcaster(feedQueue),
		feedObs:   obs.NewFeed(m),
		metrics:   m,
		now:       time.Now,
	}
}

// The event types each apply method uses. motion, sleep_state, and net_status
// stay in the log and change no state.
var (
	AggregateTypes = []event.Type{event.TypeHeartbeat, event.TypePresence}
	AlarmTypes     = []event.Type{event.TypeFallWarn}
)

// ApplyAggregates folds heartbeat and presence records into health and
// occupancy under one lock for the whole batch. Records must arrive in offset
// order; other types are ignored.
func (s *State) ApplyAggregates(recs []wal.Record) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, rec := range recs {
		ev := rec.Event
		switch ev.Type {
		case event.TypeHeartbeat:
			s.health.Add(ev.DeviceID, ev.TsMs, rec.ReceivedAt)
		case event.TypePresence:
			s.occupancy.Add(ev.RoomID, ev.TsMs, rec.Offset, rec.ReceivedAt, ev.InRoom != nil && *ev.InRoom)
		}
	}
}

// EncodeAggregates returns health and occupancy as a snapshot payload. Call it
// on the aggregate consumer's goroutine, so the payload matches the
// consumer's offset.
func (s *State) EncodeAggregates() []byte {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var e snapshot.Encoder
	s.health.AppendSnapshot(&e)
	s.occupancy.AppendSnapshot(&e)
	return e.Bytes()
}

// RestoreAggregates replaces health and occupancy with a payload that
// EncodeAggregates wrote. On error the state is unchanged.
func (s *State) RestoreAggregates(payload []byte) error {
	d := snapshot.NewDecoder(payload)
	h := health.RestoreSnapshot(d)
	o := occupancy.RestoreSnapshot(d)
	if err := d.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	s.health, s.occupancy = h, o
	s.mu.Unlock()
	return nil
}

// ApplyAlarms hands fall_warn records to the alarm lane, which persists new
// alarms before they become visible. Records must arrive in offset order;
// other types are ignored.
func (s *State) ApplyAlarms(recs []wal.Record) {
	var falls []alarm.Fall
	for _, rec := range recs {
		ev := rec.Event
		if ev.Type != event.TypeFallWarn {
			continue
		}
		confidence := 0.0
		if ev.Confidence != nil {
			confidence = *ev.Confidence
		}
		falls = append(falls, alarm.Fall{
			Offset:       rec.Offset,
			ReceivedAtMs: rec.ReceivedAt,
			DeviceID:     ev.DeviceID,
			RoomID:       ev.RoomID,
			TsMs:         ev.TsMs,
			Confidence:   confidence,
		})
	}
	fresh := s.lane.Apply(falls)
	if s.metrics != nil {
		if n := len(fresh); n > 0 {
			s.metrics.FallAlarms.Add(float64(n))
		}
		if d := len(falls) - len(fresh); d > 0 {
			s.metrics.FallDuplicates.Add(float64(d))
		}
	}
	if len(fresh) == 0 {
		return
	}
	nowMs := s.now().UnixMilli()
	for _, a := range fresh {
		s.feedObs.ObserveLatency(float64(nowMs-a.ReceivedAtMs) / 1000.0)
	}
	s.feed.Publish(fresh)
}

// CheckpointAlarms records that the alarm lane has handled every record below
// offset. It belongs on the alarm consumer's goroutine, after ApplyAlarms.
func (s *State) CheckpointAlarms(offset int64) {
	s.lane.Checkpoint(offset)
}

// RestoreAlarms loads the alarm log's contents into the empty store and
// returns the offset the alarm consumer starts from.
func (s *State) RestoreAlarms(alarms []alarm.Alarm, checkpoint int64) int64 {
	return s.lane.Restore(alarms, checkpoint)
}

// Health returns last_heartbeat_ts, nil when the device has no heartbeat, and
// availability_5m at now.
func (s *State) Health(deviceID string, now time.Time) (*string, float64) {
	s.mu.RLock()
	lastMs, ok, availability := s.health.Health(deviceID, now.UnixMilli())
	s.mu.RUnlock()
	if !ok {
		return nil, 0
	}
	ts := event.FormatTS(lastMs)
	return &ts, availability
}

// Occupancy returns in_room and occupied_pct for the window that ends at now.
func (s *State) Occupancy(roomID string, now time.Time, window time.Duration) (bool, float64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.occupancy.Occupancy(roomID, now.UnixMilli(), window)
}

// Alarms returns the alarms that match q, ordered as alarm.Store.Find orders them.
func (s *State) Alarms(q alarm.Query) []alarm.Alarm {
	return s.alarms.Find(q)
}

// SubscribeFeed registers a live feed subscriber for roomID ("" = every room).
func (s *State) SubscribeFeed(roomID string) *alarm.Subscription {
	return s.feed.Subscribe(roomID)
}

// NewestAlarmID returns the highest published alarm ID, or -1 when empty.
func (s *State) NewestAlarmID() int64 {
	return s.alarms.NewestID()
}

// Feed returns the feed metrics, so the stream endpoint can count subscribers.
func (s *State) Feed() *obs.Feed {
	return s.feedObs
}

// Counts returns how many devices and rooms have state and how many alarms exist.
func (s *State) Counts() (devices, rooms, alarms int) {
	s.mu.RLock()
	devices, rooms = s.health.Devices(), s.occupancy.Rooms()
	s.mu.RUnlock()
	return devices, rooms, s.alarms.Count()
}

// AlarmCount returns the number of published alarms.
func (s *State) AlarmCount() int {
	return s.alarms.Count()
}

// DuplicateCount returns how many falls were suppressed as duplicates.
func (s *State) DuplicateCount() uint64 {
	return s.alarms.Duplicates()
}

// AlarmCheckpoint returns the newest offset the alarm lane has durably
// recorded as handled. Retention may not pass it.
func (s *State) AlarmCheckpoint() int64 {
	return s.lane.Checkpointed()
}

// FeedStats snapshots the feed metrics for /stats.
func (s *State) FeedStats() obs.FeedStats {
	return s.feedObs.Stats()
}
