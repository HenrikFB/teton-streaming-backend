package api

import (
	"slices"
	"testing"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/alarm"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/wal"
)

var now = time.Date(2026, 5, 23, 12, 0, 0, 0, time.UTC)

func TestHealthUsesEventTime(t *testing.T) {
	state := NewState(0, nil)
	// Outside the window by ts, even though it arrives last.
	apply(state, heartbeat(0, now.Add(-400*time.Second), now))
	// Arrives 10 s late, but its ts is inside the window, so it counts.
	apply(state, heartbeat(1, now.Add(-10*time.Second), now))
	// Same second as the one above: the slot only counts once.
	apply(state, heartbeat(2, now.Add(-9700*time.Millisecond), now))
	// In the future at now: it moves last_heartbeat_ts but has no slot yet.
	apply(state, heartbeat(3, now.Add(30*time.Second), now))

	last, avail := state.Health("dev_0001", now)
	if last == nil || *last != event.FormatTS(now.Add(30*time.Second).UnixMilli()) || avail != 1.0/300 {
		t.Fatalf("last %v avail %v", deref(last), avail)
	}
	if _, avail := state.Health("dev_0001", now.Add(30*time.Second)); avail != 2.0/300 {
		t.Fatalf("avail 30 s later %v", avail)
	}
	if last, avail := state.Health("missing", now); last != nil || avail != 0 {
		t.Fatalf("unknown last %v avail %v", deref(last), avail)
	}
}

func TestOccupancyUsesEventTime(t *testing.T) {
	state := NewState(0, nil)
	// Same ts: the higher offset wins. The event from 2 minutes ago arrives
	// last, but it only sets the state before the window.
	apply(state, presence(1, now.Add(-30*time.Second), false))
	apply(state, presence(2, now.Add(-30*time.Second), true))
	apply(state, presence(3, now.Add(-2*time.Minute), false))

	inRoom, pct := state.Occupancy("room_000", now, time.Minute)
	if !inRoom || pct != 0.5 {
		t.Fatalf("in_room %v pct %v", inRoom, pct)
	}
	if inRoom, pct := state.Occupancy("missing", now, time.Minute); inRoom || pct != 0 {
		t.Fatalf("unknown room %v %v", inRoom, pct)
	}
}

func TestAlarmsDedupLateAndSince(t *testing.T) {
	state := NewState(0, nil)
	// The generator's jitter: copies with seq 8 and 9 arrive before seq 7.
	for i, seq := range []uint64{8, 9, 7} {
		apply(state, fall(int64(10+i), "dev_0001", now.UnixMilli(), 0.9, seq))
	}
	// An older fall in the same room arrives later and is late.
	apply(state, fall(13, "dev_0002", now.Add(-time.Minute).UnixMilli(), 0.5, 1))

	all := state.Alarms(alarm.Query{})
	if got := alarmIDs(all); !slices.Equal(got, []int64{13, 10}) {
		t.Fatalf("ids %v", got)
	}
	if all[1].EventID != "fall:dev_0001:1779537600000" || all[1].Late || !all[0].Late {
		t.Fatalf("%+v", all)
	}
	since := now.UnixMilli()
	if got := alarmIDs(state.Alarms(alarm.Query{SinceMs: &since})); !slices.Equal(got, []int64{10}) {
		t.Fatalf("since ids %v", got)
	}
}

func TestDedupWindowReachesStore(t *testing.T) {
	state := NewState(3*time.Second, nil)
	apply(state, fall(0, "dev_0001", now.UnixMilli(), 0.9, 1))
	apply(state, fall(1, "dev_0001", now.Add(2*time.Second).UnixMilli(), 0.9, 2))
	if n := len(state.Alarms(alarm.Query{})); n != 1 {
		t.Fatalf("%d alarms", n)
	}
}

// Each consumer gets only its own types, but the apply methods must not
// depend on that.
func TestApplyIgnoresOtherTypes(t *testing.T) {
	state := NewState(0, nil)
	recs := []wal.Record{
		heartbeat(0, now, now),
		presence(1, now.Add(-2*time.Minute), true),
		fall(2, "dev_0001", now.UnixMilli(), 0.9, 1),
	}
	state.ApplyAlarms(recs[:2])
	state.ApplyAggregates(recs[2:])
	if last, _ := state.Health("dev_0001", now); last != nil {
		t.Fatalf("alarm lane applied a heartbeat: %s", *last)
	}
	if inRoom, _ := state.Occupancy("room_000", now, time.Minute); inRoom {
		t.Fatal("alarm lane applied a presence event")
	}
	if n := len(state.Alarms(alarm.Query{})); n != 0 {
		t.Fatalf("aggregate consumer made %d alarms", n)
	}

	state.ApplyAggregates(recs)
	state.ApplyAlarms(recs)
	if last, _ := state.Health("dev_0001", now); last == nil {
		t.Fatal("heartbeat missing")
	}
	if inRoom, pct := state.Occupancy("room_000", now, time.Minute); !inRoom || pct != 1 {
		t.Fatalf("occupancy %v %v", inRoom, pct)
	}
	if n := len(state.Alarms(alarm.Query{})); n != 1 {
		t.Fatalf("%d alarms", n)
	}
}

// apply sends one record to both apply methods, as the two consumers would.
func apply(s *State, rec wal.Record) {
	recs := []wal.Record{rec}
	s.ApplyAggregates(recs)
	s.ApplyAlarms(recs)
}

func heartbeat(offset int64, ts, received time.Time) wal.Record {
	return wal.Record{
		Offset:     offset,
		ReceivedAt: received.UnixMilli(),
		Event:      event.Event{DeviceID: "dev_0001", RoomID: "room_000", Type: event.TypeHeartbeat, TsMs: ts.UnixMilli()},
	}
}

func presence(offset int64, ts time.Time, inRoom bool) wal.Record {
	return wal.Record{
		Offset:     offset,
		ReceivedAt: now.UnixMilli(),
		Event:      event.Event{DeviceID: "dev_0001", RoomID: "room_000", Type: event.TypePresence, TsMs: ts.UnixMilli(), InRoom: &inRoom},
	}
}

func fall(offset int64, device string, ts int64, confidence float64, seq uint64) wal.Record {
	return wal.Record{
		Offset:     offset,
		ReceivedAt: now.UnixMilli(),
		Event: event.Event{
			DeviceID:   device,
			RoomID:     "room_000",
			Type:       event.TypeFallWarn,
			TsMs:       ts,
			Seq:        &seq,
			Confidence: &confidence,
		},
	}
}

func alarmIDs(alarms []alarm.Alarm) []int64 {
	out := make([]int64, len(alarms))
	for i, a := range alarms {
		out[i] = a.ID
	}
	return out
}

func deref(s *string) string {
	if s == nil {
		return "<nil>"
	}
	return *s
}
