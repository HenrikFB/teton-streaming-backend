// Package oracle is the reference model for the read side. It computes health,
// occupancy, and alarms from a list of log records the slow and obvious way,
// straight from the definitions in section 5 of the backlog. Tests hold the
// fast aggregates to it, so it must stay free of rings, indexes, and cleanup.
package oracle

import (
	"cmp"
	"slices"
	"strconv"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/wal"
)

// availabilitySlots is the number of one-second slots in availability_5m.
const availabilitySlots = 300

// Alarm is one distinct fall as section 5.5 defines it.
type Alarm struct {
	ID           int64
	EventID      string
	DeviceID     string
	RoomID       string
	TsMs         int64
	Confidence   float64
	ReceivedAtMs int64
	Late         bool
}

// Health returns the largest heartbeat ts for deviceID and availability_5m at
// now. last is nil when the device has sent no heartbeat. A slot is the UTC
// second that contains ts, and the window is the 300 slots that end with the
// second that contains now.
func Health(records []wal.Record, deviceID string, now time.Time) (last *int64, availability float64) {
	nowSec := second(now.UnixMilli())
	slots := make(map[int64]bool)
	for _, rec := range records {
		ev := rec.Event
		if ev.Type != event.TypeHeartbeat || ev.DeviceID != deviceID {
			continue
		}
		if last == nil || ev.TsMs > *last {
			ts := ev.TsMs
			last = &ts
		}
		if sec := second(ev.TsMs); sec > nowSec-availabilitySlots && sec <= nowSec {
			slots[sec] = true
		}
	}
	return last, float64(len(slots)) / availabilitySlots
}

// Occupancy returns in_room and occupied_pct for roomID over [now-window, now].
// in_room is the value of the presence event with the largest (ts, offset). The
// room's state at time t is the value of the latest event with ts <= t, and
// false before its first event. occupied_pct is the time in the window where
// the state is true, divided by the whole window.
func Occupancy(records []wal.Record, roomID string, now time.Time, window time.Duration) (inRoom bool, occupiedPct float64) {
	var events []wal.Record
	for _, rec := range records {
		if rec.Event.Type == event.TypePresence && rec.Event.RoomID == roomID {
			events = append(events, rec)
		}
	}
	if len(events) == 0 {
		return false, 0
	}

	end := now.UnixMilli()
	start := end - window.Milliseconds()
	points := []int64{start, end}
	for _, rec := range events {
		if rec.Event.TsMs > start && rec.Event.TsMs < end {
			points = append(points, rec.Event.TsMs)
		}
	}
	slices.Sort(points)
	var occupied int64
	for i := 0; i+1 < len(points); i++ {
		if stateAt(events, points[i]) {
			occupied += points[i+1] - points[i]
		}
	}
	return stateAt(events, maxTs(events)), float64(occupied) / float64(window.Milliseconds())
}

// Alarms returns one alarm per distinct fall in offset order. A fall_warn is a
// duplicate when an earlier alarm from the same device has a ts within
// dedupWindow of its own; a zero window is the exact key (device_id, ts). An
// alarm is late when its ts is older than the newest earlier alarm in its room.
func Alarms(records []wal.Record, dedupWindow time.Duration) []Alarm {
	byOffset := slices.Clone(records)
	slices.SortFunc(byOffset, func(a, b wal.Record) int { return cmp.Compare(a.Offset, b.Offset) })
	window := dedupWindow.Milliseconds()

	var out []Alarm
	newestInRoom := make(map[string]int64)
	for _, rec := range byOffset {
		ev := rec.Event
		if ev.Type != event.TypeFallWarn {
			continue
		}
		duplicate := false
		for _, a := range out {
			if a.DeviceID == ev.DeviceID && abs(a.TsMs-ev.TsMs) <= window {
				duplicate = true
				break
			}
		}
		if duplicate {
			continue
		}
		newest, seen := newestInRoom[ev.RoomID]
		out = append(out, Alarm{
			ID:           rec.Offset,
			EventID:      "fall:" + ev.DeviceID + ":" + strconv.FormatInt(ev.TsMs, 10),
			DeviceID:     ev.DeviceID,
			RoomID:       ev.RoomID,
			TsMs:         ev.TsMs,
			Confidence:   confidence(ev),
			ReceivedAtMs: rec.ReceivedAt,
			Late:         seen && ev.TsMs < newest,
		})
		if !seen || ev.TsMs > newest {
			newestInRoom[ev.RoomID] = ev.TsMs
		}
	}
	return out
}

// stateAt is the value of the event with the largest (ts, offset) among the
// events with ts <= t, or false when there is none.
func stateAt(events []wal.Record, t int64) bool {
	found := false
	var best wal.Record
	for _, rec := range events {
		if rec.Event.TsMs > t {
			continue
		}
		if !found || rec.Event.TsMs > best.Event.TsMs ||
			(rec.Event.TsMs == best.Event.TsMs && rec.Offset > best.Offset) {
			best = rec
			found = true
		}
	}
	return found && best.Event.InRoom != nil && *best.Event.InRoom
}

func maxTs(events []wal.Record) int64 {
	m := events[0].Event.TsMs
	for _, rec := range events[1:] {
		m = max(m, rec.Event.TsMs)
	}
	return m
}

func confidence(ev event.Event) float64 {
	if ev.Confidence == nil {
		return 0
	}
	return *ev.Confidence
}

// second returns the UTC second that contains the millisecond ms.
func second(ms int64) int64 {
	if ms < 0 {
		return (ms - 999) / 1000
	}
	return ms / 1000
}

func abs(n int64) int64 {
	if n < 0 {
		return -n
	}
	return n
}
