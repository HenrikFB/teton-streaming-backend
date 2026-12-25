package oracle

import (
	"slices"
	"testing"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/wal"
)

// t0 is on a whole second, so offsets from it are easy to place in slots.
var t0 = time.Date(2026, 5, 23, 12, 0, 0, 0, time.UTC)

func TestHealth(t *testing.T) {
	inSecond := t0.Add(400 * time.Millisecond)
	tests := []struct {
		name  string
		recs  []wal.Record
		now   time.Time
		last  time.Time
		avail float64
	}{
		{
			name: "no heartbeat",
			recs: []wal.Record{presence(0, "room_000", t0, true), fall(1, "dev_0001", "room_000", t0, 0.9)},
			now:  inSecond,
		},
		{
			name: "other device",
			recs: []wal.Record{heartbeat(0, "dev_0002", t0)},
			now:  inSecond,
		},
		{
			name:  "one slot per second",
			recs:  []wal.Record{heartbeat(0, "dev_0001", t0.Add(-9900*time.Millisecond)), heartbeat(1, "dev_0001", t0.Add(-9100*time.Millisecond)), heartbeat(2, "dev_0001", t0.Add(-9900*time.Millisecond))},
			now:   inSecond,
			last:  t0.Add(-9100 * time.Millisecond),
			avail: 1.0 / 300,
		},
		{
			name:  "window is the 300 seconds ending with now's second",
			recs:  []wal.Record{heartbeat(0, "dev_0001", t0.Add(-300*time.Second)), heartbeat(1, "dev_0001", t0.Add(-299*time.Second)), heartbeat(2, "dev_0001", t0)},
			now:   inSecond,
			last:  t0,
			avail: 2.0 / 300,
		},
		{
			name: "heartbeat 30 s ahead does not count yet",
			recs: []wal.Record{heartbeat(0, "dev_0001", t0.Add(30*time.Second))},
			now:  inSecond,
			last: t0.Add(30 * time.Second),
		},
		{
			name:  "heartbeat 30 s ahead counts once now reaches its second",
			recs:  []wal.Record{heartbeat(0, "dev_0001", t0.Add(30*time.Second))},
			now:   t0.Add(30 * time.Second),
			last:  t0.Add(30 * time.Second),
			avail: 1.0 / 300,
		},
		{
			name:  "later in now's own second counts",
			recs:  []wal.Record{heartbeat(0, "dev_0001", t0.Add(900*time.Millisecond))},
			now:   inSecond,
			last:  t0.Add(900 * time.Millisecond),
			avail: 1.0 / 300,
		},
		{
			name:  "late arrival fills its slot",
			recs:  []wal.Record{heartbeat(0, "dev_0001", t0), withReceived(heartbeat(1, "dev_0001", t0.Add(-60*time.Second)), t0)},
			now:   inSecond,
			last:  t0,
			avail: 2.0 / 300,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			last, avail := Health(tc.recs, "dev_0001", tc.now)
			if tc.last.IsZero() {
				if last != nil {
					t.Fatalf("last %s, want none", event.FormatTS(*last))
				}
			} else if last == nil || *last != tc.last.UnixMilli() {
				t.Fatalf("last %v, want %s", last, tc.last)
			}
			if avail != tc.avail {
				t.Fatalf("availability %v, want %v", avail, tc.avail)
			}
		})
	}
}

func TestOccupancy(t *testing.T) {
	tests := []struct {
		name   string
		recs   []wal.Record
		window time.Duration
		inRoom bool
		pct    float64
	}{
		{
			name:   "unknown room",
			recs:   []wal.Record{presence(0, "room_001", t0.Add(-30*time.Second), true)},
			window: time.Minute,
		},
		{
			name:   "half of the minute",
			recs:   []wal.Record{presence(0, "room_000", t0.Add(-30*time.Second), true)},
			window: time.Minute,
			inRoom: true,
			pct:    0.5,
		},
		{
			name:   "time before the first event is unoccupied",
			recs:   []wal.Record{presence(0, "room_000", t0.Add(-20*time.Second), true)},
			window: time.Minute,
			inRoom: true,
			pct:    float64(20_000) / 60_000,
		},
		{
			name:   "tie on ts goes to the higher offset",
			recs:   []wal.Record{presence(2, "room_000", t0.Add(-30*time.Second), true), presence(1, "room_000", t0.Add(-30*time.Second), false)},
			window: time.Minute,
			inRoom: true,
			pct:    0.5,
		},
		{
			name:   "tie on ts goes to the higher offset, other value",
			recs:   []wal.Record{presence(1, "room_000", t0.Add(-30*time.Second), true), presence(2, "room_000", t0.Add(-30*time.Second), false)},
			window: time.Minute,
		},
		{
			name: "late event fixes the hour",
			recs: []wal.Record{
				presence(1, "room_000", t0.Add(-50*time.Minute), false),
				presence(2, "room_000", t0.Add(-30*time.Minute), false),
				presence(3, "room_000", t0.Add(-40*time.Minute), true),
			},
			window: time.Hour,
			pct:    float64(10*60_000) / float64(60*60_000),
		},
		{
			name:   "future event wins in_room but not the past",
			recs:   []wal.Record{presence(1, "room_000", t0.Add(-10*time.Minute), true), presence(2, "room_000", t0.Add(20*time.Second), false)},
			window: 5 * time.Minute,
			pct:    1,
		},
		{
			name:   "event at the window start sets the state",
			recs:   []wal.Record{presence(1, "room_000", t0.Add(-time.Minute), true)},
			window: time.Minute,
			inRoom: true,
			pct:    1,
		},
		{
			name:   "event at now covers nothing yet",
			recs:   []wal.Record{presence(1, "room_000", t0, true)},
			window: time.Minute,
			inRoom: true,
		},
		{
			name: "state flips",
			recs: []wal.Record{
				presence(1, "room_000", t0.Add(-50*time.Second), true),
				presence(2, "room_000", t0.Add(-40*time.Second), false),
				presence(3, "room_000", t0.Add(-10*time.Second), true),
			},
			window: time.Minute,
			inRoom: true,
			pct:    float64(20_000) / 60_000,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			inRoom, pct := Occupancy(tc.recs, "room_000", t0, tc.window)
			if inRoom != tc.inRoom || pct != tc.pct {
				t.Fatalf("in_room %v pct %v, want %v %v", inRoom, pct, tc.inRoom, tc.pct)
			}
		})
	}
}

func TestAlarmsJitterPattern(t *testing.T) {
	// The generator sends the copies, with higher seq, before the original.
	ts := t0.Add(-5 * time.Second)
	recs := []wal.Record{
		withSeq(fall(10, "dev_0001", "room_000", ts, 0.92), 8),
		withSeq(fall(11, "dev_0001", "room_000", ts, 0.92), 9),
		withSeq(fall(12, "dev_0001", "room_000", ts, 0.92), 7),
	}
	want := []Alarm{{
		ID:           10,
		EventID:      "fall:dev_0001:1779537595000",
		DeviceID:     "dev_0001",
		RoomID:       "room_000",
		TsMs:         ts.UnixMilli(),
		Confidence:   0.92,
		ReceivedAtMs: ts.UnixMilli(),
	}}
	if got := Alarms(recs, 0); !slices.Equal(got, want) {
		t.Fatalf("%+v\nwant %+v", got, want)
	}
}

func TestAlarmsFirstByOffsetWins(t *testing.T) {
	ts := t0.Add(-5 * time.Second)
	recs := []wal.Record{
		fall(4, "dev_0001", "room_001", ts, 0.5),
		fall(3, "dev_0001", "room_000", ts, 0.8),
	}
	got := Alarms(recs, 0)
	if len(got) != 1 || got[0].ID != 3 || got[0].RoomID != "room_000" || got[0].Confidence != 0.8 {
		t.Fatalf("%+v", got)
	}
}

func TestAlarmsDistinctKeys(t *testing.T) {
	recs := []wal.Record{
		fall(0, "dev_0001", "room_000", t0, 0.9),
		fall(1, "dev_0001", "room_000", t0.Add(time.Millisecond), 0.9),
		fall(2, "dev_0002", "room_000", t0, 0.9),
		heartbeat(3, "dev_0001", t0),
	}
	got := Alarms(recs, 0)
	if len(got) != 3 || got[0].ID != 0 || got[1].ID != 1 || got[2].ID != 2 {
		t.Fatalf("%+v", got)
	}
}

func TestAlarmsLate(t *testing.T) {
	recs := []wal.Record{
		fall(0, "dev_0001", "room_000", t0, 0.9),
		fall(1, "dev_0002", "room_000", t0.Add(-time.Minute), 0.9),
		fall(2, "dev_0003", "room_000", t0, 0.9),
		fall(3, "dev_0004", "room_001", t0.Add(-time.Hour), 0.9),
		fall(4, "dev_0005", "room_000", t0.Add(time.Second), 0.9),
	}
	var late []bool
	for _, a := range Alarms(recs, 0) {
		late = append(late, a.Late)
	}
	if want := []bool{false, true, false, false, false}; !slices.Equal(late, want) {
		t.Fatalf("late %v, want %v", late, want)
	}
}

func TestAlarmsDedupWindow(t *testing.T) {
	recs := []wal.Record{
		fall(0, "dev_0001", "room_000", t0, 0.9),
		fall(1, "dev_0001", "room_000", t0.Add(2*time.Second), 0.9),
		fall(2, "dev_0001", "room_000", t0.Add(3*time.Second), 0.9),
		fall(3, "dev_0001", "room_000", t0.Add(3001*time.Millisecond), 0.9),
		fall(4, "dev_0002", "room_000", t0.Add(time.Second), 0.9),
	}
	var ids []int64
	for _, a := range Alarms(recs, 3*time.Second) {
		ids = append(ids, a.ID)
	}
	if want := []int64{0, 3, 4}; !slices.Equal(ids, want) {
		t.Fatalf("ids %v, want %v", ids, want)
	}
	if n := len(Alarms(recs, 0)); n != 5 {
		t.Fatalf("exact key gave %d alarms", n)
	}
}

func heartbeat(offset int64, device string, ts time.Time) wal.Record {
	return wal.Record{
		Offset:     offset,
		ReceivedAt: ts.UnixMilli(),
		Event:      event.Event{DeviceID: device, RoomID: "room_000", Type: event.TypeHeartbeat, TsMs: ts.UnixMilli()},
	}
}

func presence(offset int64, room string, ts time.Time, inRoom bool) wal.Record {
	return wal.Record{
		Offset:     offset,
		ReceivedAt: ts.UnixMilli(),
		Event:      event.Event{DeviceID: "dev_0001", RoomID: room, Type: event.TypePresence, TsMs: ts.UnixMilli(), InRoom: &inRoom},
	}
}

func fall(offset int64, device, room string, ts time.Time, confidence float64) wal.Record {
	return wal.Record{
		Offset:     offset,
		ReceivedAt: ts.UnixMilli(),
		Event:      event.Event{DeviceID: device, RoomID: room, Type: event.TypeFallWarn, TsMs: ts.UnixMilli(), Confidence: &confidence},
	}
}

func withReceived(rec wal.Record, at time.Time) wal.Record {
	rec.ReceivedAt = at.UnixMilli()
	return rec
}

func withSeq(rec wal.Record, seq uint64) wal.Record {
	rec.Event.Seq = &seq
	return rec
}
