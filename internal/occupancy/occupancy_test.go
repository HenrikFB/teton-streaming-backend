package occupancy

import (
	"testing"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/oracle"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/wal"
)

const (
	sec    = int64(1000)
	minute = 60 * sec
)

// t0 is on a whole second, in milliseconds.
var t0 = time.Date(2026, 5, 23, 12, 0, 0, 0, time.UTC).UnixMilli()

func TestUnknownRoom(t *testing.T) {
	if inRoom, pct := NewTracker().Occupancy("room_000", t0, time.Hour); inRoom || pct != 0 {
		t.Fatalf("in_room %v pct %v", inRoom, pct)
	}
}

func TestLateTrueEventAddsCoveredTime(t *testing.T) {
	tr := NewTracker()
	tr.Add("room_000", t0-50*minute, 1, t0-50*minute, false)
	tr.Add("room_000", t0-30*minute, 2, t0-30*minute, false)
	tr.Add("room_000", t0-20*minute, 3, t0-20*minute, true)
	if _, pct := tr.Occupancy("room_000", t0, time.Hour); pct != float64(20*minute)/float64(60*minute) {
		t.Fatalf("before %v", pct)
	}

	// Received at t0, it covers t0-40 min to t0-30 min: 10 more minutes.
	tr.Add("room_000", t0-40*minute, 4, t0, true)
	inRoom, pct := tr.Occupancy("room_000", t0, time.Hour)
	if !inRoom || pct != float64(30*minute)/float64(60*minute) {
		t.Fatalf("after in_room %v pct %v", inRoom, pct)
	}
}

func TestTiesBrokenByOffset(t *testing.T) {
	tr := NewTracker()
	ts := t0 - 30*sec
	tr.Add("room_000", ts, 6, ts, true)
	tr.Add("room_000", ts+10*sec, 7, ts+10*sec, true)
	if _, pct := tr.Occupancy("room_000", t0, time.Minute); pct != 0.5 {
		t.Fatalf("before %v", pct)
	}

	// Same ts as offset 6 but a higher offset, so it decides [ts, ts+10 s).
	tr.Add("room_000", ts, 8, t0, false)
	inRoom, pct := tr.Occupancy("room_000", t0, time.Minute)
	if !inRoom || pct != float64(20*sec)/float64(minute) {
		t.Fatalf("after in_room %v pct %v", inRoom, pct)
	}
}

func TestFutureEventWinsInRoomOnly(t *testing.T) {
	tr := NewTracker()
	tr.Add("room_000", t0-10*minute, 1, t0-10*minute, true)
	tr.Add("room_000", t0+20*sec, 2, t0, false)

	inRoom, pct := tr.Occupancy("room_000", t0, 5*time.Minute)
	if inRoom || pct != 1 {
		t.Fatalf("at now: in_room %v pct %v", inRoom, pct)
	}
	// 50 s later the future event has started: true for 30 s of the minute.
	if _, pct := tr.Occupancy("room_000", t0+50*sec, time.Minute); pct != 0.5 {
		t.Fatalf("50 s later: pct %v", pct)
	}
}

func TestTimeBeforeFirstEventIsUnoccupied(t *testing.T) {
	tr := NewTracker()
	tr.Add("room_000", t0-20*sec, 1, t0-20*sec, true)
	if _, pct := tr.Occupancy("room_000", t0, time.Minute); pct != float64(20*sec)/float64(minute) {
		t.Fatalf("pct %v", pct)
	}
}

func TestRetentionKeepsAnswers(t *testing.T) {
	tr := NewTracker()
	var recs []wal.Record
	add := func(ts, received int64, inRoom bool) {
		offset := int64(len(recs))
		tr.Add("room_000", ts, offset, received, inRoom)
		recs = append(recs, wal.Record{
			Offset:     offset,
			ReceivedAt: received,
			Event:      event.Event{RoomID: "room_000", Type: event.TypePresence, TsMs: ts, InRoom: &inRoom},
		})
	}
	matchesOracle := func(now int64) {
		t.Helper()
		for _, w := range []time.Duration{time.Minute, 5 * time.Minute, time.Hour} {
			inRoom, pct := tr.Occupancy("room_000", now, w)
			wantIn, wantPct := oracle.Occupancy(recs, "room_000", time.UnixMilli(now), w)
			if inRoom != wantIn || pct != wantPct {
				t.Fatalf("%s at %d: %v %v, oracle %v %v", w, now, inRoom, pct, wantIn, wantPct)
			}
		}
	}

	// Three hours with an event every 10 s, and every minute a late event
	// from 50 minutes earlier.
	end := t0 + 3*60*minute
	for ms := t0; ms <= end; ms += 10 * sec {
		add(ms, ms, (ms/(10*sec))%3 == 0)
		if (ms-t0)%minute == 0 {
			add(ms-50*minute, ms, (ms/minute)%2 == 0)
		}
	}
	if n := len(tr.rooms["room_000"].points); n >= 1000 {
		t.Fatalf("timeline kept %d of %d events", n, len(recs))
	}
	matchesOracle(end)
	matchesOracle(end + 30*sec)
	matchesOracle(end + 10*minute)

	// After 70 quiet minutes a late event moves the cutoff past every event
	// except the one at end+1 s, which is the state at the start of the hour.
	add(end+sec, end+sec, true)
	add(end+20*minute, end+70*minute, false)
	if _, pct := tr.Occupancy("room_000", end+70*minute, time.Hour); pct != float64(10*minute)/float64(60*minute) {
		t.Fatalf("after the gap: pct %v", pct)
	}
	matchesOracle(end + 70*minute)
}
