package main

import (
	"encoding/json"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/oracle"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/truth"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/wal"
)

func fallRecord(offset int64, ts int64) wal.Record {
	conf := 0.9
	return wal.Record{Offset: offset, Event: event.Event{
		DeviceID: "dev_0001", RoomID: "room_000", Type: event.TypeFallWarn, TsMs: ts, Confidence: &conf,
	}}
}

func attempt(t *testing.T, id uint64, outcome truth.Outcome, offset int64, rec wal.Record) truth.Attempt {
	t.Helper()
	b, err := event.Encode(rec.Event)
	if err != nil {
		t.Fatal(err)
	}
	a := truth.Attempt{AttemptID: id, Outcome: outcome, Event: b}
	if outcome == truth.Accepted {
		a.Offset = &offset
	}
	return a
}

func TestCheckLogSeparatesAcceptedMissingAndAmbiguous(t *testing.T) {
	recA := fallRecord(10, 1000)
	recB := fallRecord(11, 2000)
	recExtra := fallRecord(12, 3000)
	run := &truth.Run{Attempts: []truth.Attempt{
		attempt(t, 1, truth.Accepted, 10, recA),
		attempt(t, 2, truth.Ambiguous, 0, recB),
		attempt(t, 3, truth.Failed, 0, recExtra),
	}}
	rep, err := checkLog(run, []wal.Record{recA, recB})
	if err != nil {
		t.Fatal(err)
	}
	if rep.accepted != 1 || rep.missing != 0 || rep.ambiguousUsed != 1 || rep.unexplained != 0 {
		t.Fatalf("report %+v", rep)
	}

	// recExtra was a definite failure, so its presence in the log cannot be
	// explained by an ambiguous attempt.
	rep, err = checkLog(run, []wal.Record{recA, recB, recExtra})
	if err != nil {
		t.Fatal(err)
	}
	if rep.unexplained != 1 {
		t.Fatalf("unexplained %+v", rep)
	}

	// A missing accepted event is reported even when nothing else is wrong.
	rep, err = checkLog(run, []wal.Record{recB})
	if err != nil {
		t.Fatal(err)
	}
	if rep.missing != 1 || rep.ambiguousUsed != 1 {
		t.Fatalf("missing report %+v", rep)
	}
}

func TestCheckFeedMatchesAlarmIDs(t *testing.T) {
	records := []wal.Record{fallRecord(10, 1000), fallRecord(20, 2000)}
	alarms := oracle.Alarms(records, 0)
	if len(alarms) != 2 {
		t.Fatalf("oracle alarms %d", len(alarms))
	}
	path := filepath.Join(t.TempDir(), "probe.json")
	writeProbe := func(observations []map[string]any, dups int) {
		body := map[string]any{
			"deliveries": len(observations), "unique": len(observations), "duplicates": dups,
			"observations": observations,
		}
		b, _ := json.Marshal(body)
		if err := os.WriteFile(path, b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	var obs []map[string]any
	for _, a := range alarms {
		obs = append(obs, map[string]any{"alarm_id": a.ID, "event_id": a.EventID})
	}
	writeProbe(obs, 0)
	rep, err := checkFeed(path, records)
	if err != nil {
		t.Fatal(err)
	}
	if rep.expected != 2 || rep.seen != 2 || rep.missing != 0 || rep.extra != 0 || rep.wrong != 0 {
		t.Fatalf("complete feed %+v", rep)
	}

	writeProbe(obs[:1], 0)
	rep, _ = checkFeed(path, records)
	if rep.missing != 1 {
		t.Fatalf("missing feed %+v", rep)
	}

	wrongID := append(append([]map[string]any{}, obs...), map[string]any{"alarm_id": 999, "event_id": alarms[0].EventID})
	writeProbe(wrongID, 1)
	rep, _ = checkFeed(path, records)
	if rep.extra != 1 || rep.wrong != 0 || rep.duplicates != 1 {
		t.Fatalf("extra feed %+v", rep)
	}
}

func TestKillScheduleIsSortedInsideRun(t *testing.T) {
	mk := func() []time.Duration {
		r := rand.New(rand.NewPCG(7, 0x6368616f73))
		return killSchedule(r, 10*time.Second, 5)
	}
	a, b := mk(), mk()
	if len(a) != 5 {
		t.Fatalf("got %d kills", len(a))
	}
	for i := range a {
		if a[i] != b[i] {
			t.Fatal("schedule is not deterministic for a seed")
		}
		if a[i] <= 0 || a[i] >= 10*time.Second {
			t.Fatalf("kill at %s is outside the run", a[i])
		}
		if i > 0 && a[i] < a[i-1] {
			t.Fatalf("schedule is not sorted: %v", a)
		}
	}
}
