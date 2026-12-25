package main

import (
	"testing"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/truth"
)

func fallAttempt(t *testing.T, id uint64, offset int64, ts int64, plan int64) truth.Attempt {
	t.Helper()
	conf := 0.9
	b, err := event.Encode(event.Event{
		DeviceID: "dev_0001", RoomID: "room_000", Type: event.TypeFallWarn,
		TsMs: ts, Confidence: &conf,
	})
	if err != nil {
		t.Fatal(err)
	}
	return truth.Attempt{AttemptID: id, Outcome: truth.Accepted, Offset: &offset, PlanAt: plan, Event: b}
}

func TestAnalyzeTruthUsesEarliestOffsetCopy(t *testing.T) {
	plan := time.Now().Add(-10 * time.Millisecond).UnixNano()
	run := &truth.Run{Attempts: []truth.Attempt{
		fallAttempt(t, 1, 11, 1000, plan+int64(2*time.Millisecond)),
		fallAttempt(t, 2, 10, 1000, plan), // first committed copy wins the alarm id
		fallAttempt(t, 3, 20, 2000, plan),
	}}
	key1 := truth.FallKey{DeviceID: "dev_0001", TsMs: 1000}.EventID()
	key2 := truth.FallKey{DeviceID: "dev_0001", TsMs: 2000}.EventID()
	arrived := plan + int64(5*time.Millisecond)
	received := plan/1e6 + 1
	obs := map[int64]alarmObservation{
		10: {ID: 10, EventID: key1, ArrivedAt: arrived, ReceivedAtMs: received},
		20: {ID: 20, EventID: key2, ArrivedAt: arrived, ReceivedAtMs: received},
	}
	rep := analyzeTruth(obs, run, "")
	if !rep.OK() || rep.Expected != 2 || rep.Observed != 2 || rep.PlanToClient.Count != 2 {
		t.Fatalf("complete report %+v", rep)
	}

	obs[10] = alarmObservation{ID: 99, EventID: key1, ArrivedAt: arrived, ReceivedAtMs: received}
	rep = analyzeTruth(obs, run, "")
	if rep.Wrong != 1 || rep.OK() {
		t.Fatalf("wrong id not detected: %+v", rep)
	}

	delete(obs, 20)
	obs[77] = alarmObservation{ID: 77, EventID: "fall:dev_0009:5", ArrivedAt: arrived}
	rep = analyzeTruth(obs, run, "")
	if rep.Missing != 1 || rep.Extra != 1 || rep.OK() {
		t.Fatalf("missing/extra report %+v", rep)
	}
}
