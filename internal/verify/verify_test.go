package verify

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/api"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/wal"
)

func serverWith(records []wal.Record) *httptest.Server {
	state := api.NewState(0, nil)
	state.ApplyAggregates(records)
	state.ApplyAlarms(records)
	gate := api.NewGate()
	gate.Open()
	mux := http.NewServeMux()
	api.Register(mux, state, event.SystemClock{}, gate)
	return httptest.NewServer(mux)
}

func sampleRecords(now time.Time) []wal.Record {
	in := true
	mag := 0.5
	conf := 0.9
	seq := uint64(1)
	return []wal.Record{
		{Offset: 0, ReceivedAt: now.UnixMilli(), Event: event.Event{
			DeviceID: "dev_0001", RoomID: "room_000", Type: event.TypeHeartbeat,
			TsMs: now.Add(-time.Second).UnixMilli(), Seq: &seq,
		}},
		{Offset: 1, ReceivedAt: now.UnixMilli(), Event: event.Event{
			DeviceID: "dev_0001", RoomID: "room_000", Type: event.TypePresence,
			TsMs: now.Add(-30 * time.Second).UnixMilli(), InRoom: &in,
		}},
		{Offset: 2, ReceivedAt: now.UnixMilli(), Event: event.Event{
			DeviceID: "dev_0001", RoomID: "room_000", Type: event.TypeFallWarn,
			TsMs: now.UnixMilli(), Confidence: &conf,
		}},
		{Offset: 3, ReceivedAt: now.UnixMilli(), Event: event.Event{
			DeviceID: "dev_0001", RoomID: "room_000", Type: event.TypeMotion,
			TsMs: now.UnixMilli(), Magnitude: &mag,
		}},
	}
}

func TestVerifyMatchesAServiceBuiltFromTheSameRecords(t *testing.T) {
	records := sampleRecords(time.Now().UTC())
	srv := serverWith(records)
	defer srv.Close()
	rep, err := Verify(context.Background(), srv.URL, records, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if !rep.OK() || rep.Alarms.Expected != 1 || rep.Alarms.Actual != 1 || rep.Health.Checked != 1 || rep.Occupancy.Checked != 3 {
		t.Fatalf("report %+v", rep)
	}
}

func TestVerifyDetectsADerivedStateThatDoesNotMatch(t *testing.T) {
	records := sampleRecords(time.Now().UTC())
	srv := serverWith(records[:2]) // no fall and no motion in the service
	defer srv.Close()
	rep, err := Verify(context.Background(), srv.URL, records, Options{SkipHealth: true, SkipOcc: true})
	if err != nil {
		t.Fatal(err)
	}
	if rep.OK() || rep.Alarms.Missing != 1 {
		t.Fatalf("report %+v", rep)
	}
}
