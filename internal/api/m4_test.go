package api

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"
)

func TestTimeDependentResponsesCarryTheirClock(t *testing.T) {
	state := NewState(0, nil)
	apply(state, heartbeat(0, now, now))
	apply(state, presence(1, now.Add(-30*time.Second), true))
	mux := newTestMux(state)

	for _, path := range []string{"/devices/dev_0001/health", "/rooms/room_000/occupancy"} {
		rr := get(mux, path)
		if rr.Code != http.StatusOK {
			t.Fatalf("%s: status %d", path, rr.Code)
		}
		got := rr.Header().Get(ServerTimeHeader)
		want := now.UTC().Format(time.RFC3339Nano)
		if got != want {
			t.Fatalf("%s: server time %q, want %q", path, got, want)
		}
	}
}

func TestStatsAddsRuntimeWithoutMovingFeedFields(t *testing.T) {
	state := NewState(0, nil)
	gate := NewGate()
	gate.Open()
	mux := http.NewServeMux()
	Register(mux, state, fixedClock(now), gate, func() RuntimeStats {
		return RuntimeStats{
			ConsumerLag: map[string]int64{"aggregates": 3, "alarms": 0},
			Ingest:      &IngestStats{Limit: 8, Active: 2, Waiting: 1},
		}
	})
	rr := get(mux, "/stats")
	if rr.Code != http.StatusOK {
		t.Fatalf("status %d", rr.Code)
	}
	var body struct {
		Latency struct {
			Count uint64 `json:"count"`
		} `json:"alarm_feed_latency_seconds"`
		Runtime struct {
			Lag    map[string]int64 `json:"consumer_lag_records"`
			Ingest struct {
				Limit   int   `json:"limit"`
				Active  int64 `json:"active"`
				Waiting int64 `json:"waiting"`
			} `json:"ingest"`
		} `json:"runtime"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Latency.Count != 0 {
		t.Fatalf("feed field moved or changed: %s", rr.Body.Bytes())
	}
	if body.Runtime.Lag["aggregates"] != 3 || body.Runtime.Ingest.Limit != 8 || body.Runtime.Ingest.Waiting != 1 {
		t.Fatalf("runtime %+v", body.Runtime)
	}
}
