package api

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/obs"
)

func scrapeMetrics(t *testing.T, m *obs.Metrics) string {
	t.Helper()
	rr := httptest.NewRecorder()
	m.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("metrics status %d", rr.Code)
	}
	return rr.Body.String()
}

func metricValue(t *testing.T, m *obs.Metrics, series string) float64 {
	t.Helper()
	for _, line := range strings.Split(scrapeMetrics(t, m), "\n") {
		if rest, ok := strings.CutPrefix(line, series+" "); ok {
			v, err := strconv.ParseFloat(rest, 64)
			if err != nil {
				t.Fatalf("%s: %v", line, err)
			}
			return v
		}
	}
	t.Fatalf("series %q not found", series)
	return 0
}

func TestAlarmMetricsCountAlarmsAndDuplicates(t *testing.T) {
	m := obs.NewMetrics()
	state := NewState(0, nil, m)
	apply(state, fall(0, "dev_0001", now.UnixMilli(), 0.9, 1))
	apply(state, fall(1, "dev_0001", now.UnixMilli(), 0.9, 2)) // duplicate (device_id, ts)
	apply(state, fall(2, "dev_0002", now.UnixMilli(), 0.5, 1))

	for series, want := range map[string]float64{
		"fall_alarms_total":                2,
		"fall_duplicates_suppressed_total": 1,
		"alarm_feed_latency_seconds_count": 2,
	} {
		if got := metricValue(t, m, series); got != want {
			t.Errorf("%s = %v, want %v", series, got, want)
		}
	}
}

func TestStreamUpdatesSubscriberMetrics(t *testing.T) {
	m := obs.NewMetrics()
	state := NewState(0, nil, m)
	srv := httptest.NewServer(newTestMux(state))
	t.Cleanup(srv.Close)

	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/alarms/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(resp.Body)
	for range 2 {
		if _, err := br.ReadString('\n'); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, func() bool { return state.Feed().Subscribers() == 1 })
	if got := metricValue(t, m, "sse_subscribers"); got != 1 {
		t.Fatalf("sse_subscribers = %v, want 1", got)
	}

	cancel()
	_ = resp.Body.Close()
	waitFor(t, func() bool { return state.Feed().Subscribers() == 0 })
	if got := metricValue(t, m, "sse_subscribers"); got != 0 {
		t.Fatalf("sse_subscribers after close = %v, want 0", got)
	}
	if got := metricValue(t, m, `sse_disconnects_total{reason="client"}`); got != 1 {
		t.Fatalf("client disconnects = %v, want 1", got)
	}
}

func TestStatsIncludesCountsAndRate(t *testing.T) {
	state := NewState(0, nil)
	apply(state, heartbeat(0, now, now))
	apply(state, presence(1, now, true))
	apply(state, fall(2, "dev_0001", now.UnixMilli(), 0.9, 1))
	gate := NewGate()
	gate.Open()
	mux := http.NewServeMux()
	Register(mux, state, fixedClock(now), gate, func() RuntimeStats {
		return RuntimeStats{
			EventsPerSecond: 42.5,
			ConsumerLag:     map[string]int64{"aggregates": 0, "alarms": 0},
		}
	})
	var body struct {
		Devices int `json:"devices"`
		Rooms   int `json:"rooms"`
		Alarms  int `json:"alarms"`
		Runtime struct {
			EventsPerSecond float64 `json:"events_per_second"`
		} `json:"runtime"`
	}
	rr := get(mux, "/stats")
	if err := json.Unmarshal(rr.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if rr.Code != http.StatusOK || body.Devices != 1 || body.Rooms != 1 || body.Alarms != 1 || body.Runtime.EventsPerSecond != 42.5 {
		t.Fatalf("status %d body %s", rr.Code, rr.Body.Bytes())
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met within 2s")
		}
		time.Sleep(time.Millisecond)
	}
}
