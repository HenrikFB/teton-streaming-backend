package ingest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/obs"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/wal"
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

func TestMetricsCountAcceptedAndRejected(t *testing.T) {
	m := obs.NewMetrics()
	h := &Handler{Log: wal.NewMemory(), Clock: fixedClock(testNow()), MaxBody: 1 << 20, Metrics: m}
	if rr := post(t, h, "application/json", heartbeat()); rr.Code != http.StatusAccepted {
		t.Fatalf("heartbeat %d", rr.Code)
	}
	if rr := post(t, h, "application/json", fallWarn()); rr.Code != http.StatusAccepted {
		t.Fatalf("fall %d", rr.Code)
	}
	post(t, h, "application/json", `{`)
	post(t, h, "text/plain", heartbeat())

	small := &Handler{Log: wal.NewMemory(), Clock: fixedClock(testNow()), MaxBody: 32, Metrics: m}
	post(t, small, "application/json", strings.Repeat("x", 64))

	unavailable := &Handler{Log: failLog{}, Clock: fixedClock(testNow()), MaxBody: 1 << 20, Metrics: m}
	if rr := post(t, unavailable, "application/json", heartbeat()); rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("unavailable %d", rr.Code)
	}

	for series, want := range map[string]float64{
		`events_received_total{type="heartbeat"}`:                1,
		`events_received_total{type="fall_warn"}`:                1,
		`events_rejected_total{reason="malformed_json"}`:         1,
		`events_rejected_total{reason="unsupported_media_type"}`: 1,
		`events_rejected_total{reason="body_too_large"}`:         1,
		`events_rejected_total{reason="ts_too_old"}`:             0,
		`ingest_request_duration_seconds_count`:                  6,
	} {
		if got := metricValue(t, m, series); got != want {
			t.Errorf("%s = %v, want %v", series, got, want)
		}
	}
}

func TestMetricsLateAndClockSkew(t *testing.T) {
	now := testNow()
	m := obs.NewMetrics()
	h := &Handler{Log: wal.NewMemory(), Clock: fixedClock(now), MaxBody: 1 << 20, Metrics: m}
	for _, d := range []time.Duration{-6 * time.Second, -4 * time.Second} {
		ts := event.FormatTS(now.Add(d).UnixMilli())
		body := fmt.Sprintf(`{"device_id":"dev_0001","room_id":"room_000","type":"heartbeat","ts":"%s"}`, ts)
		if rr := post(t, h, "application/json", body); rr.Code != http.StatusAccepted {
			t.Fatalf("ts %s: status %d", ts, rr.Code)
		}
	}
	if got := metricValue(t, m, `late_events_total{type="heartbeat"}`); got != 1 {
		t.Errorf("late = %v, want 1 (only the event 6 s behind)", got)
	}
	if got := metricValue(t, m, `late_events_total{type="presence"}`); got != 0 {
		t.Errorf("late presence = %v, want 0", got)
	}
	if got := metricValue(t, m, "clock_skew_seconds_count"); got != 2 {
		t.Errorf("skew count = %v, want 2", got)
	}
	if got := metricValue(t, m, "clock_skew_seconds_sum"); got != -10 {
		t.Errorf("skew sum = %v, want -10", got)
	}
}

func TestAcceptedEventsDoNotLogAtInfo(t *testing.T) {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo})))
	defer slog.SetDefault(prev)

	h := &Handler{Log: wal.NewMemory(), Clock: fixedClock(testNow()), MaxBody: 1 << 20}
	for range 20 {
		if rr := post(t, h, "application/json", heartbeat()); rr.Code != http.StatusAccepted {
			t.Fatalf("status %d", rr.Code)
		}
	}
	if buf.Len() != 0 {
		t.Fatalf("accepted events logged: %s", buf.String())
	}

	for range 5 {
		post(t, h, "application/json", `{`)
	}
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("warnings %d, want 1 rate-limited warning: %s", len(lines), buf.String())
	}
	var rec map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &rec); err != nil {
		t.Fatalf("log line is not JSON: %v (%s)", err, lines[0])
	}
	if rec["msg"] != "event rejected" || rec["reason"] != "malformed_json" {
		t.Fatalf("warning %v", rec)
	}
}
