package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/config"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/wal"
)

// syncBuffer lets the test read log output while goroutines write it.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func (s *syncBuffer) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.b.Reset()
}

func scrapeMetrics(t *testing.T, h http.Handler) string {
	t.Helper()
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("metrics status %d", rr.Code)
	}
	return rr.Body.String()
}

func metricValue(t *testing.T, h http.Handler, series string) float64 {
	t.Helper()
	for _, line := range strings.Split(scrapeMetrics(t, h), "\n") {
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

func TestMetricsEndpointAfterEvents(t *testing.T) {
	svc := startService(t, t.TempDir())
	mux := svc.handler()
	ts := event.FormatTS(time.Now().UnixMilli())
	base := fmt.Sprintf(`"device_id":"dev_0001","room_id":"room_000","ts":"%s"`, ts)
	for _, body := range []string{
		"{" + base + `,"type":"heartbeat"}`,
		"{" + base + `,"type":"presence","in_room":true}`,
		"{" + base + `,"type":"motion","magnitude":0.5}`,
		"{" + base + `,"type":"sleep_state","state":"asleep"}`,
		"{" + base + `,"type":"fall_warn","confidence":0.9}`,
		"{" + base + `,"type":"net_status","rssi":-60}`,
	} {
		post(t, mux, body)
	}
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/events", strings.NewReader("{"))
	req.Header.Set("Content-Type", "application/json")
	mux.ServeHTTP(rr, req)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("malformed status %d", rr.Code)
	}
	if err := svc.events.Sync(); err != nil {
		t.Fatal(err)
	}

	families := []string{
		"events_received_total",
		"events_rejected_total",
		"ingest_request_duration_seconds",
		"wal_batch_size",
		"wal_fsync_duration_seconds",
		"consumer_lag_records",
		"apply_delay_seconds",
		"fall_alarms_total",
		"fall_duplicates_suppressed_total",
		"alarm_feed_latency_seconds",
		"sse_subscribers",
		"sse_disconnects_total",
		"late_events_total",
		"clock_skew_seconds",
		"recovery_duration_seconds",
		"snapshot_duration_seconds",
	}
	eventually(t, func() bool {
		out := scrapeMetrics(t, mux)
		for _, name := range families {
			if !strings.Contains(out, "# TYPE "+name+" ") {
				return false
			}
		}
		return metricValue(t, mux, "apply_delay_seconds_count") >= 3
	})

	for _, typ := range []string{"heartbeat", "presence", "motion", "sleep_state", "fall_warn", "net_status"} {
		if got := metricValue(t, mux, `events_received_total{type="`+typ+`"}`); got != 1 {
			t.Errorf("received %s = %v, want 1", typ, got)
		}
	}
	if got := metricValue(t, mux, `events_rejected_total{reason="malformed_json"}`); got != 1 {
		t.Errorf("rejected malformed = %v, want 1", got)
	}
	if got := metricValue(t, mux, "ingest_request_duration_seconds_count"); got != 7 {
		t.Errorf("ingest requests = %v, want 7", got)
	}
	if got := metricValue(t, mux, "clock_skew_seconds_count"); got != 6 {
		t.Errorf("clock skew observations = %v, want 6", got)
	}
	if got := metricValue(t, mux, "wal_batch_size_count"); got < 1 {
		t.Errorf("wal batches = %v, want >= 1", got)
	}
	if got := metricValue(t, mux, "wal_fsync_duration_seconds_count"); got < 1 {
		t.Errorf("wal fsyncs = %v, want >= 1", got)
	}
	if got := metricValue(t, mux, "recovery_duration_seconds_count"); got != 1 {
		t.Errorf("recovery observations = %v, want 1", got)
	}
	for _, consumer := range []string{"aggregates", "alarms"} {
		if got := metricValue(t, mux, `consumer_lag_records{consumer="`+consumer+`"}`); got != 0 {
			t.Errorf("lag %s = %v, want 0", consumer, got)
		}
	}
	if got := metricValue(t, mux, "sse_subscribers"); got != 0 {
		t.Errorf("sse_subscribers = %v, want 0", got)
	}

	var stats struct {
		Devices int `json:"devices"`
		Rooms   int `json:"rooms"`
		Alarms  int `json:"alarms"`
		Runtime struct {
			EventsPerSecond float64          `json:"events_per_second"`
			Lag             map[string]int64 `json:"consumer_lag_records"`
		} `json:"runtime"`
	}
	eventually(t, func() bool {
		getJSON(t, mux, "/stats", &stats)
		return stats.Alarms == 1 && stats.Runtime.Lag["aggregates"] == 0
	})
	if stats.Devices != 1 || stats.Rooms != 1 || stats.Runtime.EventsPerSecond <= 0 {
		t.Fatalf("stats %+v", stats)
	}
}

// TestIngestRateIgnoresEventsBeforeRestart reopens a log that already holds
// events. They were not ingested by this process, so the rate must be 0.
func TestIngestRateIgnoresEventsBeforeRestart(t *testing.T) {
	cfg, err := config.Load([]string{"-data-dir", t.TempDir()}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	first, err := openService(cfg, event.SystemClock{})
	if err != nil {
		t.Fatal(err)
	}
	hb := event.Event{DeviceID: "dev_0001", RoomID: "room_000", Type: event.TypeHeartbeat, TsMs: time.Now().UnixMilli()}
	_, appendErr := first.events.Append([]wal.Record{{Event: hb}, {Event: hb}, {Event: hb}})
	if err := errors.Join(appendErr, first.close()); err != nil {
		t.Fatal(err)
	}

	second, err := openService(cfg, event.SystemClock{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = second.close() })
	if head := second.events.Head(); head != 3 {
		t.Fatalf("head %d, want 3", head)
	}
	if rate := second.ingestRate(); rate != 0 {
		t.Fatalf("rate %v events/s without any ingest, want 0", rate)
	}
}

func TestMetricsAvailableDuringRecovery(t *testing.T) {
	cfg, err := config.Load([]string{"-data-dir", t.TempDir()}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	svc, err := openService(cfg, event.SystemClock{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.close() })
	mux := svc.handler()

	rr := httptest.NewRecorder()
	mux.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("metrics during recovery: %d", rr.Code)
	}
	if !strings.Contains(rr.Body.String(), `consumer_lag_records{consumer="aggregates"} 0`) {
		t.Fatalf("lag series missing before recovery: %s", rr.Body.String())
	}
	rr = httptest.NewRecorder()
	mux.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("readyz during recovery: %d", rr.Code)
	}
}

func TestLogStatsSummaryLine(t *testing.T) {
	var buf syncBuffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo})))
	defer slog.SetDefault(prev)

	svc := startService(t, t.TempDir())
	mux := svc.handler()
	ts := event.FormatTS(time.Now().UnixMilli())
	for i := range 3 {
		post(t, mux, fmt.Sprintf(`{"device_id":"dev_%04d","room_id":"room_000","type":"heartbeat","ts":"%s"}`, i, ts))
	}
	buf.Reset()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		svc.logStats(ctx, 5*time.Millisecond)
	}()
	eventually(t, func() bool { return strings.Contains(buf.String(), `"msg":"stats"`) })
	cancel()
	<-done

	var found bool
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("log line is not JSON: %v (%s)", err, line)
		}
		if rec["msg"] != "stats" {
			t.Fatalf("non-stats log line during accepted ingest: %s", line)
		}
		for _, field := range []string{
			"events_per_second",
			"consumer_lag_aggregates",
			"consumer_lag_alarms",
			"alarms_total",
			"fall_duplicates_suppressed_total",
			"sse_subscribers",
		} {
			if _, ok := rec[field]; !ok {
				t.Errorf("stats line missing %s: %s", field, line)
			}
		}
		found = true
	}
	if !found {
		t.Fatal("no stats line logged")
	}
}

func TestSnapshotDurationMetric(t *testing.T) {
	cfg, err := config.Load([]string{"-data-dir", t.TempDir(), "-snapshot-interval", "5ms"}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	svc, err := openService(cfg, event.SystemClock{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.close() })
	if _, err := svc.recoverState(context.Background()); err != nil {
		t.Fatal(err)
	}
	mux := svc.handler()
	deadline := time.Now().Add(2 * time.Second)
	for metricValue(t, mux, "snapshot_duration_seconds_count") < 1 {
		if time.Now().After(deadline) {
			t.Fatal("no snapshot observed within 2s")
		}
		ts := event.FormatTS(time.Now().UnixMilli())
		post(t, mux, fmt.Sprintf(`{"device_id":"dev_0001","room_id":"room_000","type":"heartbeat","ts":"%s"}`, ts))
		time.Sleep(5 * time.Millisecond)
	}
	if got := metricValue(t, mux, "recovery_duration_seconds_count"); got != 1 {
		t.Errorf("recovery observations = %v, want 1", got)
	}
}
