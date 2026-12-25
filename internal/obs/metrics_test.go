package obs

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

var requiredMetrics = []string{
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

func scrape(t *testing.T, m *Metrics) string {
	t.Helper()
	rr := httptest.NewRecorder()
	m.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("metrics status %d", rr.Code)
	}
	return rr.Body.String()
}

func TestMetricsExposeEveryRequiredFamily(t *testing.T) {
	m := NewMetrics()
	m.Registry.MustRegister(NewConsumerLagCollector(func() map[string]int64 {
		return map[string]int64{"aggregates": 3, "alarms": 0}
	}))
	out := scrape(t, m)
	for _, name := range requiredMetrics {
		if !strings.Contains(out, "# TYPE "+name+" ") {
			t.Errorf("missing metric family %s", name)
		}
	}
}

func TestMetricsPreinitialiseLabels(t *testing.T) {
	out := scrape(t, NewMetrics())
	for _, want := range []string{
		`events_received_total{type="heartbeat"} 0`,
		`events_received_total{type="net_status"} 0`,
		`events_rejected_total{reason="malformed_json"} 0`,
		`events_rejected_total{reason="body_too_large"} 0`,
		`events_rejected_total{reason="unsupported_media_type"} 0`,
		`late_events_total{type="presence"} 0`,
		`sse_disconnects_total{reason="client"} 0`,
		`sse_disconnects_total{reason="overflow"} 0`,
		"sse_subscribers 0",
		"fall_alarms_total 0",
		"fall_duplicates_suppressed_total 0",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing zero series %q", want)
		}
	}
}

func TestConsumerLagCollectorReadsAtScrapeTime(t *testing.T) {
	m := NewMetrics()
	lag := map[string]int64{"aggregates": 1, "alarms": 0}
	m.Registry.MustRegister(NewConsumerLagCollector(func() map[string]int64 { return lag }))
	if out := scrape(t, m); !strings.Contains(out, `consumer_lag_records{consumer="aggregates"} 1`) {
		t.Fatalf("initial lag missing in %s", out)
	}
	lag = map[string]int64{"aggregates": 0, "alarms": 7}
	out := scrape(t, m)
	if !strings.Contains(out, `consumer_lag_records{consumer="aggregates"} 0`) ||
		!strings.Contains(out, `consumer_lag_records{consumer="alarms"} 7`) {
		t.Fatalf("updated lag missing in %s", out)
	}
}

func TestFeedMirrorsToPrometheus(t *testing.T) {
	m := NewMetrics()
	f := NewFeed(m)
	f.ObserveLatency(0.01)
	f.AddSubscriber()
	f.AddSubscriber()
	f.RemoveSubscriber()
	f.RecordOverflow()
	f.RecordClientDisconnect()

	stats := f.Stats()
	if stats.Latency.Count != 1 || stats.Subscribers != 1 || stats.Disconnects.Overflow != 1 || stats.Disconnects.Client != 1 {
		t.Fatalf("feed stats %+v", stats)
	}
	if stats.Latency.P95 <= 0 {
		t.Fatalf("quantile moved: %+v", stats.Latency)
	}
	out := scrape(t, m)
	for _, want := range []string{
		"sse_subscribers 1",
		`alarm_feed_latency_seconds_count 1`,
		`alarm_feed_latency_seconds_sum 0.01`,
		`sse_disconnects_total{reason="overflow"} 1`,
		`sse_disconnects_total{reason="client"} 1`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in metrics", want)
		}
	}
}
