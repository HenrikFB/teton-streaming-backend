package obs

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
)

// Metrics is the process's Prometheus exposition. Each service creates its own
// registry so tests and multiple services can share a process, and so nothing
// leaks into the global default registry.
type Metrics struct {
	Registry *prometheus.Registry

	EventsReceived        *prometheus.CounterVec
	EventsRejected        *prometheus.CounterVec
	IngestRequestDuration prometheus.Histogram
	WALBatchSize          prometheus.Histogram
	WALFsyncDuration      prometheus.Histogram
	ApplyDelay            prometheus.Histogram
	FallAlarms            prometheus.Counter
	FallDuplicates        prometheus.Counter
	AlarmFeedLatency      prometheus.Histogram
	SSESubscribers        prometheus.Gauge
	SSEDisconnects        *prometheus.CounterVec
	LateEvents            *prometheus.CounterVec
	ClockSkew             prometheus.Histogram
	RecoveryDuration      prometheus.Histogram
	SnapshotDuration      prometheus.Histogram
}

// EventTypes is every event type that can be accepted. It is the label set of
// events_received_total and late_events_total.
var EventTypes = []event.Type{
	event.TypeHeartbeat,
	event.TypePresence,
	event.TypeMotion,
	event.TypeSleepState,
	event.TypeFallWarn,
	event.TypeNetStatus,
}

// RejectReasons is every reason an event or request body can be rejected with.
var RejectReasons = []event.Reason{
	event.ReasonMalformedJSON,
	event.ReasonMissingField,
	event.ReasonInvalidField,
	event.ReasonUnknownType,
	event.ReasonInvalidTS,
	event.ReasonTSTooFarInFuture,
	event.ReasonTSTooOld,
	event.ReasonBodyTooLarge,
	event.ReasonUnsupportedMediaType,
}

// NewMetrics registers every metric E7-2 names, plus the standard Go and
// process collectors. Label vectors are pre-initialised with zero so every
// series is visible on the first scrape, even before the first rejection or
// late event.
func NewMetrics() *Metrics {
	reg := prometheus.NewRegistry()
	m := &Metrics{
		Registry: reg,
		EventsReceived: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "events_received_total",
			Help: "Accepted events appended to the log, by type.",
		}, []string{"type"}),
		EventsRejected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "events_rejected_total",
			Help: "Rejected events or request bodies, by reason.",
		}, []string{"reason"}),
		IngestRequestDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "ingest_request_duration_seconds",
			Help:    "Time to handle a POST /events request, including waiting on the ingest gate and the log append.",
			Buckets: []float64{0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
		}),
		WALBatchSize: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "wal_batch_size",
			Help:    "Records written in one group commit.",
			Buckets: []float64{1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048, 4096},
		}),
		WALFsyncDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "wal_fsync_duration_seconds",
			Help:    "Duration of one fsync of the event log.",
			Buckets: []float64{0.0001, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
		}),
		ApplyDelay: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "apply_delay_seconds",
			Help:    "Time from a record's received_at until a consumer applies it.",
			Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300},
		}),
		FallAlarms: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "fall_alarms_total",
			Help: "New alarms admitted by the alarm lane.",
		}),
		FallDuplicates: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "fall_duplicates_suppressed_total",
			Help: "Fall warnings suppressed as duplicates of an existing alarm.",
		}),
		AlarmFeedLatency: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "alarm_feed_latency_seconds",
			Help:    "Time from a fall's received_at until its alarm is published to the feed.",
			Buckets: []float64{0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1, 2, 5, 10, 30, 60},
		}),
		SSESubscribers: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "sse_subscribers",
			Help: "Live SSE feed subscribers connected now.",
		}),
		SSEDisconnects: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "sse_disconnects_total",
			Help: "SSE feed disconnects, by reason (client or overflow).",
		}, []string{"reason"}),
		LateEvents: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "late_events_total",
			Help: "Accepted events received more than 5 seconds after their ts, by type.",
		}, []string{"type"}),
		ClockSkew: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "clock_skew_seconds",
			Help:    "Apparent offset ts - received_at in seconds for accepted events; includes network delay, offline replay, and clock skew.",
			Buckets: []float64{-3600, -300, -60, -30, -10, -5, -1, 0, 1, 5, 10, 30, 60, 300, 3600},
		}),
		RecoveryDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "recovery_duration_seconds",
			Help:    "Time from process start until recovered state is ready to serve.",
			Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30},
		}),
		SnapshotDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "snapshot_duration_seconds",
			Help:    "Time to fsync the log and write one snapshot.",
			Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30},
		}),
	}
	reg.MustRegister(
		m.EventsReceived,
		m.EventsRejected,
		m.IngestRequestDuration,
		m.WALBatchSize,
		m.WALFsyncDuration,
		m.ApplyDelay,
		m.FallAlarms,
		m.FallDuplicates,
		m.AlarmFeedLatency,
		m.SSESubscribers,
		m.SSEDisconnects,
		m.LateEvents,
		m.ClockSkew,
		m.RecoveryDuration,
		m.SnapshotDuration,
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	for _, t := range EventTypes {
		m.EventsReceived.WithLabelValues(string(t))
		m.LateEvents.WithLabelValues(string(t))
	}
	for _, r := range RejectReasons {
		m.EventsRejected.WithLabelValues(string(r))
	}
	for _, reason := range []string{"client", "overflow"} {
		m.SSEDisconnects.WithLabelValues(reason)
	}
	return m
}

// Handler serves the registry in the Prometheus text format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{})
}

// NewConsumerLagCollector exports consumer_lag_records{consumer} from fn at
// scrape time, so the gauge is current on every scrape rather than as of the
// last periodic update.
func NewConsumerLagCollector(fn func() map[string]int64) prometheus.Collector {
	return &lagCollector{
		desc: prometheus.NewDesc("consumer_lag_records", "Committed records a consumer has not applied yet.", []string{"consumer"}, nil),
		fn:   fn,
	}
}

type lagCollector struct {
	desc *prometheus.Desc
	fn   func() map[string]int64
}

func (c *lagCollector) Describe(ch chan<- *prometheus.Desc) { ch <- c.desc }

func (c *lagCollector) Collect(ch chan<- prometheus.Metric) {
	for consumer, lag := range c.fn() {
		ch <- prometheus.MustNewConstMetric(c.desc, prometheus.GaugeValue, float64(lag), consumer)
	}
}
