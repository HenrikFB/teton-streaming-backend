// Package obs holds the alarm feed's in-process metrics for /stats and the
// Prometheus collectors for /metrics. Feed keeps the p50/p95/p99 histograms
// that feedprobe and SUBMISSION.md read; Metrics exports the same observations
// together with the rest of the service metrics.
package obs

import (
	"sort"
	"sync"
	"sync/atomic"
)

// Histogram tracks non-negative values in seconds. It keeps per-bucket counts
// under fixed upper bounds and answers quantiles by linear interpolation
// between the two bounds around the target rank. A value above the last bound
// counts into the last bucket, so the largest answer is the last bound.
type Histogram struct {
	mu     sync.Mutex
	bounds []float64 // upper bounds, ascending
	counts []uint64  // per-bucket: counts[i] = bounds[i-1] < v <= bounds[i]
	total  uint64
}

// NewHistogram returns a histogram over the given upper bounds (seconds),
// sorted ascending. It panics when bounds is empty.
func NewHistogram(bounds ...float64) *Histogram {
	if len(bounds) == 0 {
		panic("obs: histogram needs at least one bound")
	}
	b := append([]float64(nil), bounds...)
	sort.Float64s(b)
	return &Histogram{bounds: b, counts: make([]uint64, len(b))}
}

// Latency returns the default bounds for alarm-feed latency: 1ms through 60s.
func Latency() *Histogram {
	return NewHistogram(0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1, 2, 5, 10, 30, 60)
}

// Observe records one value in seconds. Negative values count as zero.
func (h *Histogram) Observe(seconds float64) {
	if seconds < 0 {
		seconds = 0
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.total++
	// The last bucket absorbs every value at or above its bound.
	for i := 0; i < len(h.counts); i++ {
		if seconds <= h.bounds[i] {
			h.counts[i]++
			return
		}
	}
	h.counts[len(h.counts)-1]++
}

// Quantile returns the estimated value at quantile q in [0,1]. It returns 0
// when the histogram is empty.
func (h *Histogram) Quantile(q float64) float64 {
	if q < 0 {
		q = 0
	}
	if q > 1 {
		q = 1
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.total == 0 {
		return 0
	}
	target := q * float64(h.total)
	var cum, lo float64
	for i, c := range h.counts {
		hi := h.bounds[i]
		if c > 0 {
			next := cum + float64(c)
			if target <= next {
				frac := (target - cum) / float64(c)
				return lo + frac*(hi-lo)
			}
			cum = next
		}
		lo = hi
	}
	return h.bounds[len(h.bounds)-1]
}

// Count returns the number of observations.
func (h *Histogram) Count() uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.total
}

// Counter is a monotonic counter.
type Counter struct {
	n atomic.Uint64
}

// Add increments the counter and returns the new value.
func (c *Counter) Add(delta uint64) uint64 {
	return c.n.Add(delta)
}

// Value returns the current value.
func (c *Counter) Value() uint64 {
	return c.n.Load()
}

// Feed bundles the metrics the alarm feed records: its latency histogram and
// the subscriber churn counters. When a Metrics is attached, the same events
// are also exported over Prometheus; /stats keeps reading this structure.
type Feed struct {
	Latency     *Histogram
	metrics     *Metrics
	subscribers atomic.Int64
	overflow    Counter
	clientDrops Counter
}

// NewFeed returns a Feed with the default latency histogram. Passing a Metrics
// mirrors the feed metrics into it.
func NewFeed(m ...*Metrics) *Feed {
	f := &Feed{Latency: Latency()}
	if len(m) > 0 {
		f.metrics = m[0]
	}
	return f
}

// ObserveLatency records the time from a fall's received_at to its alarm
// being published.
func (f *Feed) ObserveLatency(seconds float64) {
	f.Latency.Observe(seconds)
	if f.metrics != nil {
		f.metrics.AlarmFeedLatency.Observe(seconds)
	}
}

// AddSubscriber records a new subscriber and returns the current count.
func (f *Feed) AddSubscriber() int64 {
	n := f.subscribers.Add(1)
	if f.metrics != nil {
		f.metrics.SSESubscribers.Set(float64(n))
	}
	return n
}

// RemoveSubscriber records a subscriber leaving and returns the current count.
func (f *Feed) RemoveSubscriber() int64 {
	n := f.subscribers.Add(-1)
	if f.metrics != nil {
		f.metrics.SSESubscribers.Set(float64(n))
	}
	return n
}

// Subscribers returns how many subscribers are connected now.
func (f *Feed) Subscribers() int64 {
	return f.subscribers.Load()
}

// RecordOverflow counts a subscriber that was disconnected for falling behind.
func (f *Feed) RecordOverflow() {
	f.overflow.Add(1)
	if f.metrics != nil {
		f.metrics.SSEDisconnects.WithLabelValues("overflow").Inc()
	}
}

// RecordClientDisconnect counts a subscriber that left on its own.
func (f *Feed) RecordClientDisconnect() {
	f.clientDrops.Add(1)
	if f.metrics != nil {
		f.metrics.SSEDisconnects.WithLabelValues("client").Inc()
	}
}

// LatencyStats is the percentiles and count of a histogram.
type LatencyStats struct {
	P50   float64 `json:"p50"`
	P95   float64 `json:"p95"`
	P99   float64 `json:"p99"`
	Count uint64  `json:"count"`
}

// FeedStats is a snapshot of the feed metrics, ready to serve over /stats.
type FeedStats struct {
	Latency     LatencyStats `json:"alarm_feed_latency_seconds"`
	Subscribers int64        `json:"sse_subscribers"`
	Disconnects struct {
		Overflow uint64 `json:"overflow"`
		Client   uint64 `json:"client"`
	} `json:"sse_disconnects"`
}

// Stats snapshots the feed metrics.
func (f *Feed) Stats() FeedStats {
	var s FeedStats
	s.Latency = LatencyStats{
		P50:   f.Latency.Quantile(0.50),
		P95:   f.Latency.Quantile(0.95),
		P99:   f.Latency.Quantile(0.99),
		Count: f.Latency.Count(),
	}
	s.Subscribers = f.Subscribers()
	s.Disconnects.Overflow = f.overflow.Value()
	s.Disconnects.Client = f.clientDrops.Value()
	return s
}
