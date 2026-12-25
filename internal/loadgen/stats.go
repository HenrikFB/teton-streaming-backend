package loadgen

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"
)

// bounds covers 50 µs to 60 s. The 50 ms edge is exact because the ACK SLO is
// stated at that boundary.
var latencyBounds = []float64{
	0.00005, 0.0001, 0.0002, 0.0005, 0.001, 0.002, 0.005, 0.01,
	0.02, 0.05, 0.1, 0.2, 0.5, 1, 2, 5, 10, 30, 60,
}

// hist is a worker-local histogram. Each worker owns one, so recording does
// not contend; the summaries are added once at the end.
type hist struct {
	counts []uint64
	total  uint64
}

func newHist() hist { return hist{counts: make([]uint64, len(latencyBounds))} }

func (h *hist) observe(d time.Duration) {
	sec := d.Seconds()
	if sec < 0 {
		sec = 0
	}
	h.total++
	for i, b := range latencyBounds {
		if sec <= b {
			h.counts[i]++
			return
		}
	}
	h.counts[len(h.counts)-1]++
}

func (h *hist) merge(other hist) {
	for i, c := range other.counts {
		if h.counts == nil {
			h.counts = make([]uint64, len(latencyBounds))
		}
		h.counts[i] += c
	}
	h.total += other.total
}

// HistStats is a JSON-friendly percentile summary in seconds.
type HistStats struct {
	P50   float64 `json:"p50"`
	P95   float64 `json:"p95"`
	P99   float64 `json:"p99"`
	Max   float64 `json:"max"`
	Count uint64  `json:"count"`
}

func (h hist) stats() HistStats {
	return HistStats{
		P50:   h.quantile(0.50),
		P95:   h.quantile(0.95),
		P99:   h.quantile(0.99),
		Max:   h.quantile(1),
		Count: h.total,
	}
}

func (h hist) quantile(q float64) float64 {
	if h.total == 0 {
		return 0
	}
	target := q * float64(h.total)
	var cum, lo float64
	for i, c := range h.counts {
		hi := latencyBounds[i]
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
	return latencyBounds[len(latencyBounds)-1]
}

type workerStats struct {
	planned    int64
	attempted  int64
	accepted   int64
	rejected   int64
	failed     int64
	ambiguous  int64
	bytes      int64
	lateness   hist
	ack        hist
	total      hist
	firstStart time.Time
	lastAck    time.Time
}

func newWorkerStats() *workerStats {
	return &workerStats{lateness: newHist(), ack: newHist(), total: newHist()}
}

func (s *workerStats) merge(o *workerStats) {
	s.planned += o.planned
	s.attempted += o.attempted
	s.accepted += o.accepted
	s.rejected += o.rejected
	s.failed += o.failed
	s.ambiguous += o.ambiguous
	s.bytes += o.bytes
	s.lateness.merge(o.lateness)
	s.ack.merge(o.ack)
	s.total.merge(o.total)
	if s.firstStart.IsZero() || (!o.firstStart.IsZero() && o.firstStart.Before(s.firstStart)) {
		s.firstStart = o.firstStart
	}
	if o.lastAck.After(s.lastAck) {
		s.lastAck = o.lastAck
	}
}

// Summary is the result of one run. Rates use the configured duration as the
// denominator, not how long the process took to finish its tail.
type Summary struct {
	RunID         string    `json:"run_id"`
	Scenario      string    `json:"scenario"`
	TargetRate    float64   `json:"target_rate"`
	Duration      string    `json:"duration"`
	Devices       int       `json:"devices"`
	Workers       int       `json:"workers"`
	Batch         int       `json:"batch"`
	Seed          int64     `json:"seed"`
	Offered       int64     `json:"offered"`
	Planned       int64     `json:"planned"`
	Attempted     int64     `json:"attempted"`
	Accepted      int64     `json:"accepted"`
	Rejected      int64     `json:"rejected"`
	Failed        int64     `json:"failed"`
	Ambiguous     int64     `json:"ambiguous"`
	Unsent        int64     `json:"unsent"`
	RequestBody   int64     `json:"request_body_bytes"`
	AttemptedRate float64   `json:"attempted_per_second"`
	AcceptedRate  float64   `json:"accepted_per_second"`
	SendSpan      string    `json:"send_span"`
	Lateness      HistStats `json:"plan_to_start_seconds"`
	ACK           HistStats `json:"ack_latency_seconds"`
	PlanToAck     HistStats `json:"plan_to_ack_seconds"`
	StartedAt     string    `json:"started_at"`
	FinishedAt    string    `json:"finished_at"`

	LagObserved      bool    `json:"consumer_lag_observed"`
	MaxConsumerLag   int64   `json:"max_consumer_lag_records"`
	LagDrainObserved bool    `json:"lag_drain_observed"`
	LagDrainSeconds  float64 `json:"lag_drain_seconds"`
	IngestLimit      int     `json:"ingest_limit"`
	MaxIngestActive  int64   `json:"max_ingest_active"`
	MaxIngestWaiting int64   `json:"max_ingest_waiting"`
}

func (s *Summary) compute() {
	sec := parseDuration(s.Duration)
	if sec > 0 {
		s.AttemptedRate = float64(s.Attempted) / sec
		s.AcceptedRate = float64(s.Accepted) / sec
	}
	if s.Planned >= s.Attempted {
		s.Unsent = s.Planned - s.Attempted
	}
}

func parseDuration(s string) float64 {
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0
	}
	return d.Seconds()
}

// JSON renders the summary on one line.
func (s Summary) JSON() string {
	b, _ := json.Marshal(s)
	return string(b)
}

// Human renders the summary for a terminal.
func (s Summary) Human() string {
	var b strings.Builder
	fmt.Fprintf(&b, "loadgen %s scenario=%s devices=%d workers=%d batch=%d seed=%d\n", s.RunID, s.Scenario, s.Devices, s.Workers, s.Batch, s.Seed)
	fmt.Fprintf(&b, "  target %.0f/s for %s: offered %d, attempted %d (%.0f/s), accepted %d (%.0f/s)\n",
		s.TargetRate, s.Duration, s.Offered, s.Attempted, s.AttemptedRate, s.Accepted, s.AcceptedRate)
	fmt.Fprintf(&b, "  outcomes accepted=%d rejected=%d failed=%d ambiguous=%d unsent=%d\n",
		s.Accepted, s.Rejected, s.Failed, s.Ambiguous, s.Unsent)
	fmt.Fprintf(&b, "  plan-to-start p50=%s p95=%s p99=%s max=%s\n",
		fmtSec(s.Lateness.P50), fmtSec(s.Lateness.P95), fmtSec(s.Lateness.P99), fmtSec(s.Lateness.Max))
	fmt.Fprintf(&b, "  ACK latency    p50=%s p95=%s p99=%s max=%s\n",
		fmtSec(s.ACK.P50), fmtSec(s.ACK.P95), fmtSec(s.ACK.P99), fmtSec(s.ACK.Max))
	fmt.Fprintf(&b, "  plan-to-ACK    p50=%s p95=%s p99=%s max=%s\n",
		fmtSec(s.PlanToAck.P50), fmtSec(s.PlanToAck.P95), fmtSec(s.PlanToAck.P99), fmtSec(s.PlanToAck.Max))
	if s.LagObserved {
		if s.LagDrainObserved {
			fmt.Fprintf(&b, "  consumer lag max=%d, drained in %s after the last response (first zero sample)\n",
				s.MaxConsumerLag, fmtSec(s.LagDrainSeconds))
		} else {
			fmt.Fprintf(&b, "  consumer lag max=%d, NOT observed at zero after the last response\n", s.MaxConsumerLag)
		}
		fmt.Fprintf(&b, "  ingest gate limit=%d max_active=%d max_waiting=%d\n", s.IngestLimit, s.MaxIngestActive, s.MaxIngestWaiting)
	}
	fmt.Fprintf(&b, "  send span %s, wall %s to %s\n", s.SendSpan, s.StartedAt, s.FinishedAt)
	return b.String()
}

func fmtSec(sec float64) string {
	if sec == 0 || math.IsNaN(sec) {
		return "0s"
	}
	return time.Duration(sec * float64(time.Second)).Round(time.Microsecond).String()
}
