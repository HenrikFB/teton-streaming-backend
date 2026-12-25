package loadgen

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"
)

type statsSample struct {
	at      time.Time
	lag     int64
	valid   bool
	active  int64
	limit   int
	waiting int64
}

// statsMonitor polls /stats while the run is active so the report can show
// consumer lag, how long it took to drain, and how much the ingest gate queued.
type statsMonitor struct {
	interval time.Duration
	url      string
	client   *http.Client

	stop chan struct{}
	done chan struct{}

	mu      sync.Mutex
	samples []statsSample
}

func startStatsMonitor(baseURL string, interval time.Duration) *statsMonitor {
	if interval <= 0 {
		interval = 50 * time.Millisecond
	}
	m := &statsMonitor{
		interval: interval,
		url:      baseURL + "/stats",
		client:   &http.Client{Timeout: time.Second},
		stop:     make(chan struct{}),
		done:     make(chan struct{}),
	}
	go m.run()
	return m
}

func (m *statsMonitor) run() {
	defer close(m.done)
	t := time.NewTicker(m.interval)
	defer t.Stop()
	m.poll()
	for {
		select {
		case <-m.stop:
			return
		case <-t.C:
			m.poll()
		}
	}
}

func (m *statsMonitor) poll() {
	var s statsSample
	resp, err := m.client.Get(m.url)
	if err == nil {
		var body struct {
			Runtime *struct {
				Lag    map[string]int64 `json:"consumer_lag_records"`
				Ingest *struct {
					Limit   int   `json:"limit"`
					Active  int64 `json:"active"`
					Waiting int64 `json:"waiting"`
				} `json:"ingest"`
			} `json:"runtime"`
		}
		decErr := json.NewDecoder(resp.Body).Decode(&body)
		_ = resp.Body.Close()
		if resp.StatusCode == http.StatusOK && decErr == nil && body.Runtime != nil && len(body.Runtime.Lag) > 0 {
			s.valid = true
			for _, v := range body.Runtime.Lag {
				if v > s.lag {
					s.lag = v
				}
			}
			if body.Runtime.Ingest != nil {
				s.active = body.Runtime.Ingest.Active
				s.waiting = body.Runtime.Ingest.Waiting
				s.limit = body.Runtime.Ingest.Limit
			}
		}
	}
	// An observation is only known after its response arrived. Timestamping
	// it before the request would make a drain upper bound too optimistic.
	s.at = time.Now()
	m.mu.Lock()
	m.samples = append(m.samples, s)
	m.mu.Unlock()
}

func (m *statsMonitor) snapshot() []statsSample {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]statsSample(nil), m.samples...)
}

// drain waits until a valid sample taken at or after lastAck reports zero lag.
// It returns the first such observation time, which is an upper bound on the
// drain time: the true zero happened between the previous and this sample.
func (m *statsMonitor) drain(ctx context.Context, lastAck time.Time, wait time.Duration) (time.Time, bool) {
	deadline := time.Now().Add(wait)
	for {
		for _, s := range m.snapshot() {
			if s.valid && !s.at.Before(lastAck) && s.lag == 0 {
				return s.at, true
			}
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			return time.Time{}, false
		}
		select {
		case <-ctx.Done():
			return time.Time{}, false
		case <-time.After(min(10*time.Millisecond, m.interval)):
		}
	}
}

func (m *statsMonitor) close() {
	close(m.stop)
	<-m.done
}

type monitorSummary struct {
	maxLag        int64
	maxActive     int64
	maxWaiting    int64
	limit         int
	observed      bool
	drain         time.Duration
	drainObserved bool
}

func summarize(samples []statsSample, lastAck time.Time, zeroAt time.Time, zeroOK bool) monitorSummary {
	var out monitorSummary
	for _, s := range samples {
		if !s.valid {
			continue
		}
		out.observed = true
		if s.lag > out.maxLag {
			out.maxLag = s.lag
		}
		if s.active > out.maxActive {
			out.maxActive = s.active
		}
		if s.waiting > out.maxWaiting {
			out.maxWaiting = s.waiting
		}
		if s.limit > 0 {
			out.limit = s.limit
		}
	}
	if zeroOK {
		out.drainObserved = true
		out.drain = zeroAt.Sub(lastAck)
		if out.drain < 0 {
			out.drain = 0
		}
	}
	return out
}
