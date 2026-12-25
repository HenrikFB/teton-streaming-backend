package loadgen

import (
	"container/heap"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/truth"
)

// ErrGeneratorBehind means a worker accumulated more planned events than
// MaxPending. It is a limit of the load generator, not a server verdict.
var ErrGeneratorBehind = errors.New("loadgen fell behind its own schedule")

type genItem struct {
	due time.Duration
	dev int // worker-local device index
}
type genHeap []genItem

func (h genHeap) Len() int { return len(h) }
func (h genHeap) Less(i, j int) bool {
	return h[i].due < h[j].due || (h[i].due == h[j].due && h[i].dev < h[j].dev)
}
func (h genHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *genHeap) Push(x any)   { *h = append(*h, x.(genItem)) }
func (h *genHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[:n-1]
	return x
}

type sendItem struct {
	plan    time.Duration
	dev     int
	ordinal uint64
	ev      event.Event
}
type sendHeap []sendItem

func (h sendHeap) Len() int { return len(h) }
func (h sendHeap) Less(i, j int) bool {
	if h[i].plan != h[j].plan {
		return h[i].plan < h[j].plan
	}
	if h[i].dev != h[j].dev {
		return h[i].dev < h[j].dev
	}
	return h[i].ordinal < h[j].ordinal
}
func (h sendHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *sendHeap) Push(x any)   { *h = append(*h, x.(sendItem)) }
func (h *sendHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[:n-1]
	return x
}

type genState struct {
	dev     *device
	n       uint64
	due     time.Duration
	valid   bool
	ordinal uint64
}

type runner struct {
	cfg      Config
	timeline *Timeline
	start    time.Time
	writer   *truth.Writer
	snd      sender
	attempt  atomic.Uint64

	cancel context.CancelFunc
	mu     sync.Mutex
	err    error
}

func (r *runner) fail(err error) {
	if err == nil {
		return
	}
	r.mu.Lock()
	if r.err == nil {
		r.err = err
	}
	r.mu.Unlock()
	r.cancel()
}

func (r *runner) firstErr() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.err
}

// Run performs one load run and returns its summary even when the context
// stops it early. The truth file is closed before Run returns.
func Run(ctx context.Context, cfg Config) (*Summary, error) {
	cfg = cfg.Defaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	tl := cfg.NewTimeline()

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	r := &runner{cfg: cfg, timeline: tl, cancel: cancel}

	r.snd = newHTTPSender(cfg.URL, cfg.Workers, cfg.RequestTimeout)
	defer r.snd.close()

	r.start = time.Now()
	if cfg.TruthPath != "" {
		h := truth.Header{
			RunID:     cfg.RunID,
			StartedAt: r.start.UnixNano(),
			Scenario:  cfg.Scenario,
			Seed:      cfg.Seed,
			Config: map[string]any{
				"devices": cfg.Devices, "rate": cfg.Rate, "duration": cfg.Duration.String(),
				"workers": cfg.Workers, "batch": cfg.Batch, "bursts": cfg.Bursts,
				"offline_fraction": cfg.OfflineFraction, "offline_at": cfg.OfflineAt.String(),
				"offline_for": cfg.OfflineFor.String(), "skew": cfg.Skew.String(),
			},
		}
		w, err := truth.Create(cfg.TruthPath, h)
		if err != nil {
			return nil, fmt.Errorf("create truth file: %w", err)
		}
		r.writer = w
	}

	offline := offlineDevices(cfg.Devices, cfg.OfflineFraction, cfg.Seed)
	devices := make([]*device, cfg.Devices)
	for i := range devices {
		devices[i] = newDevice(i, cfg.Seed, cfg.Skew, offline[i], cfg.OfflineAt, cfg.OfflineFor)
	}

	var mon *statsMonitor
	if !cfg.DisableMonitor {
		mon = startStatsMonitor(cfg.URL, cfg.StatsInterval)
	}

	stats := make([]*workerStats, cfg.Workers)
	var wg sync.WaitGroup
	runErr := make([]error, cfg.Workers)
	for w := 0; w < cfg.Workers; w++ {
		stats[w] = newWorkerStats()
		owned := make([]*device, 0, cfg.Devices/cfg.Workers+1)
		for i := w; i < len(devices); i += cfg.Workers {
			owned = append(owned, devices[i])
		}
		wg.Add(1)
		go func(id int, owned []*device) {
			defer wg.Done()
			err := r.work(runCtx, owned, stats[id])
			if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
				r.fail(err)
			}
			runErr[id] = err
		}(w, owned)
	}
	wg.Wait()

	total := newWorkerStats()
	for _, s := range stats {
		total.merge(s)
	}
	var monSummary monitorSummary
	if mon != nil {
		var zeroAt time.Time
		var zeroOK bool
		if !total.lastAck.IsZero() {
			zeroAt, zeroOK = mon.drain(runCtx, total.lastAck, cfg.DrainWait)
		}
		mon.close()
		monSummary = summarize(mon.snapshot(), total.lastAck, zeroAt, zeroOK)
	}
	var errs []error
	for _, err := range runErr {
		if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			errs = append(errs, err)
		}
	}
	if first := r.firstErr(); first != nil {
		errs = append(errs, first)
	}
	if err := ctx.Err(); err != nil {
		errs = append(errs, err)
	}
	if r.writer != nil {
		if err := r.writer.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close truth file: %w", err))
		}
	}

	now := time.Now()
	sec := cfg.Duration.Seconds()
	sum := &Summary{
		RunID:         cfg.RunID,
		Scenario:      cfg.Scenario,
		TargetRate:    cfg.Rate,
		Duration:      cfg.Duration.String(),
		Devices:       cfg.Devices,
		Workers:       cfg.Workers,
		Batch:         cfg.Batch,
		Seed:          cfg.Seed,
		Offered:       int64(math.Floor(tl.Total() + 1e-9)),
		Planned:       total.planned,
		Attempted:     total.attempted,
		Accepted:      total.accepted,
		Rejected:      total.rejected,
		Failed:        total.failed,
		Ambiguous:     total.ambiguous,
		RequestBody:   total.bytes,
		AttemptedRate: float64(total.attempted) / sec,
		AcceptedRate:  float64(total.accepted) / sec,
		Lateness:      total.lateness.stats(),
		ACK:           total.ack.stats(),
		PlanToAck:     total.total.stats(),
		StartedAt:     r.start.UTC().Format(time.RFC3339Nano),
		FinishedAt:    now.UTC().Format(time.RFC3339Nano),

		LagObserved:      monSummary.observed,
		MaxConsumerLag:   monSummary.maxLag,
		LagDrainObserved: monSummary.drainObserved,
		LagDrainSeconds:  monSummary.drain.Seconds(),
		IngestLimit:      monSummary.limit,
		MaxIngestActive:  monSummary.maxActive,
		MaxIngestWaiting: monSummary.maxWaiting,
	}
	if !total.firstStart.IsZero() {
		end := total.lastAck
		if end.Before(total.firstStart) {
			end = total.firstStart
		}
		sum.SendSpan = end.Sub(total.firstStart).String()
	}
	sum.compute()
	if len(errs) > 0 {
		return sum, errors.Join(errs...)
	}
	return sum, nil
}

func (r *runner) work(ctx context.Context, owned []*device, st *workerStats) error {
	cfg := r.cfg
	states := make([]genState, len(owned))
	gh := &genHeap{}
	var sh sendHeap
	for i, d := range owned {
		states[i] = genState{dev: d}
		r.advance(&states[i])
		if states[i].valid {
			heap.Push(gh, genItem{due: states[i].due, dev: i})
		}
	}

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		now := time.Since(r.start)

		// Materialise every event whose generation slot has passed before
		// sending. This keeps per-device order intact when offline events
		// become eligible at reconnect.
		for gh.Len() > 0 && (*gh)[0].due <= now {
			if err := ctx.Err(); err != nil {
				return err
			}
			gi := heap.Pop(gh).(genItem)
			gs := &states[gi.dev]
			out := gs.dev.generate(gs.due, r.start, gs.ordinal)
			gs.ordinal += uint64(len(out))
			for _, p := range out {
				// An event whose reconnect is after the run was never offered.
				if p.plan >= cfg.Duration {
					continue
				}
				heap.Push(&sh, sendItem{plan: p.plan, dev: gi.dev, ordinal: p.ordinal, ev: p.ev})
				st.planned++
			}
			if sh.Len() > cfg.MaxPending {
				return fmt.Errorf("%w: worker has %d unsent events", ErrGeneratorBehind, sh.Len())
			}
			gs.n++
			r.advance(gs)
			if gs.valid {
				heap.Push(gh, genItem{due: gs.due, dev: gi.dev})
			}
			now = time.Since(r.start)
		}

		if sh.Len() == 0 {
			if gh.Len() == 0 {
				return nil
			}
			if err := sleepUntil(ctx, r.start.Add((*gh)[0].due)); err != nil {
				return err
			}
			continue
		}

		nextSend := sh[0].plan
		now = time.Since(r.start)
		if nextSend > now {
			wake := nextSend
			if gh.Len() > 0 && (*gh)[0].due < wake {
				wake = (*gh)[0].due
			}
			if err := sleepUntil(ctx, r.start.Add(wake)); err != nil {
				return err
			}
			continue
		}

		// Collect the due events, preserving heap order. When batching, a
		// request only contains events that are already due; it never waits
		// for a batch to fill.
		n := cfg.Batch
		if n > sh.Len() {
			n = sh.Len()
		}
		batch := make([]sendItem, 0, n)
		for len(batch) < n && sh.Len() > 0 && sh[0].plan <= now {
			batch = append(batch, heap.Pop(&sh).(sendItem))
		}
		if len(batch) == 0 {
			continue
		}
		array := cfg.Batch > 1
		payloads := make([][]byte, len(batch))
		for i, item := range batch {
			b, err := event.Encode(item.ev)
			if err != nil {
				return err
			}
			payloads[i] = b
		}
		res := r.snd.post(ctx, payloads, array)
		if res.startAt.IsZero() {
			res.startAt = res.ackAt
		}
		results := classify(res, len(batch), array)
		if len(results) != len(batch) {
			return fmt.Errorf("loadgen: classifier returned %d results for %d events", len(results), len(batch))
		}
		for i, item := range batch {
			er := results[i]
			planAbs := r.start.Add(item.plan)
			startAt := res.startAt
			ackAt := res.ackAt
			attempt := truth.Attempt{
				AttemptID: r.attempt.Add(1),
				Outcome:   er.outcome,
				PlanAt:    planAbs.UnixNano(),
				StartAt:   startAt.UnixNano(),
				AckAt:     ackAt.UnixNano(),
				Offset:    er.offset,
				Event:     json.RawMessage(payloads[i]),
				Status:    er.status,
				Error:     er.err,
			}
			if array {
				attempt.Batch = len(batch)
			}
			st.attempted++
			st.bytes += int64(len(payloads[i]))
			switch er.outcome {
			case truth.Accepted:
				st.accepted++
			case truth.Rejected:
				st.rejected++
			case truth.Failed:
				st.failed++
			case truth.Ambiguous:
				st.ambiguous++
			}
			st.lateness.observe(startAt.Sub(planAbs))
			st.ack.observe(ackAt.Sub(startAt))
			st.total.observe(ackAt.Sub(planAbs))
			if st.firstStart.IsZero() || startAt.Before(st.firstStart) {
				st.firstStart = startAt
			}
			if ackAt.After(st.lastAck) {
				st.lastAck = ackAt
			}
			if r.writer != nil {
				if err := r.writer.Record(attempt); err != nil {
					r.fail(fmt.Errorf("write truth: %w", err))
					return err
				}
			}
		}
	}
}

// advance sets the generation time of the device's next offered slot. A
// device's slots are its phase, phase+N, phase+2N, ... in the global offered
// stream, so the integrated rate over all devices is exactly the timeline.
func (r *runner) advance(gs *genState) {
	target := float64(gs.dev.index) + float64(gs.n)*float64(r.cfg.Devices)
	due, ok := r.timeline.Inverse(target)
	if !ok || due >= r.cfg.Duration {
		gs.valid = false
		return
	}
	gs.due = due
	gs.valid = true
}

func sleepUntil(ctx context.Context, at time.Time) error {
	d := time.Until(at)
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
