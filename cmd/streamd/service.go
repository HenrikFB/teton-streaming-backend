package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/alarm"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/api"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/config"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/ingest"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/obs"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/pipeline"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/snapshot"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/wal"
)

// consumerBuffer is how many commits a consumer's channel holds before the
// consumer has to catch up from the log.
const consumerBuffer = 1024

// statsInterval is how often the service logs its stats summary line.
const statsInterval = 10 * time.Second

// retentionInterval is how often the service checks for segments to delete.
const retentionInterval = time.Minute

// service is the process's state: the logs, the read model, and the
// goroutines that fold the event log into it.
type service struct {
	cfg        config.Config
	clock      event.Clock
	started    time.Time
	events     *wal.Disk
	deadLetter *wal.DeadLetter
	alarms     *alarm.Log
	state      *api.State
	gate       *api.Gate
	ingestGate *ingest.Gate
	metrics    *obs.Metrics

	runtimeMu     sync.RWMutex
	aggConsumer   *pipeline.Consumer
	alarmConsumer *pipeline.Consumer

	rateMu   sync.Mutex
	rateAt   time.Time
	rateHead int64
	rate     float64

	// snapshotOffset is the newest durable snapshot offset, or -1 when there
	// is none. A snapshot is the aggregate consumer's durable checkpoint.
	snapshotOffset atomic.Int64

	// cancel stops the consumers and the snapshot writer, and wg waits for
	// them, so the logs are closed only after their last write.
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	closeOnce sync.Once
	closeErr  error
}

// recovery is what recoverState found and replayed.
type recovery struct {
	snapshotOffset     int64
	snapshotFound      bool
	alarmsRestored     int
	aggregatesFrom     int64
	alarmsFrom         int64
	aggregatesReplayed int64
	alarmsReplayed     int64
	duration           time.Duration
}

// openService opens the logs, cutting any half-written tail, and returns a
// service whose reads stay closed until recoverState has run.
func openService(cfg config.Config, clock event.Clock) (*service, error) {
	started := time.Now()
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, fmt.Errorf("create data dir: %w", err)
	}
	metrics := obs.NewMetrics()
	opts := wal.Options{SegmentSize: cfg.SegmentSize, FsyncMode: cfg.FsyncMode, FsyncInterval: cfg.FsyncInterval}
	eventOpts := opts
	eventOpts.Retention = cfg.LogRetention
	eventOpts.Hooks = &wal.Hooks{
		BatchCommitted: func(records int) { metrics.WALBatchSize.Observe(float64(records)) },
		Fsync:          func(d time.Duration) { metrics.WALFsyncDuration.Observe(d.Seconds()) },
	}
	events, rec, err := wal.Open(filepath.Join(cfg.DataDir, "wal"), eventOpts)
	if err != nil {
		return nil, fmt.Errorf("open wal: %w", err)
	}
	logRecovery("wal", rec)
	deadLetter, rec, err := wal.OpenDeadLetter(filepath.Join(cfg.DataDir, "deadletter"), opts)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("open dead-letter log: %w", err), events.Close())
	}
	logRecovery("deadletter", rec)
	alarms, rec, err := alarm.OpenLog(filepath.Join(cfg.DataDir, "alarms"), opts)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("open alarm log: %w", err), events.Close(), deadLetter.Close())
	}
	logRecovery("alarms", rec)
	svc := &service{
		cfg:        cfg,
		clock:      clock,
		started:    started,
		events:     events,
		deadLetter: deadLetter,
		alarms:     alarms,
		state:      api.NewState(cfg.FallDedupWindow, alarms, metrics),
		gate:       api.NewGate(),
		ingestGate: ingest.NewGate(cfg.IngestConcurrency),
		metrics:    metrics,
		cancel:     func() {},
	}
	svc.snapshotOffset.Store(-1)
	metrics.Registry.MustRegister(obs.NewConsumerLagCollector(svc.consumerLag))
	return svc, nil
}

func (s *service) handler() http.Handler {
	return newMux(routes{
		cfg:        s.cfg,
		clock:      s.clock,
		log:        s.events,
		deadLetter: s.deadLetter,
		state:      s.state,
		gate:       s.gate,
		ingestGate: s.ingestGate,
		runtime:    s.runtimeStats,
		metrics:    s.metrics,
	})
}

// consumerLag reads both consumers' lag, or zero for a consumer that recoverState
// has not built yet. The keys are always present so the metric has both series.
func (s *service) consumerLag() map[string]int64 {
	s.runtimeMu.RLock()
	agg, al := s.aggConsumer, s.alarmConsumer
	s.runtimeMu.RUnlock()
	lag := map[string]int64{"aggregates": 0, "alarms": 0}
	if agg != nil {
		lag["aggregates"] = agg.Lag()
	}
	if al != nil {
		lag["alarms"] = al.Lag()
	}
	return lag
}

// ingestRate returns accepted events per second since the previous sample, or
// the average since start on the first sample.
func (s *service) ingestRate() float64 {
	now := time.Now()
	head := s.events.Head()
	s.rateMu.Lock()
	defer s.rateMu.Unlock()
	if s.rateAt.IsZero() {
		if d := now.Sub(s.started).Seconds(); d > 0 {
			s.rate = float64(head) / d
		}
	} else if d := now.Sub(s.rateAt).Seconds(); d > 0 {
		s.rate = float64(head-s.rateHead) / d
	}
	s.rateAt, s.rateHead = now, head
	return s.rate
}

// observeApplyDelay records how long each record waited from received_at
// until a consumer applied it.
func (s *service) observeApplyDelay(recs []wal.Record) {
	nowMs := s.clock.Now().UnixMilli()
	for _, rec := range recs {
		delay := float64(nowMs-rec.ReceivedAt) / 1000
		if delay < 0 {
			delay = 0
		}
		s.metrics.ApplyDelay.Observe(delay)
	}
}

// logStats writes one summary line per interval: ingest rate, consumer lag,
// and alarm counts. It never logs per event.
func (s *service) logStats(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	at := time.Now()
	head := s.events.Head()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			h := s.events.Head()
			rate := 0.0
			if d := now.Sub(at).Seconds(); d > 0 {
				rate = float64(h-head) / d
			}
			at, head = now, h
			lag := s.consumerLag()
			_, _, alarms := s.state.Counts()
			slog.Info("stats",
				"events_per_second", rate,
				"consumer_lag_aggregates", lag["aggregates"],
				"consumer_lag_alarms", lag["alarms"],
				"alarms_total", alarms,
				"fall_duplicates_suppressed_total", s.state.DuplicateCount(),
				"sse_subscribers", s.state.Feed().Subscribers(),
			)
		}
	}
}

// runtimeStats reads the live counters /stats exposes. The consumers exist
// once recoverState has built them; the read gate is still closed before then.
func (s *service) runtimeStats() api.RuntimeStats {
	s.runtimeMu.RLock()
	agg, al := s.aggConsumer, s.alarmConsumer
	s.runtimeMu.RUnlock()
	rt := api.RuntimeStats{EventsPerSecond: s.ingestRate()}
	if agg != nil && al != nil {
		rt.ConsumerLag = s.consumerLag()
	}
	limit, active, waiting := s.ingestGate.Stats()
	rt.Ingest = &api.IngestStats{Limit: limit, Active: active, Waiting: waiting}
	return rt
}

// recoverState restores the aggregates from the newest usable snapshot and
// the alarms from the alarm log, starts both consumers where those leave off,
// and opens the gate once both have caught up with the log. The consumers
// keep running until ctx ends or close is called.
func (s *service) recoverState(ctx context.Context) (recovery, error) {
	var r recovery
	head := s.events.Head()
	snapDir := filepath.Join(s.cfg.DataDir, "snapshots")
	off, found, err := snapshot.LoadLatest(snapDir, head, func(_ int64, payload []byte) error {
		return s.state.RestoreAggregates(payload)
	})
	if err != nil {
		return r, fmt.Errorf("load snapshot: %w", err)
	}
	r.snapshotOffset, r.snapshotFound, r.aggregatesFrom = off, found, off
	if found {
		s.snapshotOffset.Store(off)
	} else {
		s.snapshotOffset.Store(-1)
	}

	restored, checkpoint, err := s.alarms.Load()
	if err != nil {
		return r, fmt.Errorf("load alarm log: %w", err)
	}
	r.alarmsRestored = len(restored)
	r.alarmsFrom = s.state.RestoreAlarms(restored, checkpoint)
	if r.alarmsFrom > head {
		// Only power loss in interval mode can leave the alarm log ahead of
		// the event log (ADR 0008).
		slog.Warn("alarm log is ahead of the event log; replaying from the log head", "alarms_from", r.alarmsFrom, "log_head", head)
		r.alarmsFrom = head
	}

	ctx, cancel := context.WithCancel(ctx)
	s.cancel = cancel
	taker := snapshot.NewTaker(snapDir, s.cfg.SnapshotInterval, s.state.EncodeAggregates, s.events.Sync)
	taker.Written = func(offset int64, d time.Duration) {
		s.snapshotOffset.Store(offset)
		s.metrics.SnapshotDuration.Observe(d.Seconds())
	}
	aggregates := pipeline.New(s.events, pipeline.Config{
		Name:   "aggregates",
		Types:  api.AggregateTypes,
		Buffer: consumerBuffer,
		From:   r.aggregatesFrom,
		Apply: func(recs []wal.Record) {
			s.state.ApplyAggregates(recs)
			s.observeApplyDelay(recs)
		},
		Advanced: taker.Advanced,
	})
	alarms := pipeline.New(s.events, pipeline.Config{
		Name:   "alarms",
		Types:  api.AlarmTypes,
		Buffer: consumerBuffer,
		From:   r.alarmsFrom,
		Apply: func(recs []wal.Record) {
			s.state.ApplyAlarms(recs)
			s.observeApplyDelay(recs)
		},
		Advanced: s.state.CheckpointAlarms,
	})
	s.runtimeMu.Lock()
	s.aggConsumer, s.alarmConsumer = aggregates, alarms
	s.runtimeMu.Unlock()
	for _, run := range []func(context.Context){taker.Run, aggregates.Run, alarms.Run} {
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			run(ctx)
		}()
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.logStats(ctx, statsInterval)
	}()
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.retainLoop(ctx, retentionInterval)
	}()

	for _, c := range []*pipeline.Consumer{aggregates, alarms} {
		select {
		case <-c.Replayed():
		case <-ctx.Done():
			return r, ctx.Err()
		}
	}
	s.gate.Open()
	r.aggregatesReplayed = aggregates.Offset() - r.aggregatesFrom
	r.alarmsReplayed = alarms.Offset() - r.alarmsFrom
	r.duration = time.Since(s.started)
	s.metrics.RecoveryDuration.Observe(r.duration.Seconds())
	slog.Info("recovery finished",
		"snapshot_found", r.snapshotFound,
		"snapshot_offset", r.snapshotOffset,
		"alarms_restored", r.alarmsRestored,
		"aggregates_replayed", r.aggregatesReplayed,
		"alarms_replayed", r.alarmsReplayed,
		"duration", r.duration,
	)
	return r, nil
}

// retainLoop wakes every interval and calls retainOnce, which deletes segments
// older than LOG_RETENTION that lie before both durable checkpoints: the newest
// snapshot for the aggregates and the alarm lane's persisted checkpoint.
// Without a snapshot nothing is deleted, because a restart would have to replay
// from 0.
func (s *service) retainLoop(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.retainOnce()
		}
	}
}

func (s *service) retainOnce() int {
	snapshotOffset := s.snapshotOffset.Load()
	if snapshotOffset < 0 {
		return 0
	}
	keepFrom := min(snapshotOffset, s.state.AlarmCheckpoint())
	removed, err := s.events.Retain(keepFrom, s.clock.Now())
	if err != nil {
		slog.Warn("log retention failed", "removed", removed, "err", err)
	}
	if removed > 0 {
		slog.Info("log segments removed", "segments", removed, "keep_from", keepFrom)
	}
	return removed
}

// close stops the consumers and the snapshot writer and closes the logs.
// Later calls return the first call's result.
func (s *service) close() error {
	s.closeOnce.Do(func() {
		s.cancel()
		s.wg.Wait()
		s.closeErr = errors.Join(s.events.Close(), s.deadLetter.Close(), s.alarms.Close())
	})
	return s.closeErr
}

func logRecovery(name string, rec wal.Recovery) {
	slog.Info("log recovered",
		"log", name,
		"segments", rec.Segments,
		"next_offset", rec.NextOffset,
		"truncated_bytes", rec.TruncatedBytes,
		"duration", rec.Duration,
	)
}
