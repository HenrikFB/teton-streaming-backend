package main

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"path/filepath"
	"testing"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/alarm"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/api"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/config"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/snapshot"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/wal"
)

const (
	benchEvents  = 1_000_000
	benchDevices = 1000
	benchRooms   = 200
)

// BenchmarkRecovery measures a restart on a log of a million events: opening
// the logs, loading the snapshot and the alarm log, and replaying until the
// gate opens. The snapshot case leaves the last tenth of the log to replay.
func BenchmarkRecovery(b *testing.B) {
	for _, tc := range []struct {
		name       string
		snapshotAt int64
	}{
		{"snapshot", benchEvents * 9 / 10},
		{"full_replay", -1},
	} {
		b.Run(tc.name, func(b *testing.B) {
			dir := b.TempDir()
			alarms := writeBenchData(b, dir, tc.snapshotAt)
			cfg, err := config.Load([]string{"-data-dir", dir}, nil, nil)
			if err != nil {
				b.Fatal(err)
			}
			defer slog.SetDefault(slog.Default())
			slog.SetDefault(slog.New(slog.DiscardHandler))

			var r recovery
			for b.Loop() {
				svc, err := openService(cfg, event.SystemClock{})
				if err != nil {
					b.Fatal(err)
				}
				if r, err = svc.recoverState(context.Background()); err != nil {
					b.Fatal(err)
				}
				if err := svc.close(); err != nil {
					b.Fatal(err)
				}
			}
			if r.alarmsRestored != alarms {
				b.Fatalf("restored %d alarms, want %d", r.alarmsRestored, alarms)
			}
			b.ReportMetric(float64(r.aggregatesReplayed), "replayed")
			b.ReportMetric(float64(r.alarmsRestored), "alarms")
		})
	}
}

// writeBenchData fills dir as a service would have left it: the event log,
// the alarm log with a checkpoint at its head, and, unless snapshotAt is
// negative, a snapshot of the aggregates at snapshotAt. It returns the number
// of alarms.
func writeBenchData(b *testing.B, dir string, snapshotAt int64) int {
	b.Helper()
	events, _, err := wal.Open(filepath.Join(dir, "wal"), wal.Options{})
	if err != nil {
		b.Fatal(err)
	}
	log, _, err := alarm.OpenLog(filepath.Join(dir, "alarms"), wal.Options{})
	if err != nil {
		b.Fatal(err)
	}
	state := api.NewState(0, log)

	rng := rand.New(rand.NewPCG(1, 2))
	start := time.Now().Add(-time.Hour).UnixMilli()
	batch := make([]wal.Record, 0, 1000)
	for i := range benchEvents {
		dev := rng.IntN(benchDevices)
		e := event.Event{
			DeviceID: fmt.Sprintf("dev_%04d", dev),
			RoomID:   fmt.Sprintf("room_%03d", dev%benchRooms),
			TsMs:     start + int64(i)*time.Hour.Milliseconds()/benchEvents,
		}
		switch p := rng.Float64(); {
		case p < 0.65:
			e.Type = event.TypeHeartbeat
		case p < 0.97:
			e.Type = event.TypePresence
			in := rng.IntN(2) == 0
			e.InRoom = &in
		default:
			e.Type = event.TypeFallWarn
			c := 0.9
			e.Confidence = &c
		}
		batch = append(batch, wal.Record{Offset: int64(i), ReceivedAt: e.TsMs, Event: e})
		if len(batch) == cap(batch) {
			if _, err := events.Append(batch); err != nil {
				b.Fatal(err)
			}
			state.ApplyAlarms(batch)
			if snapshotAt >= 0 && int64(i) < snapshotAt {
				state.ApplyAggregates(batch)
			}
			if int64(i+1) == snapshotAt {
				if err := snapshot.Write(filepath.Join(dir, "snapshots"), snapshotAt, state.EncodeAggregates()); err != nil {
					b.Fatal(err)
				}
			}
			batch = batch[:0]
		}
	}
	state.CheckpointAlarms(events.Head())
	if err := events.Close(); err != nil {
		b.Fatal(err)
	}
	if err := log.Close(); err != nil {
		b.Fatal(err)
	}
	return len(state.Alarms(alarm.Query{}))
}
