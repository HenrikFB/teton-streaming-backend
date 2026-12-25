package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/config"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
)

// stepClock is a settable event.Clock for synthetic-time tests.
type stepClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *stepClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *stepClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func heartbeatAt(device string, at time.Time) string {
	return fmt.Sprintf(`{"device_id":"%s","room_id":"room_000","type":"heartbeat","ts":"%s"}`,
		device, event.FormatTS(at.UnixMilli()))
}

func walSegments(t *testing.T, dataDir string) []string {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(dataDir, "wal"))
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".log") {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	return names
}

func getRaw(t *testing.T, h http.Handler, path string) string {
	t.Helper()
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, path, nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("%s: status %d body %s", path, rr.Code, rr.Body.Bytes())
	}
	return rr.Body.String()
}

func waitCheckpoints(t *testing.T, svc *service, mux http.Handler, oldAt time.Time) int64 {
	t.Helper()
	for attempt := 0; attempt < 5; attempt++ {
		head := svc.events.Head()
		deadline := time.Now().Add(1500 * time.Millisecond)
		for time.Now().Before(deadline) {
			if svc.snapshotOffset.Load() >= head && svc.state.AlarmCheckpoint() >= head {
				return head
			}
			time.Sleep(5 * time.Millisecond)
		}
		// The snapshot taker or the per-second alarm checkpoint may have
		// skipped this head; one more record advances both again.
		post(t, mux, heartbeatAt("dev_0001", oldAt))
	}
	t.Fatalf("durable checkpoints did not reach the log head (snapshot %d, alarm %d, head %d)",
		svc.snapshotOffset.Load(), svc.state.AlarmCheckpoint(), svc.events.Head())
	return 0
}

// TestRetentionSyntheticTimeAndRestart drives the service on a settable clock:
// old events are made durable in snapshots and the alarm checkpoint, the clock
// jumps past LOG_RETENTION, retainOnce deletes the old segments, and a restart
// on the same directory rebuilds the same read state from what is left.
func TestRetentionSyntheticTimeAndRestart(t *testing.T) {
	dataDir := t.TempDir()
	t0 := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	clock := &stepClock{now: t0}
	cfg, err := config.Load([]string{
		"-data-dir", dataDir,
		"-segment-size", "300",
		"-snapshot-interval", "1ns",
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	svc, err := openService(cfg, clock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.close() })
	if _, err := svc.recoverState(context.Background()); err != nil {
		t.Fatal(err)
	}
	mux := svc.handler()
	time.Sleep(10 * time.Millisecond) // let the taker's interval elapse before the batch

	ts := event.FormatTS(t0.UnixMilli())
	post(t, mux, fmt.Sprintf(`{"device_id":"dev_0001","room_id":"room_000","type":"presence","in_room":true,"ts":"%s"}`, ts))
	post(t, mux, fmt.Sprintf(`{"device_id":"dev_0002","room_id":"room_000","type":"fall_warn","confidence":0.9,"ts":"%s"}`, ts))
	for range 20 {
		post(t, mux, heartbeatAt("dev_0001", t0))
	}
	oldHead := waitCheckpoints(t, svc, mux, t0)
	if initial := walSegments(t, dataDir); len(initial) < 2 {
		t.Fatalf("test needs several segments, have %v", initial)
	}

	// Three hours later the old segments are past LOG_RETENTION (2 h). The
	// new heartbeat lands at the tail and keeps the active segment young.
	t1 := t0.Add(3 * time.Hour)
	clock.Advance(3 * time.Hour)
	post(t, mux, heartbeatAt("dev_0002", t1))
	eventually(t, func() bool {
		var h struct {
			Last *string `json:"last_heartbeat_ts"`
		}
		getJSON(t, mux, "/devices/dev_0002/health", &h)
		return h.Last != nil && *h.Last == event.FormatTS(t1.UnixMilli())
	})

	before := walSegments(t, dataDir)
	removed := svc.retainOnce()
	if removed == 0 {
		t.Fatalf("no segments removed; checkpoints snapshot=%d alarm=%d old head=%d segments=%v",
			svc.snapshotOffset.Load(), svc.state.AlarmCheckpoint(), oldHead, before)
	}
	after := walSegments(t, dataDir)
	if len(after) != len(before)-removed {
		t.Fatalf("segments before=%v after=%v removed=%d", before, after, removed)
	}
	for _, name := range after {
		if name == "00000000000000000000.log" {
			t.Fatalf("oldest segment survived retention: %v", after)
		}
	}

	healthBefore := getRaw(t, mux, "/devices/dev_0001/health")
	dev2Before := getRaw(t, mux, "/devices/dev_0002/health")
	occBefore := getRaw(t, mux, "/rooms/room_000/occupancy?window=1h")
	alarmsBefore := getRaw(t, mux, "/alarms?since=0")
	headBefore := svc.events.Head()
	if err := svc.close(); err != nil {
		t.Fatal(err)
	}

	svc2, err := openService(cfg, clock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc2.close() })
	if _, err := svc2.recoverState(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := svc2.events.Head(); got != headBefore {
		t.Fatalf("head after recovery %d, want %d", got, headBefore)
	}
	mux2 := svc2.handler()
	for path, want := range map[string]string{
		"/devices/dev_0001/health":            healthBefore,
		"/devices/dev_0002/health":            dev2Before,
		"/rooms/room_000/occupancy?window=1h": occBefore,
		"/alarms?since=0":                     alarmsBefore,
	} {
		if got := getRaw(t, mux2, path); got != want {
			t.Errorf("%s after restart:\n got %s\nwant %s", path, got, want)
		}
	}
	post(t, mux2, heartbeatAt("dev_0003", t1))
	if got := svc2.events.Head(); got != headBefore+1 {
		t.Fatalf("append after retention recovery: head %d, want %d", got, headBefore+1)
	}
}
