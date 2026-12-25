//go:build unix

package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/api"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/config"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/wal"
)

// exitChildEnv names the data directory of a child service. When it is set,
// the test binary runs the service instead of the tests.
const exitChildEnv = "STREAMD_EXIT_CHILD_DIR"

// exitNow is the server clock of every child, so health and occupancy
// answers do not drift between the child and the replay they are compared to.
var exitNow = time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

const (
	exitWorkers        = 8
	exitDevicesPerWork = 4
	exitRooms          = 6
	exitBatch          = 50
	exitStep           = 10 * time.Millisecond
)

type fixedClock time.Time

func (c fixedClock) Now() time.Time { return time.Time(c) }

func TestMain(m *testing.M) {
	if dir := os.Getenv(exitChildEnv); dir != "" {
		os.Exit(runExitChild(dir))
	}
	os.Exit(m.Run())
}

func runExitChild(dir string) int {
	cfg, err := config.Load([]string{"-data-dir", dir, "-port", "0", "-snapshot-interval", "200ms"}, nil, os.Stderr)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, nil)))
	err = run(context.Background(), cfg, fixedClock(exitNow), func(addr net.Addr) {
		fmt.Printf("listening %d\n", addr.(*net.TCPAddr).Port)
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}

// TestExitKill9Twice covers hard restarts: the service is killed with SIGKILL
// twice under write load, and after the restarts every acknowledged event is
// in the log and every read answers exactly as a full replay of the log does.
func TestExitKill9Twice(t *testing.T) {
	if testing.Short() {
		t.Skip("starts child processes")
	}
	dir := t.TempDir()
	load := newExitLoad()

	for kill := range 2 {
		child := startChild(t, dir)
		stop := make(chan struct{})
		done := load.post(t, child.url, stop)
		time.Sleep(600 * time.Millisecond)
		child.kill(t)
		close(stop)
		done.Wait()
		snaps, _ := filepath.Glob(filepath.Join(dir, "snapshots", "*.snap"))
		if len(snaps) == 0 {
			t.Fatalf("no snapshot before kill %d", kill+1)
		}
	}

	child := startChild(t, dir)
	got := readAll(t, httpGetter(child.url))
	child.kill(t)
	if !strings.Contains(child.stderr.String(), "snapshot_found=true") {
		t.Fatalf("last restart did not use a snapshot:\n%s", child.stderr.String())
	}

	events, _, err := wal.Open(filepath.Join(dir, "wal"), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = events.Close() })
	inLog := make(map[string]int)
	replay := api.NewState(0, nil)
	it := events.ReadFrom(0)
	var recs []wal.Record
	for {
		rec, ok := it.Next()
		if !ok {
			break
		}
		inLog[eventKey(rec.Event)]++
		recs = append(recs, rec)
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	replay.ApplyAggregates(recs)
	replay.ApplyAlarms(recs)

	acked := 0
	for key, n := range load.acked {
		acked += n
		if inLog[key] < n {
			t.Fatalf("acknowledged %d times, %d in the log: %s", n, inLog[key], key)
		}
	}
	if acked < 1000 {
		t.Fatalf("only %d events acknowledged", acked)
	}

	gate := api.NewGate()
	gate.Open()
	mux := newMux(routes{clock: fixedClock(exitNow), log: wal.NewMemory(), state: replay, gate: gate})
	want := readAll(t, handlerGetter(mux))
	for path, body := range want {
		if got[path] != body {
			t.Errorf("%s\nafter restarts: %s\nfull replay:    %s", path, got[path], body)
		}
	}
	t.Logf("%d acknowledged, %d in the log, %d reads compared", acked, len(recs), len(want))
}

// exitLoad posts heartbeats, presence, and falls, some of them twice as a
// client retry would, and remembers every event the service acknowledged.
type exitLoad struct {
	mu    sync.Mutex
	acked map[string]int
	next  [exitWorkers]int
}

func newExitLoad() *exitLoad {
	return &exitLoad{acked: make(map[string]int)}
}

// post starts the workers; they stop when stop closes or the service goes
// away.
func (l *exitLoad) post(t *testing.T, url string, stop <-chan struct{}) *sync.WaitGroup {
	var wg sync.WaitGroup
	for w := range exitWorkers {
		wg.Go(func() {
			rng := rand.New(rand.NewPCG(uint64(w), uint64(l.next[w])))
			client := &http.Client{Timeout: 5 * time.Second}
			for {
				select {
				case <-stop:
					return
				default:
				}
				body, keys, ok := l.batch(w, rng)
				if !ok {
					return
				}
				resp, err := client.Post(url+"/events", "application/x-ndjson", bytes.NewReader(body))
				if err != nil {
					return
				}
				var ack struct {
					Accepted int               `json:"accepted"`
					Rejected []json.RawMessage `json:"rejected"`
				}
				err = json.NewDecoder(resp.Body).Decode(&ack)
				_ = resp.Body.Close()
				if err != nil || resp.StatusCode != http.StatusAccepted {
					return
				}
				if ack.Accepted != len(keys) || len(ack.Rejected) > 0 {
					t.Errorf("accepted %d of %d, rejected %s", ack.Accepted, len(keys), ack.Rejected)
					return
				}
				l.mu.Lock()
				for _, k := range keys {
					l.acked[k]++
				}
				l.mu.Unlock()
			}
		})
	}
	return &wg
}

// batch builds worker w's next NDJSON batch. Every event gets its own
// timestamp, so its key names it, until the timestamps reach exitNow.
func (l *exitLoad) batch(w int, rng *rand.Rand) ([]byte, []string, bool) {
	var buf bytes.Buffer
	var keys []string
	for range exitBatch {
		i := l.next[w]
		l.next[w]++
		ts := exitNow.Add(-5*time.Minute + time.Duration(i/exitDevicesPerWork)*exitStep)
		if ts.After(exitNow) {
			return nil, nil, false
		}
		dev := w*exitDevicesPerWork + i%exitDevicesPerWork
		ev := event.Event{
			DeviceID: fmt.Sprintf("dev_%04d", dev),
			RoomID:   fmt.Sprintf("room_%03d", dev%exitRooms),
			TsMs:     ts.UnixMilli(),
		}
		line := fmt.Sprintf(`{"device_id":%q,"room_id":%q,"ts":%q`, ev.DeviceID, ev.RoomID, ts.Format("2006-01-02T15:04:05.000Z"))
		copies := 1
		switch p := rng.Float64(); {
		case p < 0.6:
			ev.Type = event.TypeHeartbeat
			line += `,"type":"heartbeat"}`
		case p < 0.85:
			ev.Type = event.TypePresence
			line += fmt.Sprintf(`,"type":"presence","in_room":%t}`, rng.IntN(2) == 0)
		default:
			ev.Type = event.TypeFallWarn
			line += fmt.Sprintf(`,"type":"fall_warn","confidence":%.2f}`, 0.3+0.7*rng.Float64())
			if rng.IntN(3) == 0 {
				copies = 2
			}
		}
		for range copies {
			buf.WriteString(line + "\n")
			keys = append(keys, eventKey(ev))
		}
	}
	return buf.Bytes(), keys, true
}

func eventKey(e event.Event) string {
	return fmt.Sprintf("%s|%s|%d", e.DeviceID, e.Type, e.TsMs)
}

type child struct {
	cmd    *exec.Cmd
	url    string
	stderr *bytes.Buffer
}

// startChild runs the service on dir and returns once /readyz says recovery
// has finished.
func startChild(t *testing.T, dir string) *child {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^$")
	cmd.Env = append(os.Environ(), exitChildEnv+"="+dir)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	c := &child{cmd: cmd, stderr: &bytes.Buffer{}}
	cmd.Stderr = c.stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })

	var port int
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if _, scanErr := fmt.Sscanf(line, "listening %d", &port); err != nil || scanErr != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatalf("child did not report its port (%v, %v):\n%s", err, scanErr, c.stderr.String())
	}
	c.url = fmt.Sprintf("http://127.0.0.1:%d", port)

	deadline := time.Now().Add(10 * time.Second)
	for {
		resp, err := http.Get(c.url + "/readyz")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return c
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("child not ready after 10s:\n%s", c.stderr.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (c *child) kill(t *testing.T) {
	t.Helper()
	if err := c.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = c.cmd.Wait()
}

type getter func(path string) (int, string)

func httpGetter(base string) getter {
	return func(path string) (int, string) {
		resp, err := http.Get(base + path)
		if err != nil {
			return 0, err.Error()
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode, string(body)
	}
}

func handlerGetter(h http.Handler) getter {
	return func(path string) (int, string) {
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, path, nil))
		return rr.Code, rr.Body.String()
	}
}

// readAll fetches the alarms and the health and occupancy of every device
// and room the load can touch.
func readAll(t *testing.T, get getter) map[string]string {
	t.Helper()
	paths := []string{"/alarms?since=0"}
	for dev := range exitWorkers * exitDevicesPerWork {
		paths = append(paths, fmt.Sprintf("/devices/dev_%04d/health", dev))
	}
	for room := range exitRooms {
		for _, window := range []string{"1m", "5m", "1h"} {
			paths = append(paths, fmt.Sprintf("/rooms/room_%03d/occupancy?window=%s", room, window))
		}
	}
	out := make(map[string]string, len(paths))
	for _, p := range paths {
		code, body := get(p)
		if code != http.StatusOK {
			t.Fatalf("%s: %d %s", p, code, body)
		}
		out[p] = body
	}
	return out
}
