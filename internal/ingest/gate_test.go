package ingest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/wal"
)

type blockingLog struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
	next    atomic.Int64
}

func (l *blockingLog) Append(records []wal.Record) (int64, error) {
	l.once.Do(func() { close(l.entered) })
	<-l.release
	return l.next.Add(int64(len(records))) - int64(len(records)), nil
}

func (l *blockingLog) ReadFrom(int64) wal.Iterator { return nil }

func validBody() string {
	return `{"device_id":"d","room_id":"r","type":"heartbeat","ts":"` + event.FormatTS(time.Now().UnixMilli()) + `"}`
}

func postRequest(body string) *http.Request {
	req := httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	return req
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestGateWaitsInsteadOfRejecting(t *testing.T) {
	bl := &blockingLog{entered: make(chan struct{}), release: make(chan struct{})}
	gate := NewGate(1)
	h := &Handler{Log: bl, MaxBody: 1 << 20, Gate: gate}

	first := httptest.NewRecorder()
	done1 := make(chan struct{})
	go func() {
		h.ServeHTTP(first, postRequest(validBody()))
		close(done1)
	}()
	<-bl.entered

	second := httptest.NewRecorder()
	done2 := make(chan struct{})
	go func() {
		h.ServeHTTP(second, postRequest(validBody()))
		close(done2)
	}()
	waitFor(t, "a waiter", func() bool {
		_, _, waiting := gate.Stats()
		return waiting == 1
	})
	select {
	case <-done2:
		t.Fatal("second request passed the gate while the log was blocked")
	default:
	}
	if _, active, _ := gate.Stats(); active != 1 {
		t.Fatalf("active = %d, want 1", active)
	}

	close(bl.release)
	<-done1
	<-done2
	if first.Code != http.StatusAccepted || second.Code != http.StatusAccepted {
		t.Fatalf("statuses %d and %d, want 202", first.Code, second.Code)
	}
	if _, active, waiting := gate.Stats(); active != 0 || waiting != 0 {
		t.Fatalf("after release active=%d waiting=%d", active, waiting)
	}
}

func TestGateAcquireObservesCancellation(t *testing.T) {
	g := NewGate(1)
	if err := g.Acquire(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() { result <- g.Acquire(ctx) }()
	waitFor(t, "a waiter", func() bool {
		_, _, waiting := g.Stats()
		return waiting == 1
	})
	cancel()
	if err := <-result; err != context.Canceled {
		t.Fatalf("Acquire error = %v", err)
	}
	if _, active, waiting := g.Stats(); active != 1 || waiting != 0 {
		t.Fatalf("active=%d waiting=%d", active, waiting)
	}
	g.Release()
	if _, active, waiting := g.Stats(); active != 0 || waiting != 0 {
		t.Fatalf("after release active=%d waiting=%d", active, waiting)
	}
}

// TestCancelledRequestIsNotAcknowledged covers shutdown: the request context
// ends while the client is still connected. Returning without a response would
// make net/http answer 200 for an event that is not in the log.
func TestCancelledRequestIsNotAcknowledged(t *testing.T) {
	log := wal.NewMemory()
	h := &Handler{Log: log, MaxBody: 1 << 20, Gate: NewGate(1)}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, postRequest(validBody()).WithContext(ctx))
	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") == "" {
		t.Fatalf("status %d, Retry-After %q; want 503 with Retry-After", rec.Code, rec.Header().Get("Retry-After"))
	}
	if log.Head() != 0 {
		t.Fatalf("log head %d, want 0", log.Head())
	}
}

type blockingWriter struct {
	header  http.Header
	entered chan struct{}
	release chan struct{}
	code    int
}

func (w *blockingWriter) Header() http.Header { return w.header }
func (w *blockingWriter) WriteHeader(code int) {
	w.code = code
	close(w.entered)
	<-w.release
}
func (w *blockingWriter) Write(p []byte) (int, error) { return len(p), nil }

func TestSlowResponseDoesNotHoldPermit(t *testing.T) {
	gate := NewGate(1)
	h := &Handler{Log: wal.NewMemory(), MaxBody: 1 << 20, Gate: gate}
	w := &blockingWriter{header: make(http.Header), entered: make(chan struct{}), release: make(chan struct{})}
	done := make(chan struct{})
	go func() {
		h.ServeHTTP(w, postRequest(validBody()))
		close(done)
	}()
	<-w.entered
	if _, active, waiting := gate.Stats(); active != 0 || waiting != 0 {
		t.Fatalf("permit held during response: active=%d waiting=%d", active, waiting)
	}
	// A second request must be able to use the only slot while the first
	// response is still blocked in WriteHeader.
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, postRequest(validBody()))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("second status %d", rec.Code)
	}
	close(w.release)
	<-done
	if w.code != http.StatusAccepted {
		t.Fatalf("first status %d", w.code)
	}
}

func TestGateStatsReportLimit(t *testing.T) {
	g := NewGate(7)
	limit, active, waiting := g.Stats()
	if limit != 7 || active != 0 || waiting != 0 {
		t.Fatalf("stats limit=%d active=%d waiting=%d", limit, active, waiting)
	}
}
