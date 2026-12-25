package api

import (
	"context"
	"net/http"
	"testing"
	"time"
)

func TestReadsWaitForRecovery(t *testing.T) {
	state := NewState(0, nil)
	apply(state, heartbeat(0, now, now))
	gate := NewGate()
	mux := http.NewServeMux()
	Register(mux, state, fixedClock(now), gate)

	start := time.Now()
	rr := get(mux, "/devices/dev_0001/health")
	if rr.Code != http.StatusServiceUnavailable || rr.Header().Get("Retry-After") != "1" {
		t.Fatalf("before recovery: %d %q %s", rr.Code, rr.Header().Get("Retry-After"), rr.Body.Bytes())
	}
	if waited := time.Since(start); waited < readWait {
		t.Fatalf("gave up after %s", waited)
	}

	go func() {
		time.Sleep(50 * time.Millisecond)
		gate.Open()
	}()
	var body healthBody
	mustJSON(t, get(mux, "/devices/dev_0001/health"), http.StatusOK, &body)
	if body.LastHeartbeatTS == nil {
		t.Fatal("read after recovery missed the heartbeat")
	}
}

func TestGateWaitEndsWithContext(t *testing.T) {
	gate := NewGate()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if gate.Wait(ctx, time.Hour) || gate.IsOpen() {
		t.Fatal("closed gate let a cancelled wait through")
	}
	gate.Open()
	gate.Open()
	if !gate.Wait(context.Background(), 0) || !gate.IsOpen() {
		t.Fatal("open gate held a wait back")
	}
}
