package main

import (
	"bufio"
	"context"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/config"
)

// TestGracefulShutdownWithLiveStream cancels the run context while an SSE
// client is connected. The signal must cancel the active stream request, so
// Shutdown returns without waiting out its 10 s timeout and run returns nil
// (main then exits 0) instead of context deadline exceeded.
func TestGracefulShutdownWithLiveStream(t *testing.T) {
	dir := t.TempDir()
	cfg, err := config.Load([]string{"-data-dir", dir, "-port", "0", "-snapshot-interval", "200ms"}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	addrCh := make(chan string, 1)
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, cfg, fixedClock(exitNow), func(a net.Addr) {
			addrCh <- a.String()
		})
	}()
	url := "http://" + <-addrCh

	deadline := time.Now().Add(10 * time.Second)
	for {
		resp, err := http.Get(url + "/readyz")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("service not ready")
		}
		time.Sleep(20 * time.Millisecond)
	}

	resp, err := http.Get(url + "/alarms/stream")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	br := bufio.NewReader(resp.Body)
	if line, err := br.ReadString('\n'); err != nil || strings.TrimSpace(line) != "retry: 1000" {
		t.Fatalf("retry line %q (err %v)", line, err)
	}
	for range 2 { // the id line and the blank line that ends the frame
		if _, err := br.ReadString('\n'); err != nil {
			t.Fatal(err)
		}
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run returned %v, want nil after signal with a live stream", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("run did not return within 3 s of cancel while a stream was connected")
	}
}
