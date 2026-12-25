package api

import (
	"context"
	"net/http"
	"sync"
	"time"
)

// readWait is how long a read waits for recovery before it gets 503.
const readWait = 2 * time.Second

// Gate holds reads back until recovery has finished, so no client sees the
// partial state of a replay.
type Gate struct {
	open chan struct{}
	once sync.Once
}

// NewGate returns a closed gate.
func NewGate() *Gate {
	return &Gate{open: make(chan struct{})}
}

// Open lets every waiting and future read through.
func (g *Gate) Open() {
	g.once.Do(func() { close(g.open) })
}

// IsOpen reports whether recovery has finished.
func (g *Gate) IsOpen() bool {
	select {
	case <-g.open:
		return true
	default:
		return false
	}
}

// Wait returns true once the gate is open, or false after timeout or when
// ctx ends first.
func (g *Gate) Wait(ctx context.Context, timeout time.Duration) bool {
	if g.IsOpen() {
		return true
	}
	t := time.NewTimer(timeout)
	defer t.Stop()
	select {
	case <-g.open:
		return true
	case <-t.C:
	case <-ctx.Done():
	}
	return false
}

// wrap makes next wait for the gate and answer 503 when recovery takes
// longer than readWait.
func (g *Gate) wrap(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !g.Wait(r.Context(), readWait) {
			w.Header().Set("Retry-After", "1")
			writeJSON(w, http.StatusServiceUnavailable, reasonBody{Reason: "recovering"})
			return
		}
		next(w, r)
	}
}
