package ingest

import (
	"context"
	"net/http"
	"sync/atomic"
)

// Gate bounds how many ingest requests read bodies, parse, and append at the
// same time. A request that finds all slots taken waits; it is never rejected
// because of load. Waiting happens before the body is read, so a waiter costs
// a goroutine and a connection, not a request buffer.
type Gate struct {
	limit   int
	tokens  chan struct{}
	active  atomic.Int64
	waiting atomic.Int64
}

// NewGate returns a gate with limit concurrent slots.
func NewGate(limit int) *Gate {
	if limit < 1 {
		limit = 1
	}
	return &Gate{limit: limit, tokens: make(chan struct{}, limit)}
}

// Acquire waits for a slot. It returns ctx.Err() when the client goes away
// while waiting. A caller that gets nil must call Release.
func (g *Gate) Acquire(ctx context.Context) error {
	g.waiting.Add(1)
	defer g.waiting.Add(-1)
	select {
	case g.tokens <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-g.tokens
			return err
		}
		g.active.Add(1)
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Release returns a slot to the gate.
func (g *Gate) Release() {
	g.active.Add(-1)
	<-g.tokens
}

// Stats returns the limit, the number of requests inside the gate, and the
// number waiting for a slot.
func (g *Gate) Stats() (limit int, active, waiting int64) {
	return g.limit, g.active.Load(), g.waiting.Load()
}

// releaseWriter frees the ingest slot when the handler commits to a response,
// before the response body can block on a slow client. The deferred release
// in the handler covers paths that return without writing.
type releaseWriter struct {
	http.ResponseWriter
	release func()
	done    *bool
}

func (w *releaseWriter) WriteHeader(status int) {
	w.releaseOnce()
	w.ResponseWriter.WriteHeader(status)
}

func (w *releaseWriter) Write(p []byte) (int, error) {
	w.releaseOnce()
	return w.ResponseWriter.Write(p)
}

func (w *releaseWriter) releaseOnce() {
	if !*w.done {
		*w.done = true
		w.release()
	}
}

// Unwrap lets http.ResponseController reach the underlying writer.
func (w *releaseWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
