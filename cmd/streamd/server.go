package main

import (
	"io"
	"net/http"
	"net/http/pprof"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/api"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/config"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/ingest"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/obs"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/wal"
)

// routes is what the handlers need. deadLetter may be nil, as in tests that
// do not look at rejected events.
type routes struct {
	cfg        config.Config
	clock      event.Clock
	log        wal.Log
	deadLetter ingest.DeadLetter
	state      *api.State
	gate       *api.Gate
	ingestGate *ingest.Gate
	runtime    func() api.RuntimeStats
	metrics    *obs.Metrics
}

func newMux(r routes) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", healthz)
	mux.HandleFunc("GET /readyz", readyz(r.gate))
	mux.Handle("POST /events", &ingest.Handler{
		Log:        r.log,
		DeadLetter: r.deadLetter,
		Clock:      r.clock,
		MaxBody:    r.cfg.MaxBodyBytes,
		Gate:       r.ingestGate,
		Metrics:    r.metrics,
	})
	if r.metrics != nil {
		// Metrics stay available during recovery so a scrape can see it happen.
		mux.Handle("GET /metrics", r.metrics.Handler())
	}
	if r.runtime != nil {
		api.Register(mux, r.state, r.clock, r.gate, r.runtime)
	} else {
		api.Register(mux, r.state, r.clock, r.gate)
	}
	if r.cfg.Pprof {
		mux.HandleFunc("/debug/pprof/", pprof.Index)
		mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	}
	return mux
}

// newServer leaves ReadTimeout unset: a global read timeout would also break
// keep-alive and long-lived SSE streams. A slow POST body is instead bounded
// per request by the ingest handler's read deadline, which only costs the
// stalled request its ingest slot.
func newServer(addr string, handler http.Handler) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
}

func healthz(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, "{\"status\":\"ok\"}\n")
}

// readyz answers 200 once recovery has finished and 503 until then.
func readyz(gate *api.Gate) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if !gate.IsOpen() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, "{\"status\":\"recovering\"}\n")
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "{\"status\":\"ready\"}\n")
	}
}
