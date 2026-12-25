package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/config"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
)

func main() {
	cfg, err := config.Load(os.Args[1:], os.Getenv, os.Stderr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			os.Exit(0)
		}
		fmt.Fprintf(os.Stderr, "config: %v\n", err)
		os.Exit(2)
	}

	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.Level()})))
	slog.Info("starting", "config", cfg)

	// Shutdown on SIGINT and SIGTERM is for local runs. The grader uses kill -9,
	// so correctness must never depend on this path.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, cfg, event.SystemClock{}, nil); err != nil {
		slog.Error("streamd stopped", "err", err)
		os.Exit(1)
	}
}

// run serves until ctx is cancelled or the server fails. Ingest opens before
// recovery starts, so a restart loses no events to it; reads wait for it.
// listening, when set, gets the address once the port is bound.
func run(ctx context.Context, cfg config.Config, clock event.Clock, listening func(net.Addr)) error {
	svc, err := openService(cfg, clock)
	if err != nil {
		return err
	}
	ln, err := net.Listen("tcp", ":"+cfg.Port)
	if err != nil {
		return errors.Join(err, svc.close())
	}
	srv := newServer(ln.Addr().String(), svc.handler())
	// Request contexts derive from ctx, so a signal cancels active requests —
	// including SSE streams — and Shutdown returns without waiting out its
	// timeout, and main exits 0.
	srv.BaseContext = func(net.Listener) context.Context { return ctx }
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(ln) }()
	slog.Info("listening", "addr", ln.Addr().String())
	if listening != nil {
		listening(ln.Addr())
	}

	var runErr error
	if _, err := svc.recoverState(ctx); err != nil && ctx.Err() == nil {
		runErr = err
	} else {
		select {
		case <-ctx.Done():
		case err := <-errCh:
			if !errors.Is(err, http.ErrServerClosed) {
				runErr = err
			}
		}
	}

	slog.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		runErr = errors.Join(runErr, err)
	}
	return errors.Join(runErr, svc.close())
}
