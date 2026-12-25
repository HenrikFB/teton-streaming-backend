package config

import (
	"io"
	"testing"
	"time"
)

func TestDefaults(t *testing.T) {
	cfg, err := Load(nil, emptyEnv, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Port != "8080" || cfg.DataDir != "./data" || cfg.FsyncMode != "interval" {
		t.Fatalf("identity defaults: %+v", cfg)
	}
	if cfg.FsyncInterval != 100*time.Millisecond || cfg.SegmentSize != 64<<20 {
		t.Fatalf("size defaults: %+v", cfg)
	}
	if cfg.LogRetention != 2*time.Hour || cfg.SnapshotInterval != 30*time.Second {
		t.Fatalf("interval defaults: %+v", cfg)
	}
	if cfg.FallDedupWindow != 0 || cfg.MaxBodyBytes != 4<<20 || cfg.LogLevel != "info" || cfg.Pprof {
		t.Fatalf("remaining defaults: %+v", cfg)
	}
}

func TestEnvThenFlag(t *testing.T) {
	env := map[string]string{"PORT": "9090", "FSYNC_MODE": "always", "PPROF": "true"}
	cfg, err := Load(nil, mapEnv(env), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Port != "9090" || cfg.FsyncMode != "always" || !cfg.Pprof {
		t.Fatalf("env not applied: %+v", cfg)
	}

	cfg, err = Load([]string{"--port", "7070", "--pprof", "false"}, mapEnv(env), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Port != "7070" || cfg.Pprof {
		t.Fatalf("flag did not override env: %+v", cfg)
	}
	if cfg.FsyncMode != "always" {
		t.Fatalf("unset flag should keep env: %+v", cfg)
	}
}

func TestRejectsUnknownMode(t *testing.T) {
	_, err := Load([]string{"--fsync-mode", "sometimes"}, emptyEnv, io.Discard)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestLogRetentionMinimum(t *testing.T) {
	if _, err := Load([]string{"--log-retention", "1h"}, emptyEnv, io.Discard); err == nil {
		t.Fatal("1h retention should be rejected; a full replay needs one hour plus margin")
	}
	if _, err := Load([]string{"--log-retention", "65m"}, emptyEnv, io.Discard); err != nil {
		t.Fatalf("65m should be accepted: %v", err)
	}
}

func TestByteSizes(t *testing.T) {
	got, err := parseByteSize("64MiB")
	if err != nil || got != 64<<20 {
		t.Fatalf("64MiB = %d, %v", got, err)
	}
	got, err = parseByteSize("4MiB")
	if err != nil || got != 4<<20 {
		t.Fatalf("4MiB = %d, %v", got, err)
	}
	if _, err = parseByteSize("nope"); err == nil {
		t.Fatal("expected error")
	}
}

func emptyEnv(string) string { return "" }

func mapEnv(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}
