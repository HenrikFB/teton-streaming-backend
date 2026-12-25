// Package config loads the process configuration from flags and environment variables.
// A flag wins over an environment variable, which wins over the default in section 5.8.
package config

import (
	"flag"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"time"
)

// minLogRetention is the shortest retention that still lets a full replay
// rebuild every aggregate window: one hour plus the occupancy margin.
const minLogRetention = time.Hour + 5*time.Minute

// Config is the effective configuration logged at startup.
type Config struct {
	Port              string
	DataDir           string
	FsyncMode         string
	FsyncInterval     time.Duration
	SegmentSize       int64
	LogRetention      time.Duration
	SnapshotInterval  time.Duration
	FallDedupWindow   time.Duration
	MaxBodyBytes      int64
	IngestConcurrency int
	LogLevel          string
	Pprof             bool
}

// LogValue renders durations and byte sizes as the strings operators set them with.
func (c Config) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("port", c.Port),
		slog.String("data_dir", c.DataDir),
		slog.String("fsync_mode", c.FsyncMode),
		slog.String("fsync_interval", c.FsyncInterval.String()),
		slog.String("segment_size", formatBytes(c.SegmentSize)),
		slog.String("log_retention", c.LogRetention.String()),
		slog.String("snapshot_interval", c.SnapshotInterval.String()),
		slog.String("fall_dedup_window", c.FallDedupWindow.String()),
		slog.String("max_body_bytes", formatBytes(c.MaxBodyBytes)),
		slog.Int("ingest_concurrency", c.IngestConcurrency),
		slog.String("log_level", c.LogLevel),
		slog.Bool("pprof", c.Pprof),
	)
}

// Level is the slog level for LogLevel.
func (c Config) Level() slog.Level {
	level, err := parseLevel(c.LogLevel)
	if err != nil {
		return slog.LevelInfo
	}
	return level
}

// Load reads configuration from args and getenv.
// An empty flag falls through to the environment variable, then to the default.
func Load(args []string, getenv func(string) string, errOut io.Writer) (Config, error) {
	if getenv == nil {
		getenv = func(string) string { return "" }
	}
	if errOut == nil {
		errOut = io.Discard
	}

	fs := flag.NewFlagSet("streamd", flag.ContinueOnError)
	fs.SetOutput(errOut)
	port := fs.String("port", "", "HTTP port (env PORT)")
	dataDir := fs.String("data-dir", "", "state directory (env DATA_DIR)")
	fsyncMode := fs.String("fsync-mode", "", "interval or always (env FSYNC_MODE)")
	fsyncInterval := fs.String("fsync-interval", "", "time between fsyncs in interval mode (env FSYNC_INTERVAL)")
	segmentSize := fs.String("segment-size", "", "WAL segment size (env SEGMENT_SIZE)")
	logRetention := fs.String("log-retention", "", "minimum age of a deleted segment (env LOG_RETENTION)")
	snapshotInterval := fs.String("snapshot-interval", "", "time between snapshots (env SNAPSHOT_INTERVAL)")
	fallDedupWindow := fs.String("fall-dedup-window", "", "fall dedup window; 0s is an exact key (env FALL_DEDUP_WINDOW)")
	maxBody := fs.String("max-body-bytes", "", "maximum request body (env MAX_BODY_BYTES)")
	ingestConcurrency := fs.String("ingest-concurrency", "", "maximum concurrent POST /events requests (env INGEST_CONCURRENCY)")
	logLevel := fs.String("log-level", "", "debug, info, warn, or error (env LOG_LEVEL)")
	pprof := fs.String("pprof", "", "enable /debug/pprof/ (env PPROF)")

	if err := fs.Parse(args); err != nil {
		return Config{}, err
	}

	cfg := Config{
		Port:      pick(*port, getenv("PORT"), "8080"),
		DataDir:   pick(*dataDir, getenv("DATA_DIR"), "./data"),
		FsyncMode: strings.ToLower(pick(*fsyncMode, getenv("FSYNC_MODE"), "interval")),
		LogLevel:  strings.ToLower(pick(*logLevel, getenv("LOG_LEVEL"), "info")),
	}

	var err error
	if cfg.FsyncInterval, err = time.ParseDuration(pick(*fsyncInterval, getenv("FSYNC_INTERVAL"), "100ms")); err != nil {
		return Config{}, fmt.Errorf("fsync interval: %w", err)
	}
	if cfg.SegmentSize, err = parseByteSize(pick(*segmentSize, getenv("SEGMENT_SIZE"), "64MiB")); err != nil {
		return Config{}, fmt.Errorf("segment size: %w", err)
	}
	if cfg.LogRetention, err = time.ParseDuration(pick(*logRetention, getenv("LOG_RETENTION"), "2h")); err != nil {
		return Config{}, fmt.Errorf("log retention: %w", err)
	}
	if cfg.SnapshotInterval, err = time.ParseDuration(pick(*snapshotInterval, getenv("SNAPSHOT_INTERVAL"), "30s")); err != nil {
		return Config{}, fmt.Errorf("snapshot interval: %w", err)
	}
	if cfg.FallDedupWindow, err = time.ParseDuration(pick(*fallDedupWindow, getenv("FALL_DEDUP_WINDOW"), "0s")); err != nil {
		return Config{}, fmt.Errorf("fall dedup window: %w", err)
	}
	if cfg.MaxBodyBytes, err = parseByteSize(pick(*maxBody, getenv("MAX_BODY_BYTES"), "4MiB")); err != nil {
		return Config{}, fmt.Errorf("max body bytes: %w", err)
	}
	concurrency := pick(*ingestConcurrency, getenv("INGEST_CONCURRENCY"), "256")
	if cfg.IngestConcurrency, err = strconv.Atoi(concurrency); err != nil {
		return Config{}, fmt.Errorf("ingest concurrency: %w", err)
	}
	if cfg.Pprof, err = parseBool(pick(*pprof, getenv("PPROF"), "false")); err != nil {
		return Config{}, fmt.Errorf("pprof: %w", err)
	}

	if err := cfg.validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func (c Config) validate() error {
	n, err := strconv.Atoi(c.Port)
	if err != nil || n < 0 || n > 65535 {
		return fmt.Errorf("port %q is not in 0..65535", c.Port)
	}
	switch c.FsyncMode {
	case "interval", "always":
	default:
		return fmt.Errorf("fsync mode %q must be interval or always", c.FsyncMode)
	}
	if c.FsyncInterval <= 0 {
		return fmt.Errorf("fsync interval must be positive")
	}
	if c.SegmentSize <= 0 {
		return fmt.Errorf("segment size must be positive")
	}
	if c.LogRetention < minLogRetention {
		return fmt.Errorf("log retention must be at least %s", minLogRetention)
	}
	if c.SnapshotInterval <= 0 {
		return fmt.Errorf("snapshot interval must be positive")
	}
	if c.FallDedupWindow < 0 {
		return fmt.Errorf("fall dedup window must not be negative")
	}
	if c.MaxBodyBytes <= 0 {
		return fmt.Errorf("max body bytes must be positive")
	}
	if c.IngestConcurrency <= 0 {
		return fmt.Errorf("ingest concurrency must be positive")
	}
	if c.DataDir == "" {
		return fmt.Errorf("data dir must not be empty")
	}
	if _, err := parseLevel(c.LogLevel); err != nil {
		return err
	}
	return nil
}

func pick(flagValue, envValue, fallback string) string {
	if flagValue != "" {
		return flagValue
	}
	if envValue != "" {
		return envValue
	}
	return fallback
}

func parseLevel(s string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("log level %q must be debug, info, warn, or error", s)
	}
}

func parseBool(s string) (bool, error) {
	v, err := strconv.ParseBool(strings.TrimSpace(s))
	if err != nil {
		return false, fmt.Errorf("%q is not a boolean", s)
	}
	return v, nil
}

func parseByteSize(s string) (int64, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, fmt.Errorf("empty size")
	}
	units := []struct {
		suffix string
		mul    int64
	}{
		{"GiB", 1 << 30},
		{"MiB", 1 << 20},
		{"KiB", 1 << 10},
		{"GB", 1000 * 1000 * 1000},
		{"MB", 1000 * 1000},
		{"KB", 1000},
		{"B", 1},
	}
	upper := strings.ToUpper(s)
	for _, u := range units {
		suf := strings.ToUpper(u.suffix)
		if strings.HasSuffix(upper, suf) && len(upper) > len(suf) {
			n, err := strconv.ParseInt(strings.TrimSpace(upper[:len(upper)-len(suf)]), 10, 64)
			if err != nil {
				return 0, fmt.Errorf("size %q: %w", s, err)
			}
			if n < 0 {
				return 0, fmt.Errorf("size %q is negative", s)
			}
			return n * u.mul, nil
		}
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("size %q: %w", s, err)
	}
	if n < 0 {
		return 0, fmt.Errorf("size %q is negative", s)
	}
	return n, nil
}

func formatBytes(n int64) string {
	const (
		ki = 1 << 10
		mi = 1 << 20
		gi = 1 << 30
	)
	switch {
	case n%gi == 0 && n >= gi:
		return strconv.FormatInt(n/gi, 10) + "GiB"
	case n%mi == 0 && n >= mi:
		return strconv.FormatInt(n/mi, 10) + "MiB"
	case n%ki == 0 && n >= ki:
		return strconv.FormatInt(n/ki, 10) + "KiB"
	default:
		return strconv.FormatInt(n, 10)
	}
}
