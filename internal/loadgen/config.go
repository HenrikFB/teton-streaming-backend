// Package loadgen drives streamd at a planned rate and records what actually
// happened to every event it attempted. The schedule is open loop: planned
// send times never move because a request is slow, so the load generator's own
// lateness cannot hide server latency.
package loadgen

import (
	"errors"
	"fmt"
	"time"
)

// Burst multiplies the base rate for a window starting at Start after the run
// begins.
type Burst struct {
	Start      time.Duration
	Duration   time.Duration
	Multiplier float64
}

// Config describes one run. The scenario name is metadata; Bursts, Offline,
// and Skew carry the behaviour.
type Config struct {
	URL      string
	Scenario string
	RunID    string
	Devices  int
	Rate     float64
	Duration time.Duration
	Workers  int
	Seed     int64
	Batch    int
	Bursts   []Burst

	OfflineFraction float64
	OfflineAt       time.Duration
	OfflineFor      time.Duration
	Skew            time.Duration

	RequestTimeout time.Duration
	// DrainWait bounds how long Run waits, after the last response, for both
	// consumers to report zero lag.
	DrainWait      time.Duration
	StatsInterval  time.Duration
	DisableMonitor bool
	TruthPath      string
	// MaxPending bounds one worker's generated-but-unsent events. Reaching it
	// means the generator itself cannot keep up, not that the server is slow.
	MaxPending int
}

// Defaults fills values that have a natural default and returns the config.
func (c Config) Defaults() Config {
	if c.Workers == 0 {
		c.Workers = 128
		if c.Devices > 0 && c.Workers > c.Devices {
			c.Workers = c.Devices
		}
	}
	if c.Batch == 0 {
		c.Batch = 1
	}
	if c.RequestTimeout == 0 {
		c.RequestTimeout = 5 * time.Second
	}
	if c.DrainWait == 0 {
		c.DrainWait = 5 * time.Second
	}
	if c.StatsInterval == 0 {
		c.StatsInterval = 50 * time.Millisecond
	}
	if c.MaxPending == 0 {
		c.MaxPending = 100_000
	}
	if c.RunID == "" {
		c.RunID = time.Now().UTC().Format("20060102T150405.000000000Z")
	}
	return c
}

// Validate checks the settings before any goroutine starts.
func (c Config) Validate() error {
	switch {
	case c.URL == "":
		return errors.New("target URL is required")
	case c.Scenario != "" && c.Scenario != "baseline" && c.Scenario != "burst" && c.Scenario != "offline" && c.Scenario != "adversarial":
		return fmt.Errorf("unknown scenario %q", c.Scenario)
	case c.Devices < 1:
		return errors.New("devices must be at least 1")
	case c.Rate <= 0:
		return errors.New("rate must be positive")
	case c.Duration <= 0:
		return errors.New("duration must be positive")
	case c.Workers < 1:
		return errors.New("workers must be at least 1")
	case c.Workers > c.Devices:
		return fmt.Errorf("workers %d exceeds devices %d", c.Workers, c.Devices)
	case c.Batch < 1:
		return errors.New("batch must be at least 1")
	case c.OfflineFraction < 0 || c.OfflineFraction > 1:
		return errors.New("offline fraction must be in 0..1")
	case c.OfflineFor < 0:
		return errors.New("offline duration must not be negative")
	case c.OfflineAt < 0:
		return errors.New("offline start must not be negative")
	case c.Skew < 0:
		return errors.New("clock skew must not be negative")
	case c.RequestTimeout <= 0:
		return errors.New("request timeout must be positive")
	case c.MaxPending < 1:
		return errors.New("max pending must be positive")
	}
	for i, b := range c.Bursts {
		if b.Start < 0 {
			return fmt.Errorf("burst %d: start must not be negative", i)
		}
		if b.Duration <= 0 {
			return fmt.Errorf("burst %d: duration must be positive", i)
		}
		if b.Multiplier <= 0 {
			return fmt.Errorf("burst %d: multiplier must be positive", i)
		}
	}
	return nil
}

// NewTimeline is a convenience for callers with a validated Config.
func (c Config) NewTimeline() *Timeline {
	return NewTimeline(c.Rate, c.Duration, c.Bursts)
}
