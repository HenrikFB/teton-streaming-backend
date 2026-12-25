// Command loadgen is the planned-rate load generator and its verifier.
//
//	loadgen run    -url http://localhost:8080 -rate 50000 -duration 30s -truth run.jsonl
//	loadgen verify -url http://localhost:8080 -truth run.jsonl
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"runtime/pprof"
	"strings"
	"syscall"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/loadgen"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/truth"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/verify"
)

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	if len(args) == 0 {
		usage()
		return 2
	}
	switch args[0] {
	case "run":
		return runLoad(args[1:])
	case "verify":
		return runVerify(args[1:])
	case "-h", "--help", "help":
		usage()
		return 0
	default:
		fmt.Fprintf(os.Stderr, "loadgen: unknown command %q\n", args[0])
		usage()
		return 2
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `usage: loadgen run [flags] | loadgen verify [flags]

run flags:
  -url URL                 service base URL (default http://localhost:8080)
  -scenario NAME           baseline, burst, offline, or adversarial
  -devices N               number of devices (default 5000)
  -rate N                  offered events/s across all devices (default 5000)
  -duration D              run length (default 60s)
  -workers N               concurrent workers (default 128, capped at devices)
  -batch N                 events per request; 1 is one event per request
  -seed N                  PRNG seed (default 1)
  -truth FILE              ground truth output (default truth.jsonl)
  -burst-at D,D...          burst start offsets
  -burst-for D             burst length (default 30s)
  -burst-multiplier N      rate multiplier during bursts (default 10)
  -offline-fraction F      share of devices offline once (default 0.2 for offline/adversarial)
  -offline-at D            offline start (default 30s)
  -offline-for D           offline length (default 60s)
  -skew D                  maximum fixed per-device clock skew
  -timeout D               per-request timeout (default 5s)
  -max-pending N           per-worker generated-but-unsent limit
  -json                    print the summary as one JSON line
  -cpuprofile FILE         write a CPU profile for the loadgen process
  -memprofile FILE         write an allocation profile at exit

verify flags:
  -url URL, -truth FILE, -dedup-window D, -wait D, -skip-health,
  -skip-occupancy, -allow-nonaccepted
`)
}

func runLoad(args []string) int {
	fs := flag.NewFlagSet("loadgen run", flag.ContinueOnError)
	var (
		url         = fs.String("url", "http://localhost:8080", "service base URL")
		scenario    = fs.String("scenario", "baseline", "baseline, burst, offline, or adversarial")
		devices     = fs.Int("devices", 5000, "number of devices")
		rate        = fs.Float64("rate", 5000, "offered events per second")
		duration    = fs.Duration("duration", 60*time.Second, "run length")
		workers     = fs.Int("workers", 0, "concurrent workers (0 = default)")
		batch       = fs.Int("batch", 1, "events per request")
		seed        = fs.Int64("seed", 1, "PRNG seed")
		truthPath   = fs.String("truth", "truth.jsonl", "ground truth output")
		burstAt     = fs.String("burst-at", "", "comma-separated burst start offsets")
		burstFor    = fs.Duration("burst-for", 30*time.Second, "burst length")
		burstMult   = fs.Float64("burst-multiplier", 10, "burst rate multiplier")
		offlineFrac = fs.Float64("offline-fraction", 0, "share of devices offline")
		offlineAt   = fs.Duration("offline-at", 30*time.Second, "offline start")
		offlineFor  = fs.Duration("offline-for", 60*time.Second, "offline length")
		skew        = fs.Duration("skew", 0, "maximum fixed clock skew per device")
		timeout     = fs.Duration("timeout", 5*time.Second, "per-request timeout")
		maxPending  = fs.Int("max-pending", 100_000, "per-worker pending limit")
		jsonOut     = fs.Bool("json", false, "print JSON")
		cpuProfile  = fs.String("cpuprofile", "", "write CPU profile")
		memProfile  = fs.String("memprofile", "", "write allocation profile")
	)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	visited := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) { visited[f.Name] = true })

	preset := presetFor(*scenario, *duration)
	cfg := loadgen.Config{
		URL: *url, Scenario: *scenario, Devices: *devices, Rate: *rate, Duration: *duration,
		Workers: *workers, Seed: *seed, Batch: *batch, TruthPath: *truthPath,
		OfflineFraction: *offlineFrac, OfflineAt: *offlineAt, OfflineFor: *offlineFor,
		Skew: *skew, RequestTimeout: *timeout, MaxPending: *maxPending,
	}
	if !visited["offline-fraction"] {
		cfg.OfflineFraction = preset.offlineFraction
	}
	if !visited["offline-at"] {
		cfg.OfflineAt = preset.offlineAt
	}
	if !visited["offline-for"] {
		cfg.OfflineFor = preset.offlineFor
	}
	if !visited["skew"] {
		cfg.Skew = preset.skew
	}
	if visited["burst-at"] {
		starts, err := parseStarts(*burstAt)
		if err != nil {
			fmt.Fprintln(os.Stderr, "loadgen:", err)
			return 2
		}
		for _, s := range starts {
			cfg.Bursts = append(cfg.Bursts, loadgen.Burst{Start: s, Duration: *burstFor, Multiplier: *burstMult})
		}
	} else {
		for _, b := range preset.bursts {
			b.Duration = minDuration(b.Duration, *burstFor)
			b.Multiplier = *burstMult
			cfg.Bursts = append(cfg.Bursts, b)
		}
	}
	if cfg.OfflineFor == 0 || cfg.OfflineFraction == 0 {
		// No offline phase; leave the start harmless.
		cfg.OfflineAt = 0
	}

	if *cpuProfile != "" {
		f, err := os.Create(*cpuProfile)
		if err != nil {
			fmt.Fprintln(os.Stderr, "loadgen:", err)
			return 2
		}
		if err := pprof.StartCPUProfile(f); err != nil {
			_ = f.Close()
			fmt.Fprintln(os.Stderr, "loadgen:", err)
			return 2
		}
		defer func() {
			pprof.StopCPUProfile()
			_ = f.Close()
		}()
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	sum, err := loadgen.Run(ctx, cfg)
	if *memProfile != "" {
		if f, ferr := os.Create(*memProfile); ferr == nil {
			_ = pprof.WriteHeapProfile(f)
			_ = f.Close()
		}
	}
	if sum != nil {
		if *jsonOut {
			fmt.Println(sum.JSON())
		} else {
			fmt.Print(sum.Human())
		}
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "loadgen:", err)
		return 1
	}
	return 0
}

type scenarioPreset struct {
	bursts          []loadgen.Burst
	offlineFraction float64
	offlineAt       time.Duration
	offlineFor      time.Duration
	skew            time.Duration
}

func presetFor(name string, duration time.Duration) scenarioPreset {
	burstLen := minDuration(30*time.Second, duration/6)
	bursts := []loadgen.Burst{
		{Start: duration / 3, Duration: burstLen, Multiplier: 10},
		{Start: 2 * duration / 3, Duration: burstLen, Multiplier: 10},
	}
	offline := scenarioPreset{offlineFraction: 0.2, offlineAt: 30 * time.Second, offlineFor: 60 * time.Second}
	switch name {
	case "burst":
		return scenarioPreset{bursts: bursts}
	case "offline":
		return offline
	case "adversarial":
		offline.bursts = bursts
		offline.skew = 30 * time.Second
		return offline
	default:
		return scenarioPreset{}
	}
}

func parseStarts(s string) ([]time.Duration, error) {
	if strings.TrimSpace(s) == "" {
		return nil, errors.New("-burst-at needs at least one offset")
	}
	parts := strings.Split(s, ",")
	out := make([]time.Duration, 0, len(parts))
	for _, p := range parts {
		d, err := time.ParseDuration(strings.TrimSpace(p))
		if err != nil {
			return nil, fmt.Errorf("burst offset %q: %w", p, err)
		}
		out = append(out, d)
	}
	return out, nil
}

func minDuration(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}

func runVerify(args []string) int {
	fs := flag.NewFlagSet("loadgen verify", flag.ContinueOnError)
	var (
		url          = fs.String("url", "http://localhost:8080", "service base URL")
		truthPath    = fs.String("truth", "truth.jsonl", "ground truth file")
		dedupWindow  = fs.Duration("dedup-window", 0, "server fall dedup window")
		wait         = fs.Duration("wait", 10*time.Second, "wait for consumer lag to drain")
		skipHealth   = fs.Bool("skip-health", false, "skip health checks")
		skipOcc      = fs.Bool("skip-occupancy", false, "skip occupancy checks")
		allowPartial = fs.Bool("allow-nonaccepted", false, "do not fail when attempts were rejected, failed, or ambiguous")
	)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	runData, err := truth.ReadFile(*truthPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "loadgen verify:", err)
		return 1
	}
	counts := runData.Counts()
	accepted := counts[truth.Accepted]
	attempted := len(runData.Attempts)
	fmt.Printf("truth attempts=%d accepted=%d rejected=%d failed=%d ambiguous=%d\n",
		attempted, accepted, counts[truth.Rejected], counts[truth.Failed], counts[truth.Ambiguous])
	if !*allowPartial && accepted != attempted {
		fmt.Fprintln(os.Stderr, "loadgen verify: not every attempt was accepted; refusing to call this a valid run")
		return 1
	}
	records, err := runData.AcceptedRecords()
	if err != nil {
		fmt.Fprintln(os.Stderr, "loadgen verify:", err)
		return 1
	}
	truth.SortAcceptedByOffset(records)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	rep, err := verify.Verify(ctx, *url, records, verify.Options{
		DedupWindow: *dedupWindow, Wait: *wait, SkipHealth: *skipHealth, SkipOcc: *skipOcc,
	})
	if rep != nil {
		fmt.Print(rep.Human())
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "loadgen verify:", err)
		return 1
	}
	if !rep.OK() {
		return 1
	}
	fmt.Println("verification passed")
	return 0
}
