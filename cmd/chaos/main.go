// Command chaos starts streamd, loadgen, and feedprobe as separate processes,
// kills streamd with SIGKILL at reproducible random times, and verifies what
// survived. It is a correctness test at a moderate rate, not a load test.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"syscall"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/oracle"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/truth"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/verify"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/wal"
)

type config struct {
	streamd     string
	loadgen     string
	feedprobe   string
	kills       int
	duration    time.Duration
	rate        float64
	devices     int
	workers     int
	seed        int64
	port        int
	dir         string
	keep        bool
	verifyLimit time.Duration
}

func main() {
	os.Exit(run())
}

func run() int {
	var cfg config
	fs := flag.NewFlagSet("chaos", flag.ContinueOnError)
	fs.StringVar(&cfg.streamd, "streamd", "./bin/streamd", "streamd binary")
	fs.StringVar(&cfg.loadgen, "loadgen", "./bin/loadgen", "loadgen binary")
	fs.StringVar(&cfg.feedprobe, "feedprobe", "./bin/feedprobe", "feedprobe binary")
	fs.IntVar(&cfg.kills, "kills", 20, "number of SIGKILLs")
	fs.DurationVar(&cfg.duration, "duration", 45*time.Second, "loadgen duration")
	fs.Float64Var(&cfg.rate, "rate", 500, "offered events/s")
	fs.IntVar(&cfg.devices, "devices", 200, "devices")
	fs.IntVar(&cfg.workers, "workers", 32, "loadgen workers")
	fs.Int64Var(&cfg.seed, "seed", 1, "kill and loadgen seed")
	fs.IntVar(&cfg.port, "port", 0, "port (0 picks a free one)")
	fs.StringVar(&cfg.dir, "dir", "", "work directory (default: a new temp dir)")
	fs.BoolVar(&cfg.keep, "keep", false, "keep the work directory after success")
	fs.DurationVar(&cfg.verifyLimit, "verify-timeout", 60*time.Second, "verification timeout")
	if err := fs.Parse(os.Args[1:]); err != nil {
		return 2
	}
	if err := cfg.validate(); err != nil {
		fmt.Fprintln(os.Stderr, "chaos:", err)
		return 2
	}
	if cfg.port == 0 {
		p, err := freePort()
		if err != nil {
			fmt.Fprintln(os.Stderr, "chaos:", err)
			return 1
		}
		cfg.port = p
	}
	dir := cfg.dir
	cleanupDir := false
	if dir == "" {
		var err error
		dir, err = os.MkdirTemp("", "streamd-chaos-*")
		if err != nil {
			fmt.Fprintln(os.Stderr, "chaos:", err)
			return 1
		}
		cleanupDir = !cfg.keep
	}
	if err := os.MkdirAll(filepath.Join(dir, "data"), 0o755); err != nil {
		fmt.Fprintln(os.Stderr, "chaos:", err)
		return 1
	}
	rep, err := runChaos(cfg, dir)
	if rep != nil {
		rep.print(os.Stdout)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "chaos:", err)
		fmt.Fprintf(os.Stderr, "work directory kept at %s\n", dir)
		return 1
	}
	if cleanupDir {
		_ = os.RemoveAll(dir)
	}
	return 0
}

func (c config) validate() error {
	if c.kills < 1 {
		return errors.New("kills must be at least 1")
	}
	if c.duration <= 0 {
		return errors.New("duration must be positive")
	}
	if min := time.Duration(c.kills)*500*time.Millisecond + 2*time.Second; c.duration < min {
		return fmt.Errorf("duration %s is too short for %d kills (need at least %s)", c.duration, c.kills, min)
	}
	if c.rate <= 0 || c.devices < 1 || c.workers < 1 || c.workers > c.devices {
		return errors.New("invalid rate, devices, or workers")
	}
	for _, path := range []string{c.streamd, c.loadgen, c.feedprobe} {
		if _, err := os.Stat(path); err != nil {
			return err
		}
	}
	return nil
}

func freePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	port := l.Addr().(*net.TCPAddr).Port
	return port, l.Close()
}

type child struct {
	name string
	cmd  *exec.Cmd
	done chan struct{}
	err  error
}

func startChild(name, path string, args []string, logPath string) (*child, error) {
	f, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	cmd := exec.Command(path, args...)
	cmd.Stdout = f
	cmd.Stderr = f
	if err := cmd.Start(); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("start %s: %w", name, err)
	}
	c := &child{name: name, cmd: cmd, done: make(chan struct{})}
	go func() {
		c.err = cmd.Wait()
		_ = f.Close()
		close(c.done)
	}()
	return c, nil
}

func (c *child) wait(timeout time.Duration) error {
	if c == nil {
		return nil
	}
	if timeout <= 0 {
		<-c.done
		return c.err
	}
	select {
	case <-c.done:
		return c.err
	case <-time.After(timeout):
		return fmt.Errorf("%s did not exit within %s", c.name, timeout)
	}
}

func (c *child) exited() bool {
	if c == nil {
		return true
	}
	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

func (c *child) signal(sig os.Signal) {
	if c != nil && !c.exited() {
		_ = c.cmd.Process.Signal(sig)
	}
}

func (c *child) kill() {
	if c != nil && !c.exited() {
		_ = c.cmd.Process.Kill()
	}
}

type report struct {
	Kills            int            `json:"kills"`
	Duration         string         `json:"duration"`
	Rate             float64        `json:"rate"`
	Devices          int            `json:"devices"`
	Seed             int64          `json:"seed"`
	AcceptedTruth    int            `json:"accepted_truth"`
	LogRecords       int            `json:"log_records"`
	MissingAccepted  int            `json:"missing_accepted"`
	MatchedAmbiguous int            `json:"matched_ambiguous"`
	Unexplained      int            `json:"unexplained_records"`
	ProbeDeliveries  int            `json:"probe_deliveries"`
	ProbeUnique      int            `json:"probe_unique"`
	ProbeDuplicates  int64          `json:"probe_duplicates"`
	ExpectedAlarms   int            `json:"expected_alarms"`
	AlarmsSeen       int            `json:"alarms_seen"`
	AlarmsMissing    int            `json:"alarms_missing"`
	AlarmsExtra      int            `json:"alarms_extra"`
	AlarmWrongID     int            `json:"alarms_wrong_id"`
	Verify           *verify.Report `json:"api"`
	Problems         []string       `json:"problems,omitempty"`
}

func (r *report) print(w *os.File) {
	b, _ := json.MarshalIndent(r, "", "  ")
	_, _ = fmt.Fprintln(w, string(b))
}

func runChaos(cfg config, dir string) (*report, error) {
	base := "http://127.0.0.1:" + strconv.Itoa(cfg.port)
	dataDir := filepath.Join(dir, "data")
	truthPath := filepath.Join(dir, "truth.jsonl")
	probeReport := filepath.Join(dir, "probe.json")
	serverLog := filepath.Join(dir, "streamd.log")
	loadLog := filepath.Join(dir, "loadgen.log")
	probeLog := filepath.Join(dir, "feedprobe.log")

	var server, probe, load *child
	defer func() {
		load.kill()
		probe.kill()
		server.kill()
	}()

	startServer := func() (*child, error) {
		args := []string{
			"-port", strconv.Itoa(cfg.port), "-data-dir", dataDir,
			"-snapshot-interval", "500ms", "-segment-size", "256KiB",
		}
		c, err := startChild("streamd", cfg.streamd, args, serverLog)
		if err != nil {
			return nil, err
		}
		if err := waitReady(base, 10*time.Second, c); err != nil {
			c.kill()
			_ = c.wait(time.Second)
			return nil, err
		}
		return c, nil
	}

	var err error
	server, err = startServer()
	if err != nil {
		return nil, err
	}
	probe, err = startChild("feedprobe", cfg.feedprobe, []string{"-url", base, "-report", probeReport}, probeLog)
	if err != nil {
		return nil, err
	}
	if err := waitSubscriber(base, 5*time.Second); err != nil {
		return nil, fmt.Errorf("feedprobe did not subscribe: %w", err)
	}

	loadArgs := []string{
		"run", "-url", base, "-scenario", "baseline",
		"-devices", strconv.Itoa(cfg.devices), "-rate", strconv.FormatFloat(cfg.rate, 'f', -1, 64),
		"-duration", cfg.duration.String(), "-workers", strconv.Itoa(cfg.workers),
		"-seed", strconv.FormatInt(cfg.seed, 10), "-truth", truthPath,
	}
	load, err = startChild("loadgen", cfg.loadgen, loadArgs, loadLog)
	if err != nil {
		return nil, err
	}
	start := time.Now()

	rep := &report{
		Kills: cfg.kills, Duration: cfg.duration.String(), Rate: cfg.rate,
		Devices: cfg.devices, Seed: cfg.seed,
	}
	rng := rand.New(rand.NewPCG(uint64(cfg.seed), 0x6368616f73))
	schedule := killSchedule(rng, cfg.duration, cfg.kills)
	for i, at := range schedule {
		if d := time.Until(start.Add(at)); d > 0 {
			time.Sleep(d)
		}
		if load.exited() {
			return rep, fmt.Errorf("loadgen exited before kill %d of %d", i+1, cfg.kills)
		}
		server.kill()
		_ = server.wait(5 * time.Second)
		server, err = startServer()
		if err != nil {
			return rep, fmt.Errorf("restart after kill %d: %w", i+1, err)
		}
		fmt.Printf("kill %d/%d at %s: restart ready\n", i+1, cfg.kills, time.Since(start).Round(time.Millisecond))
	}

	if err := load.wait(cfg.duration + 30*time.Second); err != nil {
		return rep, fmt.Errorf("loadgen: %w", err)
	}
	if server.exited() {
		return rep, errors.New("streamd exited unexpectedly after the last restart")
	}
	if err := waitLagZero(base, 15*time.Second); err != nil {
		return rep, err
	}
	// SSE has flushed by now; give the probe a moment to read the last lines.
	time.Sleep(250 * time.Millisecond)
	probe.signal(os.Interrupt)
	if err := probe.wait(5 * time.Second); err != nil {
		return rep, fmt.Errorf("feedprobe did not stop: %w", err)
	}
	probe = nil

	// Stop the service before reading the log so no handler can append while
	// the verifier walks the segments. The restart below also checks the clean
	// path through recovery.
	server.signal(syscall.SIGTERM)
	if err := server.wait(10 * time.Second); err != nil {
		server.kill()
		_ = server.wait(time.Second)
	}
	server = nil

	truthRun, err := truth.ReadFile(truthPath)
	if err != nil {
		return rep, err
	}
	records, err := wal.ReadDir(filepath.Join(dataDir, "wal"))
	if err != nil {
		return rep, fmt.Errorf("read final WAL: %w", err)
	}
	rep.LogRecords = len(records)
	logCheck, err := checkLog(truthRun, records)
	if err != nil {
		return rep, err
	}
	rep.AcceptedTruth = logCheck.accepted
	rep.MissingAccepted = logCheck.missing
	rep.MatchedAmbiguous = logCheck.ambiguousUsed
	rep.Unexplained = logCheck.unexplained
	if logCheck.missing > 0 || logCheck.unexplained > 0 {
		return rep, fmt.Errorf("WAL check failed: %d accepted events missing, %d log records unexplained", logCheck.missing, logCheck.unexplained)
	}
	feed, err := checkFeed(probeReport, records)
	if err != nil {
		return rep, err
	}
	rep.ProbeDeliveries = feed.deliveries
	rep.ProbeUnique = feed.unique
	rep.ProbeDuplicates = feed.duplicates
	rep.ExpectedAlarms = feed.expected
	rep.AlarmsSeen = feed.seen
	rep.AlarmsMissing = feed.missing
	rep.AlarmsExtra = feed.extra
	rep.AlarmWrongID = feed.wrong
	if feed.missing > 0 || feed.extra > 0 || feed.wrong > 0 || feed.duplicates > 0 {
		return rep, fmt.Errorf("feed check failed: missing=%d extra=%d wrong_id=%d duplicates=%d", feed.missing, feed.extra, feed.wrong, feed.duplicates)
	}

	server, err = startServer()
	if err != nil {
		return rep, fmt.Errorf("restart before API verification: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), cfg.verifyLimit)
	defer cancel()
	apiRep, err := verify.Verify(ctx, base, records, verify.Options{Wait: 5 * time.Second})
	rep.Verify = apiRep
	if err != nil {
		return rep, err
	}
	if !apiRep.OK() {
		return rep, errors.New("API does not match the oracle replayed from the WAL")
	}

	server.signal(syscall.SIGTERM)
	if err := server.wait(5 * time.Second); err != nil {
		server.kill()
		_ = server.wait(time.Second)
	}
	server = nil
	return rep, nil
}

func killSchedule(rng *rand.Rand, duration time.Duration, kills int) []time.Duration {
	warm := time.Second
	tail := time.Second
	window := duration - warm - tail
	if window < time.Duration(kills)*250*time.Millisecond {
		window = duration - time.Second
		warm = 0
	}
	slot := window / time.Duration(kills)
	out := make([]time.Duration, 0, kills)
	for i := 0; i < kills; i++ {
		frac := 0.2 + 0.6*rng.Float64()
		out = append(out, warm+slot*time.Duration(i)+time.Duration(frac*float64(slot)))
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func waitReady(base string, timeout time.Duration, c *child) error {
	client := &http.Client{Timeout: 300 * time.Millisecond}
	deadline := time.Now().Add(timeout)
	for {
		if c.exited() {
			return fmt.Errorf("streamd exited during startup")
		}
		resp, err := client.Get(base + "/readyz")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("streamd not ready within %s", timeout)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func waitSubscriber(base string, timeout time.Duration) error {
	client := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(timeout)
	for {
		resp, err := client.Get(base + "/stats")
		if err == nil {
			var body struct {
				Subscribers int64 `json:"sse_subscribers"`
			}
			decErr := json.NewDecoder(resp.Body).Decode(&body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK && decErr == nil && body.Subscribers > 0 {
				return nil
			}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("no SSE subscriber after %s", timeout)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func waitLagZero(base string, timeout time.Duration) error {
	client := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(timeout)
	last := "no response"
	for {
		resp, err := client.Get(base + "/stats")
		if err == nil {
			var body struct {
				Runtime *struct {
					Lag map[string]int64 `json:"consumer_lag_records"`
				} `json:"runtime"`
			}
			decErr := json.NewDecoder(resp.Body).Decode(&body)
			_ = resp.Body.Close()
			if decErr == nil && body.Runtime != nil && len(body.Runtime.Lag) > 0 {
				ok := true
				for k, v := range body.Runtime.Lag {
					if v != 0 {
						ok = false
						last = fmt.Sprintf("%s lag %d", k, v)
					}
				}
				if ok {
					return nil
				}
			} else {
				last = fmt.Sprintf("unusable /stats: %v %v", resp.Status, decErr)
			}
		} else {
			last = err.Error()
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("consumer lag did not drain: %s", last)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

type logReport struct {
	accepted      int
	missing       int
	ambiguousUsed int
	unexplained   int
}

func checkLog(run *truth.Run, records []wal.Record) (logReport, error) {
	var out logReport
	byOffset := make(map[int64]wal.Record, len(records))
	for _, rec := range records {
		byOffset[rec.Offset] = rec
	}
	acceptedOffsets := make(map[int64]struct{})
	ambiguous := make(map[string]int)
	for _, a := range run.Attempts {
		switch a.Outcome {
		case truth.Accepted:
			out.accepted++
			if a.Offset == nil {
				return out, fmt.Errorf("accepted attempt %d has no WAL offset", a.AttemptID)
			}
			rec, ok := byOffset[*a.Offset]
			if !ok {
				out.missing++
				continue
			}
			want, err := a.EventIdentity()
			if err != nil {
				return out, err
			}
			got, err := truth.EventIdentity(rec.Event)
			if err != nil {
				return out, err
			}
			if want != got {
				out.missing++
				continue
			}
			acceptedOffsets[*a.Offset] = struct{}{}
		case truth.Ambiguous:
			id, err := a.EventIdentity()
			if err != nil {
				return out, err
			}
			ambiguous[id]++
		}
	}
	for off, rec := range byOffset {
		if _, ok := acceptedOffsets[off]; ok {
			continue
		}
		id, err := truth.EventIdentity(rec.Event)
		if err != nil {
			return out, err
		}
		if ambiguous[id] > 0 {
			ambiguous[id]--
			out.ambiguousUsed++
			continue
		}
		out.unexplained++
	}
	return out, nil
}

type probeFile struct {
	Deliveries   int   `json:"deliveries"`
	Unique       int   `json:"unique"`
	Duplicates   int64 `json:"duplicates"`
	Observations []struct {
		AlarmID int64  `json:"alarm_id"`
		EventID string `json:"event_id"`
	} `json:"observations"`
}

type feedReport struct {
	deliveries int
	unique     int
	duplicates int64
	expected   int
	seen       int
	missing    int
	extra      int
	wrong      int
}

func checkFeed(path string, records []wal.Record) (feedReport, error) {
	var out feedReport
	b, err := os.ReadFile(path)
	if err != nil {
		return out, fmt.Errorf("read probe report: %w", err)
	}
	var pf probeFile
	if err := json.Unmarshal(b, &pf); err != nil {
		return out, fmt.Errorf("parse probe report: %w", err)
	}
	out.deliveries, out.unique, out.duplicates = pf.Deliveries, pf.Unique, pf.Duplicates
	want := oracle.Alarms(records, 0)
	out.expected = len(want)
	byID := make(map[int64]oracle.Alarm, len(want))
	for _, a := range want {
		byID[a.ID] = a
	}
	seen := make(map[int64]bool)
	for _, ob := range pf.Observations {
		exp, ok := byID[ob.AlarmID]
		if !ok {
			out.extra++
			continue
		}
		if seen[ob.AlarmID] {
			out.extra++
			continue
		}
		seen[ob.AlarmID] = true
		if exp.EventID != ob.EventID {
			out.wrong++
		}
	}
	out.seen = len(seen)
	for id := range byID {
		if !seen[id] {
			out.missing++
		}
	}
	return out, nil
}
