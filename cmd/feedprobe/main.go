// Command feedprobe subscribes to the live alarm feed and reports whether any
// alarm was missed or delivered twice, plus the client-observed latency. Run
// it against streamd, or reconnect it with Last-Event-ID to prove resume has no
// gaps and no duplicates.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/obs"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/truth"
)

func main() {
	var (
		baseURL     = flag.String("url", "http://localhost:8080", "service base URL")
		room        = flag.String("room", "", "only this room")
		duration    = flag.Duration("duration", 0, "how long to run (0 = until interrupted)")
		resumeEvery = flag.Duration("resume-every", 0, "reconnect this often to exercise resume (0 = never)")
		after       = flag.Int64("after", -1, "start cursor alarm_id (-1 = live only)")
		truthPath   = flag.String("truth", "", "loadgen ground truth to check missing, extra and plan-to-client latency")
		reportPath  = flag.String("report", "", "write a JSON report including every observed alarm")
	)
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *duration)
		defer cancel()
	}

	s := &stats{latency: obs.Latency()}
	var cursor *int64
	if *after >= 0 {
		cursor = after
	}
	for {
		runCtx, cancel := context.WithCancel(ctx)
		if *resumeEvery > 0 {
			runCtx, cancel = context.WithTimeout(ctx, *resumeEvery)
		}
		var err error
		cursor, err = consume(runCtx, *baseURL, *room, cursor, s)
		cancel()
		if ctx.Err() != nil {
			break
		}
		if err != nil {
			fmt.Fprintf(os.Stderr, "stream ended: %v; reconnecting\n", err)
			time.Sleep(time.Second)
		}
	}

	gaps, gapsKnown := s.print(os.Stdout, *baseURL, *room)
	observations := s.observationsSnapshot()

	var tr *truthReport
	ok := true
	if *truthPath != "" {
		runData, err := truth.ReadFile(*truthPath)
		if err != nil {
			fmt.Fprintln(os.Stderr, "feedprobe: read truth:", err)
			os.Exit(1)
		}
		tr = analyzeTruth(observations, runData, *room)
		tr.print(os.Stdout)
		snap := s.snapshot()
		ok = tr.OK() && snap.dups == 0 && gaps == 0
	}
	if *reportPath != "" {
		if err := writeReport(*reportPath, *baseURL, *room, s.snapshot(), gaps, gapsKnown, tr, observations); err != nil {
			fmt.Fprintln(os.Stderr, "feedprobe: write report:", err)
			os.Exit(1)
		}
	}
	if !ok {
		os.Exit(1)
	}
}

// consume opens the stream, resumes from cursor when it is set, and feeds
// every alarm to s until ctx ends or the connection drops. It returns the last
// id the server sent, or cursor when it sent none.
func consume(ctx context.Context, baseURL, room string, cursor *int64, s *stats) (*int64, error) {
	u := baseURL + "/alarms/stream"
	if room != "" {
		u += "?room_id=" + room
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return cursor, err
	}
	req.Header.Set("Accept", "text/event-stream")
	if cursor != nil {
		req.Header.Set("Last-Event-ID", strconv.FormatInt(*cursor, 10))
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return cursor, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, resp.Body)
		return cursor, fmt.Errorf("GET %s: %s", u, resp.Status)
	}

	last := cursor
	err = scanSSE(resp.Body, func(id int64, data []byte) {
		// The opening frame has an id but no data: a cursor, not an alarm.
		if len(data) > 0 {
			s.record(id, data)
		}
		last = &id
	})
	return last, err
}

// scanSSE parses a server-sent event stream and calls fn for every event that
// carries an id or data. The server's keep-alive comments and retry lines are
// ignored. It stops and returns the read error when the stream ends.
func scanSSE(r io.Reader, fn func(id int64, data []byte)) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	var id int64
	var haveID bool
	var data []byte
	flush := func() {
		if !haveID && len(data) == 0 {
			return
		}
		fn(id, data)
		id, haveID, data = 0, false, nil
	}
	for sc.Scan() {
		line := sc.Text()
		switch {
		case line == "":
			flush()
		case strings.HasPrefix(line, "id:"):
			id, haveID = parseID(strings.TrimSpace(line[len("id:"):]))
		case strings.HasPrefix(line, "data:"):
			data = append(data, strings.TrimSpace(line[len("data:"):])...)
		}
	}
	err := sc.Err()
	if err == nil {
		flush()
	}
	return err
}

func parseID(s string) (int64, bool) {
	id, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, false
	}
	return id, true
}

// alarmObservation is one distinct alarm as the client saw it.
type alarmObservation struct {
	ID           int64  `json:"alarm_id"`
	EventID      string `json:"event_id"`
	ArrivedAt    int64  `json:"arrived_at"` // UnixNano, client wall clock
	ReceivedAtMs int64  `json:"received_at_ms,omitempty"`
}

// stats accumulates what the probe saw across reconnects.
type stats struct {
	mu           sync.Mutex
	total        int64
	firstID      int64
	lastID       int64
	have         bool
	dups         int64
	seen         map[int64]struct{}
	observations map[int64]alarmObservation
	latency      *obs.Histogram
}

func (s *stats) record(id int64, data []byte) {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.total++
	if s.seen == nil {
		s.seen = make(map[int64]struct{})
		s.observations = make(map[int64]alarmObservation)
	}
	obs := alarmObservation{ID: id, ArrivedAt: now.UnixNano()}
	var a struct {
		EventID    string `json:"event_id"`
		ReceivedAt string `json:"received_at"`
	}
	if json.Unmarshal(data, &a) == nil {
		obs.EventID = a.EventID
		if t, err := time.Parse(time.RFC3339Nano, a.ReceivedAt); err == nil {
			obs.ReceivedAtMs = t.UnixMilli()
			s.latency.Observe(now.Sub(t).Seconds())
		}
	}
	if _, dup := s.seen[id]; dup {
		s.dups++
	} else {
		s.seen[id] = struct{}{}
		s.observations[id] = obs
	}
	if !s.have {
		s.firstID, s.lastID, s.have = id, id, true
	} else {
		s.firstID = min(s.firstID, id)
		s.lastID = max(s.lastID, id)
	}
}

type probeSnapshot struct {
	total        int64
	firstID      int64
	lastID       int64
	have         bool
	dups         int64
	observations map[int64]alarmObservation
}

func (s *stats) snapshot() probeSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	return probeSnapshot{
		total: s.total, firstID: s.firstID, lastID: s.lastID, have: s.have, dups: s.dups,
		observations: copyObservations(s.observations),
	}
}

func (s *stats) observationsSnapshot() map[int64]alarmObservation {
	s.mu.Lock()
	defer s.mu.Unlock()
	return copyObservations(s.observations)
}

func copyObservations(in map[int64]alarmObservation) map[int64]alarmObservation {
	out := make(map[int64]alarmObservation, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func (s *stats) print(w io.Writer, baseURL, room string) (gaps int64, gapsKnown bool) {
	s.mu.Lock()
	total, first, last, dups, have := s.total, s.firstID, s.lastID, s.dups, s.have
	seen := make(map[int64]struct{}, len(s.seen))
	for id := range s.seen {
		seen[id] = struct{}{}
	}
	s.mu.Unlock()

	// A "gap" is an alarm the service holds between the first and last id the
	// probe received but never delivered. Alarm ids are WAL offsets, so they are
	// sparse (other events fill the offsets between alarms); the only way to
	// spot a missing alarm is to compare against the service's own alarm list.
	gaps, gapsKnown = 0, !have
	if have {
		if ids, ok := fetchAlarmIDs(baseURL, room, first, last); ok {
			gapsKnown = true
			for _, id := range ids {
				if _, got := seen[id]; !got {
					gaps++
				}
			}
		}
	}

	_, _ = fmt.Fprintf(w, "alarms=%d", total)
	if have {
		_, _ = fmt.Fprintf(w, " first_id=%d last_id=%d", first, last)
	}
	if gapsKnown {
		_, _ = fmt.Fprintf(w, " gaps=%d", gaps)
	} else {
		_, _ = fmt.Fprintf(w, " gaps=?")
	}
	_, _ = fmt.Fprintf(w, " dups=%d\n", dups)

	_, _ = fmt.Fprintf(w, "client latency  p50=%.3fs p95=%.3fs p99=%.3fs count=%d\n",
		s.latency.Quantile(0.50), s.latency.Quantile(0.95), s.latency.Quantile(0.99), s.latency.Count())

	if st, ok := fetchServerStats(baseURL); ok {
		_, _ = fmt.Fprintf(w, "server /stats   p50=%.3fs p95=%.3fs p99=%.3fs count=%d\n",
			st.Latency.P50, st.Latency.P95, st.Latency.P99, st.Latency.Count)
	}
	return gaps, gapsKnown
}

// fetchAlarmIDs returns the alarm ids in [firstID, lastID] from the service's
// alarm log, or ok=false when it cannot be reached or does not answer.
func fetchAlarmIDs(baseURL, room string, firstID, lastID int64) ([]int64, bool) {
	u := baseURL + "/alarms?after_id=" + strconv.FormatInt(firstID-1, 10)
	if room != "" {
		u += "&room_id=" + room
	}
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Get(u)
	if err != nil {
		return nil, false
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, false
	}
	var body struct {
		Alarms []struct {
			AlarmID int64 `json:"alarm_id"`
		} `json:"alarms"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return nil, false
	}
	var ids []int64
	for _, a := range body.Alarms {
		if a.AlarmID > lastID {
			break
		}
		ids = append(ids, a.AlarmID)
	}
	return ids, true
}

func fetchServerStats(baseURL string) (obs.FeedStats, bool) {
	var st obs.FeedStats
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get(baseURL + "/stats")
	if err != nil {
		return st, false
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return st, false
	}
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		return st, false
	}
	return st, true
}
