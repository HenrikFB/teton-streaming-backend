// Package verify compares a service's read API with the oracle replayed from
// an accepted event set. It is shared by loadgen verification and chaos.
package verify

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/oracle"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/wal"
)

// Options selects which checks to run and how long to wait for consumers.
type Options struct {
	DedupWindow time.Duration
	Wait        time.Duration
	SkipHealth  bool
	SkipOcc     bool
}

// Report is the result of comparing the API with the oracle. A nil Error on
// Verify still permits !OK when a value differed.
type Report struct {
	Records       int             `json:"records"`
	Alarms        Counts          `json:"alarms"`
	Health        HealthReport    `json:"health"`
	Occupancy     OccupancyReport `json:"occupancy"`
	Drain         string          `json:"drain,omitempty"`
	Problems      []string        `json:"problems,omitempty"`
	NotChecked    []string        `json:"not_checked,omitempty"`
	AlarmSamples  []string        `json:"alarm_samples,omitempty"`
	HealthSamples []string        `json:"health_samples,omitempty"`
	OccSamples    []string        `json:"occupancy_samples,omitempty"`
}

// Counts is an expected/actual comparison.
type Counts struct {
	Expected int `json:"expected"`
	Actual   int `json:"actual"`
	Missing  int `json:"missing"`
	Extra    int `json:"extra"`
	Wrong    int `json:"wrong"`
}

// HealthReport counts device checks.
type HealthReport struct {
	Devices int `json:"devices"`
	Checked int `json:"checked"`
	Wrong   int `json:"wrong"`
}

// OccupancyReport counts room-window checks.
type OccupancyReport struct {
	Rooms   int `json:"rooms"`
	Checked int `json:"checked"`
	Wrong   int `json:"wrong"`
}

// OK reports whether every performed comparison matched.
func (r *Report) OK() bool {
	return r.Alarms.Missing == 0 && r.Alarms.Extra == 0 && r.Alarms.Wrong == 0 &&
		r.Health.Wrong == 0 && r.Occupancy.Wrong == 0 && len(r.Problems) == 0
}

type client struct {
	base string
	http *http.Client
}

// Verify waits for consumer lag to reach zero, then compares alarms,
// health, and occupancy. records must be the accepted set in WAL order, with
// the real offsets, because equal-ts presence events are ordered by offset.
func Verify(ctx context.Context, baseURL string, records []wal.Record, opt Options) (*Report, error) {
	c := &client{
		base: strings.TrimRight(baseURL, "/"),
		http: &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 16}},
	}
	rep := &Report{Records: len(records)}
	if opt.Wait > 0 {
		drain, err := c.waitDrained(ctx, opt.Wait)
		if err != nil {
			return rep, err
		}
		rep.Drain = drain.String()
	}

	if err := c.verifyAlarms(ctx, records, opt.DedupWindow, rep); err != nil {
		return rep, err
	}
	if opt.SkipHealth {
		rep.NotChecked = append(rep.NotChecked, "health")
	} else if err := c.verifyHealth(ctx, records, rep); err != nil {
		return rep, err
	}
	if opt.SkipOcc {
		rep.NotChecked = append(rep.NotChecked, "occupancy")
	} else if err := c.verifyOccupancy(ctx, records, rep); err != nil {
		return rep, err
	}
	return rep, nil
}

func (c *client) waitDrained(ctx context.Context, timeout time.Duration) (time.Duration, error) {
	start := time.Now()
	deadline := start.Add(timeout)
	for {
		lag, ok, err := c.lag(ctx)
		if err != nil {
			return 0, err
		}
		if !ok {
			return 0, fmt.Errorf("GET /stats does not expose consumer lag")
		}
		if lag == 0 {
			return time.Since(start), nil
		}
		if time.Now().After(deadline) {
			return 0, fmt.Errorf("consumer lag still %d after %s", lag, timeout)
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func (c *client) lag(ctx context.Context) (int64, bool, error) {
	var body struct {
		Runtime *struct {
			Lag map[string]int64 `json:"consumer_lag_records"`
		} `json:"runtime"`
	}
	if err := c.getJSON(ctx, c.base+"/stats", &body, nil); err != nil {
		return 0, false, err
	}
	if body.Runtime == nil || len(body.Runtime.Lag) == 0 {
		return 0, false, nil
	}
	var maxLag int64
	for _, v := range body.Runtime.Lag {
		if v > maxLag {
			maxLag = v
		}
	}
	return maxLag, true, nil
}

type apiAlarm struct {
	AlarmID    int64   `json:"alarm_id"`
	EventID    string  `json:"event_id"`
	DeviceID   string  `json:"device_id"`
	RoomID     string  `json:"room_id"`
	Ts         string  `json:"ts"`
	Confidence float64 `json:"confidence"`
	Late       bool    `json:"late"`
}

func (c *client) verifyAlarms(ctx context.Context, records []wal.Record, window time.Duration, rep *Report) error {
	var body struct {
		Alarms []apiAlarm `json:"alarms"`
	}
	if err := c.getJSON(ctx, c.base+"/alarms?since=0", &body, nil); err != nil {
		return err
	}
	expected := oracle.Alarms(records, window)
	rep.Alarms.Expected = len(expected)
	rep.Alarms.Actual = len(body.Alarms)

	byID := make(map[string]apiAlarm, len(body.Alarms))
	for _, a := range body.Alarms {
		if _, dup := byID[a.EventID]; dup {
			rep.Alarms.Extra++
			rep.AlarmSamples = appendLimited(rep.AlarmSamples, "duplicate alarm "+a.EventID)
			continue
		}
		byID[a.EventID] = a
	}
	for _, want := range expected {
		got, ok := byID[want.EventID]
		if !ok {
			rep.Alarms.Missing++
			rep.AlarmSamples = appendLimited(rep.AlarmSamples, "missing "+want.EventID)
			continue
		}
		delete(byID, want.EventID)
		if !alarmEqual(want, got) {
			rep.Alarms.Wrong++
			rep.AlarmSamples = appendLimited(rep.AlarmSamples, fmt.Sprintf("%s: want id=%d room=%s ts=%s conf=%.4f late=%v, got id=%d room=%s ts=%s conf=%.4f late=%v",
				want.EventID, want.ID, want.RoomID, event.FormatTS(want.TsMs), want.Confidence, want.Late,
				got.AlarmID, got.RoomID, got.Ts, got.Confidence, got.Late))
		}
	}
	for id := range byID {
		rep.Alarms.Extra++
		rep.AlarmSamples = appendLimited(rep.AlarmSamples, "extra "+id)
	}
	return nil
}

func alarmEqual(w oracle.Alarm, got apiAlarm) bool {
	return w.ID == got.AlarmID && w.DeviceID == got.DeviceID && w.RoomID == got.RoomID &&
		event.FormatTS(w.TsMs) == got.Ts && math.Abs(w.Confidence-got.Confidence) < 1e-9 && w.Late == got.Late
}

type apiHealth struct {
	LastHeartbeatTS *string `json:"last_heartbeat_ts"`
	Availability5m  float64 `json:"availability_5m"`
}

func (c *client) verifyHealth(ctx context.Context, records []wal.Record, rep *Report) error {
	byDevice := make(map[string][]wal.Record)
	for _, rec := range records {
		if rec.Event.Type == event.TypeHeartbeat {
			byDevice[rec.Event.DeviceID] = append(byDevice[rec.Event.DeviceID], rec)
		}
	}
	devices := make(map[string]struct{})
	for _, rec := range records {
		devices[rec.Event.DeviceID] = struct{}{}
	}
	ids := sortedKeys(devices)
	rep.Health.Devices = len(ids)
	for _, id := range ids {
		var got apiHealth
		serverNow := time.Time{}
		if err := c.getJSON(ctx, c.base+"/devices/"+url.PathEscape(id)+"/health", &got, &serverNow); err != nil {
			return err
		}
		last, avail := oracle.Health(byDevice[id], id, serverNow)
		rep.Health.Checked++
		wrong := false
		switch {
		case last == nil && got.LastHeartbeatTS != nil:
			wrong = true
		case last != nil && (got.LastHeartbeatTS == nil || *got.LastHeartbeatTS != event.FormatTS(*last)):
			wrong = true
		}
		if math.Abs(avail-got.Availability5m) > 1e-9 {
			wrong = true
		}
		if wrong {
			rep.Health.Wrong++
			rep.HealthSamples = appendLimited(rep.HealthSamples, fmt.Sprintf("%s: want last=%v avail=%.6f, got last=%v avail=%.6f at %s",
				id, fmtLast(last), avail, fmtLastAny(got.LastHeartbeatTS), got.Availability5m, serverNow.Format(time.RFC3339Nano)))
		}
	}
	return nil
}

type apiOccupancy struct {
	InRoom      bool    `json:"in_room"`
	OccupiedPct float64 `json:"occupied_pct"`
}

func (c *client) verifyOccupancy(ctx context.Context, records []wal.Record, rep *Report) error {
	byRoom := make(map[string][]wal.Record)
	rooms := make(map[string]struct{})
	for _, rec := range records {
		rooms[rec.Event.RoomID] = struct{}{}
		if rec.Event.Type == event.TypePresence {
			byRoom[rec.Event.RoomID] = append(byRoom[rec.Event.RoomID], rec)
		}
	}
	ids := sortedKeys(rooms)
	rep.Occupancy.Rooms = len(ids)
	windows := []struct {
		label string
		d     time.Duration
	}{{"1m", time.Minute}, {"5m", 5 * time.Minute}, {"1h", time.Hour}}
	for _, id := range ids {
		for _, w := range windows {
			var got apiOccupancy
			serverNow := time.Time{}
			endpoint := c.base + "/rooms/" + url.PathEscape(id) + "/occupancy?window=" + w.label
			if err := c.getJSON(ctx, endpoint, &got, &serverNow); err != nil {
				return err
			}
			wantIn, wantPct := oracle.Occupancy(byRoom[id], id, serverNow, w.d)
			rep.Occupancy.Checked++
			if got.InRoom != wantIn || math.Abs(got.OccupiedPct-wantPct) > 1e-9 {
				rep.Occupancy.Wrong++
				rep.OccSamples = appendLimited(rep.OccSamples, fmt.Sprintf("%s %s: want in=%v pct=%.6f, got in=%v pct=%.6f at %s",
					id, w.label, wantIn, wantPct, got.InRoom, got.OccupiedPct, serverNow.Format(time.RFC3339Nano)))
			}
		}
	}
	return nil
}

func (c *client) getJSON(ctx context.Context, url string, out any, serverTime *time.Time) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("GET %s: %s: %s", url, resp.Status, strings.TrimSpace(string(body)))
	}
	if serverTime != nil {
		h := resp.Header.Get("X-Server-Time")
		if h == "" {
			return fmt.Errorf("GET %s: missing X-Server-Time", url)
		}
		t, err := time.Parse(time.RFC3339Nano, h)
		if err != nil {
			return fmt.Errorf("GET %s: bad X-Server-Time %q", url, h)
		}
		*serverTime = t
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return fmt.Errorf("GET %s: decode: %w", url, err)
	}
	return nil
}

func sortedKeys(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func appendLimited(dst []string, s string) []string {
	if len(dst) >= 20 {
		return dst
	}
	return append(dst, s)
}

func fmtLast(v *int64) string {
	if v == nil {
		return "null"
	}
	return event.FormatTS(*v)
}

func fmtLastAny(v *string) string {
	if v == nil {
		return "null"
	}
	return *v
}

// Human renders a short report.
func (r *Report) Human() string {
	var b strings.Builder
	fmt.Fprintf(&b, "verify records=%d alarms expected=%d actual=%d missing=%d extra=%d wrong=%d\n",
		r.Records, r.Alarms.Expected, r.Alarms.Actual, r.Alarms.Missing, r.Alarms.Extra, r.Alarms.Wrong)
	if r.Drain != "" {
		fmt.Fprintf(&b, "  lag drained within %s\n", r.Drain)
	}
	fmt.Fprintf(&b, "  health devices=%d checked=%d wrong=%d\n", r.Health.Devices, r.Health.Checked, r.Health.Wrong)
	fmt.Fprintf(&b, "  occupancy rooms=%d checked=%d wrong=%d\n", r.Occupancy.Rooms, r.Occupancy.Checked, r.Occupancy.Wrong)
	for _, s := range r.NotChecked {
		fmt.Fprintf(&b, "  not checked: %s\n", s)
	}
	for _, s := range r.AlarmSamples {
		fmt.Fprintf(&b, "  alarm: %s\n", s)
	}
	for _, s := range r.HealthSamples {
		fmt.Fprintf(&b, "  health: %s\n", s)
	}
	for _, s := range r.OccSamples {
		fmt.Fprintf(&b, "  occupancy: %s\n", s)
	}
	return b.String()
}
