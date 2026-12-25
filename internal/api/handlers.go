package api

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/alarm"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
)

// ServerTimeHeader carries the exact instant a time-dependent response was
// computed at. It is an extension used by verification so the oracle can be
// evaluated at the same instant instead of guessing from a coarse Date header.
const ServerTimeHeader = "X-Server-Time"

// Register mounts the read endpoints eval queries plus the live feed and its
// stats. Each waits for gate, so it answers from recovered state or not at all.
// The optional runtime function adds lag and ingest counters to /stats.
func Register(mux *http.ServeMux, state *State, clock event.Clock, gate *Gate, runtime ...func() RuntimeStats) {
	if clock == nil {
		clock = event.SystemClock{}
	}
	h := &handler{state: state, clock: clock, keepAlive: feedKeepAlive}
	if len(runtime) > 0 {
		h.runtime = runtime[0]
	}
	mux.HandleFunc("GET /devices/{device_id}/health", gate.wrap(h.health))
	mux.HandleFunc("GET /rooms/{room_id}/occupancy", gate.wrap(h.occupancy))
	mux.HandleFunc("GET /alarms", gate.wrap(h.alarms))
	mux.HandleFunc("GET /alarms/stream", gate.wrap(h.stream))
	mux.HandleFunc("GET /stats", gate.wrap(h.stats))
}

// feedKeepAlive is how often an idle feed gets a ": ping" comment.
const feedKeepAlive = 15 * time.Second

type handler struct {
	state     *State
	clock     event.Clock
	keepAlive time.Duration
	runtime   func() RuntimeStats
}

func (h *handler) health(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("device_id")
	now := h.clock.Now()
	w.Header().Set(ServerTimeHeader, now.UTC().Format(time.RFC3339Nano))
	last, avail := h.state.Health(id, now)
	writeJSON(w, http.StatusOK, healthBody{
		DeviceID:        id,
		LastHeartbeatTS: last,
		Availability5m:  avail,
	})
}

func (h *handler) occupancy(w http.ResponseWriter, r *http.Request) {
	label, window, ok := parseWindow(r.URL.Query().Get("window"))
	if !ok {
		writeJSON(w, http.StatusBadRequest, reasonBody{Reason: "invalid_window"})
		return
	}
	id := r.PathValue("room_id")
	now := h.clock.Now()
	w.Header().Set(ServerTimeHeader, now.UTC().Format(time.RFC3339Nano))
	inRoom, pct := h.state.Occupancy(id, now, window)
	writeJSON(w, http.StatusOK, occupancyBody{
		RoomID:        id,
		InRoom:        inRoom,
		OccupiedPct:   pct,
		Window:        label,
		WindowSeconds: int(window.Seconds()),
	})
}

// alarms writes one alarm per line through a small buffer, so tens of
// thousands of alarms never sit in one response buffer.
func (h *handler) alarms(w http.ResponseWriter, r *http.Request) {
	q, since, reason := parseAlarmsQuery(r.URL.Query())
	if reason != "" {
		writeJSON(w, http.StatusBadRequest, reasonBody{Reason: reason})
		return
	}
	items := h.state.Alarms(q)
	sinceJSON, _ := json.Marshal(since)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	// bufio keeps the first write error, so the writes after it are no-ops.
	bw := bufio.NewWriterSize(w, 32<<10)
	_, _ = bw.WriteString(`{"alarms":[`)
	for i, a := range items {
		line, _ := json.Marshal(newAlarmBody(a))
		if i > 0 {
			_ = bw.WriteByte(',')
		}
		_ = bw.WriteByte('\n')
		if _, err := bw.Write(line); err != nil {
			return // the client went away
		}
	}
	if len(items) > 0 {
		_ = bw.WriteByte('\n')
	}
	_, _ = fmt.Fprintf(bw, "],\"since\":%s,\"count\":%d}\n", sinceJSON, len(items))
	_ = bw.Flush()
}

func parseWindow(s string) (string, time.Duration, bool) {
	if s == "" {
		s = "5m"
	}
	switch s {
	case "1m":
		return "1m", time.Minute, true
	case "5m":
		return "5m", 5 * time.Minute, true
	case "1h":
		return "1h", time.Hour, true
	default:
		return "", 0, false
	}
}

// parseAlarmsQuery reads since, after_id, room_id, device_id, and limit. It
// returns the since value to echo, or the reason code for an invalid value.
func parseAlarmsQuery(v url.Values) (q alarm.Query, since, reason string) {
	use, ms, since, err := parseSince(v.Get("since"))
	if err != nil {
		return q, "", "invalid_since"
	}
	if use {
		q.SinceMs = &ms
	}
	if s := v.Get("after_id"); s != "" {
		id, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return q, "", "invalid_after_id"
		}
		q.AfterID = &id
	}
	if s := v.Get("limit"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n <= 0 {
			return q, "", "invalid_limit"
		}
		q.Limit = n
	}
	q.RoomID = v.Get("room_id")
	q.DeviceID = v.Get("device_id")
	return q, since, ""
}

func parseSince(s string) (use bool, ms int64, echo string, err error) {
	if s == "" || s == "0" {
		return false, 0, "0", nil
	}
	if t, perr := time.Parse(time.RFC3339Nano, s); perr == nil {
		return true, t.UnixMilli(), s, nil
	}
	f, ferr := strconv.ParseFloat(s, 64)
	if ferr != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return false, 0, "", errors.New("invalid since")
	}
	if f == 0 {
		return false, 0, s, nil
	}
	return true, int64(math.Round(f * 1000)), s, nil
}

type healthBody struct {
	DeviceID        string  `json:"device_id"`
	LastHeartbeatTS *string `json:"last_heartbeat_ts"`
	Availability5m  float64 `json:"availability_5m"`
}

type occupancyBody struct {
	RoomID        string  `json:"room_id"`
	InRoom        bool    `json:"in_room"`
	OccupiedPct   float64 `json:"occupied_pct"`
	Window        string  `json:"window"`
	WindowSeconds int     `json:"window_seconds"`
}

type alarmBody struct {
	AlarmID    int64   `json:"alarm_id"`
	EventID    string  `json:"event_id"`
	DeviceID   string  `json:"device_id"`
	RoomID     string  `json:"room_id"`
	Ts         string  `json:"ts"`
	Confidence float64 `json:"confidence"`
	ReceivedAt string  `json:"received_at"`
	Late       bool    `json:"late"`
}

func newAlarmBody(a alarm.Alarm) alarmBody {
	return alarmBody{
		AlarmID:    a.ID,
		EventID:    a.EventID,
		DeviceID:   a.DeviceID,
		RoomID:     a.RoomID,
		Ts:         event.FormatTS(a.TsMs),
		Confidence: a.Confidence,
		ReceivedAt: event.FormatTS(a.ReceivedAtMs),
		Late:       a.Late,
	}
}

type reasonBody struct {
	Reason string `json:"reason"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	_ = enc.Encode(v)
}
