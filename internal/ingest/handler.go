// Package ingest accepts POST /events. One JSON object, a JSON array, and
// NDJSON are all accepted. Overload never causes a rejection (ADR 0011).
package ingest

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"sync"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/obs"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/wal"
)

// DeadLetter stores what ingest rejects. wal.DeadLetter implements it.
type DeadLetter interface {
	Append(items []wal.Rejected) error
}

// lateThreshold is how far behind its received_at an event's ts must be for
// late_events_total to count it: offline replay and negative clock skew.
const lateThreshold = 5 * time.Second

// defaultReadDeadline bounds how long a request may take to deliver its body
// while holding an ingest slot. Teton's generator gives up after 5 s, so a
// well-behaved client never comes near it; a stalled one loses its slot when
// the deadline fires instead of holding it forever.
const defaultReadDeadline = 5 * time.Second

// Handler is the POST /events endpoint. Rejected counts rejections by reason
// so tests can read them. A nil DeadLetter keeps no copy of rejected events.
// A nil Metrics records no Prometheus metrics.
type Handler struct {
	Log        wal.Log
	DeadLetter DeadLetter
	Clock      event.Clock
	MaxBody    int64
	// Gate, when set, bounds concurrent requests from before the body is read
	// until an outcome is known.
	Gate *Gate
	// Metrics, when set, receives the ingest counters and histograms.
	Metrics *obs.Metrics
	// ReadDeadline bounds how long a request may take to send its body while
	// holding an ingest slot. Zero means defaultReadDeadline.
	ReadDeadline time.Duration

	mu                 sync.Mutex
	rejected           map[event.Reason]uint64
	lastWarn           map[event.Reason]time.Time
	lastDeadLetterWarn time.Time
}

// Rejected returns how many events were rejected with reason.
func (h *Handler) Rejected(reason event.Reason) uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.rejected[reason]
}

// ServeHTTP reads one request body and appends the events that validate.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	defer func() {
		if h.Metrics != nil {
			h.Metrics.IngestRequestDuration.Observe(time.Since(start).Seconds())
		}
	}()
	if h.Gate != nil {
		if err := h.Gate.Acquire(r.Context()); err != nil {
			// On shutdown the client is still there, and returning without a
			// response would tell it 200 for an event that was never stored.
			writeUnavailable(w)
			return
		}
		released := false
		defer func() {
			if !released {
				released = true
				h.Gate.Release()
			}
		}()
		w = &releaseWriter{ResponseWriter: w, done: &released, release: h.Gate.Release}
	}
	if r.Body == nil {
		r.Body = http.NoBody
	}
	r.Body = http.MaxBytesReader(w, r.Body, h.MaxBody)
	defer func() { _ = r.Body.Close() }()

	// Bound how long this request may hold an ingest slot while its body
	// arrives; a stalled client must not pin a slot forever. On a timeout
	// ReadAll fails and the request is answered 400 malformed_json.
	if h.ReadDeadline >= 0 {
		rc := http.NewResponseController(w)
		_ = rc.SetReadDeadline(time.Now().Add(h.readDeadline()))
	}

	body, err := io.ReadAll(r.Body)
	now := h.now()
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			reason := event.ReasonBodyTooLarge
			h.count(reason)
			h.deadLetter([]wal.Rejected{{ReceivedAt: now.UnixMilli(), Reason: string(reason), Raw: body, Truncated: true}})
			writeJSON(w, http.StatusRequestEntityTooLarge, reasonBody{Reason: string(reason)})
			return
		}
		h.rejectOne(w, &event.ParseError{Reason: event.ReasonMalformedJSON}, body, now)
		return
	}

	switch mediaType(r.Header.Get("Content-Type")) {
	case "", "application/json":
		h.serveJSON(w, body, now)
	case "application/x-ndjson":
		h.serveNDJSON(w, body, now)
	default:
		reason := event.ReasonUnsupportedMediaType
		h.count(reason)
		h.deadLetter([]wal.Rejected{{ReceivedAt: now.UnixMilli(), Reason: string(reason), Raw: body}})
		writeJSON(w, http.StatusUnsupportedMediaType, reasonBody{Reason: string(reason)})
	}
}

func (h *Handler) serveJSON(w http.ResponseWriter, body []byte, now time.Time) {
	body = bytes.TrimSpace(body)
	if len(body) == 0 {
		h.rejectOne(w, &event.ParseError{Reason: event.ReasonMalformedJSON}, body, now)
		return
	}
	switch body[0] {
	case '{':
		h.serveOne(w, body, now)
	case '[':
		var items []json.RawMessage
		if err := json.Unmarshal(body, &items); err != nil {
			h.rejectOne(w, &event.ParseError{Reason: event.ReasonMalformedJSON}, body, now)
			return
		}
		h.serveBatch(w, items, now)
	default:
		h.rejectOne(w, &event.ParseError{Reason: event.ReasonMalformedJSON}, body, now)
	}
}

func (h *Handler) serveNDJSON(w http.ResponseWriter, body []byte, now time.Time) {
	sc := bufio.NewScanner(bytes.NewReader(body))
	sc.Buffer(make([]byte, 0, 64*1024), len(body)+1)
	items := make([]json.RawMessage, 0)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		items = append(items, append(json.RawMessage(nil), line...))
	}
	if err := sc.Err(); err != nil {
		h.rejectOne(w, &event.ParseError{Reason: event.ReasonMalformedJSON}, body, now)
		return
	}
	h.serveBatch(w, items, now)
}

func (h *Handler) serveOne(w http.ResponseWriter, body []byte, now time.Time) {
	ev, err := event.Parse(body, now)
	if err != nil {
		h.rejectOne(w, err, body, now)
		return
	}
	offset, err := h.append([]wal.Record{{
		ReceivedAt: now.UnixMilli(),
		Event:      ev,
	}})
	if err != nil {
		writeUnavailable(w)
		return
	}
	h.accepted(ev, now.UnixMilli())
	writeJSON(w, http.StatusAccepted, acceptedBody{OK: true, Accepted: 1, Offset: offset})
}

func (h *Handler) serveBatch(w http.ResponseWriter, items []json.RawMessage, now time.Time) {
	rejected := make([]rejectedItem, 0)
	var dead []wal.Rejected
	accepted := make([]wal.Record, 0, len(items))
	receivedAt := now.UnixMilli()
	for i, item := range items {
		ev, err := event.Parse(item, now)
		if err != nil {
			reason := reasonOf(err)
			h.count(reason)
			rejected = append(rejected, rejectedItem{Index: i, Reason: reason})
			dead = append(dead, wal.Rejected{ReceivedAt: receivedAt, Reason: string(reason), Index: i, Raw: item})
			continue
		}
		accepted = append(accepted, wal.Record{ReceivedAt: receivedAt, Event: ev})
	}
	h.deadLetter(dead)
	var offsets []int64
	if len(accepted) > 0 {
		first, err := h.append(accepted)
		if err != nil {
			writeUnavailable(w)
			return
		}
		offsets = make([]int64, len(accepted))
		for i := range offsets {
			offsets[i] = first + int64(i)
		}
		for _, rec := range accepted {
			h.accepted(rec.Event, receivedAt)
		}
	}
	writeJSON(w, http.StatusAccepted, batchBody{
		OK:       true,
		Accepted: len(accepted),
		Rejected: rejected,
		Offsets:  offsets,
	})
}

func (h *Handler) rejectOne(w http.ResponseWriter, err error, raw []byte, now time.Time) {
	reason := reasonOf(err)
	h.count(reason)
	h.deadLetter([]wal.Rejected{{ReceivedAt: now.UnixMilli(), Reason: string(reason), Raw: raw}})
	status := http.StatusUnprocessableEntity
	if reason == event.ReasonMalformedJSON {
		status = http.StatusBadRequest
	}
	writeJSON(w, status, reasonBody{Reason: string(reason)})
}

func (h *Handler) append(records []wal.Record) (int64, error) {
	if h.Log == nil {
		return 0, errors.New("no log")
	}
	return h.Log.Append(records)
}

// deadLetter keeps a copy of rejected events. A failure is logged and never
// changes the response: the event was rejected either way.
func (h *Handler) deadLetter(items []wal.Rejected) {
	if h.DeadLetter == nil || len(items) == 0 {
		return
	}
	err := h.DeadLetter.Append(items)
	if err == nil {
		return
	}
	h.mu.Lock()
	now := time.Now()
	warn := now.Sub(h.lastDeadLetterWarn) >= time.Second
	if warn {
		h.lastDeadLetterWarn = now
	}
	h.mu.Unlock()
	if warn {
		slog.Error("dead-letter append failed", "err", err, "items", len(items))
	}
}

// accepted records the metrics of events that were appended and acknowledged.
func (h *Handler) accepted(ev event.Event, receivedAtMs int64) {
	if h.Metrics == nil {
		return
	}
	typ := string(ev.Type)
	h.Metrics.EventsReceived.WithLabelValues(typ).Inc()
	h.Metrics.ClockSkew.Observe(float64(ev.TsMs-receivedAtMs) / 1000)
	if receivedAtMs-ev.TsMs > lateThreshold.Milliseconds() {
		h.Metrics.LateEvents.WithLabelValues(typ).Inc()
	}
}

func (h *Handler) count(reason event.Reason) {
	if h.Metrics != nil {
		h.Metrics.EventsRejected.WithLabelValues(string(reason)).Inc()
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.rejected == nil {
		h.rejected = make(map[event.Reason]uint64)
		h.lastWarn = make(map[event.Reason]time.Time)
	}
	h.rejected[reason]++
	now := time.Now()
	if now.Sub(h.lastWarn[reason]) >= time.Second {
		h.lastWarn[reason] = now
		slog.Warn("event rejected", "reason", reason)
	}
}

func (h *Handler) now() time.Time {
	if h.Clock == nil {
		return time.Now()
	}
	return h.Clock.Now()
}

// readDeadline is the effective body deadline: the configured value, or the
// default when it is zero. A negative ReadDeadline disables the deadline.
func (h *Handler) readDeadline() time.Duration {
	if h.ReadDeadline != 0 {
		return h.ReadDeadline
	}
	return defaultReadDeadline
}

func mediaType(header string) string {
	if header == "" {
		return ""
	}
	mt, _, err := mime.ParseMediaType(header)
	if err != nil {
		return header
	}
	return mt
}

func writeUnavailable(w http.ResponseWriter) {
	w.Header().Set("Retry-After", "1")
	writeJSON(w, http.StatusServiceUnavailable, reasonBody{Reason: "log_unavailable"})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	_ = enc.Encode(v)
}

type reasonBody struct {
	Reason string `json:"reason"`
}

type acceptedBody struct {
	OK       bool  `json:"ok"`
	Accepted int   `json:"accepted"`
	Offset   int64 `json:"offset"`
}

type batchBody struct {
	OK       bool           `json:"ok"`
	Accepted int            `json:"accepted"`
	Rejected []rejectedItem `json:"rejected"`
	// Offsets is the WAL offset of each accepted event, in request order.
	// It is an extension; the contract only requires the accepted count.
	Offsets []int64 `json:"offsets,omitempty"`
}

type rejectedItem struct {
	Index  int          `json:"index"`
	Reason event.Reason `json:"reason"`
}

func reasonOf(err error) event.Reason {
	var pe *event.ParseError
	if errors.As(err, &pe) {
		return pe.Reason
	}
	return event.ReasonMalformedJSON
}
