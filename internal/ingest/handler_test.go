package ingest

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/wal"
)

func TestMain(m *testing.M) {
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	os.Exit(m.Run())
}

type fixedClock time.Time

func (c fixedClock) Now() time.Time { return time.Time(c) }

func testNow() time.Time {
	return time.Date(2026, 5, 23, 18, 53, 49, 123_000_000, time.UTC)
}

func heartbeat() string {
	return `{"device_id":"dev_0001","room_id":"room_000","type":"heartbeat","ts":"2026-05-23T18:53:49.123Z","seq":1}`
}

func fallWarn() string {
	return `{"device_id":"dev_0001","room_id":"room_000","type":"fall_warn","ts":"2026-05-23T18:53:49.123Z","confidence":0.5}`
}

func TestSingleObjectAccepted(t *testing.T) {
	log := wal.NewMemory()
	h := &Handler{Log: log, Clock: fixedClock(testNow()), MaxBody: 1 << 20}
	rr := post(t, h, "application/json", heartbeat())
	if rr.Code != http.StatusAccepted {
		t.Fatalf("status %d body %s", rr.Code, rr.Body.Bytes())
	}
	var body acceptedBody
	if err := json.Unmarshal(rr.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if !body.OK || body.Accepted != 1 || body.Offset != 0 {
		t.Fatalf("%+v", body)
	}

	rr = post(t, h, "application/json; charset=utf-8", fallWarn())
	if err := json.Unmarshal(rr.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if rr.Code != http.StatusAccepted || body.Offset != 1 {
		t.Fatalf("status %d %+v", rr.Code, body)
	}

	rec, ok := log.ReadFrom(0).Next()
	if !ok || rec.Event.Type != event.TypeHeartbeat || rec.ReceivedAt != testNow().UnixMilli() || rec.Offset != 0 {
		t.Fatalf("%+v ok %v", rec, ok)
	}
}

func TestSingleObjectRejected(t *testing.T) {
	h := &Handler{Log: wal.NewMemory(), Clock: fixedClock(testNow()), MaxBody: 1 << 20}
	rr := post(t, h, "application/json", `{"room_id":"r","type":"heartbeat","ts":"2026-05-23T18:53:49.123Z"}`)
	requireReasonStatus(t, rr, http.StatusUnprocessableEntity, string(event.ReasonMissingField))
	if h.Rejected(event.ReasonMissingField) != 1 {
		t.Fatalf("count %d", h.Rejected(event.ReasonMissingField))
	}

	rr = post(t, h, "", `{`)
	requireReasonStatus(t, rr, http.StatusBadRequest, string(event.ReasonMalformedJSON))
	rr = post(t, h, "application/json", `{"device_id":"d","room_id":"r","type":"heartbeat","ts":"2020-01-01T00:00:00Z"}`)
	requireReasonStatus(t, rr, http.StatusUnprocessableEntity, string(event.ReasonTSTooOld))
	if h.Rejected(event.ReasonMalformedJSON) != 1 || h.Rejected(event.ReasonTSTooOld) != 1 {
		t.Fatalf("malformed %d old %d", h.Rejected(event.ReasonMalformedJSON), h.Rejected(event.ReasonTSTooOld))
	}
}

func TestJSONArrayBatch(t *testing.T) {
	log := wal.NewMemory()
	h := &Handler{Log: log, Clock: fixedClock(testNow()), MaxBody: 1 << 20}
	body := `[` + heartbeat() + `,{"device_id":"d"},` + fallWarn() + `]`
	rr := post(t, h, "application/json", body)
	if rr.Code != http.StatusAccepted {
		t.Fatalf("status %d %s", rr.Code, rr.Body.Bytes())
	}
	var got batchBody
	if err := json.Unmarshal(rr.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if !got.OK || got.Accepted != 2 || len(got.Rejected) != 1 || got.Rejected[0].Index != 1 || got.Rejected[0].Reason != event.ReasonMissingField {
		t.Fatalf("%+v", got)
	}
	recs := readAll(log)
	if len(recs) != 2 || recs[0].Event.Type != event.TypeHeartbeat || recs[1].Event.Type != event.TypeFallWarn || recs[1].Offset != 1 {
		t.Fatalf("%+v", recs)
	}
	if h.Rejected(event.ReasonMissingField) != 1 {
		t.Fatalf("count %d", h.Rejected(event.ReasonMissingField))
	}
}

func TestJSONArrayAllRejected(t *testing.T) {
	h := &Handler{Log: wal.NewMemory(), Clock: fixedClock(testNow()), MaxBody: 1 << 20}
	rr := post(t, h, "application/json", `[1,{"type":"nope","device_id":"d","room_id":"r","ts":"2026-05-23T18:53:49.123Z"}]`)
	var got batchBody
	if err := json.Unmarshal(rr.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if rr.Code != http.StatusAccepted || got.Accepted != 0 || len(got.Rejected) != 2 {
		t.Fatalf("%d %+v", rr.Code, got)
	}
	if got.Rejected[0].Reason != event.ReasonMalformedJSON || got.Rejected[1].Reason != event.ReasonUnknownType {
		t.Fatalf("%+v", got.Rejected)
	}
}

func TestEmptyArray(t *testing.T) {
	h := &Handler{Log: wal.NewMemory(), Clock: fixedClock(testNow()), MaxBody: 1 << 20}
	rr := post(t, h, "application/json", `[]`)
	var got batchBody
	if err := json.Unmarshal(rr.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if rr.Code != http.StatusAccepted || got.Accepted != 0 || len(got.Rejected) != 0 {
		t.Fatalf("%d %+v", rr.Code, got)
	}
}

func TestNDJSON(t *testing.T) {
	log := wal.NewMemory()
	h := &Handler{Log: log, Clock: fixedClock(testNow()), MaxBody: 1 << 20}
	body := heartbeat() + "\n\n" + `{"device_id":1}` + "\n" + fallWarn() + "\n"
	rr := post(t, h, "application/x-ndjson; charset=utf-8", body)
	var got batchBody
	if err := json.Unmarshal(rr.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if rr.Code != http.StatusAccepted || got.Accepted != 2 || len(got.Rejected) != 1 || got.Rejected[0].Index != 1 {
		t.Fatalf("%d %+v", rr.Code, got)
	}
	if len(readAll(log)) != 2 {
		t.Fatal("log length")
	}

	rr = post(t, h, "application/x-ndjson", "\n\n")
	if err := json.Unmarshal(rr.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Accepted != 0 || len(got.Rejected) != 0 {
		t.Fatalf("%+v", got)
	}
}

func TestBodyTooLarge(t *testing.T) {
	h := &Handler{Log: wal.NewMemory(), Clock: fixedClock(testNow()), MaxBody: 32}
	rr := post(t, h, "application/json", strings.Repeat("x", 64))
	requireReasonStatus(t, rr, http.StatusRequestEntityTooLarge, "body_too_large")

	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	resp, err := http.Post(srv.URL, "application/json", strings.NewReader(strings.Repeat("y", 64)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("server status %d", resp.StatusCode)
	}
	if resp.Header.Get("Retry-After") != "" {
		t.Fatal("413 should not set Retry-After")
	}
}

func TestLogUnavailable(t *testing.T) {
	h := &Handler{Log: failLog{}, Clock: fixedClock(testNow()), MaxBody: 1 << 20}
	rr := post(t, h, "application/json", heartbeat())
	requireReasonStatus(t, rr, http.StatusServiceUnavailable, "log_unavailable")
	if rr.Header().Get("Retry-After") != "1" {
		t.Fatalf("retry-after %q", rr.Header().Get("Retry-After"))
	}
	if h.Rejected(event.ReasonMalformedJSON) != 0 {
		t.Fatal("valid event was counted as rejected")
	}

	rr = post(t, h, "application/json", `[]`)
	if rr.Code != http.StatusAccepted {
		t.Fatalf("empty batch status %d", rr.Code)
	}
}

func TestUnsupportedMediaType(t *testing.T) {
	h := &Handler{Log: wal.NewMemory(), Clock: fixedClock(testNow()), MaxBody: 1 << 20}
	rr := post(t, h, "text/plain", heartbeat())
	requireReasonStatus(t, rr, http.StatusUnsupportedMediaType, "unsupported_media_type")
}

func TestMissingContentTypeIsJSON(t *testing.T) {
	h := &Handler{Log: wal.NewMemory(), Clock: fixedClock(testNow()), MaxBody: 1 << 20}
	rr := post(t, h, "", heartbeat())
	if rr.Code != http.StatusAccepted {
		t.Fatalf("status %d %s", rr.Code, rr.Body.Bytes())
	}
}

func TestConcurrentPosts(t *testing.T) {
	h := &Handler{Log: wal.NewMemory(), Clock: fixedClock(testNow()), MaxBody: 1 << 20}
	const n = 32
	var wg sync.WaitGroup
	codes := make([]int, n)
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func(i int) {
			defer wg.Done()
			rr := post(t, h, "application/json", heartbeat())
			codes[i] = rr.Code
		}(i)
	}
	wg.Wait()
	for _, code := range codes {
		if code != http.StatusAccepted {
			t.Fatalf("status %d", code)
		}
	}
	if len(readAll(h.Log)) != n {
		t.Fatalf("log length %d", len(readAll(h.Log)))
	}
}

func TestRejectedEventsReachDeadLetter(t *testing.T) {
	dl, _, err := wal.OpenDeadLetter(t.TempDir(), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dl.Close() })
	h := &Handler{Log: wal.NewMemory(), DeadLetter: dl, Clock: fixedClock(testNow()), MaxBody: 1 << 10}

	future := `{"device_id":"dev_0001","room_id":"room_000","type":"heartbeat","ts":"2026-05-23T20:53:49.123Z"}`
	rr := post(t, h, "application/json", future)
	requireReasonStatus(t, rr, http.StatusUnprocessableEntity, string(event.ReasonTSTooFarInFuture))

	rr = post(t, h, "application/json", `[`+heartbeat()+`,{"device_id":"d"}]`)
	if rr.Code != http.StatusAccepted {
		t.Fatalf("batch status %d", rr.Code)
	}
	rr = post(t, h, "application/json", strings.Repeat("z", 2<<10))
	requireReasonStatus(t, rr, http.StatusRequestEntityTooLarge, "body_too_large")

	var got []wal.Rejected
	it := dl.ReadFrom(0)
	for {
		r, ok := it.Next()
		if !ok {
			break
		}
		got = append(got, r)
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 {
		t.Fatalf("dead letters %+v", got)
	}
	if got[0].Reason != string(event.ReasonTSTooFarInFuture) || string(got[0].Raw) != future || got[0].ReceivedAt != testNow().UnixMilli() {
		t.Fatalf("future event %+v", got[0])
	}
	if got[1].Reason != string(event.ReasonMissingField) || got[1].Index != 1 || string(got[1].Raw) != `{"device_id":"d"}` {
		t.Fatalf("batch item %+v", got[1])
	}
	if got[2].Reason != "body_too_large" || !got[2].Truncated || len(got[2].Raw) == 0 {
		t.Fatalf("large body %+v", got[2])
	}
}

func TestDeadLetterFailureKeepsResponse(t *testing.T) {
	h := &Handler{Log: wal.NewMemory(), DeadLetter: failDeadLetter{}, Clock: fixedClock(testNow()), MaxBody: 1 << 20}
	rr := post(t, h, "application/json", `{"device_id":"d"}`)
	requireReasonStatus(t, rr, http.StatusUnprocessableEntity, string(event.ReasonMissingField))
}

type failDeadLetter struct{}

func (failDeadLetter) Append([]wal.Rejected) error { return errors.New("full") }

type failLog struct{}

func (failLog) Append([]wal.Record) (int64, error) { return 0, errors.New("full") }
func (failLog) ReadFrom(int64) wal.Iterator        { return emptyIter{} }

type emptyIter struct{}

func (emptyIter) Next() (wal.Record, bool) { return wal.Record{}, false }
func (emptyIter) Err() error               { return nil }

func post(t *testing.T, h *Handler, contentType, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(body))
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

func requireReasonStatus(t *testing.T, rr *httptest.ResponseRecorder, status int, reason string) {
	t.Helper()
	if rr.Code != status {
		t.Fatalf("status %d body %s, want %d", rr.Code, rr.Body.Bytes(), status)
	}
	var body reasonBody
	if err := json.Unmarshal(rr.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Reason != reason {
		t.Fatalf("reason %q want %q", body.Reason, reason)
	}
	if ct := rr.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("content-type %q", ct)
	}
}

func readAll(log wal.Log) []wal.Record {
	var out []wal.Record
	it := log.ReadFrom(0)
	for {
		rec, ok := it.Next()
		if !ok {
			return out
		}
		out = append(out, rec)
	}
}

// TestStalledBodyReleasesGateSlot holds the only ingest slot with a client
// that sends headers and one body byte, then goes quiet. The read deadline
// must fire, answer 400, and free the slot so a healthy request can proceed.
func TestStalledBodyReleasesGateSlot(t *testing.T) {
	gate := NewGate(1)
	h := &Handler{
		Log:          wal.NewMemory(),
		Clock:        fixedClock(testNow()),
		MaxBody:      1 << 20,
		Gate:         gate,
		ReadDeadline: 50 * time.Millisecond,
	}
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)

	conn, err := net.Dial("tcp", strings.TrimPrefix(srv.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := fmt.Fprintf(conn, "POST /events HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: 64\r\n\r\n{"); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		if _, active, _ := gate.Stats(); active == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("stalled request never acquired the gate slot")
		}
		time.Sleep(5 * time.Millisecond)
	}

	// A healthy request must get through once the deadline frees the slot.
	resp, err := http.Post(srv.URL+"/events", "application/json", strings.NewReader(heartbeat()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusAccepted {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("healthy request after a stalled one: %d %s", resp.StatusCode, body)
	}

	// The stalled request got its 400 and the slot is free again.
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil {
		t.Fatalf("stalled request never got an answer: %v", err)
	}
	if !strings.HasPrefix(line, "HTTP/1.1 400") {
		t.Fatalf("stalled request status %q, want 400", strings.TrimSpace(line))
	}
	if _, active, _ := gate.Stats(); active != 0 {
		t.Fatalf("gate still holds %d slots", active)
	}
}
