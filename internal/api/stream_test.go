package api

import (
	"bufio"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestStreamResumeReplaysThenLives is the subscribe-then-replay contract: a
// client that reconnects with after_id=1 (its last seen alarm) gets only the
// alarm it missed while away, then the next live alarm — no gap, no duplicate.
func TestStreamResumeReplaysThenLives(t *testing.T) {
	state := NewState(0, nil)
	apply(state, fall(0, "dev_0001", now.UnixMilli(), 0.9, 1)) // seen before disconnect
	apply(state, fall(1, "dev_0002", now.UnixMilli(), 0.9, 1)) // seen before disconnect
	apply(state, fall(2, "dev_0003", now.UnixMilli(), 0.9, 1)) // missed while away
	srv := httptest.NewServer(newTestMux(state))
	t.Cleanup(srv.Close)

	br := openStream(t, srv.URL, "/alarms/stream?after_id=1")
	if id := readEvent(t, br).id; id != 2 {
		t.Fatalf("replay id %d, want 2", id)
	}

	apply(state, fall(3, "dev_0004", now.UnixMilli(), 0.9, 1))
	if id := readEvent(t, br).id; id != 3 {
		t.Fatalf("live id %d", id)
	}
}

// TestStreamNoCursorIsLiveOnly checks that a fresh connection (no Last-Event-ID)
// does not replay alarms that were published before it opened.
func TestStreamNoCursorIsLiveOnly(t *testing.T) {
	state := NewState(0, nil)
	apply(state, fall(0, "dev_0001", now.UnixMilli(), 0.9, 1))
	srv := httptest.NewServer(newTestMux(state))
	t.Cleanup(srv.Close)

	br := openStream(t, srv.URL, "/alarms/stream")
	apply(state, fall(1, "dev_0002", now.UnixMilli(), 0.9, 1))
	if id := readEvent(t, br).id; id != 1 {
		t.Fatalf("got id %d, want 1 (live only)", id)
	}
}

// TestStreamCursorlessReceivesAlarmAtSubscribe pins the cursorless race: an
// alarm persisted between SubscribeFeed and the head read must be delivered,
// because no replay covers it. The hook runs exactly in that window.
func TestStreamCursorlessReceivesAlarmAtSubscribe(t *testing.T) {
	state := NewState(0, nil)
	apply(state, fall(0, "dev_0001", now.UnixMilli(), 0.9, 1))
	state.subscribeHook = func() {
		apply(state, fall(1, "dev_0002", now.UnixMilli(), 0.9, 1))
	}
	srv := httptest.NewServer(newTestMux(state))
	t.Cleanup(srv.Close)

	br := openStream(t, srv.URL, "/alarms/stream")
	if id := readEvent(t, br).id; id != 1 {
		t.Fatalf("got id %d, want 1 (published between subscribe and head read)", id)
	}
}

func TestStreamRoomFilter(t *testing.T) {
	state := NewState(0, nil)
	apply(state, fallIn(0, "dev_0001", "room_001", now))
	apply(state, fallIn(1, "dev_0002", "room_000", now))
	apply(state, fallIn(2, "dev_0003", "room_001", now))
	srv := httptest.NewServer(newTestMux(state))
	t.Cleanup(srv.Close)

	br := openStream(t, srv.URL, "/alarms/stream?after_id=-1&room_id=room_001")
	if id := readEvent(t, br).id; id != 0 {
		t.Fatalf("first id %d", id)
	}
	if id := readEvent(t, br).id; id != 2 {
		t.Fatalf("second id %d", id)
	}
}

func TestStreamInvalidCursor(t *testing.T) {
	state := NewState(0, nil)
	mux := newTestMux(state)
	var reason reasonBody
	mustJSON(t, get(mux, "/alarms/stream?after_id=x"), http.StatusBadRequest, &reason)
	if reason.Reason != "invalid_after_id" {
		t.Fatalf("reason %q", reason.Reason)
	}
}

// openStream connects to the feed, checks the headers, and consumes the initial
// retry frame so the subscription is established before the test returns.
func openStream(t *testing.T, srvURL, path string) *bufio.Reader {
	t.Helper()
	resp, err := http.Get(srvURL + path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("content-type %q", ct)
	}
	if cc := resp.Header.Get("Cache-Control"); cc != "no-cache" {
		t.Fatalf("cache-control %q", cc)
	}
	br := bufio.NewReader(resp.Body)
	if line, err := br.ReadString('\n'); err != nil || strings.TrimSpace(line) != "retry: 1000" {
		t.Fatalf("retry line %q (err %v)", line, err)
	}
	if line, err := br.ReadString('\n'); err != nil || strings.TrimSpace(line) != "" {
		t.Fatalf("retry terminator %q (err %v)", line, err)
	}
	return br
}

type sseEvent struct {
	id   int64
	data string
}

// readEvent reads one alarm event from the stream, failing the test when none
// arrives within 3 s. Keep-alive comments and retry lines are skipped.
func readEvent(t *testing.T, br *bufio.Reader) sseEvent {
	t.Helper()
	type result struct {
		ev  sseEvent
		err error
	}
	ch := make(chan result, 1)
	go func() {
		ev, err := parseEvent(br)
		ch <- result{ev, err}
	}()
	select {
	case r := <-ch:
		if r.err != nil {
			t.Fatalf("read event: %v", r.err)
		}
		return r.ev
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for an SSE event")
		return sseEvent{}
	}
}

func parseEvent(br *bufio.Reader) (sseEvent, error) {
	var ev sseEvent
	var haveID bool
	var data []string
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			return ev, err
		}
		line = strings.TrimRight(line, "\r\n")
		switch {
		case line == "":
			if haveID || len(data) > 0 {
				return sseEvent{id: ev.id, data: strings.Join(data, "")}, nil
			}
		case strings.HasPrefix(line, "id:"):
			if id, err := strconv.ParseInt(strings.TrimSpace(line[3:]), 10, 64); err == nil {
				ev.id, haveID = id, true
			}
		case strings.HasPrefix(line, "data:"):
			data = append(data, strings.TrimSpace(line[5:]))
		}
	}
}
