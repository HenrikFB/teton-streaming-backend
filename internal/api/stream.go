package api

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/alarm"
)

// stream serves the live alarm feed (ADR 0009). It subscribes first, then
// replays the gap since the client's cursor, then switches to live, so a
// reconnect with Last-Event-ID gets every alarm exactly once: no gaps and no
// duplicates. A client without a cursor starts at the newest alarm. The opening
// frame carries the cursor, so a client that loses its connection before its
// first alarm can resume too.
func (h *handler) stream(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	roomID := r.URL.Query().Get("room_id")

	// The cursor is after_id, or Last-Event-ID (what EventSource sends on
	// reconnect) when after_id is absent.
	afterID := h.state.NewestAlarmID()
	if s := r.URL.Query().Get("after_id"); s != "" {
		id, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, reasonBody{Reason: "invalid_after_id"})
			return
		}
		afterID = id
	} else if s := r.Header.Get("Last-Event-ID"); s != "" {
		id, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, reasonBody{Reason: "invalid_after_id"})
			return
		}
		afterID = id
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	// Register before reading head: anything at or below head is replayed from
	// the store, anything above it arrives live, so no alarm can slip between.
	sub := h.state.SubscribeFeed(roomID)
	if h.state.subscribeHook != nil {
		h.state.subscribeHook()
	}
	head := h.state.NewestAlarmID()
	feed := h.state.Feed()
	feed.AddSubscriber()
	disconnect := "client"
	defer func() {
		sub.Close()
		feed.RemoveSubscriber()
		if disconnect == "overflow" {
			feed.RecordOverflow()
		} else {
			feed.RecordClientDisconnect()
		}
	}()

	// A frame without data sets the client's Last-Event-ID but is no event.
	writeEvent(w, flusher, fmt.Sprintf("retry: 1000\nid: %d\n\n", afterID))

	for _, a := range h.state.Alarms(alarm.Query{AfterID: &afterID, RoomID: roomID}) {
		if a.ID > head {
			break
		}
		writeAlarm(w, flusher, a)
	}

	ticker := time.NewTicker(h.keepAlive)
	defer ticker.Stop()
	for {
		select {
		case a := <-sub.C:
			if a.ID <= head { // already replayed
				continue
			}
			writeAlarm(w, flusher, a)
		case <-sub.Kick:
			disconnect = "overflow"
			return
		case <-ticker.C:
			writeEvent(w, flusher, ": ping\n\n")
		case <-r.Context().Done():
			return
		}
	}
}

// writeAlarm writes one alarm as an SSE event and flushes it.
func writeAlarm(w io.Writer, flusher http.Flusher, a alarm.Alarm) {
	body, _ := json.Marshal(newAlarmBody(a))
	_, _ = fmt.Fprintf(w, "id: %d\nevent: fall_warn\ndata: %s\n\n", a.ID, body)
	flusher.Flush()
}

// writeEvent writes a raw SSE frame (opening frame or keep-alive comment).
func writeEvent(w io.Writer, flusher http.Flusher, frame string) {
	_, _ = io.WriteString(w, frame)
	flusher.Flush()
}
