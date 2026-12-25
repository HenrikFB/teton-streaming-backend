package api

import (
	"net/http"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/obs"
)

// RuntimeStats is the part of /stats that is not about the alarm feed. The
// service fills it from the two consumers, the ingest gate and the log head;
// /metrics reads the same values at scrape time.
type RuntimeStats struct {
	EventsPerSecond float64          `json:"events_per_second,omitempty"`
	ConsumerLag     map[string]int64 `json:"consumer_lag_records,omitempty"`
	Ingest          *IngestStats     `json:"ingest,omitempty"`
}

// IngestStats is a snapshot of the ingest concurrency gate.
type IngestStats struct {
	Limit   int   `json:"limit"`
	Active  int64 `json:"active"`
	Waiting int64 `json:"waiting"`
}

type statsBody struct {
	obs.FeedStats
	Devices int           `json:"devices"`
	Rooms   int           `json:"rooms"`
	Alarms  int           `json:"alarms"`
	Runtime *RuntimeStats `json:"runtime,omitempty"`
}

// stats serves the human-readable summary: feed metrics, device, room and
// alarm counts, and runtime counters. It exists so E5-3 and E6 numbers can be
// copied straight into SUBMISSION.md next to the Prometheus /metrics endpoint.
func (h *handler) stats(w http.ResponseWriter, r *http.Request) {
	devices, rooms, alarms := h.state.Counts()
	body := statsBody{FeedStats: h.state.FeedStats(), Devices: devices, Rooms: rooms, Alarms: alarms}
	if h.runtime != nil {
		rt := h.runtime()
		body.Runtime = &rt
	}
	writeJSON(w, http.StatusOK, body)
}
