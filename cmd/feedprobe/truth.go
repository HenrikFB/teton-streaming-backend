package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"sort"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/obs"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/truth"
)

// probeBounds starts at 50 µs so sub-millisecond feed times are not flattened
// into a single bucket.
var probeBounds = []float64{
	0.00005, 0.0001, 0.0002, 0.0005, 0.001, 0.002, 0.005, 0.01,
	0.02, 0.05, 0.1, 0.2, 0.5, 1, 2, 5, 10, 30, 60,
}

func newProbeHist() *obs.Histogram { return obs.NewHistogram(probeBounds...) }

func histStats(h *obs.Histogram) obs.LatencyStats {
	return obs.LatencyStats{P50: h.Quantile(0.50), P95: h.Quantile(0.95), P99: h.Quantile(0.99), Count: h.Count()}
}

// truthReport compares the delivered alarm set with the accepted falls in the
// load generator's ground truth. It also breaks total latency at the server's
// received_at timestamp.
type truthReport struct {
	Expected          int              `json:"expected"`
	Observed          int              `json:"observed"`
	Missing           int              `json:"missing"`
	Extra             int              `json:"extra"`
	Wrong             int              `json:"wrong"`
	DuplicateEventIDs int              `json:"duplicate_event_ids"`
	PlanToClient      obs.LatencyStats `json:"plan_to_client_seconds"`
	BeforeReceipt     obs.LatencyStats `json:"plan_to_received_at_seconds"`
	ClientFromReceipt obs.LatencyStats `json:"received_at_to_client_seconds"`
	MissingSamples    []string         `json:"missing_samples,omitempty"`
	ExtraSamples      []string         `json:"extra_samples,omitempty"`
	WrongSamples      []string         `json:"wrong_samples,omitempty"`
	Problems          []string         `json:"problems,omitempty"`
}

func (r *truthReport) OK() bool {
	return r.Missing == 0 && r.Extra == 0 && r.Wrong == 0 && r.DuplicateEventIDs == 0 && len(r.Problems) == 0
}

func (r *truthReport) print(w io.Writer) {
	_, _ = fmt.Fprintf(w, "truth expected=%d observed=%d missing=%d extra=%d wrong=%d duplicate_event_ids=%d\n",
		r.Expected, r.Observed, r.Missing, r.Extra, r.Wrong, r.DuplicateEventIDs)
	_, _ = fmt.Fprintf(w, "plan-to-client        p50=%.6fs p95=%.6fs p99=%.6fs count=%d\n",
		r.PlanToClient.P50, r.PlanToClient.P95, r.PlanToClient.P99, r.PlanToClient.Count)
	_, _ = fmt.Fprintf(w, "plan-to-received_at   p50=%.6fs p95=%.6fs p99=%.6fs count=%d (transport, gate and body read)\n",
		r.BeforeReceipt.P50, r.BeforeReceipt.P95, r.BeforeReceipt.P99, r.BeforeReceipt.Count)
	_, _ = fmt.Fprintf(w, "received_at-to-client p50=%.6fs p95=%.6fs p99=%.6fs count=%d (server and feed)\n",
		r.ClientFromReceipt.P50, r.ClientFromReceipt.P95, r.ClientFromReceipt.P99, r.ClientFromReceipt.Count)
	for _, s := range r.MissingSamples {
		_, _ = fmt.Fprintf(w, "  missing %s\n", s)
	}
	for _, s := range r.ExtraSamples {
		_, _ = fmt.Fprintf(w, "  extra %s\n", s)
	}
	for _, s := range r.WrongSamples {
		_, _ = fmt.Fprintf(w, "  wrong %s\n", s)
	}
	for _, s := range r.Problems {
		_, _ = fmt.Fprintf(w, "  problem %s\n", s)
	}
}

type expectedFall struct {
	key    string
	room   string
	id     int64
	haveID bool
	planAt int64
}

func analyzeTruth(observations map[int64]alarmObservation, run *truth.Run, room string) *truthReport {
	rep := &truthReport{Observed: len(observations)}
	expected := make(map[string]expectedFall)
	for _, a := range run.Attempts {
		if a.Outcome != truth.Accepted {
			continue
		}
		ev, err := a.Decode()
		if err != nil {
			rep.Problems = append(rep.Problems, err.Error())
			continue
		}
		if ev.Type != event.TypeFallWarn {
			continue
		}
		if room != "" && ev.RoomID != room {
			continue
		}
		key := (truth.FallKey{DeviceID: ev.DeviceID, TsMs: ev.TsMs}).EventID()
		cur, ok := expected[key]
		if !ok {
			expected[key] = expectedFall{key: key, room: ev.RoomID, planAt: a.PlanAt}
			cur = expected[key]
		}
		candidate := expectedFall{key: key, room: ev.RoomID, planAt: a.PlanAt}
		if a.Offset != nil {
			candidate.id, candidate.haveID = *a.Offset, true
		}
		cur = betterFall(cur, candidate)
		expected[key] = cur
	}
	rep.Expected = len(expected)

	total := newProbeHist()
	before := newProbeHist()
	after := newProbeHist()
	ids := make([]int64, 0, len(observations))
	for id := range observations {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })

	matched := make(map[string]bool)
	for _, id := range ids {
		ob := observations[id]
		exp, ok := expected[ob.EventID]
		if !ok || matched[ob.EventID] {
			if ok {
				rep.Extra++
				rep.ExtraSamples = appendSample(rep.ExtraSamples, fmt.Sprintf("%s as alarm_id=%d (second alarm for key)", ob.EventID, ob.ID))
			} else {
				rep.Extra++
				rep.ExtraSamples = appendSample(rep.ExtraSamples, fmt.Sprintf("alarm_id=%d event_id=%q", ob.ID, ob.EventID))
			}
			continue
		}
		matched[ob.EventID] = true
		if exp.haveID && ob.ID != exp.id {
			rep.Wrong++
			rep.WrongSamples = appendSample(rep.WrongSamples, fmt.Sprintf("%s: want alarm_id=%d, got %d", ob.EventID, exp.id, ob.ID))
		}
		planTime := time.Unix(0, exp.planAt)
		arrived := time.Unix(0, ob.ArrivedAt)
		total.Observe(arrived.Sub(planTime).Seconds())
		if ob.ReceivedAtMs > 0 {
			received := time.UnixMilli(ob.ReceivedAtMs)
			before.Observe(received.Sub(planTime).Seconds())
			after.Observe(arrived.Sub(received).Seconds())
		}
	}
	for _, exp := range expected {
		if !matched[exp.key] {
			rep.Missing++
			rep.MissingSamples = appendSample(rep.MissingSamples, exp.key)
		}
	}
	// Any second observation with the same event id was already counted as an
	// extra above; report how often the service reused a key this way.
	perKey := make(map[string]int)
	for _, ob := range observations {
		perKey[ob.EventID]++
	}
	for _, n := range perKey {
		if n > 1 {
			rep.DuplicateEventIDs++
		}
	}
	rep.PlanToClient = histStats(total)
	rep.BeforeReceipt = histStats(before)
	rep.ClientFromReceipt = histStats(after)
	return rep
}

func betterFall(a, b expectedFall) expectedFall {
	switch {
	case b.haveID && !a.haveID:
		return b
	case b.haveID == a.haveID && b.haveID && b.id < a.id:
		return b
	case b.haveID == a.haveID && !b.haveID && b.planAt < a.planAt:
		return b
	case b.haveID == a.haveID && b.haveID && b.id == a.id && b.planAt < a.planAt:
		return b
	default:
		return a
	}
}

func appendSample(dst []string, s string) []string {
	if len(dst) >= 20 {
		return dst
	}
	return append(dst, s)
}

type probeReportFile struct {
	URL          string             `json:"url"`
	Room         string             `json:"room,omitempty"`
	Deliveries   int64              `json:"deliveries"`
	Unique       int                `json:"unique"`
	Dups         int64              `json:"duplicates"`
	Gaps         int64              `json:"gaps"`
	GapsKnown    bool               `json:"gaps_known"`
	Truth        *truthReport       `json:"truth,omitempty"`
	Observations []alarmObservation `json:"observations"`
}

func writeReport(path, baseURL, room string, snap probeSnapshot, gaps int64, gapsKnown bool, tr *truthReport, obsMap map[int64]alarmObservation) error {
	ids := make([]int64, 0, len(obsMap))
	for id := range obsMap {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	list := make([]alarmObservation, 0, len(ids))
	for _, id := range ids {
		list = append(list, obsMap[id])
	}
	rep := probeReportFile{
		URL: baseURL, Room: room, Deliveries: snap.total, Unique: len(list), Dups: snap.dups,
		Gaps: gaps, GapsKnown: gapsKnown, Truth: tr, Observations: list,
	}
	b, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return err
	}
	b = append(b, '\n')
	return os.WriteFile(path, b, 0o644)
}
