package loadgen

import (
	"sort"
	"time"
)

// segment is a constant-rate part of the run.
type segment struct {
	start, end time.Duration
	rate       float64 // events per second across all devices
	cumulative float64 // events before start
}

// Timeline maps offered event counts to times. Integrating the rate over an
// interval makes burst boundaries exact: an event's planned time is the point
// where its ordinal in the offered stream falls, independent of when any
// worker gets around to generating it.
type Timeline struct {
	segments []segment
	total    float64
}

// NewTimeline builds the piecewise-constant rate for a run. Where burst
// windows overlap, the largest multiplier applies.
func NewTimeline(base float64, duration time.Duration, bursts []Burst) *Timeline {
	points := []time.Duration{0, duration}
	for _, b := range bursts {
		start := min(max(b.Start, 0), duration)
		end := min(b.Start+b.Duration, duration)
		if end <= start {
			continue
		}
		points = append(points, start, end)
	}
	sort.Slice(points, func(i, j int) bool { return points[i] < points[j] })
	unique := points[:0]
	for _, p := range points {
		if len(unique) == 0 || unique[len(unique)-1] != p {
			unique = append(unique, p)
		}
	}

	t := &Timeline{}
	cumulative := 0.0
	for i := 0; i+1 < len(unique); i++ {
		start, end := unique[i], unique[i+1]
		mid := start + (end-start)/2
		mult := 1.0
		for _, b := range bursts {
			if mid >= b.Start && mid < b.Start+b.Duration && b.Multiplier > mult {
				mult = b.Multiplier
			}
		}
		rate := base * mult
		t.segments = append(t.segments, segment{start: start, end: end, rate: rate, cumulative: cumulative})
		cumulative += rate * (end - start).Seconds()
	}
	t.total = cumulative
	return t
}

// Total is the number of events the rate offers over the whole run.
func (t *Timeline) Total() float64 { return t.total }

// RateAt returns the offered rate at elapsed time d.
func (t *Timeline) RateAt(d time.Duration) float64 {
	if d < 0 || d >= t.segments[len(t.segments)-1].end {
		return 0
	}
	for _, s := range t.segments {
		if d >= s.start && d < s.end {
			return s.rate
		}
	}
	return 0
}

// Inverse returns the time at which the cumulative offered count reaches
// target. It reports false when target lies beyond the run.
func (t *Timeline) Inverse(target float64) (time.Duration, bool) {
	if target < 0 {
		return 0, true
	}
	if target > t.total {
		return 0, false
	}
	// The last segment ending at exactly target returns the boundary time.
	for _, s := range t.segments {
		span := s.rate * (s.end - s.start).Seconds()
		if target <= s.cumulative+span {
			if s.rate == 0 {
				return s.start, true
			}
			offset := (target - s.cumulative) / s.rate
			d := s.start + time.Duration(offset*float64(time.Second))
			if d > s.end {
				d = s.end
			}
			return d, true
		}
	}
	return t.segments[len(t.segments)-1].end, true
}
