package occupancy

import (
	"testing"
	"time"
)

var sink float64

// BenchmarkOccupancy queries one room that has had an event every second for
// the last hour. Only the window length changes, so the time per query shows
// the k in O(log n + k).
func BenchmarkOccupancy(b *testing.B) {
	tr := NewTracker()
	for i := int64(0); i < 3600; i++ {
		ts := t0 - (3599-i)*sec
		tr.Add("room_000", ts, i, ts, i%7 < 4)
	}
	for _, tc := range []struct {
		name   string
		window time.Duration
	}{
		{"1m", time.Minute},
		{"5m", 5 * time.Minute},
		{"1h", time.Hour},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				_, sink = tr.Occupancy("room_000", t0, tc.window)
			}
		})
	}
}
