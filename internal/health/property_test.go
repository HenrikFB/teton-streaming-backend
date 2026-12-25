package health

import (
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/oracle"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/wal"
)

func TestHealthMatchesOracle(t *testing.T) {
	devices := []string{"dev_a", "dev_b", "dev_c"}
	rapid.Check(t, func(t *rapid.T) {
		hour := time.Hour.Milliseconds()
		received := t0
		newest := t0
		n := rapid.IntRange(0, 150).Draw(t, "n")
		recs := make([]wal.Record, 0, n)
		for i := range n {
			switch rapid.IntRange(0, 9).Draw(t, "step kind") {
			case 0:
				received += rapid.Int64Range(0, hour).Draw(t, "jump")
			case 1:
				received -= rapid.Int64Range(0, 50).Draw(t, "jitter back")
			default:
				received += rapid.Int64Range(0, 2*sec).Draw(t, "step")
			}
			var delta int64
			switch rapid.IntRange(0, 4).Draw(t, "delta kind") {
			case 0:
				delta = rapid.SampledFrom([]int64{-hour, hour, 0, -300 * sec, 30 * sec}).Draw(t, "edge delta")
			case 1:
				delta = rapid.Int64Range(-hour, hour).Draw(t, "delta")
			default:
				delta = rapid.Int64Range(-10*sec, 10*sec).Draw(t, "small delta")
			}
			recs = append(recs, wal.Record{
				Offset:     int64(i),
				ReceivedAt: received,
				Event: event.Event{
					DeviceID: rapid.SampledFrom(devices).Draw(t, "device"),
					Type:     event.TypeHeartbeat,
					TsMs:     received + delta,
				},
			})
			newest = max(newest, received)
		}

		tr := NewTracker()
		for _, rec := range recs {
			tr.Add(rec.Event.DeviceID, rec.Event.TsMs, rec.ReceivedAt)
		}

		edges := []int64{-1, 0, 1, 999, sec, 299 * sec, 300*sec - 1, 300 * sec, 300*sec + 999}
		for range rapid.IntRange(1, 8).Draw(t, "queries") {
			now := newest + rapid.Int64Range(0, 2*hour).Draw(t, "after newest")
			if len(recs) > 0 && rapid.Bool().Draw(t, "near a heartbeat") {
				rec := rapid.SampledFrom(recs).Draw(t, "heartbeat")
				now = max(newest, rec.Event.TsMs+rapid.SampledFrom(edges).Draw(t, "edge"))
			}
			for _, d := range devices {
				last, ok, avail := tr.Health(d, now)
				wantLast, wantAvail := oracle.Health(recs, d, time.UnixMilli(now))
				var want int64
				if wantLast != nil {
					want = *wantLast
				}
				if ok != (wantLast != nil) || last != want || avail != wantAvail {
					t.Fatalf("%s at %d: last %d ok %v availability %v, oracle last %d ok %v availability %v",
						d, now, last, ok, avail, want, wantLast != nil, wantAvail)
				}
			}
		}
	})
}
