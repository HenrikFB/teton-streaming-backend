package occupancy

import (
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/oracle"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/wal"
)

func TestOccupancyMatchesOracle(t *testing.T) {
	rooms := []string{"room_a", "room_b"}
	windows := []time.Duration{time.Minute, 5 * time.Minute, time.Hour}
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
				delta = rapid.SampledFrom([]int64{-hour, hour, 0, -5 * minute, 30 * sec}).Draw(t, "edge delta")
			case 1:
				delta = rapid.Int64Range(-hour, hour).Draw(t, "delta")
			case 2:
				// Whole seconds make ties on ts common.
				delta = rapid.Int64Range(-60, 60).Draw(t, "seconds delta") * sec
			default:
				delta = rapid.Int64Range(-10*sec, 10*sec).Draw(t, "small delta")
			}
			inRoom := rapid.Bool().Draw(t, "in_room")
			recs = append(recs, wal.Record{
				Offset:     int64(i),
				ReceivedAt: received,
				Event: event.Event{
					RoomID: rapid.SampledFrom(rooms).Draw(t, "room"),
					Type:   event.TypePresence,
					TsMs:   received + delta,
					InRoom: &inRoom,
				},
			})
			newest = max(newest, received)
		}

		tr := NewTracker()
		for _, rec := range recs {
			tr.Add(rec.Event.RoomID, rec.Event.TsMs, rec.Offset, rec.ReceivedAt, *rec.Event.InRoom)
		}

		edges := []int64{-1, 0, 1, minute, minute + 1, 5 * minute, 5*minute + 1, hour, hour + 1}
		for range rapid.IntRange(1, 8).Draw(t, "queries") {
			now := newest + rapid.Int64Range(0, 2*hour).Draw(t, "after newest")
			if len(recs) > 0 && rapid.Bool().Draw(t, "near an event") {
				rec := rapid.SampledFrom(recs).Draw(t, "event")
				now = max(newest, rec.Event.TsMs+rapid.SampledFrom(edges).Draw(t, "edge"))
			}
			for _, room := range rooms {
				for _, w := range windows {
					inRoom, pct := tr.Occupancy(room, now, w)
					wantIn, wantPct := oracle.Occupancy(recs, room, time.UnixMilli(now), w)
					if inRoom != wantIn || pct != wantPct {
						t.Fatalf("%s %s at %d: in_room %v pct %v, oracle %v %v", room, w, now, inRoom, pct, wantIn, wantPct)
					}
				}
			}
		}
	})
}
