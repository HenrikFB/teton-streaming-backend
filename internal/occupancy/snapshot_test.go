package occupancy

import (
	"math/rand/v2"
	"strconv"
	"testing"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/snapshot"
)

// A tracker restored from a snapshot answers like the original, and keeps
// doing so as both take the same further events, late ones and ties included.
func TestSnapshotRoundTrip(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	const start = int64(1_779_537_600_000)
	type ev struct {
		ts, received int64
		inRoom       bool
	}
	evs := make([]ev, 6000)
	for i := range evs {
		received := start + int64(i)*900
		ts := received - rng.Int64N(600_000)
		if i%5 == 0 {
			ts = received - received%1000 // ties on whole seconds
		}
		evs[i] = ev{ts, received, rng.IntN(2) == 0}
	}
	presence := func(tr *Tracker, i int) {
		tr.Add("room_"+strconv.Itoa(i%4), evs[i].ts, int64(i), evs[i].received, evs[i].inRoom)
	}

	orig := NewTracker()
	for i := range 3000 {
		presence(orig, i)
	}
	var e snapshot.Encoder
	orig.AppendSnapshot(&e)
	d := snapshot.NewDecoder(e.Bytes())
	restored := RestoreSnapshot(d)
	if err := d.Err(); err != nil {
		t.Fatal(err)
	}

	compare := func(at int64) {
		t.Helper()
		for i := range 5 {
			id := "room_" + strconv.Itoa(i)
			for _, w := range []time.Duration{time.Minute, 5 * time.Minute, time.Hour} {
				in1, p1 := orig.Occupancy(id, at, w)
				in2, p2 := restored.Occupancy(id, at, w)
				if in1 != in2 || p1 != p2 {
					t.Fatalf("%s %s at %d: %v %v vs %v %v", id, w, at, in1, p1, in2, p2)
				}
			}
		}
	}
	compare(start + 3000*900)
	for i := 3000; i < 6000; i++ {
		presence(orig, i)
		presence(restored, i)
	}
	compare(start + 6000*900)
	compare(start + 6000*900 + 30*60_000)
}

func TestRestoreSnapshotRejectsGarbage(t *testing.T) {
	d := snapshot.NewDecoder([]byte{5, 1})
	RestoreSnapshot(d)
	if d.Err() == nil {
		t.Fatal("garbage accepted")
	}
}
