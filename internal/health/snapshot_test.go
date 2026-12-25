package health

import (
	"math/rand/v2"
	"strconv"
	"testing"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/snapshot"
)

// A tracker restored from a snapshot answers like the original, and keeps
// doing so as both take the same further heartbeats, including ones beyond
// the ring that wait in overflow.
func TestSnapshotRoundTrip(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	const start = int64(1_779_537_600_000)
	type hb struct{ ts, received int64 }
	hbs := make([]hb, 4000)
	for i := range hbs {
		received := start + int64(i)*700
		ts := received + rng.Int64N(3_600_000) - 1_800_000
		if i%17 == 0 {
			ts = received + 1_500_000 // far future: overflow
		}
		hbs[i] = hb{ts, received}
	}
	heartbeat := func(tr *Tracker, i int) {
		tr.Add("dev_"+strconv.Itoa(i%7), hbs[i].ts, hbs[i].received)
	}

	orig := NewTracker()
	for i := range 2000 {
		heartbeat(orig, i)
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
		for i := range 8 {
			id := "dev_" + strconv.Itoa(i)
			l1, ok1, a1 := orig.Health(id, at)
			l2, ok2, a2 := restored.Health(id, at)
			if l1 != l2 || ok1 != ok2 || a1 != a2 {
				t.Fatalf("%s at %d: %d %v %v vs %d %v %v", id, at, l1, ok1, a1, l2, ok2, a2)
			}
		}
	}
	compare(start + 2000*700)
	for i := 2000; i < 4000; i++ {
		heartbeat(orig, i)
		heartbeat(restored, i)
	}
	for _, at := range []int64{start + 4000*700, start + 4000*700 + 1_000_000, start + 4000*700 + 1_600_000} {
		compare(at)
	}
}

func TestRestoreSnapshotRejectsGarbage(t *testing.T) {
	d := snapshot.NewDecoder([]byte{200, 1, 2})
	RestoreSnapshot(d)
	if d.Err() == nil {
		t.Fatal("garbage accepted")
	}
}
