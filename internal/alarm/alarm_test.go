package alarm

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/oracle"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/wal"
)

const sec = int64(1000)

// t0 is 2026-05-23 12:00:00 UTC in ms.
const t0 = int64(1779537600000)

func fall(offset int64, device, room string, ts int64) Fall {
	return Fall{Offset: offset, ReceivedAtMs: ts, DeviceID: device, RoomID: room, TsMs: ts, Confidence: 0.9}
}

func ids(alarms []Alarm) []int64 {
	out := make([]int64, len(alarms))
	for i, a := range alarms {
		out[i] = a.ID
	}
	return out
}

// The generator sends the copies seq N+1 and N+2 before the original seq N.
// All three share ts, so they are one fall and the alarm id is the first offset.
func TestJitterPatternGivesOneAlarm(t *testing.T) {
	s := NewStore(0)
	ts := t0 - 5*sec
	for offset := int64(10); offset <= 12; offset++ {
		f := fall(offset, "dev_0001", "room_001", ts)
		f.ReceivedAtMs = t0 + offset
		_, isNew := offer(s, f)
		if isNew != (offset == 10) {
			t.Fatalf("offset %d: new %v", offset, isNew)
		}
	}
	got := s.Find(Query{})
	if len(got) != 1 || got[0].ID != 10 || got[0].EventID != "fall:dev_0001:1779537595000" || got[0].ReceivedAtMs != t0+10 {
		t.Fatalf("alarms %+v", got)
	}
	if d := s.Duplicates(); d != 2 {
		t.Fatalf("duplicates %d", d)
	}
}

func TestFirstReceivedCopyWins(t *testing.T) {
	s := NewStore(0)
	first := fall(3, "dev_0001", "room_001", t0)
	second := fall(4, "dev_0001", "room_002", t0)
	second.Confidence = 0.5
	offer(s, first)
	offer(s, second)
	got := s.Find(Query{})
	if len(got) != 1 || got[0].RoomID != "room_001" || got[0].Confidence != 0.9 {
		t.Fatalf("alarms %+v", got)
	}
}

func TestDistinctKeysAreDistinctAlarms(t *testing.T) {
	s := NewStore(0)
	offer(s, fall(0, "dev_0001", "room_001", t0))
	offer(s, fall(1, "dev_0001", "room_001", t0+1))
	offer(s, fall(2, "dev_0002", "room_001", t0))
	if got := ids(s.Find(Query{})); !slices.Equal(got, []int64{0, 2, 1}) {
		t.Fatalf("ids %v", got)
	}
}

func TestLateIsPerRoom(t *testing.T) {
	s := NewStore(0)
	cases := []struct {
		f    Fall
		late bool
	}{
		{fall(0, "dev_0001", "room_001", t0), false},
		{fall(1, "dev_0002", "room_001", t0-60*sec), true},
		{fall(2, "dev_0003", "room_002", t0-60*sec), false},
		{fall(3, "dev_0002", "room_001", t0), false},
		{fall(4, "dev_0002", "room_001", t0+sec), false},
	}
	for _, c := range cases {
		a, _ := offer(s, c.f)
		if a.Late != c.late {
			t.Fatalf("offset %d: late %v, want %v", c.f.Offset, a.Late, c.late)
		}
	}
}

func TestDedupWindow(t *testing.T) {
	s := NewStore(3 * time.Second)
	for i, ts := range []int64{t0, t0 + 3*sec, t0 - 3*sec, t0 + 3*sec + 1, t0 - 3*sec - 1} {
		offer(s, fall(int64(i), "dev_0001", "room_001", ts))
	}
	offer(s, fall(5, "dev_0002", "room_001", t0))
	if got := ids(s.Find(Query{})); !slices.Equal(got, []int64{4, 0, 5, 3}) {
		t.Fatalf("ids %v", got)
	}
}

func TestFind(t *testing.T) {
	s := NewStore(0)
	offer(s, fall(0, "dev_0001", "room_001", t0+2*sec))
	offer(s, fall(1, "dev_0002", "room_002", t0))
	offer(s, fall(2, "dev_0001", "room_002", t0+sec))
	offer(s, fall(3, "dev_0003", "room_001", t0))
	since := t0 + sec
	after := int64(1)
	cases := []struct {
		name string
		q    Query
		want []int64
	}{
		{"all by ts then id", Query{}, []int64{1, 3, 2, 0}},
		{"since is inclusive", Query{SinceMs: &since}, []int64{2, 0}},
		{"after_id in id order", Query{AfterID: &after}, []int64{2, 3}},
		{"room", Query{RoomID: "room_002"}, []int64{1, 2}},
		{"device", Query{DeviceID: "dev_0001"}, []int64{2, 0}},
		{"limit", Query{Limit: 3}, []int64{1, 3, 2}},
		{"combined", Query{AfterID: &after, RoomID: "room_001", Limit: 1}, []int64{3}},
		{"no match", Query{DeviceID: "dev_9999"}, []int64{}},
	}
	for _, c := range cases {
		if got := ids(s.Find(c.q)); !slices.Equal(got, c.want) {
			t.Errorf("%s: ids %v, want %v", c.name, got, c.want)
		}
	}
}

func TestFindWhileOffering(t *testing.T) {
	s := NewStore(0)
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range int64(5000) {
			offer(s, fall(i, fmt.Sprintf("dev_%04d", i%100), "room_001", t0+i))
		}
	})
	for range 4 {
		wg.Go(func() {
			after := int64(-1)
			for after < 4999 {
				for _, a := range s.Find(Query{AfterID: &after}) {
					if a.ID != after+1 {
						t.Errorf("id %d after %d", a.ID, after)
						return
					}
					after = a.ID
				}
			}
		})
	}
	wg.Wait()
}

// Two hours of falls from devices that come and go. Memory stays bounded by
// the horizon, and eviction never changes an answer.
func TestEvictionKeepsAnswersOverTwoHours(t *testing.T) {
	s := NewStore(0)
	rng := rand.New(rand.NewPCG(1, 2))
	var recs []wal.Record
	type key struct {
		device string
		ts     int64
	}
	seen := make(map[key]bool)
	offer := func(device string, ts, received int64) {
		f := Fall{Offset: int64(len(recs)), ReceivedAtMs: received, DeviceID: device, RoomID: "room_001", TsMs: ts, Confidence: 0.9}
		offer(s, f)
		seen[key{device, ts}] = true
		confidence := f.Confidence
		recs = append(recs, wal.Record{
			Offset:     f.Offset,
			ReceivedAt: received,
			Event:      event.Event{DeviceID: device, RoomID: f.RoomID, Type: event.TypeFallWarn, TsMs: ts, Confidence: &confidence},
		})
	}
	// keysSince counts the distinct keys with ts >= cutoff.
	keysSince := func(cutoff int64) int {
		n := 0
		for k := range seen {
			if k.ts >= cutoff {
				n++
			}
		}
		return n
	}
	stored := func() int {
		n := 0
		for _, keys := range s.keys {
			n += len(keys)
		}
		return n
	}

	end := t0 + 2*3600*sec
	for received := t0; received <= end; received += 2 * sec {
		// A stable device falls every 40 s; every 30 s a new device falls once.
		ts := received - rng.Int64N(60*sec)
		for range 1 + rng.IntN(3) {
			offer(fmt.Sprintf("dev_%04d", (received/(2*sec))%20), ts, received)
		}
		if (received-t0)%(30*sec) == 0 {
			offer(fmt.Sprintf("churn_%04d", (received-t0)/(30*sec)), received-sec, received)
		}
		if (received-t0)%sweepEvery.Milliseconds() == 0 {
			newest := received
			must := keysSince(newest - horizon.Milliseconds())
			most := keysSince(newest - horizon.Milliseconds() - sweepEvery.Milliseconds())
			if n := stored(); n < must || n > most {
				t.Fatalf("at +%d s: %d keys stored, want %d to %d", (received-t0)/sec, n, must, most)
			}
		}
	}
	if len(s.keys) > 20+int((horizon+sweepEvery)/(30*time.Second))+1 {
		t.Fatalf("%d devices still have keys", len(s.keys))
	}

	want := oracle.Alarms(recs, 0)
	after := int64(-1)
	got := s.Find(Query{AfterID: &after})
	if len(got) != len(want) {
		t.Fatalf("%d alarms, oracle %d", len(got), len(want))
	}
	for i := range got {
		if got[i] != Alarm(want[i]) {
			t.Fatalf("alarm %d: %+v, oracle %+v", i, got[i], want[i])
		}
	}
}

// TestDedupWindowMergesRealFalls replays the generator's fall pattern and
// measures how many distinct falls a 3 s window merges. ADR 0003 quotes the
// logged numbers (go test -v -run TestDedupWindowMergesRealFalls ./internal/alarm).
func TestDedupWindowMergesRealFalls(t *testing.T) {
	for _, c := range []struct {
		name      string
		rate      float64 // events per second per device
		low, high float64 // accepted share of falls merged by the window
	}{
		{"baseline 1 Hz", 1, 0.01, 0.06},
		{"burst 10 Hz", 10, 0.20, 0.45},
	} {
		t.Run(c.name, func(t *testing.T) {
			falls, exact, windowed := simulateFalls(c.rate)
			if exact != falls {
				t.Fatalf("exact key: %d alarms for %d falls", exact, falls)
			}
			merged := float64(falls-windowed) / float64(falls)
			t.Logf("%d falls: %d alarms with the exact key, %d with a 3 s window (%.1f%% merged)",
				falls, exact, windowed, 100*merged)
			if merged < c.low || merged > c.high {
				t.Fatalf("merged %.3f, want %.2f to %.2f", merged, c.low, c.high)
			}
		})
	}
}

// simulateFalls follows event_generator/generate.py. A device is due every
// 1/rate s, but the loop notices it 0-6 ms late, so the ticks drift. One tick
// in 76 is a fall, sent as 1-3 copies with the same ts.
func simulateFalls(rate float64) (falls, exact, windowed int) {
	rng := rand.New(rand.NewPCG(76, 3))
	exactStore := NewStore(0)
	windowStore := NewStore(3 * time.Second)
	devices := int(2400 / rate)
	end := float64(t0 + 600*sec)
	var offset int64
	for d := range devices {
		device := fmt.Sprintf("dev_%04d", d)
		for at := float64(t0) + rng.Float64()*1000/rate; at < end; at += 1000/rate + rng.Float64()*6 {
			if rng.IntN(76) != 0 {
				continue
			}
			falls++
			for range 1 + rng.IntN(3) {
				f := fall(offset, device, "room_001", int64(at))
				offer(exactStore, f)
				offer(windowStore, f)
				offset++
			}
		}
	}
	return falls, len(exactStore.alarms), len(windowStore.alarms)
}

// offer admits f and publishes the alarm at once, as the lane does after it
// has persisted it.
func offer(s *Store, f Fall) (Alarm, bool) {
	a, ok := s.Admit(f)
	if ok {
		s.Publish([]Alarm{a})
	}
	return a, ok
}
