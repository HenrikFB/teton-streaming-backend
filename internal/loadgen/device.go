package loadgen

import (
	"fmt"
	"math"
	"math/rand/v2"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
)

var eventTypes = [...]event.Type{
	event.TypeHeartbeat,
	event.TypeMotion,
	event.TypePresence,
	event.TypeSleepState,
	event.TypeNetStatus,
	event.TypeFallWarn,
}

var eventWeights = [...]int{50, 15, 4, 3, 3, 1}

// device owns one device's deterministic event stream. The generator's random
// choices are per device, so changing the worker count never changes what a
// device sends.
type device struct {
	index   int
	id      string
	room    string
	rng     *rand.Rand
	seq     uint64
	skew    time.Duration
	offline bool
	offAt   time.Duration
	offFor  time.Duration
}

func newDevice(index int, seed int64, skew time.Duration, offline bool, at, forDur time.Duration) *device {
	rng := rand.New(rand.NewPCG(mix(uint64(seed), uint64(index)+0x9e3779b97f4a7c15), uint64(index)*0xbf58476d1ce4e5b9+1))
	d := &device{
		index:   index,
		id:      fmt.Sprintf("dev_%04d", index),
		room:    fmt.Sprintf("room_%03d", index/2),
		rng:     rng,
		offline: offline,
		offAt:   at,
		offFor:  forDur,
	}
	if skew > 0 {
		r := rand.New(rand.NewPCG(mix(uint64(seed)^0x5bd1e995, uint64(index)+7), 0xd1b54a32d192ed03))
		d.skew = time.Duration((r.Float64()*2 - 1) * float64(skew))
	}
	return d
}

// offlineDevices selects the offline set once for the whole run. The result is
// a set, so it cannot change while the run is in progress as in F13.
func offlineDevices(count int, fraction float64, seed int64) []bool {
	selected := make([]bool, count)
	if fraction <= 0 || count == 0 {
		return selected
	}
	k := int(math.Floor(float64(count)*fraction + 1e-9))
	if k > count {
		k = count
	}
	order := make([]int, count)
	for i := range order {
		order[i] = i
	}
	r := rand.New(rand.NewPCG(mix(uint64(seed)^0xa5a5a5a5, 0x1234), 0x9e3779b97f4a7c15))
	for i := count - 1; i > 0; i-- {
		j := r.IntN(i + 1)
		order[i], order[j] = order[j], order[i]
	}
	for i := 0; i < k; i++ {
		selected[order[i]] = true
	}
	return selected
}

// planned is one event at the time it becomes eligible to send. For an event
// generated while its device is offline, plan is the reconnect time: holding
// it was intended, so it must not look like latency before it is due.
type planned struct {
	plan    time.Duration
	ordinal uint64 // per-device generation order; copies precede their original
	ev      event.Event
}

// generate creates the events for one offered slot. It returns them in the
// send order: jitter copies first, then the original, all with the same ts.
func (d *device) generate(due time.Duration, runStart time.Time, ordinal uint64) []planned {
	typeID := pickType(d.rng)
	seq := d.seq + 1
	d.seq = seq

	tsMs := runStart.Add(due).Add(d.skew).UnixMilli()
	ev := event.Event{
		DeviceID: d.id,
		RoomID:   d.room,
		Type:     typeID,
		TsMs:     tsMs,
		Seq:      ptr(seq),
	}
	fillPayload(d.rng, &ev)

	plan := due
	if d.offline && due >= d.offAt && due < d.offAt+d.offFor {
		plan = d.offAt + d.offFor
	}

	if typeID != event.TypeFallWarn {
		return []planned{{plan: plan, ordinal: ordinal, ev: ev}}
	}

	jitter := 1 + d.rng.IntN(3)
	out := make([]planned, 0, jitter)
	for i := 1; i < jitter; i++ {
		d.seq++
		copyEv := ev
		copyEv.Seq = ptr(d.seq)
		out = append(out, planned{plan: plan, ordinal: ordinal, ev: copyEv})
		ordinal++
	}
	out = append(out, planned{plan: plan, ordinal: ordinal, ev: ev})
	return out
}

func pickType(r *rand.Rand) event.Type {
	n := r.IntN(76)
	acc := 0
	for i, w := range eventWeights {
		acc += w
		if n < acc {
			return eventTypes[i]
		}
	}
	return eventTypes[len(eventTypes)-1]
}

func fillPayload(r *rand.Rand, ev *event.Event) {
	switch ev.Type {
	case event.TypePresence:
		v := r.IntN(2) == 1
		ev.InRoom = &v
	case event.TypeMotion:
		v := math.Round(r.Float64()*100) / 100
		ev.Magnitude = &v
	case event.TypeSleepState:
		states := [...]string{"asleep", "awake", "unknown"}
		ev.SleepState = states[r.IntN(len(states))]
	case event.TypeFallWarn:
		v := math.Round((0.7+r.Float64()*0.29)*100) / 100
		ev.Confidence = &v
	case event.TypeNetStatus:
		v := float64(-90 + r.IntN(41))
		ev.RSSI = &v
	}
}

func ptr[T any](v T) *T { return &v }

func mix(a, b uint64) uint64 {
	x := a + b*0x9e3779b97f4a7c15
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	return x ^ (x >> 31)
}
