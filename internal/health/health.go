// Package health is the per-device health aggregate in section 5.3: the
// largest heartbeat ts and availability_5m, the share of the last 300
// one-second slots that hold at least one heartbeat.
//
// A Tracker is not safe for concurrent use. It has one writer, and its owner
// guards reads with its own lock.
package health

// Tracker holds the health of every device that has sent a heartbeat.
type Tracker struct {
	devices map[string]*device
}

type device struct {
	lastMs int64
	ring   ring
}

// NewTracker returns an empty tracker.
func NewTracker() *Tracker {
	return &Tracker{devices: make(map[string]*device)}
}

// Devices returns how many devices have sent a heartbeat.
func (t *Tracker) Devices() int { return len(t.devices) }

// Add records one heartbeat. receivedAtMs is the record's received_at. It
// decides which seconds the ring keeps, so replaying the same records builds
// the same state.
func (t *Tracker) Add(deviceID string, tsMs, receivedAtMs int64) {
	d := t.devices[deviceID]
	if d == nil {
		d = &device{lastMs: tsMs}
		t.devices[deviceID] = d
	}
	d.lastMs = max(d.lastMs, tsMs)
	d.ring.add(second(tsMs), second(receivedAtMs))
}

// Health returns the largest heartbeat ts and availability_5m at nowMs. ok is
// false when the device has sent no heartbeat. The answer is exact for every
// nowMs at or after the newest received_at the tracker has seen.
func (t *Tracker) Health(deviceID string, nowMs int64) (lastMs int64, ok bool, availability float64) {
	d := t.devices[deviceID]
	if d == nil {
		return 0, false, 0
	}
	return d.lastMs, true, float64(d.ring.count(second(nowMs))) / WindowSlots
}
