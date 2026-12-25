package health

import "github.com/HenrikFB/careers-challenge-streaming-backend/internal/snapshot"

// minDeviceSize is the fewest bytes one device takes in a snapshot: the ring
// words plus one byte for each varint and the empty id's length.
const minDeviceSize = len(ring{}.words)*8 + 4

// AppendSnapshot writes every device's state to e.
func (t *Tracker) AppendSnapshot(e *snapshot.Encoder) {
	e.Uvarint(uint64(len(t.devices)))
	for id, d := range t.devices {
		e.String(id)
		e.Varint(d.lastMs)
		e.Varint(d.ring.base)
		for _, w := range d.ring.words {
			e.Uint64(w)
		}
		e.Uvarint(uint64(len(d.ring.overflow)))
		for _, s := range d.ring.overflow {
			e.Varint(s)
		}
	}
}

// RestoreSnapshot reads a tracker that AppendSnapshot wrote. On a decode
// error the result is incomplete, and d.Err reports why.
func RestoreSnapshot(d *snapshot.Decoder) *Tracker {
	t := NewTracker()
	n := d.Count(minDeviceSize)
	for range n {
		id := d.String()
		dev := &device{lastMs: d.Varint()}
		dev.ring.base = d.Varint()
		for i := range dev.ring.words {
			dev.ring.words[i] = d.Uint64()
		}
		if m := d.Count(1); m > 0 {
			dev.ring.overflow = make([]int64, m)
			for i := range dev.ring.overflow {
				dev.ring.overflow[i] = d.Varint()
			}
		}
		t.devices[id] = dev
	}
	return t
}
