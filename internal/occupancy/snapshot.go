package occupancy

import "github.com/HenrikFB/careers-challenge-streaming-backend/internal/snapshot"

const (
	// minRoomSize and minPointSize are the fewest bytes a room and a point
	// take in a snapshot.
	minRoomSize  = 3
	minPointSize = 3
)

// AppendSnapshot writes every room's timeline to e.
func (t *Tracker) AppendSnapshot(e *snapshot.Encoder) {
	e.Uvarint(uint64(len(t.rooms)))
	for id, tl := range t.rooms {
		e.String(id)
		e.Varint(tl.newestReceived)
		e.Uvarint(uint64(len(tl.points)))
		for _, p := range tl.points {
			e.Varint(p.tsMs)
			e.Varint(p.offset)
			e.Bool(p.inRoom)
		}
	}
}

// RestoreSnapshot reads a tracker that AppendSnapshot wrote. On a decode
// error the result is incomplete, and d.Err reports why.
func RestoreSnapshot(d *snapshot.Decoder) *Tracker {
	t := NewTracker()
	n := d.Count(minRoomSize)
	for range n {
		id := d.String()
		tl := &timeline{newestReceived: d.Varint()}
		tl.points = make([]point, d.Count(minPointSize))
		for i := range tl.points {
			tl.points[i] = point{tsMs: d.Varint(), offset: d.Varint(), inRoom: d.Bool()}
		}
		if len(tl.points) > 0 {
			t.rooms[id] = tl
		}
	}
	return t
}
