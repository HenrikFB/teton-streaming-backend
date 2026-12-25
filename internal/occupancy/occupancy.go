// Package occupancy is the per-room occupancy aggregate in section 5.4. Each
// room keeps its presence events sorted by (ts, offset), and the room's state
// at time t is the value of the latest event with ts <= t. A late event is
// inserted where it belongs, and every window that covers it sees it on the
// next query; nothing is recomputed.
//
// A Tracker is not safe for concurrent use. It has one writer, and its owner
// guards reads with its own lock.
package occupancy

import (
	"slices"
	"sort"
	"time"
)

// retention is how far below a room's newest received_at its timeline must
// reach: the longest window, an hour, plus five minutes of margin.
const retention = time.Hour + 5*time.Minute

// Tracker holds the presence timeline of every room that has had a presence event.
type Tracker struct {
	rooms map[string]*timeline
}

type timeline struct {
	points         []point
	newestReceived int64
}

type point struct {
	tsMs   int64
	offset int64
	inRoom bool
}

func (p point) before(q point) bool {
	return p.tsMs < q.tsMs || (p.tsMs == q.tsMs && p.offset < q.offset)
}

// NewTracker returns an empty tracker.
func NewTracker() *Tracker {
	return &Tracker{rooms: make(map[string]*timeline)}
}

// Rooms returns how many rooms have had a presence event.
func (t *Tracker) Rooms() int { return len(t.rooms) }

// Add records one presence event. offset breaks ties on ts. receivedAtMs is
// the record's received_at and decides what retention drops, so replaying the
// same records builds the same state.
func (t *Tracker) Add(roomID string, tsMs, offset, receivedAtMs int64, inRoom bool) {
	tl := t.rooms[roomID]
	if tl == nil {
		tl = &timeline{newestReceived: receivedAtMs}
		t.rooms[roomID] = tl
	}
	tl.insert(point{tsMs: tsMs, offset: offset, inRoom: inRoom})
	tl.newestReceived = max(tl.newestReceived, receivedAtMs)
	tl.compact(tl.newestReceived - retention.Milliseconds())
}

// Occupancy returns in_room and occupied_pct over [nowMs-window, nowMs]. An
// unknown room is not occupied. The answer is exact for windows up to an hour
// and every nowMs at or after the newest received_at the tracker has seen.
func (t *Tracker) Occupancy(roomID string, nowMs int64, window time.Duration) (inRoom bool, occupiedPct float64) {
	tl := t.rooms[roomID]
	if tl == nil {
		return false, 0
	}
	w := window.Milliseconds()
	return tl.points[len(tl.points)-1].inRoom, float64(tl.occupied(nowMs-w, nowMs)) / float64(w)
}

func (tl *timeline) insert(p point) {
	n := len(tl.points)
	if n == 0 || tl.points[n-1].before(p) {
		tl.points = append(tl.points, p)
		return
	}
	i := sort.Search(n, func(i int) bool { return p.before(tl.points[i]) })
	tl.points = slices.Insert(tl.points, i, p)
}

// compact drops the events no query can reach: everything before the latest
// event at or below cutoff. That event stays, because it is the state at the
// start of every window that begins after cutoff. It only copies when at
// least half the slice can go, so the cost per event is amortized O(1).
func (tl *timeline) compact(cutoff int64) {
	i := sort.Search(len(tl.points), func(i int) bool { return tl.points[i].tsMs > cutoff }) - 1
	if i <= 0 || i < len(tl.points)/2 {
		return
	}
	tl.points = slices.Delete(tl.points, 0, i)
}

// occupied returns the milliseconds in [start, end] where the state is true.
func (tl *timeline) occupied(start, end int64) int64 {
	pts := tl.points
	i := sort.Search(len(pts), func(i int) bool { return pts[i].tsMs > start })
	state := i > 0 && pts[i-1].inRoom
	prev := start
	var total int64
	for ; i < len(pts) && pts[i].tsMs < end; i++ {
		if state {
			total += pts[i].tsMs - prev
		}
		state = pts[i].inRoom
		prev = pts[i].tsMs
	}
	if state {
		total += end - prev
	}
	return total
}
