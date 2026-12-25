package health

import (
	"math/bits"
	"slices"
)

const (
	// WindowSlots is the availability window in one-second slots.
	WindowSlots = 300

	ringSlots = 1024

	// behind is how far below the newest received second the ring starts:
	// the window plus a minute of slack for a query clock that lags received_at.
	behind = WindowSlots + 60
)

// ring is a bitset over the seconds [base, base+ringSlots). Second s is bit
// s mod ringSlots. A heartbeat beyond the top waits in overflow, sorted and
// without repeats, until base moves up to it.
type ring struct {
	base     int64
	words    [ringSlots / 64]uint64
	overflow []int64
}

// add marks second sec and moves base up to receivedSec-behind.
func (r *ring) add(sec, receivedSec int64) {
	r.advance(receivedSec - behind)
	switch {
	case sec < r.base:
		// No query at or after receivedSec has this second in its window.
	case sec < r.base+ringSlots:
		r.set(sec)
	default:
		if i, found := slices.BinarySearch(r.overflow, sec); !found {
			r.overflow = slices.Insert(r.overflow, i, sec)
		}
	}
}

// advance moves base up to newBase. Bits for seconds that leave the ring are
// cleared before their positions are reused, and overflow seconds that now
// fit move into the ring.
func (r *ring) advance(newBase int64) {
	if newBase <= r.base {
		return
	}
	if newBase-r.base >= ringSlots {
		r.words = [ringSlots / 64]uint64{}
	} else {
		for s := r.base; s < newBase; s++ {
			r.clear(s)
		}
	}
	r.base = newBase

	kept := r.overflow[:0]
	for _, s := range r.overflow {
		if s >= r.base+ringSlots {
			kept = append(kept, s)
		} else if s >= r.base {
			r.set(s)
		}
	}
	r.overflow = kept
}

// count returns how many seconds in (nowSec-WindowSlots, nowSec] hold a heartbeat.
func (r *ring) count(nowSec int64) int {
	lo := max(nowSec-WindowSlots+1, r.base)
	hi := min(nowSec, r.base+ringSlots-1)
	n := 0
	for s := lo; s <= hi; {
		p := pos(s)
		// The ring size is a multiple of 64, so a span never wraps inside a word.
		span := min(64-p%64, hi-s+1)
		mask := (^uint64(0) >> (64 - span)) << (p % 64)
		n += bits.OnesCount64(r.words[p/64] & mask)
		s += span
	}
	for _, s := range r.overflow {
		if s > nowSec-WindowSlots && s <= nowSec {
			n++
		}
	}
	return n
}

func (r *ring) set(sec int64) {
	p := pos(sec)
	r.words[p/64] |= 1 << (p % 64)
}

func (r *ring) clear(sec int64) {
	p := pos(sec)
	r.words[p/64] &^= 1 << (p % 64)
}

func pos(sec int64) int64 {
	p := sec % ringSlots
	if p < 0 {
		p += ringSlots
	}
	return p
}

// second returns the UTC second that contains the millisecond ms.
func second(ms int64) int64 {
	if ms < 0 {
		return (ms - 999) / 1000
	}
	return ms / 1000
}
