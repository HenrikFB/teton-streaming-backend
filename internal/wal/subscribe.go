package wal

import (
	"slices"
	"sync"
	"sync/atomic"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
)

// Batch is one commit as one subscriber sees it: offsets [From, To) were
// committed, and Records holds the ones of the subscribed types. A batch
// without records still moves the subscriber past From and To.
type Batch struct {
	From, To int64
	Records  []Record
}

// Subscription receives every commit after Subscribe, as long as C has room.
// When C is full the commit is dropped for this subscriber and Overflow is
// signalled; the subscriber then reads the missing records from the log,
// where they are already visible.
type Subscription struct {
	C        <-chan Batch
	Overflow <-chan struct{}
}

type subscriber struct {
	types    []event.Type
	c        chan Batch
	overflow chan struct{}
}

func (s *subscriber) wants(t event.Type) bool {
	return s.types == nil || slices.Contains(s.types, t)
}

// hub hands commits to subscribers without ever blocking the publisher.
// Publishers must call publish in offset order.
type hub struct {
	mu   sync.Mutex
	subs atomic.Pointer[[]*subscriber]
}

// subscribe registers a subscriber for types; nil types means every record.
// buffer is the capacity of C in batches and is at least 1.
func (h *hub) subscribe(types []event.Type, buffer int) *Subscription {
	s := &subscriber{
		types:    slices.Clone(types),
		c:        make(chan Batch, max(buffer, 1)),
		overflow: make(chan struct{}, 1),
	}
	h.mu.Lock()
	var subs []*subscriber
	if old := h.subs.Load(); old != nil {
		subs = slices.Clone(*old)
	}
	subs = append(subs, s)
	h.subs.Store(&subs)
	h.mu.Unlock()
	return &Subscription{C: s.c, Overflow: s.overflow}
}

func (h *hub) active() bool {
	subs := h.subs.Load()
	return subs != nil && len(*subs) > 0
}

// publish sends the commit of offsets [from, to) to every subscriber. recs
// must not be changed afterwards.
func (h *hub) publish(from, to int64, recs []Record) {
	subs := h.subs.Load()
	if subs == nil {
		return
	}
	for _, s := range *subs {
		b := Batch{From: from, To: to}
		if s.types == nil {
			b.Records = recs
		} else {
			for _, rec := range recs {
				if s.wants(rec.Event.Type) {
					b.Records = append(b.Records, rec)
				}
			}
		}
		select {
		case s.c <- b:
		default:
			select {
			case s.overflow <- struct{}{}:
			default:
			}
		}
	}
}
