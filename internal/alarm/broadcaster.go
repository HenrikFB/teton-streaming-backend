package alarm

import "sync"

// Broadcaster fans freshly published alarms out to subscribers. Publish never
// blocks: a subscriber whose queue is full is disconnected (Kick closes) and
// is expected to resume with Last-Event-ID, so a slow client can never delay
// the alarm lane or any other client.
type Broadcaster struct {
	mu   sync.Mutex
	subs map[*subscriber]struct{}
	size int
}

// NewBroadcaster returns a broadcaster whose subscribers each buffer size
// alarms. size below one is raised to one.
func NewBroadcaster(size int) *Broadcaster {
	if size < 1 {
		size = 1
	}
	return &Broadcaster{
		subs: make(map[*subscriber]struct{}),
		size: size,
	}
}

// subscriber is one live connection. roomID is empty for "every room".
type subscriber struct {
	roomID string
	ch     chan Alarm
	kick   chan struct{}
	once   sync.Once
}

// Subscription is a subscriber's live view of the feed. C delivers matching
// alarms in ID order; Kick closes when the subscriber fell behind and must
// resume with Last-Event-ID.
type Subscription struct {
	C    <-chan Alarm
	Kick <-chan struct{}

	closeOnce sync.Once
	b         *Broadcaster
	s         *subscriber
}

// Subscribe registers a subscriber for roomID ("" means every room).
func (b *Broadcaster) Subscribe(roomID string) *Subscription {
	sub := &subscriber{
		roomID: roomID,
		ch:     make(chan Alarm, b.size),
		kick:   make(chan struct{}),
	}
	b.mu.Lock()
	b.subs[sub] = struct{}{}
	b.mu.Unlock()
	return &Subscription{C: sub.ch, Kick: sub.kick, b: b, s: sub}
}

// Close unregisters the subscriber. It is idempotent and safe to call after a
// kick.
func (s *Subscription) Close() {
	s.closeOnce.Do(func() {
		s.b.mu.Lock()
		delete(s.b.subs, s.s)
		s.b.mu.Unlock()
	})
}

// Publish delivers alarms, in ID order, to every subscriber whose room filter
// matches. It never blocks; a full queue kicks the subscriber.
func (b *Broadcaster) Publish(alarms []Alarm) {
	b.mu.Lock()
	defer b.mu.Unlock()
subs:
	for sub := range b.subs {
		for _, a := range alarms {
			if sub.roomID != "" && sub.roomID != a.RoomID {
				continue
			}
			select {
			case sub.ch <- a:
			default:
				// The subscriber fell behind; drop it and stop sending the
				// rest of this batch to it.
				b.kickLocked(sub)
				continue subs
			}
		}
	}
}

// kickLocked removes sub and closes its kick channel once.
func (b *Broadcaster) kickLocked(sub *subscriber) {
	delete(b.subs, sub)
	sub.once.Do(func() { close(sub.kick) })
}
