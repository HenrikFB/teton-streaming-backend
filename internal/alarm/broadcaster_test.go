package alarm

import (
	"slices"
	"testing"
	"time"
)

func TestBroadcasterRoomFilter(t *testing.T) {
	b := NewBroadcaster(4)
	all := b.Subscribe("")
	one := b.Subscribe("room_001")
	defer all.Close()
	defer one.Close()

	b.Publish([]Alarm{
		{ID: 1, RoomID: "room_001"},
		{ID: 2, RoomID: "room_002"},
		{ID: 3, RoomID: "room_001"},
	})

	if got := ids(drain(all)); !slices.Equal(got, []int64{1, 2, 3}) {
		t.Fatalf("all got %v", got)
	}
	if got := ids(drain(one)); !slices.Equal(got, []int64{1, 3}) {
		t.Fatalf("one got %v", got)
	}
}

func TestBroadcasterKicksSlowSubscriber(t *testing.T) {
	b := NewBroadcaster(1)
	slow := b.Subscribe("room_001")
	fast := b.Subscribe("room_002")
	defer slow.Close()
	defer fast.Close()

	// Fill slow's queue, then the next matching publish kicks it.
	b.Publish([]Alarm{{ID: 1, RoomID: "room_001"}})
	b.Publish([]Alarm{{ID: 2, RoomID: "room_001"}})

	select {
	case <-slow.Kick:
	case <-time.After(time.Second):
		t.Fatal("slow subscriber was not kicked")
	}
	select {
	case <-fast.Kick:
		t.Fatal("fast subscriber was kicked")
	default:
	}

	// fast is unaffected and still receives its own room.
	b.Publish([]Alarm{{ID: 3, RoomID: "room_002"}})
	if got := ids(drain(fast)); !slices.Equal(got, []int64{3}) {
		t.Fatalf("fast got %v", got)
	}
}

func TestBroadcasterCloseStopsDelivery(t *testing.T) {
	b := NewBroadcaster(4)
	sub := b.Subscribe("")
	b.Publish([]Alarm{{ID: 1, RoomID: "room_001"}})
	sub.Close()
	b.Publish([]Alarm{{ID: 2, RoomID: "room_001"}})
	if got := ids(drain(sub)); !slices.Equal(got, []int64{1}) {
		t.Fatalf("got %v", got)
	}
}

func TestStoreNewestID(t *testing.T) {
	s := NewStore(0)
	if s.NewestID() != -1 {
		t.Fatalf("empty: %d", s.NewestID())
	}
	offer(s, fall(3, "dev_0001", "room_001", t0))
	offer(s, fall(7, "dev_0002", "room_001", t0+sec))
	if s.NewestID() != 7 {
		t.Fatalf("two: %d", s.NewestID())
	}
}

// drain returns the alarms currently buffered in a subscription, without
// blocking for more.
func drain(sub *Subscription) []Alarm {
	var out []Alarm
	for {
		select {
		case a := <-sub.C:
			out = append(out, a)
		default:
			return out
		}
	}
}
