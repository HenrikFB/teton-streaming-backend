package wal

import (
	"testing"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
)

type subscribable interface {
	Log
	Subscribe(types []event.Type, buffer int) *Subscription
	Head() int64
}

var subscribables = map[string]func(t *testing.T) subscribable{
	"memory": func(*testing.T) subscribable { return NewMemory() },
	"disk": func(t *testing.T) subscribable {
		d, _ := openDisk(t, t.TempDir(), Options{})
		return d
	},
}

func TestSubscribeFiltersAndKeepsOffsets(t *testing.T) {
	for name, newLog := range subscribables {
		t.Run(name, func(t *testing.T) {
			log := newLog(t)
			falls := log.Subscribe([]event.Type{event.TypeFallWarn}, 8)
			all := log.Subscribe(nil, 8)

			mustAppend(t, log, Record{Event: hb("a", 1)}, Record{Event: fallEv("a", 2)})
			mustAppend(t, log, Record{Event: hb("b", 3)})
			if h := log.Head(); h != 3 {
				t.Fatalf("head %d", h)
			}

			b := receive(t, falls.C)
			if b.From != 0 || b.To != 2 || len(b.Records) != 1 || b.Records[0].Offset != 1 || b.Records[0].Event.Type != event.TypeFallWarn {
				t.Fatalf("first fall batch %+v", b)
			}
			b = receive(t, falls.C)
			if b.From != 2 || b.To != 3 || len(b.Records) != 0 {
				t.Fatalf("second fall batch %+v", b)
			}

			b = receive(t, all.C)
			if b.From != 0 || b.To != 2 || len(b.Records) != 2 || b.Records[0].Event.DeviceID != "a" || b.Records[1].Offset != 1 {
				t.Fatalf("first batch %+v", b)
			}
			// A commit is readable from the log before it is published.
			if got := readAll(t, log, b.From); int64(len(got)) < b.To-b.From {
				t.Fatalf("read %d records of a published commit", len(got))
			}
			b = receive(t, all.C)
			if b.From != 2 || b.To != 3 || len(b.Records) != 1 || b.Records[0].Offset != 2 || b.Records[0].Event.TsMs != 3 {
				t.Fatalf("second batch %+v", b)
			}
		})
	}
}

func TestSubscribeFullBufferNeverBlocksAppend(t *testing.T) {
	for name, newLog := range subscribables {
		t.Run(name, func(t *testing.T) {
			log := newLog(t)
			sub := log.Subscribe(nil, 1)

			done := make(chan struct{})
			go func() {
				defer close(done)
				for i := range 3 {
					if _, err := log.Append([]Record{{Event: hb("d", int64(i))}}); err != nil {
						t.Errorf("append: %v", err)
					}
				}
			}()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("append blocked on a full subscriber")
			}

			select {
			case <-sub.Overflow:
			default:
				t.Fatal("overflow not signalled")
			}
			if b := receive(t, sub.C); b.From != 0 || b.To != 1 {
				t.Fatalf("kept batch %+v", b)
			}
			select {
			case b := <-sub.C:
				t.Fatalf("dropped batch delivered %+v", b)
			default:
			}
		})
	}
}

func mustAppend(t *testing.T, log Log, recs ...Record) {
	t.Helper()
	if _, err := log.Append(recs); err != nil {
		t.Fatal(err)
	}
}

func receive(t *testing.T, c <-chan Batch) Batch {
	t.Helper()
	select {
	case b := <-c:
		return b
	case <-time.After(2 * time.Second):
		t.Fatal("no batch")
		return Batch{}
	}
}

func fallEv(device string, ts int64) event.Event {
	confidence := 0.9
	return event.Event{DeviceID: device, RoomID: "r", Type: event.TypeFallWarn, TsMs: ts, Confidence: &confidence}
}
