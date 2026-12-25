package wal

import (
	"testing"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
)

func TestMemoryContract(t *testing.T) {
	RunContract(t, func() Log { return NewMemory() })
}

func TestMemoryReadIsSnapshot(t *testing.T) {
	m := NewMemory()
	if _, err := m.Append([]Record{{Event: event.Event{DeviceID: "d", Type: event.TypeHeartbeat}}}); err != nil {
		t.Fatal(err)
	}
	it := m.ReadFrom(0)
	if _, err := m.Append([]Record{{Event: event.Event{DeviceID: "e", Type: event.TypeHeartbeat}}}); err != nil {
		t.Fatal(err)
	}
	n := 0
	for {
		if _, ok := it.Next(); !ok {
			break
		}
		n++
	}
	if n != 1 {
		t.Fatalf("snapshot length %d", n)
	}
}
