package wal

import (
	"encoding/json"
	"fmt"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
)

// Record kinds. Event kinds let a reader skip types without decoding the
// payload. The numbers are part of the file format and must not change.
const (
	kindHeartbeat  uint8 = 1
	kindPresence   uint8 = 2
	kindMotion     uint8 = 3
	kindSleepState uint8 = 4
	kindFallWarn   uint8 = 5
	kindNetStatus  uint8 = 6
	kindDeadLetter uint8 = 16
)

var kindOf = map[event.Type]uint8{
	event.TypeHeartbeat:  kindHeartbeat,
	event.TypePresence:   kindPresence,
	event.TypeMotion:     kindMotion,
	event.TypeSleepState: kindSleepState,
	event.TypeFallWarn:   kindFallWarn,
	event.TypeNetStatus:  kindNetStatus,
}

var typeOf = map[uint8]event.Type{
	kindHeartbeat:  event.TypeHeartbeat,
	kindPresence:   event.TypePresence,
	kindMotion:     event.TypeMotion,
	kindSleepState: event.TypeSleepState,
	kindFallWarn:   event.TypeFallWarn,
	kindNetStatus:  event.TypeNetStatus,
}

// eventPayload is the stored form of an event. The type lives in the record
// kind, and ts is stored as the normalized UTC milliseconds.
type eventPayload struct {
	DeviceID   string   `json:"device_id"`
	RoomID     string   `json:"room_id"`
	TsMs       int64    `json:"ts_ms"`
	Seq        *uint64  `json:"seq,omitempty"`
	InRoom     *bool    `json:"in_room,omitempty"`
	Magnitude  *float64 `json:"magnitude,omitempty"`
	SleepState string   `json:"state,omitempty"`
	Confidence *float64 `json:"confidence,omitempty"`
	RSSI       *float64 `json:"rssi,omitempty"`
}

func encodeEvent(ev event.Event) (uint8, []byte, error) {
	kind, ok := kindOf[ev.Type]
	if !ok {
		return 0, nil, fmt.Errorf("wal: event type %q has no record kind", ev.Type)
	}
	payload, err := json.Marshal(eventPayload{
		DeviceID:   ev.DeviceID,
		RoomID:     ev.RoomID,
		TsMs:       ev.TsMs,
		Seq:        ev.Seq,
		InRoom:     ev.InRoom,
		Magnitude:  ev.Magnitude,
		SleepState: ev.SleepState,
		Confidence: ev.Confidence,
		RSSI:       ev.RSSI,
	})
	if err != nil {
		return 0, nil, fmt.Errorf("wal: encode event: %w", err)
	}
	return kind, payload, nil
}

// decodeEvent does not apply the accept window: a record was valid when it
// was appended, and replay must not reject it for having grown old.
func decodeEvent(kind uint8, payload []byte) (event.Event, error) {
	typ, ok := typeOf[kind]
	if !ok {
		return event.Event{}, fmt.Errorf("wal: record kind %d is not an event", kind)
	}
	var p eventPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return event.Event{}, fmt.Errorf("wal: decode event: %w", err)
	}
	return event.Event{
		DeviceID:   p.DeviceID,
		RoomID:     p.RoomID,
		Type:       typ,
		TsMs:       p.TsMs,
		Seq:        p.Seq,
		InRoom:     p.InRoom,
		Magnitude:  p.Magnitude,
		SleepState: p.SleepState,
		Confidence: p.Confidence,
		RSSI:       p.RSSI,
	}, nil
}
