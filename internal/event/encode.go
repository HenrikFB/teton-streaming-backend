package event

import "encoding/json"

// wireEvent is the JSON shape the generator sends. Pointers are kept so an
// explicit zero value stays present after a round trip.
type wireEvent struct {
	DeviceID   string   `json:"device_id"`
	RoomID     string   `json:"room_id"`
	Type       Type     `json:"type"`
	Ts         string   `json:"ts"`
	Seq        *uint64  `json:"seq,omitempty"`
	InRoom     *bool    `json:"in_room,omitempty"`
	Magnitude  *float64 `json:"magnitude,omitempty"`
	State      string   `json:"state,omitempty"`
	Confidence *float64 `json:"confidence,omitempty"`
	RSSI       *float64 `json:"rssi,omitempty"`
}

// Encode renders an event as the JSON object accepted by POST /events.
func Encode(ev Event) ([]byte, error) {
	return json.Marshal(wireEvent{
		DeviceID:   ev.DeviceID,
		RoomID:     ev.RoomID,
		Type:       ev.Type,
		Ts:         FormatTS(ev.TsMs),
		Seq:        ev.Seq,
		InRoom:     ev.InRoom,
		Magnitude:  ev.Magnitude,
		State:      ev.SleepState,
		Confidence: ev.Confidence,
		RSSI:       ev.RSSI,
	})
}
