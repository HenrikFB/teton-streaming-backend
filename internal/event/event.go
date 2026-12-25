// Package event is the validated event model. A value of type Event has
// already passed parsing, so callers do not re-check the rules in
// docs/event_schema.md.
package event

import "time"

// Type is the event kind. Unknown kinds never appear on an Event.
type Type string

const (
	TypeHeartbeat  Type = "heartbeat"
	TypePresence   Type = "presence"
	TypeMotion     Type = "motion"
	TypeSleepState Type = "sleep_state"
	TypeFallWarn   Type = "fall_warn"
	TypeNetStatus  Type = "net_status"
)

// AcceptWindow is the inclusive window around the server clock.
// An event is accepted when now-AcceptWindow <= ts <= now+AcceptWindow.
const AcceptWindow = time.Hour

// MaxIDRunes is the longest device_id or room_id, counted in Unicode code points.
const MaxIDRunes = 128

// Event is one accepted event. TsMs is ts truncated to UTC milliseconds.
// Seq is nil when the field was absent. Only the payload for Type is set.
type Event struct {
	DeviceID   string
	RoomID     string
	Type       Type
	TsMs       int64
	Seq        *uint64
	InRoom     *bool
	Magnitude  *float64
	SleepState string
	Confidence *float64
	RSSI       *float64
}

// Clock supplies the server time used for the accept window.
// Tests pass a fixed implementation; the process uses SystemClock.
type Clock interface {
	Now() time.Time
}

// SystemClock reads time.Now.
type SystemClock struct{}

// Now returns the current local time.
func (SystemClock) Now() time.Time { return time.Now() }

// FormatTS renders a UTC millisecond timestamp the way the generator writes ts:
// RFC 3339 with three fractional digits and a Z suffix.
func FormatTS(ms int64) string {
	return time.UnixMilli(ms).UTC().Format("2006-01-02T15:04:05.000Z")
}
