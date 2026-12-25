package event

import (
	"bytes"
	"encoding/json"
	"io"
	"math"
	"strconv"
	"time"
	"unicode/utf8"
)

// Reason is a stable rejection code, returned to the client and used as a metric label.
type Reason string

const (
	ReasonMalformedJSON        Reason = "malformed_json"
	ReasonMissingField         Reason = "missing_field"
	ReasonInvalidField         Reason = "invalid_field"
	ReasonUnknownType          Reason = "unknown_type"
	ReasonInvalidTS            Reason = "invalid_ts"
	ReasonTSTooFarInFuture     Reason = "ts_too_far_in_future"
	ReasonTSTooOld             Reason = "ts_too_old"
	ReasonBodyTooLarge         Reason = "body_too_large"
	ReasonUnsupportedMediaType Reason = "unsupported_media_type"
)

// ParseError is a rejected event. Field is set when the reason names one field.
type ParseError struct {
	Reason Reason
	Field  string
}

func (e *ParseError) Error() string {
	if e.Field == "" {
		return string(e.Reason)
	}
	return string(e.Reason) + ": " + e.Field
}

// Parse decodes one JSON object and validates it against now.
// now and ts are compared as UTC milliseconds, so the bounds are exact
// on the millisecond and a fractional millisecond is truncated toward zero.
// Unknown fields are ignored.
func Parse(raw []byte, now time.Time) (Event, error) {
	ev, err := Decode(raw)
	if err != nil {
		return Event{}, err
	}
	nowMs := now.UnixMilli()
	windowMs := AcceptWindow.Milliseconds()
	if ev.TsMs > nowMs+windowMs {
		return Event{}, &ParseError{Reason: ReasonTSTooFarInFuture, Field: "ts"}
	}
	if ev.TsMs < nowMs-windowMs {
		return Event{}, &ParseError{Reason: ReasonTSTooOld, Field: "ts"}
	}
	return ev, nil
}

// Decode validates one JSON object without applying the accept window. It is
// for events that were already accepted and are being replayed from a trusted
// file, such as a load generator's ground truth.
func Decode(raw []byte) (Event, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	var obj map[string]json.RawMessage
	if err := dec.Decode(&obj); err != nil || obj == nil {
		return Event{}, &ParseError{Reason: ReasonMalformedJSON}
	}
	// A second Decode must hit EOF: dec.More() is false at the top level, so it
	// would accept a valid object followed by junk such as "]", "}", or a
	// second object.
	var trailing map[string]json.RawMessage
	if err := dec.Decode(&trailing); err != io.EOF {
		return Event{}, &ParseError{Reason: ReasonMalformedJSON}
	}

	deviceID, err := requiredString(obj, "device_id")
	if err != nil {
		return Event{}, err
	}
	roomID, err := requiredString(obj, "room_id")
	if err != nil {
		return Event{}, err
	}
	typeName, err := requiredString(obj, "type")
	if err != nil {
		return Event{}, err
	}
	tsRaw, err := requiredString(obj, "ts")
	if err != nil {
		return Event{}, err
	}
	seq, err := optionalSeq(obj)
	if err != nil {
		return Event{}, err
	}
	if utf8.RuneCountInString(deviceID) > MaxIDRunes {
		return Event{}, &ParseError{Reason: ReasonInvalidField, Field: "device_id"}
	}
	if utf8.RuneCountInString(roomID) > MaxIDRunes {
		return Event{}, &ParseError{Reason: ReasonInvalidField, Field: "room_id"}
	}

	ev := Event{DeviceID: deviceID, RoomID: roomID, Type: Type(typeName), Seq: seq}
	if err := fillPayload(&ev, obj); err != nil {
		return Event{}, err
	}

	ts, err := time.Parse(time.RFC3339Nano, tsRaw)
	if err != nil {
		return Event{}, &ParseError{Reason: ReasonInvalidTS, Field: "ts"}
	}
	ev.TsMs = ts.UnixMilli()
	return ev, nil
}

func fillPayload(ev *Event, obj map[string]json.RawMessage) error {
	switch ev.Type {
	case TypeHeartbeat:
		return nil
	case TypePresence:
		v, err := requiredBool(obj, "in_room")
		if err != nil {
			return err
		}
		ev.InRoom = &v
		return nil
	case TypeMotion:
		v, err := requiredUnit(obj, "magnitude")
		if err != nil {
			return err
		}
		ev.Magnitude = &v
		return nil
	case TypeSleepState:
		state, err := requiredString(obj, "state")
		if err != nil {
			return err
		}
		switch state {
		case "asleep", "awake", "unknown":
		default:
			return &ParseError{Reason: ReasonInvalidField, Field: "state"}
		}
		ev.SleepState = state
		return nil
	case TypeFallWarn:
		v, err := requiredUnit(obj, "confidence")
		if err != nil {
			return err
		}
		ev.Confidence = &v
		return nil
	case TypeNetStatus:
		v, err := requiredFloat(obj, "rssi")
		if err != nil {
			return err
		}
		ev.RSSI = &v
		return nil
	default:
		return &ParseError{Reason: ReasonUnknownType, Field: "type"}
	}
}

func requiredString(obj map[string]json.RawMessage, key string) (string, error) {
	raw, ok := obj[key]
	if !ok {
		return "", &ParseError{Reason: ReasonMissingField, Field: key}
	}
	if isNull(raw) {
		return "", &ParseError{Reason: ReasonInvalidField, Field: key}
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", &ParseError{Reason: ReasonInvalidField, Field: key}
	}
	if s == "" {
		return "", &ParseError{Reason: ReasonMissingField, Field: key}
	}
	return s, nil
}

func optionalSeq(obj map[string]json.RawMessage) (*uint64, error) {
	raw, ok := obj["seq"]
	if !ok {
		return nil, nil
	}
	n, ok := parseNonNegInt(raw)
	if !ok {
		return nil, &ParseError{Reason: ReasonInvalidField, Field: "seq"}
	}
	return &n, nil
}

// parseNonNegInt reports whether raw is a non-negative integer.
// A JSON integer and a number whose fractional part is zero (1.0, 1e2) are accepted.
func parseNonNegInt(raw json.RawMessage) (uint64, bool) {
	raw = bytes.TrimSpace(raw)
	if bytes.Equal(raw, []byte("null")) || len(raw) == 0 || raw[0] == '"' {
		return 0, false
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var num json.Number
	if err := dec.Decode(&num); err != nil || dec.More() {
		return 0, false
	}
	s := num.String()
	if i, err := strconv.ParseUint(s, 10, 64); err == nil {
		return i, true
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) || f < 0 || f > float64(math.MaxUint64) || f != math.Trunc(f) {
		return 0, false
	}
	return uint64(f), true
}

func requiredBool(obj map[string]json.RawMessage, key string) (bool, error) {
	raw, ok := obj[key]
	if !ok {
		return false, &ParseError{Reason: ReasonMissingField, Field: key}
	}
	if isNull(raw) {
		return false, &ParseError{Reason: ReasonInvalidField, Field: key}
	}
	var b bool
	if err := json.Unmarshal(raw, &b); err != nil {
		return false, &ParseError{Reason: ReasonInvalidField, Field: key}
	}
	return b, nil
}

func isNull(raw json.RawMessage) bool {
	return bytes.Equal(bytes.TrimSpace(raw), []byte("null"))
}

func requiredFloat(obj map[string]json.RawMessage, key string) (float64, error) {
	raw, ok := obj[key]
	if !ok {
		return 0, &ParseError{Reason: ReasonMissingField, Field: key}
	}
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || raw[0] == '"' || isNull(raw) {
		return 0, &ParseError{Reason: ReasonInvalidField, Field: key}
	}
	var f float64
	if err := json.Unmarshal(raw, &f); err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, &ParseError{Reason: ReasonInvalidField, Field: key}
	}
	return f, nil
}

func requiredUnit(obj map[string]json.RawMessage, key string) (float64, error) {
	f, err := requiredFloat(obj, key)
	if err != nil {
		return 0, err
	}
	if f < 0 || f > 1 {
		return 0, &ParseError{Reason: ReasonInvalidField, Field: key}
	}
	return f, nil
}
