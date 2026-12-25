package event

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestParseAcceptsEachType(t *testing.T) {
	now := time.Date(2026, 5, 23, 18, 53, 49, 123_000_000, time.UTC)
	ts := "2026-05-23T18:53:49.123Z"
	tests := []struct {
		name  string
		raw   string
		typ   Type
		check func(t *testing.T, ev Event)
	}{
		{
			name: "heartbeat",
			raw:  `{"device_id":"dev_0001","room_id":"room_000","type":"heartbeat","ts":"` + ts + `","seq":4}`,
			typ:  TypeHeartbeat,
			check: func(t *testing.T, ev Event) {
				if ev.Seq == nil || *ev.Seq != 4 {
					t.Fatalf("seq %+v", ev.Seq)
				}
				if ev.InRoom != nil || ev.Magnitude != nil || ev.Confidence != nil || ev.RSSI != nil || ev.SleepState != "" {
					t.Fatalf("heartbeat carried a payload: %+v", ev)
				}
			},
		},
		{
			name: "presence",
			raw:  `{"device_id":"dev_0001","room_id":"room_000","type":"presence","ts":"` + ts + `","in_room":false}`,
			typ:  TypePresence,
			check: func(t *testing.T, ev Event) {
				if ev.InRoom == nil || *ev.InRoom {
					t.Fatalf("in_room %+v", ev.InRoom)
				}
			},
		},
		{
			name: "motion",
			raw:  `{"device_id":"d","room_id":"r","type":"motion","ts":"` + ts + `","magnitude":0}`,
			typ:  TypeMotion,
			check: func(t *testing.T, ev Event) {
				if ev.Magnitude == nil || *ev.Magnitude != 0 {
					t.Fatalf("magnitude %+v", ev.Magnitude)
				}
			},
		},
		{
			name: "sleep",
			raw:  `{"device_id":"d","room_id":"r","type":"sleep_state","ts":"` + ts + `","state":"asleep"}`,
			typ:  TypeSleepState,
			check: func(t *testing.T, ev Event) {
				if ev.SleepState != "asleep" {
					t.Fatalf("state %q", ev.SleepState)
				}
			},
		},
		{
			name: "fall",
			raw:  `{"device_id":"d","room_id":"r","type":"fall_warn","ts":"` + ts + `","confidence":1}`,
			typ:  TypeFallWarn,
			check: func(t *testing.T, ev Event) {
				if ev.Confidence == nil || *ev.Confidence != 1 {
					t.Fatalf("confidence %+v", ev.Confidence)
				}
			},
		},
		{
			name: "net",
			raw:  `{"device_id":"d","room_id":"r","type":"net_status","ts":"` + ts + `","rssi":-68.5}`,
			typ:  TypeNetStatus,
			check: func(t *testing.T, ev Event) {
				if ev.RSSI == nil || *ev.RSSI != -68.5 {
					t.Fatalf("rssi %+v", ev.RSSI)
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ev, err := Parse([]byte(tt.raw), now)
			if err != nil {
				t.Fatal(err)
			}
			if ev.Type != tt.typ || ev.DeviceID == "" || ev.RoomID == "" {
				t.Fatalf("%+v", ev)
			}
			if ev.TsMs != now.UnixMilli() {
				t.Fatalf("ts %d want %d", ev.TsMs, now.UnixMilli())
			}
			tt.check(t, ev)
		})
	}
}

func TestParseRequiredAndTypedFields(t *testing.T) {
	now := time.Date(2026, 5, 23, 18, 53, 49, 123_000_000, time.UTC)
	ts := "2026-05-23T18:53:49.123Z"
	base := map[string]string{
		"device_id": "dev_0001",
		"room_id":   "room_000",
		"type":      "heartbeat",
		"ts":        ts,
	}
	tests := []struct {
		name   string
		raw    string
		reason Reason
		field  string
	}{
		{name: "missing device", raw: drop(base, "device_id"), reason: ReasonMissingField, field: "device_id"},
		{name: "empty device", raw: set(base, "device_id", ""), reason: ReasonMissingField, field: "device_id"},
		{name: "device number", raw: setRaw(base, "device_id", "1"), reason: ReasonInvalidField, field: "device_id"},
		{name: "device null", raw: setRaw(base, "device_id", "null"), reason: ReasonInvalidField, field: "device_id"},
		{name: "missing room", raw: drop(base, "room_id"), reason: ReasonMissingField, field: "room_id"},
		{name: "empty room", raw: set(base, "room_id", ""), reason: ReasonMissingField, field: "room_id"},
		{name: "missing type", raw: drop(base, "type"), reason: ReasonMissingField, field: "type"},
		{name: "empty type", raw: set(base, "type", ""), reason: ReasonMissingField, field: "type"},
		{name: "type number", raw: setRaw(base, "type", "1"), reason: ReasonInvalidField, field: "type"},
		{name: "missing ts", raw: drop(base, "ts"), reason: ReasonMissingField, field: "ts"},
		{name: "empty ts", raw: set(base, "ts", ""), reason: ReasonMissingField, field: "ts"},
		{name: "ts number", raw: setRaw(base, "ts", "1"), reason: ReasonInvalidField, field: "ts"},
		{name: "unknown type", raw: set(base, "type", "temperature"), reason: ReasonUnknownType, field: "type"},
		{name: "device too long", raw: set(base, "device_id", strings.Repeat("ø", MaxIDRunes+1)), reason: ReasonInvalidField, field: "device_id"},
		{name: "room too long", raw: set(base, "room_id", strings.Repeat("a", MaxIDRunes+1)), reason: ReasonInvalidField, field: "room_id"},
		{name: "seq negative", raw: setRaw(base, "seq", "-1"), reason: ReasonInvalidField, field: "seq"},
		{name: "seq fraction", raw: setRaw(base, "seq", "1.5"), reason: ReasonInvalidField, field: "seq"},
		{name: "seq string", raw: set(base, "seq", "4"), reason: ReasonInvalidField, field: "seq"},
		{name: "seq null", raw: setRaw(base, "seq", "null"), reason: ReasonInvalidField, field: "seq"},
		{name: "presence missing", raw: set(base, "type", "presence"), reason: ReasonMissingField, field: "in_room"},
		{name: "presence string", raw: setRaw(setMap(base, "type", "presence"), "in_room", `"yes"`), reason: ReasonInvalidField, field: "in_room"},
		{name: "presence null", raw: setRaw(setMap(base, "type", "presence"), "in_room", "null"), reason: ReasonInvalidField, field: "in_room"},
		{name: "motion missing", raw: set(base, "type", "motion"), reason: ReasonMissingField, field: "magnitude"},
		{name: "motion low", raw: setRaw(setMap(base, "type", "motion"), "magnitude", "-0.01"), reason: ReasonInvalidField, field: "magnitude"},
		{name: "motion high", raw: setRaw(setMap(base, "type", "motion"), "magnitude", "1.01"), reason: ReasonInvalidField, field: "magnitude"},
		{name: "sleep missing", raw: set(base, "type", "sleep_state"), reason: ReasonMissingField, field: "state"},
		{name: "sleep bad", raw: set(setMap(base, "type", "sleep_state"), "state", "napping"), reason: ReasonInvalidField, field: "state"},
		{name: "fall missing", raw: set(base, "type", "fall_warn"), reason: ReasonMissingField, field: "confidence"},
		{name: "fall high", raw: setRaw(setMap(base, "type", "fall_warn"), "confidence", "1.1"), reason: ReasonInvalidField, field: "confidence"},
		{name: "rssi missing", raw: set(base, "type", "net_status"), reason: ReasonMissingField, field: "rssi"},
		{name: "rssi string", raw: set(setMap(base, "type", "net_status"), "rssi", "-68"), reason: ReasonInvalidField, field: "rssi"},
		{name: "rssi null", raw: setRaw(setMap(base, "type", "net_status"), "rssi", "null"), reason: ReasonInvalidField, field: "rssi"},
		{name: "motion null", raw: setRaw(setMap(base, "type", "motion"), "magnitude", "null"), reason: ReasonInvalidField, field: "magnitude"},
		{name: "bad ts", raw: set(base, "ts", "yesterday"), reason: ReasonInvalidTS, field: "ts"},
		{name: "space ts", raw: set(base, "ts", "2026-05-23 18:53:49Z"), reason: ReasonInvalidTS, field: "ts"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Parse([]byte(tt.raw), now)
			requireReason(t, err, tt.reason, tt.field)
		})
	}
}

func TestParseIDLengthAndSeqBoundaries(t *testing.T) {
	now := time.Date(2026, 5, 23, 18, 53, 49, 123_000_000, time.UTC)
	raw := `{"device_id":"` + strings.Repeat("ø", MaxIDRunes) + `","room_id":"` + strings.Repeat("b", MaxIDRunes) + `","type":"heartbeat","ts":"2026-05-23T18:53:49.123Z","seq":0}`
	ev, err := Parse([]byte(raw), now)
	if err != nil {
		t.Fatal(err)
	}
	if ev.Seq == nil || *ev.Seq != 0 {
		t.Fatalf("seq %+v", ev.Seq)
	}

	ev, err = Parse([]byte(`{"device_id":"d","room_id":"r","type":"heartbeat","ts":"2026-05-23T18:53:49.123Z","seq":1.0}`), now)
	if err != nil {
		t.Fatal(err)
	}
	if ev.Seq == nil || *ev.Seq != 1 {
		t.Fatalf("seq 1.0 -> %+v", ev.Seq)
	}
	ev, err = Parse([]byte(`{"device_id":"d","room_id":"r","type":"heartbeat","ts":"2026-05-23T18:53:49.123Z","seq":1e2}`), now)
	if err != nil {
		t.Fatal(err)
	}
	if ev.Seq == nil || *ev.Seq != 100 {
		t.Fatalf("seq 1e2 -> %+v", ev.Seq)
	}
	ev, err = Parse([]byte(`{"device_id":"d","room_id":"r","type":"motion","ts":"2026-05-23T18:53:49.123Z","magnitude":1}`), now)
	if err != nil {
		t.Fatal(err)
	}
	if ev.Magnitude == nil || *ev.Magnitude != 1 || ev.Seq != nil {
		t.Fatalf("%+v", ev)
	}
}

func TestParseTimeWindow(t *testing.T) {
	now := time.Date(2026, 5, 23, 12, 0, 0, 0, time.UTC)
	nowMs := now.UnixMilli()
	hour := AcceptWindow.Milliseconds()
	tests := []struct {
		name   string
		ts     string
		reason Reason
		wantMs int64
	}{
		{name: "now", ts: FormatTS(nowMs), wantMs: nowMs},
		{name: "plus one hour", ts: FormatTS(nowMs + hour), wantMs: nowMs + hour},
		{name: "minus one hour", ts: FormatTS(nowMs - hour), wantMs: nowMs - hour},
		{name: "plus one hour and one ms", ts: FormatTS(nowMs + hour + 1), reason: ReasonTSTooFarInFuture},
		{name: "minus one hour and one ms", ts: FormatTS(nowMs - hour - 1), reason: ReasonTSTooOld},
		{name: "offset equal to now", ts: now.In(time.FixedZone("E", 2*60*60)).Format(time.RFC3339Nano), wantMs: nowMs},
		{name: "sub millisecond truncates into the window", ts: "2026-05-23T13:00:00.0004Z", wantMs: nowMs + hour},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			raw := `{"device_id":"d","room_id":"r","type":"heartbeat","ts":"` + tt.ts + `"}`
			ev, err := Parse([]byte(raw), now)
			if tt.reason != "" {
				requireReason(t, err, tt.reason, "ts")
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if ev.TsMs != tt.wantMs {
				t.Fatalf("ts %d want %d", ev.TsMs, tt.wantMs)
			}
		})
	}
}

func TestParseIgnoresUnknownFields(t *testing.T) {
	now := time.Date(2026, 5, 23, 18, 53, 49, 123_000_000, time.UTC)
	raw := `{"device_id":"d","room_id":"r","type":"heartbeat","ts":"2026-05-23T18:53:49.123Z","extra":{"a":1},"in_room":"nope"}`
	ev, err := Parse([]byte(raw), now)
	if err != nil {
		t.Fatal(err)
	}
	if ev.Type != TypeHeartbeat || ev.InRoom != nil {
		t.Fatalf("%+v", ev)
	}
}

func TestParseMalformed(t *testing.T) {
	now := time.Date(2026, 5, 23, 18, 0, 0, 0, time.UTC)
	valid := `{"device_id":"d","room_id":"r","type":"heartbeat","ts":"2026-05-23T18:00:00Z"}`
	for _, raw := range []string{"", "{", "null", "[]", "123", `"hi"`, "true", `{"device_id":"d"} trailing`, `{"a":1}{"b":2}`,
		valid + "]", valid + "}", valid + ` "x"`, valid + "\n" + valid} {
		_, err := Parse([]byte(raw), now)
		requireReason(t, err, ReasonMalformedJSON, "")
	}
	// Trailing whitespace after one valid object is fine.
	if _, err := Parse([]byte(valid+" \n\t"), now); err != nil {
		t.Fatalf("trailing whitespace rejected: %v", err)
	}
}

func TestParseReportsEarlierRuleFirst(t *testing.T) {
	now := time.Date(2026, 5, 23, 18, 0, 0, 0, time.UTC)
	raw := `{"room_id":"r","type":"nope","ts":"not-a-time"}`
	_, err := Parse([]byte(raw), now)
	requireReason(t, err, ReasonMissingField, "device_id")

	raw = `{"device_id":"d","room_id":"r","type":"nope","ts":"not-a-time","seq":-1}`
	_, err = Parse([]byte(raw), now)
	requireReason(t, err, ReasonInvalidField, "seq")

	raw = `{"device_id":"d","room_id":"r","type":"presence","ts":"not-a-time"}`
	_, err = Parse([]byte(raw), now)
	requireReason(t, err, ReasonMissingField, "in_room")
}

func TestSystemClock(t *testing.T) {
	before := time.Now().Add(-time.Second)
	got := (SystemClock{}).Now()
	after := time.Now().Add(time.Second)
	if got.Before(before) || got.After(after) {
		t.Fatalf("clock %s outside %s..%s", got, before, after)
	}
}

func requireReason(t *testing.T, err error, reason Reason, field string) {
	t.Helper()
	var pe *ParseError
	if !errors.As(err, &pe) {
		t.Fatalf("got %v, want reason %s", err, reason)
	}
	if pe.Reason != reason || pe.Field != field {
		t.Fatalf("got %s field %q, want %s field %q", pe.Reason, pe.Field, reason, field)
	}
}

func set(base map[string]string, key, value string) string {
	return setRaw(base, key, `"`+value+`"`)
}

func setMap(base map[string]string, key, value string) map[string]string {
	out := make(map[string]string, len(base)+1)
	for k, v := range base {
		out[k] = v
	}
	out[key] = value
	return out
}

func setRaw(base map[string]string, key, rawValue string) string {
	parts := make([]string, 0, len(base)+1)
	seen := false
	for k, v := range base {
		if k == key {
			parts = append(parts, `"`+k+`":`+rawValue)
			seen = true
			continue
		}
		parts = append(parts, `"`+k+`":"`+v+`"`)
	}
	if !seen {
		parts = append(parts, `"`+key+`":`+rawValue)
	}
	return "{" + strings.Join(parts, ",") + "}"
}

func drop(base map[string]string, key string) string {
	parts := make([]string, 0, len(base))
	for k, v := range base {
		if k == key {
			continue
		}
		parts = append(parts, `"`+k+`":"`+v+`"`)
	}
	return "{" + strings.Join(parts, ",") + "}"
}
