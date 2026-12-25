package event

import (
	"testing"
	"time"
)

func TestEncodeDecodeRoundTrip(t *testing.T) {
	now := time.Date(2026, 5, 23, 18, 53, 49, 123_000_000, time.UTC)
	inputs := []string{
		`{"device_id":"d","room_id":"r","type":"heartbeat","ts":"2026-05-23T18:53:49.123Z","seq":0}`,
		`{"device_id":"d","room_id":"r","type":"presence","ts":"2026-05-23T18:53:49.123Z","in_room":false}`,
		`{"device_id":"d","room_id":"r","type":"motion","ts":"2026-05-23T18:53:49.123Z","magnitude":0}`,
		`{"device_id":"d","room_id":"r","type":"sleep_state","ts":"2026-05-23T18:53:49.123Z","state":"asleep"}`,
		`{"device_id":"d","room_id":"r","type":"fall_warn","ts":"2026-05-23T18:53:49.123Z","confidence":1}`,
		`{"device_id":"d","room_id":"r","type":"net_status","ts":"2026-05-23T18:53:49.123Z","rssi":0}`,
	}
	for _, raw := range inputs {
		want, err := Parse([]byte(raw), now)
		if err != nil {
			t.Fatalf("parse %s: %v", raw, err)
		}
		encoded, err := Encode(want)
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		got, err := Decode(encoded)
		if err != nil {
			t.Fatalf("decode %s: %v", raw, err)
		}
		if got.DeviceID != want.DeviceID || got.RoomID != want.RoomID || got.Type != want.Type ||
			got.TsMs != want.TsMs || got.SleepState != want.SleepState {
			t.Fatalf("round trip %s: %+v -> %s -> %+v", raw, want, encoded, got)
		}
		if (got.Seq == nil) != (want.Seq == nil) || (got.Seq != nil && *got.Seq != *want.Seq) {
			t.Fatalf("seq %s: %+v", raw, got.Seq)
		}
		for name, pair := range map[string][2]*float64{
			"magnitude": {want.Magnitude, got.Magnitude}, "confidence": {want.Confidence, got.Confidence}, "rssi": {want.RSSI, got.RSSI},
		} {
			a, b := pair[0], pair[1]
			if (a == nil) != (b == nil) || (a != nil && *a != *b) {
				t.Fatalf("%s %s: %v -> %v", name, raw, a, b)
			}
		}
		if (got.InRoom == nil) != (want.InRoom == nil) || (got.InRoom != nil && *got.InRoom != *want.InRoom) {
			t.Fatalf("in_room %s: %v -> %v", raw, want.InRoom, got.InRoom)
		}
	}
}

func TestDecodeSkipsOnlyTheAcceptWindow(t *testing.T) {
	raw := []byte(`{"device_id":"d","room_id":"r","type":"heartbeat","ts":"2020-01-01T00:00:00Z"}`)
	if _, err := Parse(raw, time.Now()); err == nil {
		t.Fatal("Parse accepted an old event")
	}
	if _, err := Decode(raw); err != nil {
		t.Fatalf("Decode rejected an already accepted event: %v", err)
	}
}
