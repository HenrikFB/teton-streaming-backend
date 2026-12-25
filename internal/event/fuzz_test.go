package event

import (
	"errors"
	"testing"
	"time"
	"unicode/utf8"
)

func FuzzParse(f *testing.F) {
	f.Add([]byte(`{"device_id":"dev_0001","room_id":"room_000","type":"heartbeat","ts":"2026-05-23T18:53:49.123Z"}`))
	f.Add([]byte(`{"device_id":"dev_0001","room_id":"room_000","type":"heartbeat","ts":"2026-05-23T18:53:49.123Z","seq":3}`))
	f.Add([]byte(`{"device_id":"dev_0001","room_id":"room_000","type":"presence","ts":"2026-05-23T18:53:49.123Z","in_room":true}`))
	f.Add([]byte(`{"device_id":"dev_0001","room_id":"room_000","type":"motion","ts":"2026-05-23T18:53:49.123Z","magnitude":0.5}`))
	f.Add([]byte(`{"device_id":"dev_0001","room_id":"room_000","type":"sleep_state","ts":"2026-05-23T18:53:49.123Z","state":"awake"}`))
	f.Add([]byte(`{"device_id":"dev_0001","room_id":"room_000","type":"fall_warn","ts":"2026-05-23T18:53:49.123Z","confidence":0.92}`))
	f.Add([]byte(`{"device_id":"dev_0001","room_id":"room_000","type":"net_status","ts":"2026-05-23T18:53:49.123Z","rssi":-68}`))
	f.Add([]byte(`not json`))
	f.Add([]byte(`{}`))
	f.Add([]byte(`{"device_id":"","room_id":"r","type":"heartbeat","ts":"2026-05-23T18:53:49.123Z"}`))
	f.Add([]byte(`{"device_id":"d","room_id":"r","type":"nope","ts":"2026-05-23T18:53:49.123Z"}`))
	f.Add([]byte(`{"device_id":"d","room_id":"r","type":"heartbeat","ts":"2020-01-01T00:00:00Z"}`))
	now := time.Date(2026, 5, 23, 18, 53, 49, 123_000_000, time.UTC)
	f.Fuzz(func(t *testing.T, raw []byte) {
		ev, err := Parse(raw, now)
		if err != nil {
			var pe *ParseError
			if !errors.As(err, &pe) {
				t.Fatalf("error %v is not a ParseError", err)
			}
			switch pe.Reason {
			case ReasonMalformedJSON, ReasonMissingField, ReasonInvalidField, ReasonUnknownType, ReasonInvalidTS, ReasonTSTooFarInFuture, ReasonTSTooOld:
			default:
				t.Fatalf("unknown reason %q", pe.Reason)
			}
			return
		}
		if ev.DeviceID == "" || ev.RoomID == "" || utf8.RuneCountInString(ev.DeviceID) > MaxIDRunes || utf8.RuneCountInString(ev.RoomID) > MaxIDRunes {
			t.Fatalf("ids %+v", ev)
		}
		window := AcceptWindow.Milliseconds()
		nowMs := now.UnixMilli()
		if ev.TsMs < nowMs-window || ev.TsMs > nowMs+window {
			t.Fatalf("ts %d outside window around %d", ev.TsMs, nowMs)
		}
		switch ev.Type {
		case TypeHeartbeat:
			if ev.InRoom != nil || ev.Magnitude != nil || ev.SleepState != "" || ev.Confidence != nil || ev.RSSI != nil {
				t.Fatalf("heartbeat payload %+v", ev)
			}
		case TypePresence:
			if ev.InRoom == nil {
				t.Fatal("presence without in_room")
			}
		case TypeMotion:
			if ev.Magnitude == nil || *ev.Magnitude < 0 || *ev.Magnitude > 1 {
				t.Fatalf("magnitude %+v", ev.Magnitude)
			}
		case TypeSleepState:
			switch ev.SleepState {
			case "asleep", "awake", "unknown":
			default:
				t.Fatalf("state %q", ev.SleepState)
			}
		case TypeFallWarn:
			if ev.Confidence == nil || *ev.Confidence < 0 || *ev.Confidence > 1 {
				t.Fatalf("confidence %+v", ev.Confidence)
			}
		case TypeNetStatus:
			if ev.RSSI == nil {
				t.Fatal("net_status without rssi")
			}
		default:
			t.Fatalf("unknown type %q", ev.Type)
		}
	})
}
