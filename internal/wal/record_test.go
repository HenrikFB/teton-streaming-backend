package wal

import (
	"bytes"
	"errors"
	"math"
	"reflect"
	"testing"

	"pgregory.net/rapid"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
)

func TestFrameRoundTrip(t *testing.T) {
	frames := []frame{
		{Offset: 0, ReceivedAt: 0, Kind: kindHeartbeat, Payload: []byte{}},
		{Offset: 1, ReceivedAt: 1779562429123, Kind: kindFallWarn, Payload: []byte(`{"device_id":"d"}`)},
		{Offset: math.MaxInt64, ReceivedAt: -1, Kind: 255, Payload: bytes.Repeat([]byte{0xff}, 1000)},
	}
	var buf []byte
	for _, f := range frames {
		buf = appendFrame(buf, f)
	}
	for i, want := range frames {
		got, n, err := decodeFrame(buf)
		if err != nil {
			t.Fatalf("frame %d: %v", i, err)
		}
		if n != frameSize(len(want.Payload)) {
			t.Fatalf("frame %d: size %d", i, n)
		}
		if got.Offset != want.Offset || got.ReceivedAt != want.ReceivedAt || got.Kind != want.Kind || !bytes.Equal(got.Payload, want.Payload) {
			t.Fatalf("frame %d: %+v", i, got)
		}
		buf = buf[n:]
	}
	if len(buf) != 0 {
		t.Fatalf("%d bytes left", len(buf))
	}
}

func TestDecodeFrameRejects(t *testing.T) {
	good := appendFrame(nil, frame{Offset: 7, ReceivedAt: 9, Kind: kindHeartbeat, Payload: []byte("abc")})
	for cut := 0; cut < len(good); cut++ {
		if _, _, err := decodeFrame(good[:cut]); !errors.Is(err, errTruncated) && !errors.Is(err, errCorrupt) {
			t.Fatalf("cut at %d: %v", cut, err)
		}
	}
	for i := range good {
		bad := append([]byte(nil), good...)
		bad[i] ^= 0x01
		if _, _, err := decodeFrame(bad); err == nil {
			t.Fatalf("flipped bit in byte %d decoded", i)
		}
	}
	huge := append([]byte(nil), good...)
	huge[3] = 0x7f
	if _, _, err := decodeFrame(huge); !errors.Is(err, errCorrupt) {
		t.Fatalf("huge length: %v", err)
	}
}

func FuzzDecodeRecord(f *testing.F) {
	f.Add(appendFrame(nil, frame{Offset: 1, ReceivedAt: 2, Kind: kindPresence, Payload: []byte(`{"in_room":true}`)}))
	f.Add(appendFrame(nil, frame{}))
	f.Add([]byte{})
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0})
	f.Fuzz(func(t *testing.T, b []byte) {
		fr, n, err := decodeFrame(b)
		if err != nil {
			if !errors.Is(err, errTruncated) && !errors.Is(err, errCorrupt) {
				t.Fatalf("unexpected error %v", err)
			}
			return
		}
		if n > len(b) || n > maxRecordSize {
			t.Fatalf("size %d of %d bytes", n, len(b))
		}
		if again := appendFrame(nil, fr); !bytes.Equal(again, b[:n]) {
			t.Fatalf("re-encoding differs:\n%x\n%x", again, b[:n])
		}
	})
}

func TestEventCodecRoundTrip(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		ev := genEvent(t)
		kind, payload, err := encodeEvent(ev)
		if err != nil {
			t.Fatal(err)
		}
		got, err := decodeEvent(kind, payload)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, ev) {
			t.Fatalf("got %+v want %+v", got, ev)
		}
	})
}

func TestEventCodecRejects(t *testing.T) {
	if _, _, err := encodeEvent(event.Event{DeviceID: "d"}); err == nil {
		t.Fatal("event without type encoded")
	}
	if _, err := decodeEvent(kindDeadLetter, []byte(`{}`)); err == nil {
		t.Fatal("dead-letter kind decoded as an event")
	}
	if _, err := decodeEvent(kindHeartbeat, []byte(`{`)); err == nil {
		t.Fatal("broken payload decoded")
	}
}

// genEvent draws an event the way Parse would return one: only the payload
// for its type is set.
func genEvent(t *rapid.T) event.Event {
	ev := event.Event{
		DeviceID: rapid.StringN(1, 20, -1).Draw(t, "device"),
		RoomID:   rapid.StringN(1, 20, -1).Draw(t, "room"),
		TsMs:     rapid.Int64().Draw(t, "ts"),
	}
	if rapid.Bool().Draw(t, "has_seq") {
		seq := rapid.Uint64().Draw(t, "seq")
		ev.Seq = &seq
	}
	unit := func(label string) *float64 {
		v := rapid.Float64Range(0, 1).Draw(t, label)
		return &v
	}
	switch rapid.IntRange(0, 5).Draw(t, "type") {
	case 0:
		ev.Type = event.TypeHeartbeat
	case 1:
		ev.Type = event.TypePresence
		in := rapid.Bool().Draw(t, "in_room")
		ev.InRoom = &in
	case 2:
		ev.Type = event.TypeMotion
		ev.Magnitude = unit("magnitude")
	case 3:
		ev.Type = event.TypeSleepState
		ev.SleepState = rapid.SampledFrom([]string{"asleep", "awake", "unknown"}).Draw(t, "state")
	case 4:
		ev.Type = event.TypeFallWarn
		ev.Confidence = unit("confidence")
	case 5:
		ev.Type = event.TypeNetStatus
		rssi := rapid.Float64Range(-150, 0).Draw(t, "rssi")
		ev.RSSI = &rssi
	}
	return ev
}
