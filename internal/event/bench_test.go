package event

import (
	"testing"
	"time"
)

func BenchmarkParse(b *testing.B) {
	now := time.Date(2026, 5, 23, 18, 53, 49, 123_000_000, time.UTC)
	cases := []struct {
		name string
		raw  string
	}{
		{name: "heartbeat", raw: `{"device_id":"dev_0001","room_id":"room_000","type":"heartbeat","ts":"2026-05-23T18:53:49.123Z","seq":4}`},
		{name: "fall_warn", raw: `{"device_id":"dev_0001","room_id":"room_000","type":"fall_warn","ts":"2026-05-23T18:53:49.123Z","seq":5,"confidence":0.92}`},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			raw := []byte(tc.raw)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := Parse(raw, now); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
