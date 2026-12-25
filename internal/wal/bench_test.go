package wal

import (
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
)

// BenchmarkDiskAppend appends single heartbeats from concurrent writers, the
// way HTTP handlers do, and reports throughput and per-Append latency.
func BenchmarkDiskAppend(b *testing.B) {
	seq := uint64(1)
	recs := []Record{{
		ReceivedAt: 1779562429123,
		Event:      event.Event{DeviceID: "dev_0001", RoomID: "room_014", Type: event.TypeHeartbeat, TsMs: 1779562429123, Seq: &seq},
	}}
	for _, mode := range []string{SyncInterval, SyncAlways} {
		for _, writers := range []int{1, 10, 100} {
			b.Run(fmt.Sprintf("%s/writers=%d", mode, writers), func(b *testing.B) {
				d, _ := openDisk(b, b.TempDir(), Options{FsyncMode: mode})
				lat := make([][]time.Duration, writers)
				var issued atomic.Int64
				var wg sync.WaitGroup
				b.ResetTimer()
				start := time.Now()
				for w := 0; w < writers; w++ {
					wg.Add(1)
					go func(w int) {
						defer wg.Done()
						for issued.Add(1) <= int64(b.N) {
							t0 := time.Now()
							if _, err := d.Append(recs); err != nil {
								b.Error(err)
								return
							}
							lat[w] = append(lat[w], time.Since(t0))
						}
					}(w)
				}
				wg.Wait()
				elapsed := time.Since(start)
				b.StopTimer()

				all := slices.Concat(lat...)
				slices.Sort(all)
				b.ReportMetric(float64(b.N)/elapsed.Seconds(), "records/s")
				b.ReportMetric(float64(all[len(all)/2].Microseconds()), "p50_µs")
				b.ReportMetric(float64(all[len(all)*99/100].Microseconds()), "p99_µs")
			})
		}
	}
}
