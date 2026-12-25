package wal

import (
	"strconv"
	"sync"
	"testing"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
)

// RunContract is the suite every Log implementation must pass.
func RunContract(t *testing.T, newLog func() Log) {
	t.Helper()
	t.Run("empty", func(t *testing.T) { contractEmpty(t, newLog()) })
	t.Run("one", func(t *testing.T) { contractOne(t, newLog()) })
	t.Run("batch", func(t *testing.T) { contractBatch(t, newLog()) })
	t.Run("read from middle and past the end", func(t *testing.T) { contractRead(t, newLog()) })
	t.Run("concurrent appends", func(t *testing.T) { contractConcurrent(t, newLog()) })
}

func contractEmpty(t *testing.T, log Log) {
	t.Helper()
	first, err := log.Append(nil)
	if err != nil {
		t.Fatal(err)
	}
	if first != 0 {
		t.Fatalf("first offset %d", first)
	}
	if _, ok := log.ReadFrom(0).Next(); ok {
		t.Fatal("empty log returned a record")
	}
	first, err = log.Append([]Record{})
	if err != nil {
		t.Fatal(err)
	}
	if first != 0 {
		t.Fatalf("empty append moved the offset to %d", first)
	}
}

func contractOne(t *testing.T, log Log) {
	t.Helper()
	first, err := log.Append([]Record{{ReceivedAt: 10, Event: event.Event{DeviceID: "d", Type: event.TypeHeartbeat, TsMs: 5}}})
	if err != nil {
		t.Fatal(err)
	}
	if first != 0 {
		t.Fatalf("first %d", first)
	}
	rec, ok := log.ReadFrom(0).Next()
	if !ok {
		t.Fatal("missing record")
	}
	if rec.Offset != 0 || rec.ReceivedAt != 10 || rec.Event.DeviceID != "d" || rec.Event.TsMs != 5 {
		t.Fatalf("%+v", rec)
	}
	if _, ok = log.ReadFrom(0).Next(); !ok {
		t.Fatal("second read missed the record")
	}
}

func contractBatch(t *testing.T, log Log) {
	t.Helper()
	batch := []Record{
		{Event: hb("a", 1)},
		{Event: hb("b", 2)},
		{Event: hb("c", 3)},
	}
	first, err := log.Append(batch)
	if err != nil {
		t.Fatal(err)
	}
	if first != 0 {
		t.Fatalf("first %d", first)
	}
	got := readAll(t, log, 0)
	if len(got) != 3 {
		t.Fatalf("len %d", len(got))
	}
	for i, rec := range got {
		if rec.Offset != int64(i) || rec.Event.TsMs != int64(i+1) {
			t.Fatalf("record %d: %+v", i, rec)
		}
	}
	next, err := log.Append([]Record{{Event: hb("d", 4)}})
	if err != nil {
		t.Fatal(err)
	}
	if next != 3 {
		t.Fatalf("next batch started at %d", next)
	}
}

func contractRead(t *testing.T, log Log) {
	t.Helper()
	recs := make([]Record, 5)
	for i := range recs {
		recs[i].Event = hb("d", int64(i))
	}
	if _, err := log.Append(recs); err != nil {
		t.Fatal(err)
	}
	got := readAll(t, log, 2)
	if len(got) != 3 || got[0].Offset != 2 || got[2].Offset != 4 {
		t.Fatalf("%+v", got)
	}
	if _, ok := log.ReadFrom(5).Next(); ok {
		t.Fatal("read past the end returned a record")
	}
	if _, ok := log.ReadFrom(100).Next(); ok {
		t.Fatal("read far past the end returned a record")
	}
	fromStart := readAll(t, log, -1)
	if len(fromStart) != 5 || fromStart[0].Offset != 0 {
		t.Fatalf("negative offset: %+v", fromStart)
	}
}

func contractConcurrent(t *testing.T, log Log) {
	t.Helper()
	const goroutines = 8
	const per = 20
	var wg sync.WaitGroup
	type span struct {
		first int64
		id    string
	}
	spans := make([]span, goroutines)
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		g := g
		go func() {
			defer wg.Done()
			id := strconv.Itoa(g)
			batch := make([]Record, per)
			for i := range batch {
				batch[i].Event = hb(id, int64(i))
			}
			first, err := log.Append(batch)
			if err != nil {
				t.Errorf("append: %v", err)
				return
			}
			spans[g] = span{first: first, id: id}
		}()
	}
	wg.Wait()
	if t.Failed() {
		return
	}

	got := readAll(t, log, 0)
	if len(got) != goroutines*per {
		t.Fatalf("len %d", len(got))
	}
	seen := make(map[int64]string, len(got))
	for _, rec := range got {
		if prev, ok := seen[rec.Offset]; ok {
			t.Fatalf("offset %d written by %s and %s", rec.Offset, prev, rec.Event.DeviceID)
		}
		seen[rec.Offset] = rec.Event.DeviceID
	}
	for off := int64(0); off < int64(len(got)); off++ {
		if _, ok := seen[off]; !ok {
			t.Fatalf("missing offset %d", off)
		}
	}
	for _, sp := range spans {
		for i := int64(0); i < per; i++ {
			off := sp.first + i
			rec := got[off]
			if rec.Offset != off || rec.Event.DeviceID != sp.id || rec.Event.TsMs != i {
				t.Fatalf("span %s at %d: %+v", sp.id, off, rec)
			}
		}
	}
}

func readAll(t *testing.T, log Log, offset int64) []Record {
	t.Helper()
	var out []Record
	it := log.ReadFrom(offset)
	for {
		rec, ok := it.Next()
		if !ok {
			if err := it.Err(); err != nil {
				t.Fatalf("read from %d: %v", offset, err)
			}
			return out
		}
		out = append(out, rec)
	}
}

// hb is a valid heartbeat. A log only ever holds validated events, and the
// disk log refuses an event without a known type.
func hb(device string, ts int64) event.Event {
	return event.Event{DeviceID: device, RoomID: "r", Type: event.TypeHeartbeat, TsMs: ts}
}
