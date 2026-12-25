package truth

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
)

func rawEvent(t *testing.T, typ event.Type, ts int64) json.RawMessage {
	t.Helper()
	ev := event.Event{DeviceID: "dev_0001", RoomID: "room_000", Type: typ, TsMs: ts}
	if typ == event.TypeFallWarn {
		v := 0.9
		ev.Confidence = &v
	}
	if typ == event.TypePresence {
		v := true
		ev.InRoom = &v
	}
	b, err := event.Encode(ev)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestWriterReadsConcurrentRecords(t *testing.T) {
	path := filepath.Join(t.TempDir(), "truth.jsonl")
	w, err := Create(path, Header{RunID: "run", StartedAt: 1, Scenario: "test"})
	if err != nil {
		t.Fatal(err)
	}
	const workers, per = 8, 50
	var wg sync.WaitGroup
	for g := 0; g < workers; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < per; i++ {
				if err := w.Record(Attempt{AttemptID: uint64(g*per + i), Outcome: Accepted, Event: rawEvent(t, event.TypeHeartbeat, int64(i))}); err != nil {
					t.Errorf("record: %v", err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	run, err := ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if run.Header.RunID != "run" || len(run.Attempts) != workers*per {
		t.Fatalf("header %+v attempts %d", run.Header, len(run.Attempts))
	}
	if got := run.Counts()[Accepted]; got != workers*per {
		t.Fatalf("accepted %d", got)
	}
}

func TestTruncatedLastLineIsAnError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "truth.jsonl")
	w, err := Create(path, Header{RunID: "run"})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Record(Attempt{AttemptID: 1, Outcome: Accepted, Event: rawEvent(t, event.TypeHeartbeat, 1)}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b[:len(b)-4], 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadFile(path); err == nil {
		t.Fatal("ReadFile accepted a truncated last line")
	}
}

func TestAcceptedRecordsRequireUniqueOffsets(t *testing.T) {
	run := &Run{Attempts: []Attempt{
		{AttemptID: 1, Outcome: Accepted, Offset: ptr(int64(4)), Event: rawEvent(t, event.TypeHeartbeat, 1)},
		{AttemptID: 2, Outcome: Accepted, Event: rawEvent(t, event.TypeHeartbeat, 2)},
	}}
	if _, err := run.AcceptedRecords(); err == nil {
		t.Fatal("accepted record without an offset was accepted")
	}
	run.Attempts[1].Offset = ptr(int64(5))
	run.Attempts[1].Offset = run.Attempts[0].Offset
	if _, err := run.AcceptedRecords(); err == nil {
		t.Fatal("duplicate offset was accepted")
	}
}

func TestAcceptedFallsGroupCopies(t *testing.T) {
	run := &Run{Attempts: []Attempt{
		{AttemptID: 1, Outcome: Accepted, Offset: ptr(int64(10)), Event: rawEvent(t, event.TypeFallWarn, 1000)},
		{AttemptID: 2, Outcome: Accepted, Offset: ptr(int64(11)), Event: rawEvent(t, event.TypeFallWarn, 1000)},
		{AttemptID: 3, Outcome: Rejected, Event: rawEvent(t, event.TypeFallWarn, 2000)},
		{AttemptID: 4, Outcome: Accepted, Offset: ptr(int64(12)), Event: rawEvent(t, event.TypePresence, 1000)},
	}}
	falls, err := run.AcceptedFalls()
	if err != nil {
		t.Fatal(err)
	}
	key := FallKey{DeviceID: "dev_0001", TsMs: 1000}
	if len(falls) != 1 || len(falls[key]) != 2 {
		t.Fatalf("falls %+v", falls)
	}
	if key.EventID() != "fall:dev_0001:1000" {
		t.Fatalf("event id %q", key.EventID())
	}
}

func ptr[T any](v T) *T { return &v }
