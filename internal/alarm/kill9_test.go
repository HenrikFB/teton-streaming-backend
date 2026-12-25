//go:build unix

package alarm

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"syscall"
	"testing"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/wal"
)

// kill9Env names the directory the child process works in. When it is set,
// the test binary runs the child instead of the tests.
const kill9Env = "ALARM_KILL9_DIR"

func TestMain(m *testing.M) {
	if dir := os.Getenv(kill9Env); dir != "" {
		if err := runKill9Child(dir); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		fmt.Fprintln(os.Stderr, "child was not killed")
		os.Exit(1)
	}
	os.Exit(m.Run())
}

// runKill9Child handles fall A and checkpoints after it, then handles fall B
// and is killed right after B's alarm is in the log, before B is published
// and before the next checkpoint.
func runKill9Child(dir string) error {
	events, alarms, err := openKill9Logs(dir)
	if err != nil {
		return err
	}
	lane := NewLane(NewStore(0), alarms)
	lane.checkpointEvery = 0
	lane.Restore(nil, 0)

	a := fallEvent("dev_0001", t0)
	if err := handle(events, lane, a, a); err != nil {
		return err
	}
	lane.Checkpoint(events.Head())

	afterPersist = func() { _ = syscall.Kill(os.Getpid(), syscall.SIGKILL) }
	b := fallEvent("dev_0002", t0+sec)
	return handle(events, lane, b, b)
}

func TestKill9BetweenAlarmAndCheckpoint(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a child process")
	}
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), kill9Env+"="+dir)
	cmd.Stderr = os.Stderr
	err := cmd.Run()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		t.Fatalf("child did not die from SIGKILL: %v", err)
	}

	events, log, err := openKill9Logs(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = events.Close(); _ = log.Close() })
	restored, checkpoint, err := log.Load()
	if err != nil {
		t.Fatal(err)
	}
	// Fall A is at offsets 0 and 1, fall B at 2 and 3.
	if got := ids(restored); !slices.Equal(got, []int64{0, 2}) || checkpoint != 2 {
		t.Fatalf("log holds %v with checkpoint %d", got, checkpoint)
	}

	s := NewStore(0)
	lane := NewLane(s, log)
	from := lane.Restore(restored, checkpoint)
	if from != 3 {
		t.Fatalf("replay starts at %d, want 3", from)
	}
	if err := replay(events, lane, from); err != nil {
		t.Fatal(err)
	}
	c := fallEvent("dev_0003", t0+2*sec)
	if err := handle(events, lane, fallEvent("dev_0001", t0), c); err != nil {
		t.Fatal(err)
	}

	if got := ids(s.Find(Query{})); !slices.Equal(got, []int64{0, 2, 5}) {
		t.Fatalf("alarms after restart %v", got)
	}
	if d := s.Duplicates(); d != 2 {
		t.Fatalf("%d duplicates, want the copy of B and the new copy of A", d)
	}
	stored, _, err := log.Load()
	if err != nil {
		t.Fatal(err)
	}
	if got := ids(stored); !slices.Equal(got, []int64{0, 2, 5}) {
		t.Fatalf("alarm log holds %v", got)
	}
}

func openKill9Logs(dir string) (*wal.Disk, *Log, error) {
	events, _, err := wal.Open(filepath.Join(dir, "wal"), wal.Options{})
	if err != nil {
		return nil, nil, err
	}
	alarms, _, err := OpenLog(filepath.Join(dir, "alarms"), wal.Options{})
	if err != nil {
		_ = events.Close()
		return nil, nil, err
	}
	return events, alarms, nil
}

// handle appends evs to the event log and gives the lane their falls, as the
// alarm consumer would.
func handle(events *wal.Disk, lane *Lane, evs ...event.Event) error {
	recs := make([]wal.Record, len(evs))
	for i, ev := range evs {
		recs[i] = wal.Record{ReceivedAt: ev.TsMs, Event: ev}
	}
	first, err := events.Append(recs)
	if err != nil {
		return err
	}
	return replay(events, lane, first)
}

func replay(events *wal.Disk, lane *Lane, from int64) error {
	var falls []Fall
	it := events.ReadFrom(from)
	for {
		rec, ok := it.Next()
		if !ok {
			break
		}
		falls = append(falls, Fall{
			Offset:       rec.Offset,
			ReceivedAtMs: rec.ReceivedAt,
			DeviceID:     rec.Event.DeviceID,
			RoomID:       rec.Event.RoomID,
			TsMs:         rec.Event.TsMs,
			Confidence:   *rec.Event.Confidence,
		})
	}
	if err := it.Err(); err != nil {
		return err
	}
	lane.Apply(falls)
	return nil
}

func fallEvent(device string, ts int64) event.Event {
	confidence := 0.9
	return event.Event{DeviceID: device, RoomID: "room_001", Type: event.TypeFallWarn, TsMs: ts, Confidence: &confidence}
}
