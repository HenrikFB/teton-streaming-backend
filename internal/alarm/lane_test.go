package alarm

import (
	"errors"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/wal"
)

func TestLogRoundTrip(t *testing.T) {
	dir := t.TempDir()
	l, _, err := OpenLog(dir, wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	alarms := []Alarm{
		{ID: 3, EventID: "fall:dev_0001:1000", DeviceID: "dev_0001", RoomID: "room_001", TsMs: 1000, Confidence: 0.9, ReceivedAtMs: 1005},
		{ID: 9, EventID: "fall:dev_0002:900", DeviceID: "dev_0002", RoomID: "room_001", TsMs: 900, Confidence: 0.5, ReceivedAtMs: 1010, Late: true},
	}
	if err := l.AppendAlarms(alarms[:1]); err != nil {
		t.Fatal(err)
	}
	if err := l.AppendCheckpoint(7); err != nil {
		t.Fatal(err)
	}
	if err := l.AppendAlarms(alarms[1:]); err != nil {
		t.Fatal(err)
	}
	if err := l.AppendCheckpoint(12); err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	l, _, err = OpenLog(dir, wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	got, checkpoint, err := l.Load()
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, alarms) || checkpoint != 12 {
		t.Fatalf("alarms %+v checkpoint %d", got, checkpoint)
	}
}

func TestLanePersistsBeforePublish(t *testing.T) {
	s := NewStore(0)
	j := &fakeJournal{}
	j.onAppend = func([]Alarm) {
		if n := len(s.Find(Query{})); n != 0 {
			t.Errorf("%d alarms visible before they were persisted", n)
		}
	}
	lane := NewLane(s, j)
	lane.Apply([]Fall{fall(4, "dev_0001", "room_001", t0), fall(5, "dev_0001", "room_001", t0)})
	if got := ids(s.Find(Query{})); !slices.Equal(got, []int64{4}) {
		t.Fatalf("published %v", got)
	}
	if len(j.alarms) != 1 || j.alarms[0].ID != 4 {
		t.Fatalf("persisted %+v", j.alarms)
	}
	lane.Apply([]Fall{fall(6, "dev_0001", "room_001", t0)})
	if len(j.alarms) != 1 || s.Duplicates() != 2 {
		t.Fatalf("persisted %d, duplicates %d", len(j.alarms), s.Duplicates())
	}
}

func TestLaneRetriesFailedWrite(t *testing.T) {
	s := NewStore(0)
	j := &fakeJournal{failures: 2}
	lane := NewLane(s, j)
	lane.retryAfter = time.Millisecond
	lane.Apply([]Fall{fall(1, "dev_0001", "room_001", t0)})
	if j.attempts != 3 || len(j.alarms) != 1 {
		t.Fatalf("attempts %d, persisted %d", j.attempts, len(j.alarms))
	}
	if got := ids(s.Find(Query{})); !slices.Equal(got, []int64{1}) {
		t.Fatalf("published %v", got)
	}
}

func TestLaneRestore(t *testing.T) {
	restored := []Alarm{
		{ID: 2, EventID: "fall:dev_0001:" + strconv.FormatInt(t0, 10), DeviceID: "dev_0001", RoomID: "room_001", TsMs: t0, ReceivedAtMs: t0},
		{ID: 8, EventID: "fall:dev_0002:" + strconv.FormatInt(t0+5000, 10), DeviceID: "dev_0002", RoomID: "room_001", TsMs: t0 + 5000, ReceivedAtMs: t0},
	}
	cases := []struct {
		checkpoint, from int64
	}{
		{0, 9}, // no checkpoint: after the newest alarm
		{5, 9}, // a checkpoint older than the newest alarm
		{20, 20},
	}
	for _, c := range cases {
		s := NewStore(0)
		lane := NewLane(s, &fakeJournal{})
		if from := lane.Restore(restored, c.checkpoint); from != c.from {
			t.Fatalf("checkpoint %d: from %d, want %d", c.checkpoint, from, c.from)
		}
		if got := ids(s.Find(Query{})); !slices.Equal(got, []int64{2, 8}) {
			t.Fatalf("restored %v", got)
		}
		// A copy of a restored fall is a duplicate, and an older fall in the
		// same room is late.
		lane.Apply([]Fall{fall(c.from, "dev_0001", "room_001", t0), fall(c.from+1, "dev_0003", "room_001", t0+1000)})
		all := s.Find(Query{})
		if len(all) != 3 || s.Duplicates() != 1 || !all[1].Late {
			t.Fatalf("after restore: %+v, duplicates %d", all, s.Duplicates())
		}
	}
}

func TestLaneCheckpointEverySecond(t *testing.T) {
	j := &fakeJournal{}
	lane := NewLane(NewStore(0), j)
	now := time.Unix(1000, 0)
	lane.now = func() time.Time { return now }
	lane.Restore(nil, 10)

	lane.Checkpoint(10) // not moved
	lane.Checkpoint(11)
	now = now.Add(500 * time.Millisecond)
	lane.Checkpoint(12) // too soon
	now = now.Add(500 * time.Millisecond)
	lane.Checkpoint(13)
	if !slices.Equal(j.checkpoints, []int64{11, 13}) {
		t.Fatalf("checkpoints %v", j.checkpoints)
	}
}

type fakeJournal struct {
	failures    int
	attempts    int
	alarms      []Alarm
	checkpoints []int64
	onAppend    func([]Alarm)
}

func (j *fakeJournal) AppendAlarms(alarms []Alarm) error {
	j.attempts++
	if j.onAppend != nil {
		j.onAppend(alarms)
	}
	if j.failures > 0 {
		j.failures--
		return errors.New("disk full")
	}
	j.alarms = append(j.alarms, alarms...)
	return nil
}

func (j *fakeJournal) AppendCheckpoint(offset int64) error {
	j.checkpoints = append(j.checkpoints, offset)
	return nil
}
