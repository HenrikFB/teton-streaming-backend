package snapshot

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestTakerSnapshotsEveryIntervalAfterSync(t *testing.T) {
	dir := t.TempDir()
	payload := []byte("state")
	synced := 0
	tk := NewTaker(dir, time.Minute, func() []byte { return payload }, func() error {
		synced++
		return nil
	})
	now := time.Unix(1000, 0)
	tk.now = func() time.Time { return now }
	tk.last = now

	tk.Advanced(5) // too soon
	if len(tk.jobs) != 0 {
		t.Fatal("snapshot before the interval")
	}
	now = now.Add(time.Minute)
	tk.Advanced(9)
	now = now.Add(time.Minute)
	tk.Advanced(12) // the writer has not taken 9 yet, so 12 is skipped

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { tk.Run(ctx); close(done) }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		offsets, err := list(dir)
		if err != nil {
			t.Fatal(err)
		}
		if len(offsets) == 1 {
			if offsets[0] != 9 {
				t.Fatalf("snapshot at %d", offsets[0])
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no snapshot written")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	<-done
	if synced != 1 {
		t.Fatalf("log synced %d times", synced)
	}
}

func TestTakerSkipsWriteWhenSyncFails(t *testing.T) {
	dir := t.TempDir()
	tk := NewTaker(dir, 0, func() []byte { return []byte("x") }, func() error { return errors.New("fsync failed") })
	tk.Advanced(3)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { tk.Run(ctx); close(done) }()
	for len(tk.jobs) > 0 {
		time.Sleep(time.Millisecond)
	}
	cancel()
	<-done
	if offsets, _ := list(dir); len(offsets) != 0 {
		t.Fatalf("snapshot written after a failed sync: %v", offsets)
	}
}
