package health

import (
	"testing"
	"time"
)

const sec = int64(1000)

// t0 is on a whole second, in milliseconds.
var t0 = time.Date(2026, 5, 23, 12, 0, 0, 0, time.UTC).UnixMilli()

func TestUnknownDevice(t *testing.T) {
	if _, ok, avail := NewTracker().Health("dev_0001", t0); ok || avail != 0 {
		t.Fatalf("ok %v availability %v", ok, avail)
	}
}

func TestDuplicatesAndBurstNeverExceedOne(t *testing.T) {
	tr := NewTracker()
	// Ten heartbeats a second for 400 s, each sent twice.
	for ms := t0 - 400*sec; ms <= t0; ms += 100 {
		tr.Add("dev_0001", ms, ms)
		tr.Add("dev_0001", ms, ms)
	}
	if _, _, avail := tr.Health("dev_0001", t0); avail != 1 {
		t.Fatalf("availability %v", avail)
	}
}

func TestFutureHeartbeatKeepsValidSlots(t *testing.T) {
	tr := NewTracker()
	for s := int64(299); s >= 0; s-- {
		tr.Add("dev_0001", t0-s*sec, t0-s*sec)
	}
	tr.Add("dev_0001", t0+30*sec, t0)

	if _, _, avail := tr.Health("dev_0001", t0); avail != 1 {
		t.Fatalf("availability at now %v", avail)
	}
	// 30 s later the window holds t0-269 s .. t0 and the future second.
	last, _, avail := tr.Health("dev_0001", t0+30*sec)
	if avail != 271.0/300 {
		t.Fatalf("availability 30 s later %v", avail)
	}
	if last != t0+30*sec {
		t.Fatalf("last %d", last)
	}
}

func TestLateHeartbeatsRaiseAvailability(t *testing.T) {
	tr := NewTracker()
	for s := int64(299); s >= 60; s-- {
		tr.Add("dev_0001", t0-s*sec, t0-s*sec)
	}
	if _, _, avail := tr.Health("dev_0001", t0); avail != 240.0/300 {
		t.Fatalf("before replay %v", avail)
	}
	// The device was offline for 60 s and replays its buffer at t0.
	for s := int64(59); s >= 0; s-- {
		tr.Add("dev_0001", t0-s*sec, t0)
	}
	if _, _, avail := tr.Health("dev_0001", t0); avail != 1 {
		t.Fatalf("after replay %v", avail)
	}
}

func TestFarFutureHeartbeatWaitsInOverflow(t *testing.T) {
	tr := NewTracker()
	future := t0 + 40*60*sec
	tr.Add("dev_0001", future, t0)
	if n := len(tr.devices["dev_0001"].ring.overflow); n != 1 {
		t.Fatalf("overflow holds %d seconds", n)
	}
	if _, _, avail := tr.Health("dev_0001", t0); avail != 0 {
		t.Fatalf("availability before it is due %v", avail)
	}
	if _, _, avail := tr.Health("dev_0001", future); avail != 1.0/300 {
		t.Fatalf("availability when due %v", avail)
	}

	// A later heartbeat moves base up, and the waiting second joins the ring.
	tr.Add("dev_0001", t0+36*60*sec, t0+36*60*sec)
	if n := len(tr.devices["dev_0001"].ring.overflow); n != 0 {
		t.Fatalf("overflow still holds %d seconds", n)
	}
	if _, _, avail := tr.Health("dev_0001", future); avail != 2.0/300 {
		t.Fatalf("availability after the move %v", avail)
	}
}

func TestOldHeartbeatOnlyMovesLast(t *testing.T) {
	tr := NewTracker()
	old := t0 - time.Hour.Milliseconds()
	tr.Add("dev_0001", old, t0)
	last, ok, avail := tr.Health("dev_0001", t0)
	if !ok || last != old || avail != 0 {
		t.Fatalf("ok %v last %d availability %v", ok, last, avail)
	}
}

func TestSilentDeviceDecays(t *testing.T) {
	tr := NewTracker()
	for s := int64(299); s >= 0; s-- {
		tr.Add("dev_0001", t0-s*sec, t0-s*sec)
	}
	for _, tc := range []struct {
		now  int64
		want float64
	}{
		{t0 + 150*sec, 0.5},
		{t0 + 300*sec, 0},
		{t0 + 2*3600*sec, 0},
	} {
		if _, _, avail := tr.Health("dev_0001", tc.now); avail != tc.want {
			t.Fatalf("at +%d s: %v, want %v", (tc.now-t0)/sec, avail, tc.want)
		}
	}
}

func TestRingWrapsAround(t *testing.T) {
	tr := NewTracker()
	// Every other second for an hour: the ring wraps about three times.
	for ms := t0; ms <= t0+3600*sec; ms += 2 * sec {
		tr.Add("dev_0001", ms, ms)
		if ms-t0 >= 300*sec {
			if _, _, avail := tr.Health("dev_0001", ms); avail != 0.5 {
				t.Fatalf("at +%d s: %v", (ms-t0)/sec, avail)
			}
		}
	}
}
