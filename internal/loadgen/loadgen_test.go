package loadgen

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/truth"
)

func TestTimelineIntegratesAndInverts(t *testing.T) {
	tl := NewTimeline(100, 10*time.Second, nil)
	if math.Abs(tl.Total()-1000) > 1e-9 {
		t.Fatalf("total %v", tl.Total())
	}
	for _, tc := range []struct {
		events float64
		want   time.Duration
	}{{0, 0}, {250, 2500 * time.Millisecond}, {1000, 10 * time.Second}} {
		got, ok := tl.Inverse(tc.events)
		if !ok || absDur(got-tc.want) > time.Microsecond {
			t.Fatalf("inverse(%v) = %s, %v; want %s", tc.events, got, ok, tc.want)
		}
	}
	if _, ok := tl.Inverse(1001); ok {
		t.Fatal("inverse beyond the run succeeded")
	}

	burst := NewTimeline(100, 10*time.Second, []Burst{{Start: 2 * time.Second, Duration: 4 * time.Second, Multiplier: 10}})
	if math.Abs(burst.Total()-4600) > 1e-6 {
		t.Fatalf("burst total %v", burst.Total())
	}
	if burst.RateAt(1*time.Second) != 100 || burst.RateAt(3*time.Second) != 1000 || burst.RateAt(7*time.Second) != 100 {
		t.Fatalf("rates %v %v %v", burst.RateAt(time.Second), burst.RateAt(3*time.Second), burst.RateAt(7*time.Second))
	}
	for _, tc := range []struct {
		events float64
		want   time.Duration
	}{
		{200, 2 * time.Second},   // burst starts
		{1200, 3 * time.Second},  // one second of 10x
		{4200, 6 * time.Second},  // burst ends
		{4600, 10 * time.Second}, // run ends
	} {
		got, ok := burst.Inverse(tc.events)
		if !ok || absDur(got-tc.want) > time.Microsecond {
			t.Fatalf("burst inverse(%v) = %s, %v; want %s", tc.events, got, ok, tc.want)
		}
	}
}

func TestOfflineSelectionIsExactAndDeterministic(t *testing.T) {
	a := offlineDevices(50, 0.2, 11)
	b := offlineDevices(50, 0.2, 11)
	n := 0
	for i := range a {
		if a[i] {
			n++
		}
		if a[i] != b[i] {
			t.Fatal("same seed selected a different set")
		}
	}
	if n != 10 {
		t.Fatalf("selected %d, want 10", n)
	}
	if n := countTrue(offlineDevices(50, 0, 11)); n != 0 {
		t.Fatalf("zero fraction selected %d", n)
	}
}

func TestFallJitterSharesTimestampAndCopiesComeFirst(t *testing.T) {
	d := newDevice(3, 1, 0, false, 0, 0)
	var out []planned
	for n := uint64(0); n < 500 && len(out) < 2; n++ {
		out = d.generate(time.Duration(n)*time.Second, time.Unix(1000, 0), n)
		if out[0].ev.Type == event.TypeFallWarn {
			break
		}
	}
	if len(out) == 0 || out[0].ev.Type != event.TypeFallWarn {
		t.Skip("no fall in 500 deterministic draws")
	}
	if len(out) > 3 {
		t.Fatalf("jitter produced %d copies", len(out))
	}
	originalSeq := *out[len(out)-1].ev.Seq
	for i, p := range out {
		if p.ev.TsMs != out[0].ev.TsMs || *p.ev.Confidence != *out[0].ev.Confidence {
			t.Fatalf("copy %d differs: %+v vs %+v", i, p.ev, out[0].ev)
		}
		if i < len(out)-1 && *p.ev.Seq <= originalSeq {
			t.Fatalf("copy seq %d is not above original %d", *p.ev.Seq, originalSeq)
		}
		if i > 0 && p.ordinal <= out[i-1].ordinal {
			t.Fatalf("ordinal did not advance: %d after %d", p.ordinal, out[i-1].ordinal)
		}
	}
}

func TestOfflinePlanIsReconnectTime(t *testing.T) {
	d := newDevice(0, 1, 0, true, time.Second, 2*time.Second)
	for _, tc := range []struct{ due, want time.Duration }{
		{500 * time.Millisecond, 500 * time.Millisecond},
		{1500 * time.Millisecond, 3 * time.Second},
		{3 * time.Second, 3 * time.Second},
	} {
		out := d.generate(tc.due, time.Unix(0, 0), 0)
		if out[0].plan != tc.want {
			t.Fatalf("due %s planned %s, want %s", tc.due, out[0].plan, tc.want)
		}
	}
}

func TestClassification(t *testing.T) {
	if got := classify(postResult{status: 202, body: []byte(`{"offset":7}`)}, 1, false)[0]; got.outcome != truth.Accepted || got.offset == nil || *got.offset != 7 {
		t.Fatalf("accepted %+v", got)
	}
	if got := classify(postResult{status: 422}, 1, false)[0]; got.outcome != truth.Rejected {
		t.Fatalf("422 %+v", got)
	}
	if got := classify(postResult{status: 503}, 1, false)[0]; got.outcome != truth.Rejected {
		t.Fatalf("503 %+v", got)
	}
	if got := classify(postResult{status: 500}, 1, false)[0]; got.outcome != truth.Ambiguous {
		t.Fatalf("500 %+v", got)
	}
	if got := classify(postResult{err: fmt.Errorf("dial"), wrote: false}, 1, false)[0]; got.outcome != truth.Failed {
		t.Fatalf("dial error %+v", got)
	}
	if got := classify(postResult{err: fmt.Errorf("reset"), wrote: true}, 1, false)[0]; got.outcome != truth.Ambiguous {
		t.Fatalf("reset after write %+v", got)
	}

	body := []byte(`{"accepted":2,"offsets":[10,12],"rejected":[{"index":1,"reason":"invalid_field"}]}`)
	got := classify(postResult{status: 202, body: body}, 3, true)
	if got[0].outcome != truth.Accepted || *got[0].offset != 10 || got[1].outcome != truth.Rejected || got[2].outcome != truth.Accepted || *got[2].offset != 12 {
		t.Fatalf("batch %+v %+v %+v", got[0], got[1], got[2])
	}
}

func TestRunRecordsOffsetsAndNoRetries(t *testing.T) {
	var offset atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/events" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		off := offset.Add(1) - 1
		_, _ = fmt.Fprintf(w, `{"ok":true,"accepted":1,"offset":%d}`, off)
	}))
	defer srv.Close()

	truthPath := filepath.Join(t.TempDir(), "truth.jsonl")
	cfg := Config{
		URL: srv.URL, Devices: 8, Rate: 200, Duration: 120 * time.Millisecond,
		Workers: 4, Seed: 3, TruthPath: truthPath, DisableMonitor: true,
	}
	sum, err := Run(context.Background(), cfg)
	if err != nil {
		t.Fatalf("run: %v (summary %+v)", err, sum)
	}
	if sum.Attempted == 0 || sum.Accepted != sum.Attempted || sum.Failed+sum.Rejected+sum.Ambiguous != 0 {
		t.Fatalf("summary %+v", sum)
	}
	run, err := truth.ReadFile(truthPath)
	if err != nil {
		t.Fatal(err)
	}
	if len(run.Attempts) != int(sum.Attempted) {
		t.Fatalf("truth has %d attempts, summary %d", len(run.Attempts), sum.Attempted)
	}
	recs, err := run.AcceptedRecords()
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != int(sum.Accepted) {
		t.Fatalf("accepted records %d, want %d", len(recs), sum.Accepted)
	}
}

func absDur(d time.Duration) time.Duration {
	if d < 0 {
		return -d
	}
	return d
}

func countTrue(b []bool) int {
	n := 0
	for _, v := range b {
		if v {
			n++
		}
	}
	return n
}
