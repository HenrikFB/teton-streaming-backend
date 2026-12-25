package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/wal"
)

type alarmsBody struct {
	Alarms []alarmBody `json:"alarms"`
	Since  string      `json:"since"`
	Count  int         `json:"count"`
}

func TestReadHTTP(t *testing.T) {
	state := NewState(0, nil)
	apply(state, heartbeat(0, now, now))
	apply(state, presence(1, now.Add(-30*time.Second), true))
	apply(state, fall(2, "dev_0001", now.UnixMilli(), 0.9, 1))
	mux := newTestMux(state)

	var health healthBody
	mustJSON(t, get(mux, "/devices/dev_0001/health"), http.StatusOK, &health)
	if health.DeviceID != "dev_0001" || deref(health.LastHeartbeatTS) != event.FormatTS(now.UnixMilli()) || health.Availability5m != 1.0/300 {
		t.Fatalf("%+v", health)
	}
	mustJSON(t, get(mux, "/devices/dev_9999/health"), http.StatusOK, &health)
	if health.LastHeartbeatTS != nil || health.Availability5m != 0 {
		t.Fatalf("unknown %+v", health)
	}

	var occ occupancyBody
	mustJSON(t, get(mux, "/rooms/room_000/occupancy?window=1m"), http.StatusOK, &occ)
	if !occ.InRoom || occ.OccupiedPct != 0.5 || occ.Window != "1m" || occ.WindowSeconds != 60 || occ.RoomID != "room_000" {
		t.Fatalf("%+v", occ)
	}
	mustJSON(t, get(mux, "/rooms/room_999/occupancy"), http.StatusOK, &occ)
	if occ.InRoom || occ.OccupiedPct != 0 || occ.Window != "5m" || occ.WindowSeconds != 300 {
		t.Fatalf("default %+v", occ)
	}
	var reason reasonBody
	mustJSON(t, get(mux, "/rooms/room_000/occupancy?window=2m"), http.StatusBadRequest, &reason)
	if reason.Reason != "invalid_window" {
		t.Fatalf("%+v", reason)
	}

	var alarms alarmsBody
	mustJSON(t, get(mux, "/alarms"), http.StatusOK, &alarms)
	want := alarmBody{
		AlarmID:    2,
		EventID:    "fall:dev_0001:" + strconv.FormatInt(now.UnixMilli(), 10),
		DeviceID:   "dev_0001",
		RoomID:     "room_000",
		Ts:         event.FormatTS(now.UnixMilli()),
		Confidence: 0.9,
		ReceivedAt: event.FormatTS(now.UnixMilli()),
	}
	if alarms.Since != "0" || alarms.Count != 1 || len(alarms.Alarms) != 1 || alarms.Alarms[0] != want {
		t.Fatalf("%+v", alarms)
	}
}

func TestAlarmsQuery(t *testing.T) {
	state := NewState(0, nil)
	apply(state, fallIn(0, "dev_0001", "room_001", now.Add(2*time.Second)))
	apply(state, fallIn(1, "dev_0002", "room_002", now))
	apply(state, fallIn(2, "dev_0001", "room_002", now.Add(time.Second)))
	apply(state, fallIn(3, "dev_0003", "room_001", now))
	mux := newTestMux(state)

	iso := event.FormatTS(now.Add(time.Second).UnixMilli())
	epoch := strconv.FormatInt(now.Add(time.Second).Unix(), 10)
	cases := []struct {
		query string
		want  []int64
	}{
		{"", []int64{1, 3, 2, 0}},
		{"?since=0", []int64{1, 3, 2, 0}},
		{"?since=" + iso, []int64{2, 0}},
		{"?since=" + epoch, []int64{2, 0}},
		{"?since=" + epoch + ".5", []int64{0}},
		{"?after_id=1", []int64{2, 3}},
		{"?after_id=-1", []int64{0, 1, 2, 3}},
		{"?after_id=3", []int64{}},
		{"?room_id=room_002", []int64{1, 2}},
		{"?device_id=dev_0001", []int64{2, 0}},
		{"?limit=3", []int64{1, 3, 2}},
		{"?after_id=1&room_id=room_001&limit=1", []int64{3}},
		{"?since=" + epoch + "&device_id=dev_0001", []int64{2, 0}},
		{"?device_id=dev_9999", []int64{}},
	}
	for _, c := range cases {
		var body alarmsBody
		mustJSON(t, get(mux, "/alarms"+c.query), http.StatusOK, &body)
		got := make([]int64, 0, len(body.Alarms))
		for _, a := range body.Alarms {
			got = append(got, a.AlarmID)
		}
		if !slices.Equal(got, c.want) || body.Count != len(c.want) {
			t.Errorf("%q: ids %v count %d, want %v", c.query, got, body.Count, c.want)
		}
	}

	for query, want := range map[string]string{
		"?since=nope":   "invalid_since",
		"?after_id=x":   "invalid_after_id",
		"?after_id=1.5": "invalid_after_id",
		"?limit=0":      "invalid_limit",
		"?limit=-2":     "invalid_limit",
		"?limit=ten":    "invalid_limit",
	} {
		var body reasonBody
		mustJSON(t, get(mux, "/alarms"+query), http.StatusBadRequest, &body)
		if body.Reason != want {
			t.Errorf("%q: reason %q, want %q", query, body.Reason, want)
		}
	}
}

func TestAlarmsBodyIsOneAlarmPerLine(t *testing.T) {
	state := NewState(0, nil)
	mux := newTestMux(state)
	if body := get(mux, "/alarms").Body.String(); body != "{\"alarms\":[],\"since\":\"0\",\"count\":0}\n" {
		t.Fatalf("empty body %q", body)
	}

	apply(state, fall(4, "dev_0001", now.UnixMilli(), 0.9, 1))
	apply(state, fall(5, "dev_0002", now.Add(-time.Second).UnixMilli(), 0.5, 1))
	want := `{"alarms":[
{"alarm_id":5,"event_id":"fall:dev_0002:1779537599000","device_id":"dev_0002","room_id":"room_000","ts":"2026-05-23T11:59:59.000Z","confidence":0.5,"received_at":"2026-05-23T12:00:00.000Z","late":true},
{"alarm_id":4,"event_id":"fall:dev_0001:1779537600000","device_id":"dev_0001","room_id":"room_000","ts":"2026-05-23T12:00:00.000Z","confidence":0.9,"received_at":"2026-05-23T12:00:00.000Z","late":false}
],"since":"0","count":2}
`
	rr := get(mux, "/alarms?since=0")
	if rr.Body.String() != want || rr.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("body %s", rr.Body.String())
	}
}

// BenchmarkAlarmsSince0 serves 50,000 alarms through the handler. docs/perf
// records the result; the requirement is under 1 s.
func BenchmarkAlarmsSince0(b *testing.B) {
	const n = 50_000
	state := NewState(0, nil)
	for i := range n {
		ts := now.Add(-time.Duration(i) * 60 * time.Millisecond).UnixMilli()
		apply(state, fall(int64(i), "dev_"+strconv.Itoa(i%500), ts, 0.9, uint64(i)))
	}
	mux := newTestMux(state)

	var body alarmsBody
	rr := get(mux, "/alarms?since=0")
	mustJSON(b, rr, http.StatusOK, &body)
	if body.Count != n {
		b.Fatalf("count %d", body.Count)
	}
	b.SetBytes(int64(rr.Body.Len()))
	b.ReportAllocs()

	req := httptest.NewRequest(http.MethodGet, "/alarms?since=0", nil)
	for b.Loop() {
		w := &discardWriter{header: make(http.Header)}
		mux.ServeHTTP(w, req)
	}
}

type discardWriter struct {
	header http.Header
}

func (w *discardWriter) Header() http.Header         { return w.header }
func (w *discardWriter) Write(p []byte) (int, error) { return len(p), nil }
func (w *discardWriter) WriteHeader(int)             {}

type fixedClock time.Time

func (c fixedClock) Now() time.Time { return time.Time(c) }

func newTestMux(state *State) *http.ServeMux {
	gate := NewGate()
	gate.Open()
	mux := http.NewServeMux()
	Register(mux, state, fixedClock(now), gate)
	return mux
}

func fallIn(offset int64, device, room string, ts time.Time) wal.Record {
	rec := fall(offset, device, ts.UnixMilli(), 0.9, 1)
	rec.Event.RoomID = room
	return rec
}

func get(mux *http.ServeMux, path string) *httptest.ResponseRecorder {
	rr := httptest.NewRecorder()
	mux.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, path, nil))
	return rr
}

func mustJSON(t testing.TB, rr *httptest.ResponseRecorder, status int, dest any) {
	t.Helper()
	if rr.Code != status {
		t.Fatalf("status %d body %s", rr.Code, rr.Body.Bytes())
	}
	if err := json.Unmarshal(rr.Body.Bytes(), dest); err != nil {
		t.Fatal(err)
	}
}
