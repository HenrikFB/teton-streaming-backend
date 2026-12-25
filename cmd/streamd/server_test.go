package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/api"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/config"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/wal"
)

func memoryMux(cfg config.Config, gate *api.Gate) http.Handler {
	return newMux(routes{cfg: cfg, clock: event.SystemClock{}, log: wal.NewMemory(), state: api.NewState(0, nil), gate: gate})
}

func TestHealthz(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rr := httptest.NewRecorder()
	memoryMux(config.Config{}, api.NewGate()).ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("status %d", rr.Code)
	}
	body, err := io.ReadAll(rr.Body)
	if err != nil {
		t.Fatal(err)
	}
	if string(body) != "{\"status\":\"ok\"}\n" {
		t.Fatalf("body %q", body)
	}
}

func TestReadyzFollowsGate(t *testing.T) {
	gate := api.NewGate()
	mux := memoryMux(config.Config{}, gate)
	rr := httptest.NewRecorder()
	mux.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rr.Code != http.StatusServiceUnavailable || rr.Body.String() != "{\"status\":\"recovering\"}\n" {
		t.Fatalf("before recovery: %d %q", rr.Code, rr.Body.String())
	}
	gate.Open()
	rr = httptest.NewRecorder()
	mux.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rr.Code != http.StatusOK || rr.Body.String() != "{\"status\":\"ready\"}\n" {
		t.Fatalf("after recovery: %d %q", rr.Code, rr.Body.String())
	}
}

func TestPprofHiddenUnlessEnabled(t *testing.T) {
	rr := httptest.NewRecorder()
	memoryMux(config.Config{}, api.NewGate()).ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/debug/pprof/", nil))
	if rr.Code != http.StatusNotFound {
		t.Fatalf("pprof status %d", rr.Code)
	}

	rr = httptest.NewRecorder()
	memoryMux(config.Config{Pprof: true}, api.NewGate()).ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/debug/pprof/", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("enabled pprof status %d", rr.Code)
	}
}

func TestServerTimeouts(t *testing.T) {
	srv := newServer(":8080", http.NewServeMux())
	if srv.ReadHeaderTimeout != 5*time.Second || srv.IdleTimeout != 60*time.Second || srv.ReadTimeout != 0 {
		t.Fatalf("timeouts header %s idle %s read %s", srv.ReadHeaderTimeout, srv.IdleTimeout, srv.ReadTimeout)
	}
}

func TestIngestReachesReads(t *testing.T) {
	svc := startService(t, t.TempDir())
	mux := svc.handler()
	// Two minutes back, so the 1m occupancy window is fully covered.
	ts := time.Now().Add(-2 * time.Minute).UTC().Format("2006-01-02T15:04:05.000Z")
	base := fmt.Sprintf(`"device_id":"dev_0001","room_id":"room_000","ts":"%s"`, ts)
	post(t, mux, "{"+base+`,"type":"heartbeat"}`)
	post(t, mux, "{"+base+`,"type":"presence","in_room":true}`)
	post(t, mux, "{"+base+`,"type":"fall_warn","confidence":0.9}`)
	post(t, mux, "{"+base+`,"type":"fall_warn","confidence":0.9}`)
	post(t, mux, fmt.Sprintf(`{"device_id":"dev_0002","room_id":"room_000","ts":"%s","type":"fall_warn","confidence":0.5}`, ts))

	var alarms struct {
		Alarms []struct {
			EventID string  `json:"event_id"`
			RoomID  string  `json:"room_id"`
			Ts      string  `json:"ts"`
			Conf    float64 `json:"confidence"`
		} `json:"alarms"`
	}
	eventually(t, func() bool {
		getJSON(t, mux, "/alarms?since=0", &alarms)
		return len(alarms.Alarms) == 2
	})
	for i, device := range []string{"dev_0001", "dev_0002"} {
		alarm := alarms.Alarms[i]
		if !strings.HasPrefix(alarm.EventID, "fall:"+device+":") || alarm.RoomID != "room_000" || alarm.Ts != ts {
			t.Fatalf("alarm %d: %+v", i, alarm)
		}
	}
	if alarms.Alarms[0].Conf != 0.9 || alarms.Alarms[1].Conf != 0.5 {
		t.Fatalf("%+v", alarms.Alarms)
	}

	var health struct {
		Last  *string `json:"last_heartbeat_ts"`
		Avail float64 `json:"availability_5m"`
	}
	var occ struct {
		InRoom bool    `json:"in_room"`
		Pct    float64 `json:"occupied_pct"`
	}
	eventually(t, func() bool {
		getJSON(t, mux, "/devices/dev_0001/health", &health)
		getJSON(t, mux, "/rooms/room_000/occupancy?window=1m", &occ)
		return health.Last != nil && occ.InRoom
	})
	if *health.Last != ts || health.Avail != 1.0/300 || occ.Pct != 1 {
		t.Fatalf("health %+v occupancy %+v", health, occ)
	}
}

func TestRestartRestoresAlarms(t *testing.T) {
	dir := t.TempDir()
	ts := time.Now().Add(-time.Minute).UTC().Format("2006-01-02T15:04:05.000Z")
	falls := []string{
		fmt.Sprintf(`{"device_id":"dev_0001","room_id":"room_000","ts":"%s","type":"fall_warn","confidence":0.9}`, ts),
		fmt.Sprintf(`{"device_id":"dev_0001","room_id":"room_000","ts":"%s","type":"fall_warn","confidence":0.9}`, ts),
		fmt.Sprintf(`{"device_id":"dev_0002","room_id":"room_001","ts":"%s","type":"fall_warn","confidence":0.4}`, ts),
	}

	svc := startService(t, dir)
	for _, body := range falls {
		post(t, svc.handler(), body)
	}
	eventually(t, func() bool { return len(alarmIDs(t, svc.handler())) == 2 })
	if err := svc.close(); err != nil {
		t.Fatal(err)
	}

	svc = startService(t, dir)
	if got := alarmIDs(t, svc.handler()); len(got) != 2 || got[0] != 0 || got[1] != 2 {
		t.Fatalf("alarms after restart %v", got)
	}
}

// startService opens and recovers a service on dir and closes it when the
// test ends.
func startService(t *testing.T, dir string) *service {
	t.Helper()
	cfg, err := config.Load([]string{"-data-dir", dir, "-max-body-bytes", "1MiB"}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	svc, err := openService(cfg, event.SystemClock{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.close() })
	if _, err := svc.recoverState(context.Background()); err != nil {
		t.Fatal(err)
	}
	return svc
}

func post(t *testing.T, h http.Handler, body string) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusAccepted {
		t.Fatalf("post %d %s", rr.Code, rr.Body.Bytes())
	}
}

func getJSON(t *testing.T, h http.Handler, path string, dest any) {
	t.Helper()
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, path, nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("get %s: %d %s", path, rr.Code, rr.Body.Bytes())
	}
	if err := json.Unmarshal(rr.Body.Bytes(), dest); err != nil {
		t.Fatal(err)
	}
}

func alarmIDs(t *testing.T, h http.Handler) []int64 {
	t.Helper()
	var got struct {
		Alarms []struct {
			AlarmID int64 `json:"alarm_id"`
		} `json:"alarms"`
	}
	getJSON(t, h, "/alarms?since=0", &got)
	ids := make([]int64, len(got.Alarms))
	for i, a := range got.Alarms {
		ids[i] = a.AlarmID
	}
	return ids
}

// eventually polls cond until it holds or two seconds have passed.
func eventually(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met within 2s")
		}
		time.Sleep(time.Millisecond)
	}
}
