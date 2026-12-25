package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/obs"
)

func TestScanSSE(t *testing.T) {
	input := strings.Join([]string{
		"retry: 1000",
		"",
		": ping",
		"",
		"id: 3",
		"event: fall_warn",
		`data: {"device_id":"dev_1"}`,
		"",
		"id: 5",
		"data: only-data",
	}, "\n")

	var ids []int64
	var data []string
	err := scanSSE(strings.NewReader(input), func(id int64, d []byte) {
		ids = append(ids, id)
		data = append(data, string(d))
	})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(ids, []int64{3, 5}) {
		t.Fatalf("ids %v", ids)
	}
	if len(data) != 2 || data[0] != `{"device_id":"dev_1"}` || data[1] != "only-data" {
		t.Fatalf("data %#v", data)
	}
}

// TestConsumeResumesFromOpeningFrame loses the connection before the first
// alarm. The opening frame's id is the cursor to resume from, not an alarm.
func TestConsumeResumesFromOpeningFrame(t *testing.T) {
	var sent []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sent = append(sent, r.Header.Get("Last-Event-ID"))
		_, _ = io.WriteString(w, "retry: 1000\nid: -1\n\n")
	}))
	t.Cleanup(srv.Close)

	s := &stats{latency: obs.Latency()}
	var cursor *int64
	for range 2 {
		var err error
		if cursor, err = consume(t.Context(), srv.URL, "", cursor, s); err != nil {
			t.Fatal(err)
		}
	}
	if !slices.Equal(sent, []string{"", "-1"}) {
		t.Fatalf("Last-Event-ID per connection %q", sent)
	}
	if n := s.snapshot().total; n != 0 {
		t.Fatalf("%d alarms recorded, want 0", n)
	}
}

func TestParseID(t *testing.T) {
	if id, ok := parseID("42"); !ok || id != 42 {
		t.Fatalf("42 -> %d %v", id, ok)
	}
	if _, ok := parseID("x"); ok {
		t.Fatal("x parsed")
	}
	if _, ok := parseID(""); ok {
		t.Fatal("empty parsed")
	}
}
