package main

import (
	"slices"
	"strings"
	"testing"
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
