package wal

import (
	"bytes"
	"testing"
)

func TestDeadLetterRoundTrip(t *testing.T) {
	dir := t.TempDir()
	d, _, err := OpenDeadLetter(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	long := bytes.Repeat([]byte("x"), MaxRejectedRaw+10)
	items := []Rejected{
		{ReceivedAt: 5, Reason: "ts_too_far_in_future", Raw: []byte(`{"ts":"2099-01-01T00:00:00Z"}`)},
		{ReceivedAt: 6, Reason: "missing_field", Index: 3, Raw: []byte{0xff, 0x00, '{'}},
		{ReceivedAt: 7, Reason: "body_too_large", Raw: long},
	}
	if err := d.Append(items); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}

	d, rec, err := OpenDeadLetter(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = d.Close() }()
	if rec.NextOffset != 3 {
		t.Fatalf("%+v", rec)
	}
	var got []Rejected
	it := d.ReadFrom(0)
	for {
		r, ok := it.Next()
		if !ok {
			break
		}
		got = append(got, r)
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 {
		t.Fatalf("len %d", len(got))
	}
	for i := 0; i < 2; i++ {
		w, g := items[i], got[i]
		if g.Offset != int64(i) || g.ReceivedAt != w.ReceivedAt || g.Reason != w.Reason || g.Index != w.Index || !bytes.Equal(g.Raw, w.Raw) || g.Truncated {
			t.Fatalf("item %d: %+v", i, g)
		}
	}
	if !got[2].Truncated || !bytes.Equal(got[2].Raw, long[:MaxRejectedRaw]) {
		t.Fatalf("long item kept %d bytes, truncated %v", len(got[2].Raw), got[2].Truncated)
	}
}

func TestEventLogRefusesDeadLetterRecords(t *testing.T) {
	dir := t.TempDir()
	dl, _, err := OpenDeadLetter(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := dl.Append([]Rejected{{Reason: "x"}}); err != nil {
		t.Fatal(err)
	}
	if err := dl.Close(); err != nil {
		t.Fatal(err)
	}
	d, _ := openDisk(t, dir, Options{})
	it := d.ReadFrom(0)
	if _, ok := it.Next(); ok || it.Err() == nil {
		t.Fatal("event log decoded a dead-letter record")
	}
}
