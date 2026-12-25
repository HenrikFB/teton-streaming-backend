package snapshot

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestWriteKeepsNewestAndLoadsLatest(t *testing.T) {
	dir := t.TempDir()
	for _, off := range []int64{10, 20, 30} {
		if err := Write(dir, off, []byte{byte(off)}); err != nil {
			t.Fatal(err)
		}
	}
	offsets, err := list(dir)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(offsets, []int64{20, 30}) {
		t.Fatalf("kept %v", offsets)
	}

	off, payload := mustLoad(t, dir, 100)
	if off != 30 || !slices.Equal(payload, []byte{30}) {
		t.Fatalf("loaded %d %v", off, payload)
	}
}

func TestLoadSkipsDamagedSnapshot(t *testing.T) {
	dir := t.TempDir()
	if err := Write(dir, 10, []byte("older")); err != nil {
		t.Fatal(err)
	}
	if err := Write(dir, 20, []byte("newer")); err != nil {
		t.Fatal(err)
	}
	newest := filepath.Join(dir, name(20))
	b, err := os.ReadFile(newest)
	if err != nil {
		t.Fatal(err)
	}
	// Every single flipped byte and every truncation is caught.
	for i := range b {
		for _, damaged := range [][]byte{flip(b, i), b[:i]} {
			if err := os.WriteFile(newest, damaged, 0o644); err != nil {
				t.Fatal(err)
			}
			off, payload := mustLoad(t, dir, 100)
			if off != 10 || string(payload) != "older" {
				t.Fatalf("byte %d: loaded %d %q", i, off, payload)
			}
		}
	}
}

func TestLoadSkipsSnapshotAheadOfLogAndRejected(t *testing.T) {
	dir := t.TempDir()
	if err := Write(dir, 10, []byte("a")); err != nil {
		t.Fatal(err)
	}
	if err := Write(dir, 20, []byte("b")); err != nil {
		t.Fatal(err)
	}
	if off, _ := mustLoad(t, dir, 15); off != 10 {
		t.Fatalf("loaded %d past a log head of 15", off)
	}
	var tried []int64
	_, ok, err := LoadLatest(dir, 100, func(off int64, _ []byte) error {
		tried = append(tried, off)
		return errors.New("cannot decode")
	})
	if err != nil || ok || !slices.Equal(tried, []int64{20, 10}) {
		t.Fatalf("ok %v err %v tried %v", ok, err, tried)
	}
}

func TestLoadWithoutSnapshots(t *testing.T) {
	_, ok, err := LoadLatest(filepath.Join(t.TempDir(), "missing"), 100, func(int64, []byte) error { return nil })
	if err != nil || ok {
		t.Fatalf("ok %v err %v", ok, err)
	}
}

func TestCodecRoundTrip(t *testing.T) {
	var e Encoder
	e.Uvarint(300)
	e.Varint(-5)
	e.Uint64(1 << 63)
	e.String("dev_0001")
	e.Bool(true)
	e.Uvarint(2)

	d := NewDecoder(e.Bytes())
	if d.Uvarint() != 300 || d.Varint() != -5 || d.Uint64() != 1<<63 || d.String() != "dev_0001" || !d.Bool() || d.Count(1) != 0 {
		t.Fatal("values changed")
	}
	if d.Err() == nil {
		t.Fatal("a count larger than the rest of the payload was accepted")
	}

	short := NewDecoder(e.Bytes()[:3])
	short.Uvarint()
	short.Varint()
	if short.Uint64() != 0 || short.Err() == nil {
		t.Fatal("short payload not reported")
	}
	if err := NewDecoder([]byte{1}).Err(); err == nil {
		t.Fatal("leftover bytes not reported")
	}
}

func mustLoad(t *testing.T, dir string, maxOffset int64) (int64, []byte) {
	t.Helper()
	var payload []byte
	off, ok, err := LoadLatest(dir, maxOffset, func(_ int64, p []byte) error {
		payload = p
		return nil
	})
	if err != nil || !ok {
		t.Fatalf("ok %v err %v", ok, err)
	}
	return off, payload
}

func flip(b []byte, i int) []byte {
	out := slices.Clone(b)
	out[i] ^= 0x01
	return out
}
