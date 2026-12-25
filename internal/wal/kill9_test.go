//go:build unix

package wal

import (
	"bufio"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// kill9Env names the directory a child process writes to. When it is set,
// the test binary runs the writer instead of the tests.
const kill9Env = "WAL_KILL9_DIR"

func TestMain(m *testing.M) {
	if dir := os.Getenv(kill9Env); dir != "" {
		runKill9Writer(dir)
		return
	}
	os.Exit(m.Run())
}

// runKill9Writer appends from several goroutines until it is killed and
// prints "offset id" for every record after Append has returned.
func runKill9Writer(dir string) {
	d, _, err := Open(dir, Options{SegmentSize: 64 << 10})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	var mu sync.Mutex
	out := bufio.NewWriter(os.Stdout)
	for g := 0; g < 8; g++ {
		go func(g int) {
			for i := 0; ; i++ {
				id := fmt.Sprintf("g%d-%d", g, i)
				first, err := d.Append([]Record{{ReceivedAt: int64(i), Event: hb(id, int64(i))}})
				if err != nil {
					fmt.Fprintln(os.Stderr, err)
					os.Exit(1)
				}
				mu.Lock()
				_, _ = fmt.Fprintf(out, "%d %s\n", first, id)
				_ = out.Flush()
				mu.Unlock()
			}
		}(g)
	}
	select {}
}

func TestKill9KeepsAckedRecords(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a child process")
	}
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), kill9Env+"="+dir)
	cmd.Stderr = os.Stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}

	const want = 5000
	acked := make(map[int64]string, want)
	sc := bufio.NewScanner(stdout)
	deadline := time.Now().Add(30 * time.Second)
	for len(acked) < want && sc.Scan() {
		offset, id, ok := strings.Cut(sc.Text(), " ")
		if !ok {
			continue
		}
		n, err := strconv.ParseInt(offset, 10, 64)
		if err != nil {
			continue
		}
		acked[n] = id
		if time.Now().After(deadline) {
			break
		}
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	if len(acked) < want {
		t.Fatalf("child acknowledged only %d records", len(acked))
	}

	d, rec := openDisk(t, dir, Options{SegmentSize: 64 << 10})
	t.Logf("recovered %+v after %d acknowledged records", rec, len(acked))
	got := readAll(t, d, 0)
	for offset, id := range acked {
		if offset >= int64(len(got)) {
			t.Fatalf("acknowledged offset %d is missing; the log ends at %d", offset, len(got))
		}
		if got[offset].Event.DeviceID != id {
			t.Fatalf("offset %d holds %q, want %q", offset, got[offset].Event.DeviceID, id)
		}
	}
	if rec.Segments < 2 {
		t.Fatalf("the run never rotated: %+v", rec)
	}
}
