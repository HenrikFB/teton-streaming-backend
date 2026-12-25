// Package truth reads and writes the load generator's ground truth. The file
// records what was planned, what was sent, and what the service answered, so
// tools can distinguish accepted events from attempts whose outcome is unknown.
package truth

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"
)

// Version is the format written by this package.
const Version = 1

// Outcome is what happened to one event attempt.
type Outcome string

const (
	// Accepted means the service answered 2xx.
	Accepted Outcome = "accepted"
	// Rejected means a response proved that this event was not accepted.
	Rejected Outcome = "rejected"
	// Failed means the request never reached the service (for example a
	// refused connection), so it cannot have been accepted.
	Failed Outcome = "failed"
	// Ambiguous means the connection or a timeout failed after bytes may have
	// been sent. The event may be in the service's log.
	Ambiguous Outcome = "ambiguous"
)

const (
	kindHeader  = "header"
	kindAttempt = "attempt"
)

// Header starts a truth file. Config holds the scenario settings as sent.
type Header struct {
	Kind      string         `json:"kind"`
	Version   int            `json:"version"`
	RunID     string         `json:"run_id"`
	StartedAt int64          `json:"started_at"` // UnixNano, wall clock
	Scenario  string         `json:"scenario"`
	Seed      int64          `json:"seed"`
	Config    map[string]any `json:"config,omitempty"`
}

// Attempt is one event and the request that carried it. PlanAt, StartAt, and
// AckAt are UnixNano on the wall clock. Offset is the WAL offset when the
// response identified it; Event is the normalized JSON object that was sent.
type Attempt struct {
	Kind      string          `json:"kind"`
	AttemptID uint64          `json:"attempt_id"`
	Outcome   Outcome         `json:"outcome"`
	PlanAt    int64           `json:"plan_at"`
	StartAt   int64           `json:"start_at"`
	AckAt     int64           `json:"ack_at"`
	Offset    *int64          `json:"offset,omitempty"`
	Event     json.RawMessage `json:"event,omitempty"`
	Status    int             `json:"status,omitempty"`
	Error     string          `json:"error,omitempty"`
	Batch     int             `json:"batch,omitempty"`
}

// Run is a parsed truth file.
type Run struct {
	Header   Header
	Attempts []Attempt
}

// Writer appends attempts to a truth file. One goroutine encodes and writes,
// so workers only enqueue a record and JSON encoding does not sit on their
// request path. Record and Close are safe for concurrent use. Close returns
// the first write error.
type Writer struct {
	mu        sync.Mutex
	closed    bool
	closeOnce sync.Once
	inflight  sync.WaitGroup
	recs      chan Attempt
	done      chan struct{}
	err       error
	failed    atomic.Bool
	file      *os.File
	buf       *bufio.Writer
}

// Create starts a truth file and writes its header.
func Create(path string, h Header) (*Writer, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	h.Kind = kindHeader
	h.Version = Version
	b, err := json.Marshal(h)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	b = append(b, '\n')
	if _, err := f.Write(b); err != nil {
		_ = f.Close()
		return nil, err
	}
	w := &Writer{
		file: f, buf: bufio.NewWriterSize(f, 1<<20),
		recs: make(chan Attempt, 8192), done: make(chan struct{}),
	}
	go w.run()
	return w, nil
}

// Record enqueues one attempt. It returns an error if the writer has already
// failed or is closed; the write itself is reported by Close.
func (w *Writer) Record(a Attempt) error {
	a.Kind = kindAttempt
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return errors.New("truth: writer is closed")
	}
	w.inflight.Add(1)
	w.mu.Unlock()
	defer w.inflight.Done()
	if w.failed.Load() {
		return errors.New("truth: write failed")
	}
	w.recs <- a
	return nil
}

func (w *Writer) run() {
	defer close(w.done)
	for a := range w.recs {
		if w.failed.Load() {
			continue
		}
		b, err := json.Marshal(a)
		if err == nil {
			b = append(b, '\n')
			_, err = w.buf.Write(b)
		}
		if err != nil {
			w.err = err
			w.failed.Store(true)
		}
	}
	if w.err == nil {
		w.err = w.buf.Flush()
	}
	if w.err == nil {
		w.err = w.file.Sync()
	}
	w.err = errors.Join(w.err, w.file.Close())
}

// Close drains queued records, flushes and syncs the file.
func (w *Writer) Close() error {
	w.closeOnce.Do(func() {
		w.mu.Lock()
		w.closed = true
		w.mu.Unlock()
		w.inflight.Wait()
		close(w.recs)
	})
	<-w.done
	return w.err
}

// ReadFile parses a complete truth file. A malformed or truncated line is an
// error: a caller must never verify a run from silently shortened ground truth.
func ReadFile(path string) (*Run, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	return Read(f)
}

// Read parses a complete truth stream.
func Read(r io.Reader) (*Run, error) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	var run *Run
	line := 0
	for sc.Scan() {
		line++
		b := sc.Bytes()
		if len(b) == 0 {
			continue
		}
		var kind struct {
			Kind string `json:"kind"`
		}
		if err := json.Unmarshal(b, &kind); err != nil {
			return nil, fmt.Errorf("truth: line %d: %w", line, err)
		}
		switch kind.Kind {
		case kindHeader:
			if run != nil {
				return nil, fmt.Errorf("truth: line %d: second header", line)
			}
			var h Header
			if err := json.Unmarshal(b, &h); err != nil {
				return nil, fmt.Errorf("truth: line %d: %w", line, err)
			}
			if h.Version != Version {
				return nil, fmt.Errorf("truth: line %d: version %d, want %d", line, h.Version, Version)
			}
			run = &Run{Header: h}
		case kindAttempt:
			if run == nil {
				return nil, fmt.Errorf("truth: line %d: attempt before header", line)
			}
			var a Attempt
			if err := json.Unmarshal(b, &a); err != nil {
				return nil, fmt.Errorf("truth: line %d: %w", line, err)
			}
			if !validOutcome(a.Outcome) {
				return nil, fmt.Errorf("truth: line %d: unknown outcome %q", line, a.Outcome)
			}
			run.Attempts = append(run.Attempts, a)
		default:
			return nil, fmt.Errorf("truth: line %d: unknown kind %q", line, kind.Kind)
		}
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("truth: %w", err)
	}
	if run == nil {
		return nil, errors.New("truth: missing header")
	}
	return run, nil
}

func validOutcome(o Outcome) bool {
	switch o {
	case Accepted, Rejected, Failed, Ambiguous:
		return true
	default:
		return false
	}
}

// Counts returns how many attempts ended with each outcome.
func (r *Run) Counts() map[Outcome]int {
	out := make(map[Outcome]int)
	for _, a := range r.Attempts {
		out[a.Outcome]++
	}
	return out
}

// Accepted returns the attempts the service answered 2xx.
func (r *Run) Accepted() []Attempt {
	out := make([]Attempt, 0, len(r.Attempts))
	for _, a := range r.Attempts {
		if a.Outcome == Accepted {
			out = append(out, a)
		}
	}
	return out
}
