package wal

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
)

// ErrClosed is returned by Append after Close.
var ErrClosed = errors.New("wal: log is closed")

// maxBatchRecords bounds one group commit, so a flood of requests still gets
// its first acknowledgements quickly.
const maxBatchRecords = 4096

// entry is one record before the writer assigns its offset. event is what
// subscribers receive; the dead-letter log leaves it zero.
type entry struct {
	receivedAt int64
	kind       uint8
	payload    []byte
	event      event.Event
}

type appendReq struct {
	entries []entry
	first   int64
	done    chan error
}

// append hands entries to the writer and waits until they are written, and in
// SyncAlways mode fsynced. On error none of the entries are visible.
func (s *store) append(entries []entry) (int64, error) {
	if len(entries) == 0 {
		s.mu.RLock()
		defer s.mu.RUnlock()
		return s.next, nil
	}
	for _, e := range entries {
		if frameSize(len(e.payload)) > maxRecordSize {
			return 0, fmt.Errorf("wal: record of %d bytes is larger than %d", frameSize(len(e.payload)), maxRecordSize)
		}
	}
	req := &appendReq{entries: entries, done: make(chan error, 1)}
	select {
	case s.reqs <- req:
	case <-s.closing:
		return 0, ErrClosed
	}
	if err := <-req.done; err != nil {
		return 0, err
	}
	return req.first, nil
}

// run is the writer goroutine. It does not wait for more requests: whatever
// queued up during the previous write or fsync becomes the next batch.
func (s *store) run() {
	defer close(s.done)
	var batch []*appendReq
	for {
		select {
		case req := <-s.reqs:
			batch = append(batch[:0], req)
		case <-s.closing:
			return
		}
		n := len(batch[0].entries)
	gather:
		for n < maxBatchRecords {
			select {
			case req := <-s.reqs:
				batch = append(batch, req)
				n += len(req.entries)
			default:
				break gather
			}
		}
		s.commit(batch)
		clear(batch)
	}
}

func (s *store) commit(batch []*appendReq) {
	if err := s.failure(); err != nil {
		reply(batch, fmt.Errorf("wal: log failed earlier: %w", err))
		return
	}
	seg := s.activeSegment()
	total := 0
	for _, req := range batch {
		for _, e := range req.entries {
			total += frameSize(len(e.payload))
		}
	}
	if seg.size > 0 && seg.size+int64(total) > s.opts.SegmentSize {
		if err := s.rotate(seg); err != nil {
			s.fail(err)
			reply(batch, err)
			return
		}
		seg = s.activeSegment()
	}

	buf := s.buf[:0]
	first := seg.next
	next, pos, indexedTo := seg.next, seg.size, seg.indexedTo
	maxReceived := int64(0)
	var added []indexEntry
	for _, req := range batch {
		req.first = next
		for _, e := range req.entries {
			added, indexedTo = addIndex(added, indexedTo, next, pos)
			before := len(buf)
			buf = appendFrame(buf, frame{Offset: next, ReceivedAt: e.receivedAt, Kind: e.kind, Payload: e.payload})
			pos += int64(len(buf) - before)
			next++
			maxReceived = max(maxReceived, e.receivedAt)
		}
	}
	if cap(buf) <= 4<<20 {
		s.buf = buf
	}

	name := segmentName(seg.base)
	if _, err := seg.file.Write(buf); err != nil {
		err = fmt.Errorf("wal: write %s: %w", name, err)
		if terr := seg.file.Truncate(seg.size); terr != nil {
			s.fail(fmt.Errorf("wal: truncate %s after a failed write: %w", name, terr))
		}
		reply(batch, err)
		return
	}
	if s.opts.FsyncMode == SyncAlways {
		if err := s.fsync(seg.file); err != nil {
			// After a failed fsync the page cache state is unknown, so the log
			// stops taking writes instead of retrying.
			err = fmt.Errorf("wal: sync %s: %w", name, err)
			s.fail(err)
			reply(batch, err)
			return
		}
	} else {
		s.dirty.Store(true)
	}

	s.mu.Lock()
	seg.size, seg.next, seg.indexedTo = pos, next, indexedTo
	seg.index = append(seg.index, added...)
	seg.newestReceived = max(seg.newestReceived, maxReceived)
	s.next = next
	s.mu.Unlock()
	s.batchCommitted(int(next - first))
	s.publish(batch, first, next)
	reply(batch, nil)
}

// publish runs after the commit is visible to readers, so a subscriber that
// finds a gap can always fill it from the log.
func (s *store) publish(batch []*appendReq, first, next int64) {
	if !s.hub.active() {
		return
	}
	recs := make([]Record, 0, next-first)
	offset := first
	for _, req := range batch {
		for _, e := range req.entries {
			recs = append(recs, Record{Offset: offset, ReceivedAt: e.receivedAt, Event: e.event})
			offset++
		}
	}
	s.hub.publish(first, next, recs)
}

func reply(batch []*appendReq, err error) {
	for _, req := range batch {
		req.done <- err
	}
}

// rotate seals old and starts a segment at its next offset.
func (s *store) rotate(old *segment) error {
	s.syncMu.Lock()
	defer s.syncMu.Unlock()
	if err := s.fsync(old.file); err != nil {
		return fmt.Errorf("wal: sync %s: %w", segmentName(old.base), err)
	}
	f, err := createSegment(s.dir, old.next)
	if err != nil {
		return err
	}
	next := &segment{base: old.next, file: f, next: old.next}
	next.refs.Store(1)
	s.mu.Lock()
	s.segments = append(s.segments, next)
	s.mu.Unlock()
	s.dirty.Store(false)
	return nil
}

// syncLoop fsyncs the active segment every FsyncInterval when it has been
// written to. It runs only in SyncInterval mode.
func (s *store) syncLoop() {
	defer close(s.syncDone)
	t := time.NewTicker(s.opts.FsyncInterval)
	defer t.Stop()
	for {
		select {
		case <-s.closing:
			return
		case <-t.C:
			if err := s.syncActive(); err != nil {
				slog.Error("wal fsync failed; the log stops taking writes", "dir", s.dir, "err", err)
				s.fail(err)
			}
		}
	}
}

// syncActive takes syncMu before it looks at dirty, so a caller that finds
// nothing to do knows any sync already in progress has finished.
func (s *store) syncActive() error {
	s.syncMu.Lock()
	defer s.syncMu.Unlock()
	if !s.dirty.Swap(false) {
		return nil
	}
	seg := s.activeSegment()
	if err := s.fsync(seg.file); err != nil {
		return fmt.Errorf("wal: sync %s: %w", segmentName(seg.base), err)
	}
	return nil
}

// fsync syncs f and reports the duration to Hooks.Fsync when it succeeds.
func (s *store) fsync(f *os.File) error {
	start := time.Now()
	if err := f.Sync(); err != nil {
		return err
	}
	if h := s.opts.Hooks; h != nil && h.Fsync != nil {
		h.Fsync(time.Since(start))
	}
	return nil
}

func (s *store) activeSegment() *segment {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.segments[len(s.segments)-1]
}

func (s *store) batchCommitted(records int) {
	if h := s.opts.Hooks; h != nil && h.BatchCommitted != nil {
		h.BatchCommitted(records)
	}
}
