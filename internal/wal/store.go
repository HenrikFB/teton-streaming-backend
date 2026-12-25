package wal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Fsync modes from section 5.7.
const (
	// SyncInterval acknowledges after write(2) and fsyncs in the background.
	SyncInterval = "interval"
	// SyncAlways acknowledges after the batch is fsynced.
	SyncAlways = "always"
)

// Hooks observes the writer without changing its behaviour. A nil field is
// skipped. Hooks run on the writer or sync goroutine and must be safe for
// concurrent use.
type Hooks struct {
	// BatchCommitted is called after each successful group commit with the
	// number of records it wrote.
	BatchCommitted func(records int)
	// Fsync is called after each successful fsync with its duration.
	Fsync func(d time.Duration)
}

// Options configures a disk log. Zero fields take the section 5.8 defaults.
type Options struct {
	SegmentSize   int64
	FsyncMode     string
	FsyncInterval time.Duration
	// Retention is how old a sealed segment must be, by the newest received_at
	// it holds, before Retain may delete it. Zero disables retention.
	Retention time.Duration
	Hooks     *Hooks
}

func (o Options) withDefaults() (Options, error) {
	if o.SegmentSize <= 0 {
		o.SegmentSize = 64 << 20
	}
	if o.FsyncMode == "" {
		o.FsyncMode = SyncInterval
	}
	if o.FsyncInterval <= 0 {
		o.FsyncInterval = 100 * time.Millisecond
	}
	if o.FsyncMode != SyncInterval && o.FsyncMode != SyncAlways {
		return o, fmt.Errorf("wal: fsync mode %q must be %s or %s", o.FsyncMode, SyncInterval, SyncAlways)
	}
	if o.Retention < 0 {
		return o, fmt.Errorf("wal: retention must not be negative")
	}
	return o, nil
}

// Recovery describes what Open found on disk.
type Recovery struct {
	Segments       int
	NextOffset     int64
	TruncatedBytes int64
	Duration       time.Duration
}

// indexEvery is the distance in bytes between sparse index entries.
const indexEvery = 4096

type indexEntry struct {
	offset int64
	pos    int64
}

// addIndex records offset at pos when pos is at least indexEvery bytes past
// the last entry. Lookups fall back to the start of the segment.
func addIndex(index []indexEntry, indexedTo, offset, pos int64) ([]indexEntry, int64) {
	if pos >= indexedTo+indexEvery {
		return append(index, indexEntry{offset: offset, pos: pos}), pos
	}
	return index, indexedTo
}

// segment is one file. size, next, index, and newestReceived are guarded by
// store.mu while a segment is sealed; the writer is the only one changing the
// active segment's fields. indexedTo belongs to the writer. refs counts the
// store's own reference plus every iterator reading the file, so Retain can
// unlink a segment now and close its file when the last reader is done.
type segment struct {
	base           int64
	file           *os.File
	size           int64
	next           int64
	index          []indexEntry
	indexedTo      int64
	newestReceived int64
	refs           atomic.Int32
}

// release drops one reference and closes the file when none remain.
func (seg *segment) release() {
	if seg.refs.Add(-1) == 0 {
		_ = seg.file.Close()
	}
}

// store is a segmented log of opaque payloads. One writer goroutine owns the
// tail of the active segment; readers only see bytes up to the committed size.
type store struct {
	dir  string
	opts Options
	lock *os.File

	reqs     chan *appendReq
	closing  chan struct{}
	done     chan struct{}
	syncDone chan struct{}
	hub      hub

	closeOnce sync.Once
	closeErr  error

	mu       sync.RWMutex
	segments []*segment
	next     int64
	failed   error

	// syncMu keeps rotation from swapping the active file during a sync.
	syncMu sync.Mutex
	dirty  atomic.Bool

	buf []byte
}

func openStore(dir string, opts Options) (*store, Recovery, error) {
	start := time.Now()
	opts, err := opts.withDefaults()
	if err != nil {
		return nil, Recovery{}, err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, Recovery{}, fmt.Errorf("wal: %w", err)
	}
	lock, err := lockDir(dir)
	if err != nil {
		return nil, Recovery{}, err
	}
	s := &store{
		dir:     dir,
		opts:    opts,
		lock:    lock,
		reqs:    make(chan *appendReq),
		closing: make(chan struct{}),
		done:    make(chan struct{}),
	}
	rec, err := s.recover()
	if err != nil {
		for _, seg := range s.segments {
			_ = seg.file.Close()
		}
		_ = lock.Close()
		return nil, Recovery{}, err
	}
	go s.run()
	if opts.FsyncMode == SyncInterval {
		s.syncDone = make(chan struct{})
		go s.syncLoop()
	}
	rec.Duration = time.Since(start)
	return s, rec, nil
}

// recover opens every segment, checks that their offsets line up, and cuts
// the last segment at its first incomplete or damaged record. A damaged
// sealed segment is an error: it cannot come from a crash.
func (s *store) recover() (Recovery, error) {
	bases, err := listSegments(s.dir)
	if err != nil {
		return Recovery{}, err
	}
	if len(bases) == 0 {
		f, err := createSegment(s.dir, 0)
		if err != nil {
			return Recovery{}, err
		}
		seg := &segment{file: f}
		seg.refs.Store(1)
		s.segments = []*segment{seg}
		return Recovery{Segments: 1}, nil
	}

	var rec Recovery
	expected := bases[0]
	for i, base := range bases {
		name := segmentName(base)
		if base != expected {
			return Recovery{}, fmt.Errorf("wal: segment %s starts at offset %d, want %d", name, base, expected)
		}
		f, err := os.OpenFile(filepath.Join(s.dir, name), os.O_RDWR|os.O_APPEND, 0)
		if err != nil {
			return Recovery{}, fmt.Errorf("wal: %w", err)
		}
		seg := &segment{base: base, file: f}
		seg.refs.Store(1)
		s.segments = append(s.segments, seg)
		info, err := f.Stat()
		if err != nil {
			return Recovery{}, fmt.Errorf("wal: %w", err)
		}
		last := i == len(bases)-1
		res, err := scanSegment(f, info.Size(), base, last)
		if err != nil {
			return Recovery{}, fmt.Errorf("wal: scan %s: %w", name, err)
		}
		seg.size, seg.next, seg.index, seg.indexedTo, seg.newestReceived = res.size, res.next, res.index, res.indexedTo, res.newestReceived
		if res.size < info.Size() {
			if !last {
				return Recovery{}, fmt.Errorf("wal: sealed segment %s is damaged at byte %d: %w", name, res.size, res.stop)
			}
			if err := f.Truncate(res.size); err != nil {
				return Recovery{}, fmt.Errorf("wal: truncate %s: %w", name, err)
			}
			if err := f.Sync(); err != nil {
				return Recovery{}, fmt.Errorf("wal: sync %s: %w", name, err)
			}
			rec.TruncatedBytes = info.Size() - res.size
		}
		expected = seg.next
	}
	s.next = expected
	rec.Segments = len(s.segments)
	rec.NextOffset = s.next
	return rec, nil
}

type scanResult struct {
	size           int64
	next           int64
	index          []indexEntry
	indexedTo      int64
	newestReceived int64
	// stop says why the scan ended before the end of the file.
	stop error
}

// scanSegment walks the records of one segment and stops at the first record
// that is incomplete, out of sequence, or, when verify is set, fails its CRC.
// Only I/O errors are returned as errors.
func scanSegment(r io.ReaderAt, fileSize, base int64, verify bool) (scanResult, error) {
	res := scanResult{next: base}
	br := bufio.NewReaderSize(io.NewSectionReader(r, 0, fileSize), 1<<20)
	buf := make([]byte, headerSize, 4096)
	for res.size < fileSize {
		buf = buf[:headerSize]
		if _, err := io.ReadFull(br, buf); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				res.stop = errTruncated
				return res, nil
			}
			return res, err
		}
		n, err := recordLength(buf)
		if err != nil {
			res.stop = err
			return res, nil
		}
		if res.size+int64(n) > fileSize {
			res.stop = errTruncated
			return res, nil
		}
		var offset, receivedAt int64
		if verify {
			if cap(buf) < n {
				buf = append(make([]byte, 0, n), buf...)
			}
			buf = buf[:n]
			if _, err := io.ReadFull(br, buf[headerSize:]); err != nil {
				return res, err
			}
			f, _, err := decodeFrame(buf)
			if err != nil {
				res.stop = err
				return res, nil
			}
			offset, receivedAt = f.Offset, f.ReceivedAt
		} else {
			offset = int64(binary.LittleEndian.Uint64(buf[prefixSize:]))
			receivedAt = int64(binary.LittleEndian.Uint64(buf[prefixSize+8:]))
			if _, err := br.Discard(n - headerSize); err != nil {
				return res, err
			}
		}
		if offset != res.next {
			res.stop = fmt.Errorf("%w: offset %d, want %d", errCorrupt, offset, res.next)
			return res, nil
		}
		if receivedAt > res.newestReceived {
			res.newestReceived = receivedAt
		}
		res.index, res.indexedTo = addIndex(res.index, res.indexedTo, offset, res.size)
		res.size += int64(n)
		res.next++
	}
	return res, nil
}

func segmentName(base int64) string {
	return fmt.Sprintf("%020d.log", base)
}

// listSegments returns the base offsets of the segment files in dir, sorted.
func listSegments(dir string) ([]int64, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("wal: %w", err)
	}
	var bases []int64
	for _, e := range entries {
		name := e.Name()
		digits, ok := strings.CutSuffix(name, ".log")
		if !ok || len(digits) != 20 || e.IsDir() {
			continue
		}
		base, err := strconv.ParseInt(digits, 10, 64)
		if err != nil {
			continue
		}
		bases = append(bases, base)
	}
	sort.Slice(bases, func(i, j int) bool { return bases[i] < bases[j] })
	return bases, nil
}

func createSegment(dir string, base int64) (*os.File, error) {
	f, err := os.OpenFile(filepath.Join(dir, segmentName(base)), os.O_RDWR|os.O_CREATE|os.O_EXCL|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("wal: %w", err)
	}
	if err := syncDir(dir); err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

// syncDir makes a new directory entry durable.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("wal: %w", err)
	}
	err = d.Sync()
	if cerr := d.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return fmt.Errorf("wal: sync dir %s: %w", dir, err)
	}
	return nil
}

func (s *store) fail(err error) {
	s.mu.Lock()
	if s.failed == nil {
		s.failed = err
	}
	s.mu.Unlock()
}

func (s *store) failure() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.failed
}

// head returns the offset the next record will get.
func (s *store) head() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.next
}

// close stops the writer and the syncer, syncs the active segment, and
// releases the directory lock. Appends after close return ErrClosed.
func (s *store) close() error {
	s.closeOnce.Do(func() {
		close(s.closing)
		<-s.done
		if s.syncDone != nil {
			<-s.syncDone
		}
		var errs []error
		if s.failure() == nil {
			errs = append(errs, s.segments[len(s.segments)-1].file.Sync())
		}
		for _, seg := range s.segments {
			errs = append(errs, seg.file.Close())
		}
		errs = append(errs, s.lock.Close())
		s.closeErr = errors.Join(errs...)
	})
	return s.closeErr
}
