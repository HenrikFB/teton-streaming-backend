package wal

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
)

// segView is a segment as it was committed when a read started.
type segView struct {
	base  int64
	size  int64
	next  int64
	file  *os.File
	index []indexEntry
	seg   *segment
}

// rawIter walks committed records from a snapshot of the segment list. It
// never reads past the committed size, so a record the writer is still
// writing is invisible to it.
type rawIter struct {
	segs     []segView
	seg      int
	r        *bufio.Reader
	at       int64
	from     int64
	limit    int64
	buf      []byte
	err      error
	released bool
}

// release drops this iterator's segment references. A segment Retain removed
// closes its file when the last reader is done.
func (it *rawIter) release() {
	if it.released {
		return
	}
	it.released = true
	for _, v := range it.segs {
		v.seg.release()
	}
	it.segs = nil
	it.r = nil
}

func (s *store) readFrom(from int64) *rawIter {
	if from < 0 {
		from = 0
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	it := &rawIter{from: from, limit: s.next}
	for _, seg := range s.segments {
		if seg.next > from {
			seg.refs.Add(1)
			it.segs = append(it.segs, segView{base: seg.base, size: seg.size, next: seg.next, file: seg.file, index: seg.index, seg: seg})
		}
	}
	return it
}

// next returns the next record. Its payload is only valid until the next call.
func (it *rawIter) next() (frame, bool) {
	for it.err == nil {
		if it.r == nil {
			if it.seg >= len(it.segs) {
				it.release()
				return frame{}, false
			}
			it.open()
		}
		v := it.segs[it.seg]
		if it.at >= it.limit {
			it.release()
			return frame{}, false
		}
		if it.at >= v.next {
			it.r = nil
			it.seg++
			continue
		}
		f, err := it.read()
		if err == nil && f.Offset != it.at {
			err = fmt.Errorf("%w: offset %d, want %d", errCorrupt, f.Offset, it.at)
		}
		if err != nil {
			it.err = fmt.Errorf("wal: read %s at offset %d: %w", segmentName(v.base), it.at, err)
			it.release()
			return frame{}, false
		}
		it.at++
		if f.Offset >= it.from {
			return f, true
		}
	}
	it.release()
	return frame{}, false
}

// open positions the reader at the last index entry at or before from.
func (it *rawIter) open() {
	v := it.segs[it.seg]
	pos, offset := int64(0), v.base
	if it.from > v.base {
		i := sort.Search(len(v.index), func(i int) bool { return v.index[i].offset > it.from })
		if i > 0 {
			pos, offset = v.index[i-1].pos, v.index[i-1].offset
		}
	}
	remaining := v.size - pos
	// A tailing reader often wants one small record, so the buffer is no larger
	// than what is left to read.
	size := int(min(remaining, 64<<10))
	it.r = bufio.NewReaderSize(io.NewSectionReader(v.file, pos, remaining), size)
	it.at = offset
}

func (it *rawIter) read() (frame, error) {
	if cap(it.buf) < 512 {
		it.buf = make([]byte, 512)
	}
	b := it.buf[:prefixSize]
	if _, err := io.ReadFull(it.r, b); err != nil {
		return frame{}, unexpectedEOF(err)
	}
	n, err := recordLength(b)
	if err != nil {
		return frame{}, err
	}
	if cap(it.buf) < n {
		it.buf = append(make([]byte, 0, n), b...)
	}
	b = it.buf[:n]
	if _, err := io.ReadFull(it.r, b[prefixSize:]); err != nil {
		return frame{}, unexpectedEOF(err)
	}
	f, _, err := decodeFrame(b)
	return f, err
}

// unexpectedEOF reports an end of data inside the committed range, which
// means the file changed under the reader.
func unexpectedEOF(err error) error {
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	return err
}
