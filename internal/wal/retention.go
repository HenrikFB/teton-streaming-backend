package wal

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// Retain deletes whole sealed segments that are older than Options.Retention
// and whose records all lie below keepFrom. A segment is older than the
// retention when its newest received_at is more than the retention before
// now. keepFrom is the oldest offset a checkpoint, snapshot, or consumer may
// still need; a segment that reaches or passes it is kept.
//
// Retain never removes the active segment. Readers that started before the
// call keep reading the unlinked file until they finish. It returns the number
// of segments removed.
func (d *Disk) Retain(keepFrom int64, now time.Time) (int, error) {
	return d.s.retain(keepFrom, now)
}

func (s *store) retain(keepFrom int64, now time.Time) (int, error) {
	if s.opts.Retention <= 0 {
		return 0, nil
	}
	cutoff := now.Add(-s.opts.Retention).UnixMilli()

	s.mu.Lock()
	var removed []*segment
	var firstErr error
	for len(s.segments) > 1 {
		seg := s.segments[0]
		if seg.next > keepFrom || seg.newestReceived == 0 || seg.newestReceived >= cutoff {
			break
		}
		if err := os.Remove(filepath.Join(s.dir, segmentName(seg.base))); err != nil && !errors.Is(err, os.ErrNotExist) {
			firstErr = fmt.Errorf("wal: remove segment %s: %w", segmentName(seg.base), err)
			break
		}
		removed = append(removed, seg)
		s.segments = s.segments[1:]
	}
	if len(removed) > 0 {
		remaining := make([]*segment, len(s.segments))
		copy(remaining, s.segments)
		s.segments = remaining
	}
	s.mu.Unlock()

	for _, seg := range removed {
		seg.release()
	}
	if len(removed) > 0 {
		if err := syncDir(s.dir); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return len(removed), firstErr
}
