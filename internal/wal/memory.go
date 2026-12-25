package wal

import (
	"sync"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
)

// Memory is a mutex-protected log for tests. Its subscriptions behave as the
// disk log's do.
type Memory struct {
	mu      sync.Mutex
	records []Record
	next    int64
	hub     hub
}

// NewMemory returns an empty log whose offsets will start at 0.
func NewMemory() *Memory {
	return &Memory{}
}

// Append stores a copy of records and assigns a contiguous offset range.
// An empty call returns the next offset and writes nothing.
func (m *Memory) Append(records []Record) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	first := m.next
	if len(records) == 0 {
		return first, nil
	}
	for i := range records {
		rec := records[i]
		rec.Offset = m.next
		m.next++
		m.records = append(m.records, rec)
	}
	// Publishing under the lock keeps commits in offset order. The slice is
	// capped so a later Append cannot write into what subscribers hold.
	added := m.records[first:m.next:m.next]
	m.hub.publish(first, m.next, added)
	return first, nil
}

// ReadFrom returns records with Offset >= offset. The iterator is a snapshot,
// so a later Append does not change it.
func (m *Memory) ReadFrom(offset int64) Iterator {
	m.mu.Lock()
	defer m.mu.Unlock()
	start := offset
	if start < 0 {
		start = 0
	}
	if start >= int64(len(m.records)) {
		return &sliceIter{}
	}
	out := make([]Record, len(m.records)-int(start))
	copy(out, m.records[start:])
	return &sliceIter{recs: out}
}

// Subscribe returns a subscription to the records of types appended from now
// on; nil types means every record. buffer is the capacity in commits.
func (m *Memory) Subscribe(types []event.Type, buffer int) *Subscription {
	return m.hub.subscribe(types, buffer)
}

// Head returns the offset the next record will get.
func (m *Memory) Head() int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.next
}

type sliceIter struct {
	recs []Record
	i    int
}

func (s *sliceIter) Next() (Record, bool) {
	if s.i >= len(s.recs) {
		return Record{}, false
	}
	rec := s.recs[s.i]
	s.i++
	return rec, true
}

func (s *sliceIter) Err() error { return nil }

var _ Log = (*Memory)(nil)
