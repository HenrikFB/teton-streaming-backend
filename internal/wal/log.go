// Package wal is the append-only log. Offsets start at 0, increase by one,
// and never have gaps. On a non-nil error from Append, none of that call's
// records are visible to readers.
//
// Disk is the segmented log on disk that the service runs on. Memory is an
// in-memory implementation for tests. Both pass RunContract.
package wal

import "github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"

// Record is one log entry. Append assigns Offset; callers leave it zero.
// ReceivedAt is the server clock in UTC milliseconds.
type Record struct {
	Offset     int64
	ReceivedAt int64
	Event      event.Event
}

// Iterator walks records in offset order. Next returns false when the
// iterator is exhausted or has failed; Err tells the two apart. It does not
// block waiting for new records.
type Iterator interface {
	Next() (Record, bool)
	Err() error
}

// Log is the seam between ingest and every consumer. Disk and memory
// implementations both pass RunContract.
type Log interface {
	Append(records []Record) (firstOffset int64, err error)
	ReadFrom(offset int64) Iterator
}
