package wal

import "github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"

// Disk is the segmented event log in one directory. Records survive kill -9
// once Append returns; see Options for when they survive power loss.
type Disk struct {
	s *store
}

// Open recovers the log in dir, creating it if needed, and starts the writer.
// Only one process can have dir open at a time.
func Open(dir string, opts Options) (*Disk, Recovery, error) {
	s, rec, err := openStore(dir, opts)
	if err != nil {
		return nil, Recovery{}, err
	}
	return &Disk{s: s}, rec, nil
}

// Append encodes records on the caller's goroutine and group-commits them.
func (d *Disk) Append(records []Record) (int64, error) {
	entries := make([]entry, len(records))
	for i, rec := range records {
		kind, payload, err := encodeEvent(rec.Event)
		if err != nil {
			return 0, err
		}
		entries[i] = entry{receivedAt: rec.ReceivedAt, kind: kind, payload: payload, event: rec.Event}
	}
	return d.s.append(entries)
}

// ReadFrom returns the records committed when it is called, from offset on.
func (d *Disk) ReadFrom(offset int64) Iterator {
	return &diskIter{raw: d.s.readFrom(offset)}
}

// Subscribe returns a subscription to the records of types committed from now
// on; nil types means every record. buffer is the capacity in commits.
func (d *Disk) Subscribe(types []event.Type, buffer int) *Subscription {
	return d.s.hub.subscribe(types, buffer)
}

// Head returns the offset the next record will get.
func (d *Disk) Head() int64 {
	return d.s.head()
}

// Sync makes every record appended so far durable, so a snapshot that covers
// them never outlives them after power loss. Sealed segments were synced when
// they were rotated.
func (d *Disk) Sync() error {
	return d.s.syncActive()
}

// Close flushes and closes the log. Appends after Close return ErrClosed.
func (d *Disk) Close() error {
	return d.s.close()
}

type diskIter struct {
	raw *rawIter
	err error
}

func (it *diskIter) Next() (Record, bool) {
	if it.err != nil {
		return Record{}, false
	}
	f, ok := it.raw.next()
	if !ok {
		return Record{}, false
	}
	ev, err := decodeEvent(f.Kind, f.Payload)
	if err != nil {
		it.err = err
		return Record{}, false
	}
	return Record{Offset: f.Offset, ReceivedAt: f.ReceivedAt, Event: ev}, true
}

func (it *diskIter) Err() error {
	if it.err != nil {
		return it.err
	}
	return it.raw.err
}

var _ Log = (*Disk)(nil)
