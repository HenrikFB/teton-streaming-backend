package wal

import (
	"encoding/json"
	"fmt"
)

// MaxRejectedRaw is how many bytes of a rejected event the dead-letter log
// keeps. A longer body is cut and marked Truncated.
const MaxRejectedRaw = 4 << 10

// Rejected is one event or request body that ingest turned away. Offset is
// set when it is read back. Index is the position in a batch, 0 otherwise.
type Rejected struct {
	Offset     int64
	ReceivedAt int64
	Reason     string
	Index      int
	Raw        []byte
	Truncated  bool
}

type rejectedPayload struct {
	Reason    string `json:"reason"`
	Index     int    `json:"index"`
	Raw       []byte `json:"raw"`
	Truncated bool   `json:"truncated,omitempty"`
}

// DeadLetter is the log of rejected events, kept apart from the event log so
// replay never sees them.
type DeadLetter struct {
	s *store
}

// OpenDeadLetter recovers the dead-letter log in dir, creating it if needed.
func OpenDeadLetter(dir string, opts Options) (*DeadLetter, Recovery, error) {
	s, rec, err := openStore(dir, opts)
	if err != nil {
		return nil, Recovery{}, err
	}
	return &DeadLetter{s: s}, rec, nil
}

// Append stores items, cutting each Raw to MaxRejectedRaw bytes.
func (d *DeadLetter) Append(items []Rejected) error {
	entries := make([]entry, len(items))
	for i, it := range items {
		raw, truncated := it.Raw, it.Truncated
		if len(raw) > MaxRejectedRaw {
			raw, truncated = raw[:MaxRejectedRaw], true
		}
		payload, err := json.Marshal(rejectedPayload{Reason: it.Reason, Index: it.Index, Raw: raw, Truncated: truncated})
		if err != nil {
			return fmt.Errorf("wal: encode rejected event: %w", err)
		}
		entries[i] = entry{receivedAt: it.ReceivedAt, kind: kindDeadLetter, payload: payload}
	}
	_, err := d.s.append(entries)
	return err
}

// ReadFrom returns the rejected events committed when it is called.
func (d *DeadLetter) ReadFrom(offset int64) *DeadLetterIter {
	return &DeadLetterIter{raw: d.s.readFrom(offset)}
}

// Close flushes and closes the log.
func (d *DeadLetter) Close() error {
	return d.s.close()
}

// DeadLetterIter walks rejected events in offset order.
type DeadLetterIter struct {
	raw *rawIter
	err error
}

// Next returns false at the end or on an error; Err tells them apart.
func (it *DeadLetterIter) Next() (Rejected, bool) {
	if it.err != nil {
		return Rejected{}, false
	}
	f, ok := it.raw.next()
	if !ok {
		return Rejected{}, false
	}
	if f.Kind != kindDeadLetter {
		it.err = fmt.Errorf("wal: record kind %d in the dead-letter log", f.Kind)
		it.raw.release()
		return Rejected{}, false
	}
	var p rejectedPayload
	if err := json.Unmarshal(f.Payload, &p); err != nil {
		it.err = fmt.Errorf("wal: decode rejected event: %w", err)
		it.raw.release()
		return Rejected{}, false
	}
	return Rejected{
		Offset:     f.Offset,
		ReceivedAt: f.ReceivedAt,
		Reason:     p.Reason,
		Index:      p.Index,
		Raw:        p.Raw,
		Truncated:  p.Truncated,
	}, true
}

func (it *DeadLetterIter) Err() error {
	if it.err != nil {
		return it.err
	}
	return it.raw.err
}
