package truth

import (
	"encoding/json"
	"fmt"
	"sort"
	"strconv"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/wal"
)

// FallKey identifies a logical fall. The service deduplicates on the same pair.
type FallKey struct {
	DeviceID string
	TsMs     int64
}

// EventID is the service's stable id for the key.
func (k FallKey) EventID() string {
	return "fall:" + k.DeviceID + ":" + strconv.FormatInt(k.TsMs, 10)
}

// Decode returns the event stored on an attempt.
func (a Attempt) Decode() (event.Event, error) {
	if len(a.Event) == 0 {
		return event.Event{}, fmt.Errorf("truth: attempt %d has no event", a.AttemptID)
	}
	ev, err := event.Decode(a.Event)
	if err != nil {
		return event.Event{}, fmt.Errorf("truth: attempt %d: %w", a.AttemptID, err)
	}
	return ev, nil
}

// AcceptedRecords turns accepted attempts into the log records the oracle
// reads. Every accepted attempt must carry the WAL offset from its response;
// without it, events with the same ts could not be ordered as the service did.
func (r *Run) AcceptedRecords() ([]wal.Record, error) {
	records := make([]wal.Record, 0, len(r.Attempts))
	seen := make(map[int64]struct{})
	for _, a := range r.Attempts {
		if a.Outcome != Accepted {
			continue
		}
		ev, err := a.Decode()
		if err != nil {
			return nil, err
		}
		if a.Offset == nil {
			return nil, fmt.Errorf("truth: accepted attempt %d has no WAL offset", a.AttemptID)
		}
		if _, dup := seen[*a.Offset]; dup {
			return nil, fmt.Errorf("truth: WAL offset %d appears twice", *a.Offset)
		}
		seen[*a.Offset] = struct{}{}
		records = append(records, wal.Record{Offset: *a.Offset, Event: ev})
	}
	return records, nil
}

// AcceptedFalls groups accepted fall_warn attempts by the service's dedup key.
// Multiple attempts can share a key because a fall is sent as jitter copies.
func (r *Run) AcceptedFalls() (map[FallKey][]Attempt, error) {
	out := make(map[FallKey][]Attempt)
	for _, a := range r.Attempts {
		if a.Outcome != Accepted {
			continue
		}
		ev, err := a.Decode()
		if err != nil {
			return nil, err
		}
		if ev.Type != event.TypeFallWarn {
			continue
		}
		k := FallKey{DeviceID: ev.DeviceID, TsMs: ev.TsMs}
		out[k] = append(out[k], a)
	}
	return out, nil
}

// EventIdentity is the canonical form used to match an ambiguous attempt
// against a record whose response was lost. The load generator assigns every
// event a unique seq, so the event itself identifies the attempt.
func EventIdentity(ev event.Event) (string, error) {
	b, err := event.Encode(ev)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// EventIdentity decodes the attempt's event and returns its canonical form.
func (a Attempt) EventIdentity() (string, error) {
	ev, err := a.Decode()
	if err != nil {
		return "", err
	}
	return EventIdentity(ev)
}

// SortAcceptedByOffset orders records the way the service appended them.
func SortAcceptedByOffset(records []wal.Record) {
	sort.Slice(records, func(i, j int) bool { return records[i].Offset < records[j].Offset })
}

// MarshalEvent is a convenience wrapper for callers that need normalized JSON.
func MarshalEvent(ev event.Event) (json.RawMessage, error) {
	b, err := event.Encode(ev)
	if err != nil {
		return nil, err
	}
	return json.RawMessage(b), nil
}
