// Package alarm turns fall_warn events into alarms (section 5.5). A fall is a
// duplicate when its device already has an alarm whose ts is within the dedup
// window of its own. The default window is zero, which is the exact key
// (device_id, ts): the generator's jitter copies of one fall share ts and
// differ only in seq.
package alarm

import (
	"cmp"
	"slices"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
)

const (
	// horizon is how long a dedup key must outlive its ts. A duplicate of an
	// older key would be rejected at ingest as too old. The five minutes cover
	// received_at running slightly backwards between records.
	horizon = event.AcceptWindow + 5*time.Minute

	// sweepEvery is how often, in received_at time, old keys are evicted.
	sweepEvery = time.Minute
)

// Alarm is one distinct fall. It never changes after Admit creates it.
type Alarm struct {
	// ID is the WAL offset of the first fall_warn with this key.
	ID int64
	// EventID is derived from the key: fall:<device_id>:<ts in ms>.
	EventID      string
	DeviceID     string
	RoomID       string
	TsMs         int64
	Confidence   float64
	ReceivedAtMs int64
	// Late is true when ts is older than the newest earlier alarm in the room.
	Late bool
}

// Fall is one fall_warn record.
type Fall struct {
	Offset       int64
	ReceivedAtMs int64
	DeviceID     string
	RoomID       string
	TsMs         int64
	Confidence   float64
}

// Query selects alarms. A nil pointer or an empty string does not filter.
type Query struct {
	SinceMs  *int64 // ts >= SinceMs
	AfterID  *int64 // ID > AfterID; the result is then in ID order
	RoomID   string
	DeviceID string
	Limit    int // 0 means no limit
}

// Store deduplicates falls and keeps every published alarm in ID order. Admit
// must be called in offset order, and Publish with the admitted alarms in the
// same order. Find and Duplicates may run while they do.
type Store struct {
	window int64

	mu         sync.RWMutex
	alarms     []Alarm
	duplicates uint64

	// keys holds, per device, the sorted ts of its alarms that a new fall
	// could still duplicate.
	keys           map[string][]int64
	newestInRoom   map[string]int64
	newestReceived int64
	nextSweep      int64
}

// NewStore returns an empty store. window is FALL_DEDUP_WINDOW.
func NewStore(window time.Duration) *Store {
	return &Store{
		window:       window.Milliseconds(),
		keys:         make(map[string][]int64),
		newestInRoom: make(map[string]int64),
	}
}

// Admit applies one fall_warn to the dedup state. It returns the new alarm,
// or false when the fall duplicates an alarm the store already has. The new
// alarm is not visible to Find until it is published, so the caller can
// persist it first.
func (s *Store) Admit(f Fall) (Alarm, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.evict(f.ReceivedAtMs)

	keys := s.keys[f.DeviceID]
	i, _ := slices.BinarySearch(keys, f.TsMs)
	if (i < len(keys) && keys[i]-f.TsMs <= s.window) || (i > 0 && f.TsMs-keys[i-1] <= s.window) {
		s.duplicates++
		return Alarm{}, false
	}
	s.keys[f.DeviceID] = slices.Insert(keys, i, f.TsMs)

	newest, seen := s.newestInRoom[f.RoomID]
	a := Alarm{
		ID:           f.Offset,
		EventID:      "fall:" + f.DeviceID + ":" + strconv.FormatInt(f.TsMs, 10),
		DeviceID:     f.DeviceID,
		RoomID:       f.RoomID,
		TsMs:         f.TsMs,
		Confidence:   f.Confidence,
		ReceivedAtMs: f.ReceivedAtMs,
		Late:         seen && f.TsMs < newest,
	}
	if !seen || f.TsMs > newest {
		s.newestInRoom[f.RoomID] = f.TsMs
	}
	return a, true
}

// Publish makes admitted alarms visible to Find.
func (s *Store) Publish(alarms []Alarm) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.alarms = append(s.alarms, alarms...)
}

// Restore loads alarms read back from the alarm log, in ID order, into an
// empty store: they are published, their keys deduplicate later falls, and
// they count as earlier alarms for late.
func (s *Store) Restore(alarms []Alarm) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, a := range alarms {
		keys := s.keys[a.DeviceID]
		if i, found := slices.BinarySearch(keys, a.TsMs); !found {
			s.keys[a.DeviceID] = slices.Insert(keys, i, a.TsMs)
		}
		if newest, seen := s.newestInRoom[a.RoomID]; !seen || a.TsMs > newest {
			s.newestInRoom[a.RoomID] = a.TsMs
		}
		s.alarms = append(s.alarms, a)
		s.evict(a.ReceivedAtMs)
	}
}

// Find returns the alarms that match q: in ID order when q.AfterID is set,
// otherwise in ts order and then ID.
func (s *Store) Find(q Query) []Alarm {
	s.mu.RLock()
	// Publish only appends, so the elements of this slice never change.
	all := s.alarms
	s.mu.RUnlock()

	if q.AfterID != nil {
		all = all[sort.Search(len(all), func(i int) bool { return all[i].ID > *q.AfterID }):]
	}
	var out []Alarm
	for _, a := range all {
		if (q.SinceMs != nil && a.TsMs < *q.SinceMs) ||
			(q.RoomID != "" && a.RoomID != q.RoomID) ||
			(q.DeviceID != "" && a.DeviceID != q.DeviceID) {
			continue
		}
		out = append(out, a)
	}
	if q.AfterID == nil {
		slices.SortFunc(out, func(a, b Alarm) int {
			return cmp.Or(cmp.Compare(a.TsMs, b.TsMs), cmp.Compare(a.ID, b.ID))
		})
	}
	if q.Limit > 0 && len(out) > q.Limit {
		out = out[:q.Limit]
	}
	return out
}

// Count returns how many alarms have been published.
func (s *Store) Count() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.alarms)
}

// Duplicates returns how many falls were suppressed as duplicates.
func (s *Store) Duplicates() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.duplicates
}

// NewestID returns the highest published alarm ID, or -1 when no alarm has
// been published yet. It is the "head" a feed subscriber replays up to.
func (s *Store) NewestID() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(s.alarms) == 0 {
		return -1
	}
	return s.alarms[len(s.alarms)-1].ID
}

// evict drops the keys no accepted fall can duplicate any more, once per
// sweepEvery of received_at.
func (s *Store) evict(receivedAtMs int64) {
	s.newestReceived = max(s.newestReceived, receivedAtMs)
	if s.newestReceived < s.nextSweep {
		return
	}
	s.nextSweep = s.newestReceived + sweepEvery.Milliseconds()
	cutoff := s.newestReceived - horizon.Milliseconds() - s.window
	for device, keys := range s.keys {
		i, _ := slices.BinarySearch(keys, cutoff)
		switch {
		case i == len(keys):
			delete(s.keys, device)
		case i > 0:
			s.keys[device] = slices.Delete(keys, 0, i)
		}
	}
}
