package api

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/alarm"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/event"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/oracle"
	"github.com/HenrikFB/careers-challenge-streaming-backend/internal/wal"
)

// Few devices and rooms, so ties, shared seconds, and duplicate falls are common.
var (
	propDevices = []string{"dev_a", "dev_b", "dev_c"}
	propRooms   = []string{"room_a", "room_b"}
	propWindows = []time.Duration{time.Minute, 5 * time.Minute, time.Hour}
)

const (
	hourMs = int64(time.Hour / time.Millisecond)
	// shortSpan bounds received_at in the short sequences.
	shortSpan = int64(4 * time.Minute / time.Millisecond)
)

// The same events in another arrival order give the same answers. Presence
// events with the same room and ts, and falls with the same key, keep their
// relative order, because the offset decides between them (ADR 0005).
func TestStateConverges(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		events := genShortEvents(t, rapid.IntRange(1, 40).Draw(t, "n"))
		received := genShortReceived(t, len(events))
		a := build(events, received, 0)
		b := build(shuffle(t, events), received, 0)
		compareReads(t, a, b, queryTimes(t, events, received[len(received)-1]))
		if setA, setB := alarmSet(a, alarmFacts), alarmSet(b, alarmFacts); !slices.Equal(setA, setB) {
			t.Fatalf("alarms %v vs %v", setA, setB)
		}
	})
}

// Extra copies of a fall anywhere in the stream change neither the number of
// alarms nor their event_ids. Two falls with the same key may differ in room
// and confidence, and a copy that lands before the first of them becomes the
// alarm, so those fields are not compared.
func TestDuplicateFallsChangeNothing(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		events := genShortEvents(t, rapid.IntRange(0, 40).Draw(t, "n"))
		lo, hi := shortTsRange()
		f := genEvent(t, genShortTs(t, lo, hi, events), event.TypeFallWarn)
		events = slices.Insert(events, rapid.IntRange(0, len(events)).Draw(t, "fall_at"), f)

		var falls []event.Event
		for _, ev := range events {
			if ev.Type == event.TypeFallWarn {
				falls = append(falls, ev)
			}
		}
		withCopies := slices.Clone(events)
		for range rapid.IntRange(1, 10).Draw(t, "copies") {
			dup := rapid.SampledFrom(falls).Draw(t, "copy_of")
			seq := rapid.Uint64().Draw(t, "copy_seq")
			dup.Seq = &seq
			withCopies = slices.Insert(withCopies, rapid.IntRange(0, len(withCopies)).Draw(t, "copy_at"), dup)
		}

		received := genShortReceived(t, len(withCopies))
		a := build(events, received[:len(events)], 0)
		b := build(withCopies, received, 0)
		compareReads(t, a, b, queryTimes(t, events, received[len(received)-1]))
		eventID := func(a alarm.Alarm) string { return a.EventID }
		if idsA, idsB := alarmSet(a, eventID), alarmSet(b, eventID); !slices.Equal(idsA, idsB) {
			t.Fatalf("event_ids %v vs %v", idsA, idsB)
		}
	})
}

// State answers exactly as internal/oracle for every query at or after the
// newest received_at, including the window edges. The long sequences jump up
// to an hour, so the health ring, occupancy retention, and dedup eviction run.
// The aggregates are rebuilt from a snapshot taken after a random prefix plus
// a replay of the rest, and must also match a full replay.
func TestStateMatchesOracle(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		window := rapid.SampledFrom([]time.Duration{0, 3 * time.Second}).Draw(t, "dedup_window")
		recs := genLongRecords(t)
		events := make([]event.Event, len(recs))
		var newest int64
		for i, rec := range recs {
			events[i] = rec.Event
			newest = max(newest, rec.ReceivedAt)
		}
		// One batch per consumer, as after a catch-up from the log.
		full := NewState(window, nil)
		full.ApplyAggregates(recs)
		full.ApplyAlarms(recs)

		split := rapid.IntRange(0, len(recs)).Draw(t, "snapshot_at")
		before := NewState(window, nil)
		before.ApplyAggregates(recs[:split])
		s := NewState(window, nil)
		if err := s.RestoreAggregates(before.EncodeAggregates()); err != nil {
			t.Fatal(err)
		}
		s.ApplyAggregates(recs[split:])
		s.ApplyAlarms(recs)

		queries := queryTimes(t, events, newest)
		compareReads(t, s, full, queries)
		for _, q := range queries {
			for _, d := range propDevices {
				last, avail := s.Health(d, q)
				wantLast, wantAvail := oracle.Health(recs, d, q)
				want := "<nil>"
				if wantLast != nil {
					want = event.FormatTS(*wantLast)
				}
				if deref(last) != want || avail != wantAvail {
					t.Fatalf("health %s at %d: %s %v, oracle %s %v", d, q.UnixMilli(), deref(last), avail, want, wantAvail)
				}
			}
			for _, r := range propRooms {
				for _, w := range propWindows {
					inRoom, pct := s.Occupancy(r, q, w)
					wantIn, wantPct := oracle.Occupancy(recs, r, q, w)
					if inRoom != wantIn || pct != wantPct {
						t.Fatalf("occupancy %s %s at %d: %v %v, oracle %v %v", r, w, q.UnixMilli(), inRoom, pct, wantIn, wantPct)
					}
				}
			}
		}

		want := oracle.Alarms(recs, window)
		first := int64(-1)
		got := s.Alarms(alarm.Query{AfterID: &first})
		if len(got) != len(want) {
			t.Fatalf("%d alarms, oracle %d", len(got), len(want))
		}
		for i := range got {
			if got[i] != alarm.Alarm(want[i]) {
				t.Fatalf("alarm %d: %+v, oracle %+v", i, got[i], want[i])
			}
		}
		q := genAlarmQuery(t, want)
		if ids, wantIDs := alarmIDs(s.Alarms(q)), filterAlarms(want, q); !slices.Equal(ids, wantIDs) {
			t.Fatalf("query %+v: ids %v, want %v", q, ids, wantIDs)
		}
	})
}

func build(events []event.Event, received []int64, window time.Duration) *State {
	s := NewState(window, nil)
	for i, ev := range events {
		apply(s, wal.Record{Offset: int64(i), ReceivedAt: received[i], Event: ev})
	}
	return s
}

// compareReads fails when a and b answer a health or occupancy read differently.
func compareReads(t *rapid.T, a, b *State, queries []time.Time) {
	for _, q := range queries {
		for _, d := range propDevices {
			lastA, availA := a.Health(d, q)
			lastB, availB := b.Health(d, q)
			if deref(lastA) != deref(lastB) || availA != availB {
				t.Fatalf("health %s at %d: %s %v vs %s %v", d, q.UnixMilli(), deref(lastA), availA, deref(lastB), availB)
			}
		}
		for _, r := range propRooms {
			for _, w := range propWindows {
				inA, pctA := a.Occupancy(r, q, w)
				inB, pctB := b.Occupancy(r, q, w)
				if inA != inB || pctA != pctB {
					t.Fatalf("occupancy %s %s at %d: %v %v vs %v %v", r, w, q.UnixMilli(), inA, pctA, inB, pctB)
				}
			}
		}
	}
}

// alarmSet renders every alarm with field and sorts the result.
func alarmSet(s *State, field func(alarm.Alarm) string) []string {
	var out []string
	for _, a := range s.Alarms(alarm.Query{}) {
		out = append(out, field(a))
	}
	slices.Sort(out)
	return out
}

// alarmFacts is the part of an alarm that does not depend on arrival order;
// alarm_id, received_at, and late do.
func alarmFacts(a alarm.Alarm) string {
	return fmt.Sprintf("%s %s %v", a.EventID, a.RoomID, a.Confidence)
}

// shuffle returns the events in a random order in which every tie group keeps
// its relative order: presence events with the same room and ts, and falls
// with the same device and ts.
func shuffle(t *rapid.T, events []event.Event) []event.Event {
	order := make([]int, len(events))
	for i := range order {
		order[i] = i
	}
	perm := rapid.Permutation(order).Draw(t, "order")
	pos := make([]int, len(events))
	for p, i := range perm {
		pos[i] = p
	}
	groups := make(map[string][]int)
	for i, ev := range events {
		if k := tieKey(ev); k != "" {
			groups[k] = append(groups[k], i)
		}
	}
	for _, members := range groups {
		slots := make([]int, len(members))
		for j, i := range members {
			slots[j] = pos[i]
		}
		slices.Sort(slots)
		for j, i := range members {
			pos[i] = slots[j]
		}
	}
	out := make([]event.Event, len(events))
	for i, p := range pos {
		out[p] = events[i]
	}
	return out
}

func tieKey(ev event.Event) string {
	switch ev.Type {
	case event.TypePresence:
		return "presence " + ev.RoomID + " " + strconv.FormatInt(ev.TsMs, 10)
	case event.TypeFallWarn:
		return "fall " + ev.DeviceID + " " + strconv.FormatInt(ev.TsMs, 10)
	}
	return ""
}

// shortTsRange is the ts range valid for every received_at in a short
// sequence, so any order is a valid arrival order. Nothing in it is old enough
// to be cleaned up.
func shortTsRange() (lo, hi int64) {
	return now.UnixMilli() + shortSpan - hourMs, now.UnixMilli() + hourMs
}

func genShortEvents(t *rapid.T, n int) []event.Event {
	lo, hi := shortTsRange()
	events := make([]event.Event, 0, n)
	for range n {
		events = append(events, genEvent(t, genShortTs(t, lo, hi, events), ""))
	}
	return events
}

func genShortTs(t *rapid.T, lo, hi int64, earlier []event.Event) int64 {
	kind := rapid.IntRange(0, 4).Draw(t, "ts_kind")
	if kind == 2 && len(earlier) == 0 {
		kind = 3
	}
	switch kind {
	case 0:
		return rapid.SampledFrom([]int64{lo, hi}).Draw(t, "ts_edge")
	case 1:
		return now.UnixMilli() + 1000*rapid.Int64Range(-20, 20).Draw(t, "ts_second")
	case 2:
		return rapid.SampledFrom(earlier).Draw(t, "same_ts_as").TsMs
	case 3:
		return now.UnixMilli() + rapid.Int64Range(-400_000, 300_000).Draw(t, "ts_near")
	default:
		return rapid.Int64Range(lo, hi).Draw(t, "ts_wide")
	}
}

func genShortReceived(t *rapid.T, n int) []int64 {
	received := make([]int64, n)
	r := now.UnixMilli()
	for i := range received {
		r = min(r+rapid.Int64Range(0, 3000).Draw(t, "received_step"), now.UnixMilli()+shortSpan)
		received[i] = r
	}
	return received
}

// genLongRecords draws records whose received_at moves forward in steps of up
// to 2 s, sometimes jumps up to an hour, and sometimes runs back by up to
// 50 ms. Each ts lies within an hour of its own received_at, edges included.
func genLongRecords(t *rapid.T) []wal.Record {
	recs := make([]wal.Record, rapid.IntRange(1, 150).Draw(t, "n"))
	received := now.UnixMilli()
	for i := range recs {
		switch rapid.IntRange(0, 9).Draw(t, "received_kind") {
		case 0:
			received += rapid.Int64Range(0, hourMs).Draw(t, "received_jump")
		case 1:
			received -= rapid.Int64Range(0, 50).Draw(t, "received_back")
		default:
			received += rapid.Int64Range(0, 2000).Draw(t, "received_step")
		}
		var ts int64
		switch rapid.IntRange(0, 4).Draw(t, "ts_kind") {
		case 0:
			ts = received + rapid.SampledFrom([]int64{-hourMs, hourMs, 0, -300_000, 30_000}).Draw(t, "ts_edge")
		case 1:
			ts = received + rapid.Int64Range(-hourMs, hourMs).Draw(t, "ts_wide")
		case 2:
			ts = received + 1000*rapid.Int64Range(-10, 10).Draw(t, "ts_seconds")
		case 3:
			ts = received
			if i > 0 {
				earlier := recs[rapid.IntRange(0, i-1).Draw(t, "same_ts_as")].Event.TsMs
				ts = min(max(earlier, received-hourMs), received+hourMs)
			}
		default:
			ts = received + rapid.Int64Range(-10_000, 10_000).Draw(t, "ts_small")
		}
		recs[i] = wal.Record{Offset: int64(i), ReceivedAt: received, Event: genEvent(t, ts, "")}
	}
	return recs
}

// genEvent draws an event at ts. An empty typ draws the type too; motion
// stands in for the types State ignores.
func genEvent(t *rapid.T, ts int64, typ event.Type) event.Event {
	if typ == "" {
		typ = rapid.SampledFrom([]event.Type{event.TypeHeartbeat, event.TypePresence, event.TypeFallWarn, event.TypeMotion}).Draw(t, "type")
	}
	ev := event.Event{
		DeviceID: rapid.SampledFrom(propDevices).Draw(t, "device"),
		RoomID:   rapid.SampledFrom(propRooms).Draw(t, "room"),
		Type:     typ,
		TsMs:     ts,
	}
	switch typ {
	case event.TypePresence:
		inRoom := rapid.Bool().Draw(t, "in_room")
		ev.InRoom = &inRoom
	case event.TypeFallWarn:
		confidence := rapid.SampledFrom([]float64{0.5, 0.9}).Draw(t, "confidence")
		ev.Confidence = &confidence
	}
	return ev
}

// queryTimes draws times at or after newest: newest itself, a later time, and
// window edges around the events' ts.
func queryTimes(t *rapid.T, events []event.Event, newest int64) []time.Time {
	out := []time.Time{
		time.UnixMilli(newest),
		time.UnixMilli(newest + rapid.Int64Range(0, 2*hourMs).Draw(t, "query_later")),
	}
	edges := []int64{-1, 0, 1, 999, 1000, 60_000, 60_001, 299_000, 300_000, 300_001, hourMs, hourMs + 1}
	for range 3 {
		ev := rapid.SampledFrom(events).Draw(t, "query_near")
		q := ev.TsMs + rapid.SampledFrom(edges).Draw(t, "query_edge")
		out = append(out, time.UnixMilli(max(q, newest)))
	}
	return out
}

func genAlarmQuery(t *rapid.T, alarms []oracle.Alarm) alarm.Query {
	var q alarm.Query
	if len(alarms) > 0 && rapid.Bool().Draw(t, "use_since") {
		since := rapid.SampledFrom(alarms).Draw(t, "since_alarm").TsMs + rapid.Int64Range(-1, 1).Draw(t, "since_edge")
		q.SinceMs = &since
	}
	if len(alarms) > 0 && rapid.Bool().Draw(t, "use_after_id") {
		after := rapid.SampledFrom(alarms).Draw(t, "after_alarm").ID + rapid.Int64Range(-1, 1).Draw(t, "after_edge")
		q.AfterID = &after
	}
	if rapid.Bool().Draw(t, "use_room") {
		q.RoomID = rapid.SampledFrom(propRooms).Draw(t, "query_room")
	}
	if rapid.Bool().Draw(t, "use_device") {
		q.DeviceID = rapid.SampledFrom(propDevices).Draw(t, "query_device")
	}
	q.Limit = rapid.IntRange(0, 5).Draw(t, "limit")
	return q
}

// filterAlarms applies q to the oracle's alarms the way GET /alarms documents.
func filterAlarms(alarms []oracle.Alarm, q alarm.Query) []int64 {
	var out []oracle.Alarm
	for _, a := range alarms {
		if (q.SinceMs != nil && a.TsMs < *q.SinceMs) ||
			(q.AfterID != nil && a.ID <= *q.AfterID) ||
			(q.RoomID != "" && a.RoomID != q.RoomID) ||
			(q.DeviceID != "" && a.DeviceID != q.DeviceID) {
			continue
		}
		out = append(out, a)
	}
	if q.AfterID == nil {
		slices.SortFunc(out, func(a, b oracle.Alarm) int {
			return cmp.Or(cmp.Compare(a.TsMs, b.TsMs), cmp.Compare(a.ID, b.ID))
		})
	}
	if q.Limit > 0 && len(out) > q.Limit {
		out = out[:q.Limit]
	}
	ids := make([]int64, len(out))
	for i, a := range out {
		ids[i] = a.ID
	}
	return ids
}
