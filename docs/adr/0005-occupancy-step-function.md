# ADR 0005: Occupancy is a step function in event time

## Status

Accepted

## Context

`occupied_pct` is the share of the window during which `in_room` was true. A presence event is a change of state at its `ts`. Events arrive late and out of order, and two events for the same room can share a `ts`. The share of presence events in the window that say `true` depends on how often a device reports, not on time.

## Decision

Each room keeps a timeline of presence events sorted by `(ts, offset)`. The state at time `t` is the `in_room` of the largest `(ts, offset)` with `ts ≤ t`. Before the first event the room is not occupied. `occupied_pct` is the time in `[now − window, now]` with state true, divided by the full window.

Equal `ts` is decided by the higher offset, so the event the service received last wins. The offset is fixed in the log, so replay gives the same answer (F5).

`in_room` is the value of the largest `(ts, offset)`, even when that `ts` is in the future. The newest fact the service has is the best answer to "is someone in the room".

The timeline keeps events newer than the newest `received_at` minus 1 h 5 min, plus the newest one before that cutoff, because it decides the state at the start of the hour window. Old events are dropped only when at least half the timeline can go, so the cost per event stays constant.

## Consequences

A late event corrects the past: one that arrives 40 minutes late changes the 1h window. A query finds the window by binary search and walks the events inside it. With one event per second, that is 70 ns for 1m, 244 ns for 5m, and 2.7 µs for 1h (`internal/occupancy`, `BenchmarkOccupancy`).

A future event changes `in_room` at once but `occupied_pct` only when time reaches it, because the window ends at `now`. An unknown room answers `in_room: false` and `0`.

We rejected a denominator that only counts time since the first event, because a room that has reported for ten seconds would then look fully occupied. We also rejected taking `in_room` from the event received last, because a late event with an old `ts` would then overwrite a newer state.
