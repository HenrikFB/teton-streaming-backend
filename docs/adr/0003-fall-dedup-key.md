# ADR 0003: Deduplicate falls on (device_id, ts), not on a time window or seq

## Status

Accepted

## Context

The generator sends each fall as one to three copies. The copies share `ts`, room, and confidence, and get new `seq` values. They are sent before the original, so the stream carries `seq` N+1, N+2, then N. The grader expects exactly one alarm per distinct fall.

The first plan ignored repeats from the same device within a time window. That merges real falls that happen close together, and which fall survives depends on arrival order (F4). `seq` cannot be the key either, because every copy has a different `seq`.

To measure the cost of a window, `TestDedupWindowMergesRealFalls` in `internal/alarm` replays the generator's timing: a device is due every 1/rate s, the loop notices it 0-6 ms late, and one tick in 76 is a fall. A 3 s window merges real falls:

| Rate | Distinct falls | Alarms, exact key | Alarms, 3 s window | Merged |
| --- | --- | --- | --- | --- |
| 1 Hz (baseline) | 18,804 | 18,804 | 18,333 | 2.5% |
| 10 Hz (burst) | 18,287 | 18,287 | 13,264 | 27.5% |

## Decision

The dedup key is `(device_id, ts)` in milliseconds. The first `fall_warn` with a new key becomes an alarm and keeps that record's room and confidence. Its `alarm_id` is the record's WAL offset, and its `event_id` is `fall:<device_id>:<ts_ms>`. A key is evicted once its `ts` is more than 1 h 5 min, plus the window if one is set, older than the newest `received_at`. Any copy of it would be rejected at ingest as too old.

`FALL_DEDUP_WINDOW` keeps the window as an option, off by default (`0s`). With a window, a fall is a duplicate when its device already has an alarm within the window of its `ts`.

## Consequences

Every copy of a fall maps to the same alarm, and no real fall is merged. The set of alarms does not depend on arrival order, which the property tests in `internal/api` check. Memory is bounded by the accept window, not by uptime.

If a real device sends repeats whose `ts` differs, even by a millisecond, exact dedup leaks them as extra alarms. That is the case `FALL_DEDUP_WINDOW` is for, and the table above is its price.

We rejected a default window, because it merges up to a quarter of real falls during a burst, and `seq`, because the copies do not share it.
