# ADR 0009: Resume the alarm feed from an `alarm_id` cursor

## Status

Accepted

## Context

An SSE subscriber that drops and reconnects must pick up exactly where it left
off: every alarm it missed while away, and none it has already seen. `EventSource`
already sends a cursor on reconnect — the `Last-Event-ID` header — but the server
must agree on what the value means and how the hand-off from history to live
cannot leak or drop an alarm.

A timestamp cursor is tempting but wrong here. Alarms are identified by
`(device_id, ts)` for dedup, yet `ts` is the device's wall clock: it can go
backwards, several alarms can share a `ts`, and a cursor of "everything at or
after this `ts`" has to fence duplicates. The WAL offset, on the other hand, is
already the alarm's `ID`, monotonic, and assigned in ingest order.

## Decision

The cursor is the highest `alarm_id` the client has processed. It is read from
the `after_id` query parameter or, when absent, the `Last-Event-ID` header; a
malformed value is a `400`. The server subscribes to the broadcaster **first**,
then reads the store's newest `alarm_id` as the head, then replays the store
range `ID > cursor` up to and including the head, and finally serves live
alarms, skipping any with `ID <= head`.

A client without a cursor gets one: the newest `alarm_id` at the moment it
connects, or `-1` when there is none. The opening frame sends the cursor as an
`id:` without `data:`, which sets `Last-Event-ID` in an `EventSource` but fires no
event. A client that loses its connection before its first alarm, such as one
that follows a quiet room, therefore still resumes without a gap.

Because the subscriber is registered before the head is read, and because
`Store.Publish` and `Broadcaster.Publish` both happen in the lane after the alarm
is durable, no alarm can land in the gap between replay and live: anything at or
below the head is replayed from the store, anything above it arrives on the live
channel.

## Consequences

Resume is exact and race-free by construction; `cmd/feedprobe` proves it by
reconnecting with `Last-Event-ID` and asserting no gap and no duplicate. The
cursor is an opaque monotonic integer, so a client that stores the last `id:` it
saw resumes correctly across a server restart, since `alarm_id` is the WAL offset
and survives (ADR 0008).

We rejected a `since=<ts>` cursor because `ts` is not unique and not monotonic
per device. We rejected replaying after subscribe without a head, because a
client that reconnects while a batch is being published could see an alarm twice.
The live channel is bounded per subscriber, so a slow client is kicked and its
own reconnect resumes from its last `id:`, which is the intended recovery path
rather than an unbounded buffer.
