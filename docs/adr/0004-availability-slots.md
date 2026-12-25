# ADR 0004: Availability counts one-second slots in event time

## Status

Accepted

## Context

`availability_5m` is the share of expected heartbeats received in the last five minutes, and a device is expected to send one per second. Counting heartbeats and dividing by 300 gets three cases wrong. Copies and a 10 Hz burst push the value above 1. A device that was offline and flushes its buffer later gets no credit when the count uses the time of arrival. Two heartbeats in the same second count twice.

## Decision

Time is divided into one-second slots, `slot = floor(ts / 1 s)`. `availability_5m` is the number of slots holding at least one heartbeat among the 300 slots that end with the slot of `now`, divided by 300. `now` is taken in whole seconds, so the current second counts as soon as it has a heartbeat. `ts`, not `received_at`, decides the slot.

Each device keeps a 1,024-slot bitset ring (128 bytes) and a sorted overflow list for seconds beyond the ring, up to an hour into the future. The ring is anchored 360 s behind the newest `received_at` the device has seen, so its cleanup never reads the wall clock, and replaying the log builds the same state.

## Consequences

Copies and bursts can never push the value above 1. A late heartbeat fills its own slot and raises availability after the fact. A silent device decays to 0 over five minutes. A query costs at most six masked popcounts.

The answer is exact for every query time at or after the newest `received_at`, which is the only time a client can ask. A heartbeat with a future `ts` counts once `now` reaches its second.

After a 60 s eval run, availability is at most 60/300 = 0.2, because the window is five minutes. That is the definition, not a bug.

We rejected `count / 300`, which overcounts, and a list of heartbeat times per device, whose memory grows with the send rate.
