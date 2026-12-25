# ADR 0007: Hand commits to consumers through bounded channels, and catch up from the log

## Status

Accepted

## Context

Everything after ingest reads the log. Two consumers fold it into state: the aggregate consumer applies heartbeat and presence events to device health and room occupancy, and the alarm lane turns `fall_warn` into alarms. A fall must reach the feed within a second even during a burst, when heartbeats outnumber falls by orders of magnitude and the aggregate consumer may fall behind.

Each consumer must see its records in offset order, exactly once: dedup, `alarm_id`, and `late` depend on that order, and an occupancy timeline must not get the same event twice.

## Decision

After each group commit is visible to readers, the writer hands it to every subscriber as a batch: the committed offset range `[From, To)` and the records of the subscriber's types. The send never blocks. Each subscriber has its own bounded channel (1,024 commits in `streamd`). When the channel is full, the writer drops the batch for that subscriber and signals its overflow channel.

A consumer (`internal/pipeline`) keeps its own offset. It starts by reading the log from that offset, then follows its channel. A batch that ends at or before the offset was already read and is skipped. A batch that starts after the offset, or an overflow signal, means commits were dropped, so the consumer reads the log from its offset to the head and goes back to the channel. The empty batches the alarm lane gets for commits without falls keep its offset moving, so it never reads the log just to skip heartbeats.

Each consumer exposes `Offset` and `Lag`, which is the distance to the log head.

## Consequences

A slow consumer delays only itself. The writer, ingest, and the other consumer never wait for it, and nothing is lost, because the log already holds every record the consumer missed. The pipeline test holds the aggregate consumer with a one-commit buffer while writers append: the alarm lane stays at the head, and once released the aggregate consumer catches up with every record exactly once and in order.

Catching up decodes every record from disk, including types the consumer ignores. That costs more than the live path, but only while a consumer is behind, and startup replay uses the same code.

We rejected blocking sends, because the slowest consumer would then set the ingest rate and a heartbeat backlog would delay falls. We rejected having consumers poll the log after a wake-up signal, which the first version did, because every consumer would decode every record from disk, and the alarm lane would spend most of its time reading heartbeats.
