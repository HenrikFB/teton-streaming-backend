# ADR 0010: Measure feed latency at broadcast publish

## Status

Accepted. Amended by ADR 0012: the histogram is also exported as a Prometheus
metric; `/stats` still serves the in-process quantiles.

## Context

"Alarm feed latency p95" is worth 15 points, so the number must be measured and
defensible, and it must be copyable into `SUBMISSION.md`. The honest question is
which latency: the time from a fall reaching the service to the alarm being on
the wire depends on a client that the service does not control — a slow reader,
a proxy, or the network can all stretch it for reasons unrelated to the service.
The high-rate end-to-end number (loadgen send-time to feedprobe receive-time)
also needs a load generator, which did not exist when this was decided.

## Decision

The server-side histogram, `alarm_feed_latency_seconds`, measures the time from
the fall's `received_at` to the moment the alarm is broadcast to subscribers —
ingest to available-in-feed — so it reflects only the lane's own work: dedup,
persist, and publish. `cmd/feedprobe` additionally reports the client-observed
latency (arrival minus the `received_at` in the event's `data:`), so the two
numbers can be compared. Both are p50/p95/p99.

The histogram is a dependency-free package, `internal/obs`, with fixed log-linear
bounds from 1 ms to 60 s and linear interpolation between bounds. It is exposed
over `GET /stats` as JSON. Until Prometheus
metrics were added (ADR 0012), a plain histogram keeps the dependency count at zero and the measurement
self-contained.

## Consequences

The headline number is stable and reproducible, and it cannot be moved by a
slow subscriber, because a full per-subscriber queue kicks that subscriber
rather than delaying the publish. The trade-off is that it stops at "available
in feed" rather than "received by the client"; feedprobe covers the latter, and
the end-to-end send-time number comes from `cmd/loadgen`.

We rejected measuring only end-to-end now, because it would silently fold in
client and network time before the service's own latency was isolated. We
rejected a Prometheus client at this point, because the challenge's dependency budget
is better spent elsewhere and an in-process histogram answers the question.
