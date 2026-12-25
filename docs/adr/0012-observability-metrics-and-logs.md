# ADR 0012: Prometheus metrics alongside /stats, and what "late" means

## Status

Accepted

## Context

The service needs Prometheus metrics, without `device_id` or `room_id` labels,
whose cardinality grows with the fleet. The service already exposes `GET /stats`, a JSON summary that
`cmd/feedprobe`, `cmd/chaos`, the loadgen monitor, and the numbers in
`SUBMISSION.md` depend on. Two metric names in the plan need a definition:
`late_events_total{type}` and `clock_skew_seconds`.

## Decision

Use `github.com/prometheus/client_golang` with one private `prometheus.Registry`
per service instance. `GET /metrics` serves that registry, is mounted without
the readiness gate so scrapes work during recovery, and also registers the
standard Go and process collectors. Label vectors are pre-initialised to zero
for every known type and reason, so every series is present on the first
scrape. `consumer_lag_records{consumer}` is computed at scrape time from the two
consumers instead of from a periodic gauge. No metric has a device or room
label; the label sets are six event types, nine rejection reasons, two
consumers, and two SSE disconnect reasons.

`/stats` stays and grows into the human-readable summary
(`events_per_second`, `devices`, `rooms`, `alarms` alongside the feed metrics and
runtime counters). The feed latency histogram is recorded in both `obs.Feed`,
which keeps in-process p50/p95/p99 for `/stats`, and the Prometheus histogram.
The two see the same observation at the same point in `ApplyAlarms`; the
Prometheus client does not expose in-process quantiles, and dropping `/stats`
would break the existing tools.

`late_events_total{type}` counts accepted events whose `ts` is more than 5
seconds behind their `received_at`. That catches offline replay (up to 60 s in
the generator) and devices with negative clock skew, while normal traffic is
milliseconds behind. `clock_skew_seconds` is a histogram of
`ts − received_at` for every accepted event; it is the apparent offset, so it
also includes network delay and offline buffering. Together the two metrics
separate "this device's clock looks behind" from "this event arrived late".

Logging stays on `log/slog` as JSON: startup config, per-log recovery and
replay summaries, a `stats` line every 10 seconds with ingest rate, consumer
lag, alarm counts, suppressed duplicates and SSE subscribers, and rate-limited
warnings per rejection reason. Accepted events are never logged individually.

## Consequences

The service's scrape output is standard Prometheus without touching the
existing `/stats` contract or labels that would explode cardinality. The cost
is one extra histogram observation per alarm, which is negligible next to the
log write, and two places to keep in sync if the feed latency definition
changes. We rejected hand-writing the exposition format (more code to own for
no gain), computing quantiles from Prometheus `_bucket` series at scrape time
(the wire format has no query language), and a periodic lag gauge (delayed and
wrong exactly when lag matters most).
