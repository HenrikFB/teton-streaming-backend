# Teton Challenge, Real-time Streaming Backend

[![CI](https://github.com/HenrikFB/teton-streaming-backend/actions/workflows/ci.yml/badge.svg)](https://github.com/HenrikFB/teton-streaming-backend/actions/workflows/ci.yml)

> **No prior experience required. The solution is the signal.**
> Every submission gets feedback within 7 days. → `info@teton.ai`

---

A Teton sensor sits in a care room. It streams events, heartbeats, presence, motion, sleep state, fall warnings, network status, to our backend, all day, every day. We have a few thousand of those right now. We will have a few hundred thousand. Each event matters; some matter more than others; all of them have to land in the right place quickly.

This challenge is about building the part of our backend that **takes in those events, makes sense of them in real time, and stays correct under pressure**.

## The problem

Build a service that ingests events from **5,000 simulated devices**, each streaming multiple event types at variable rates, and produces correct real-time aggregations.

You will receive events that look like:

```json
{ "device_id": "dev_0001", "room_id": "room_14", "type": "heartbeat",   "ts": "2026-05-23T18:53:49.123Z" }
{ "device_id": "dev_0001", "room_id": "room_14", "type": "presence",    "ts": "...", "in_room": true }
{ "device_id": "dev_0001", "room_id": "room_14", "type": "motion",      "ts": "...", "magnitude": 0.81 }
{ "device_id": "dev_0001", "room_id": "room_14", "type": "sleep_state", "ts": "...", "state": "asleep" }
{ "device_id": "dev_0001", "room_id": "room_14", "type": "fall_warn",   "ts": "...", "confidence": 0.92 }
{ "device_id": "dev_0001", "room_id": "room_14", "type": "net_status",  "ts": "...", "rssi": -68 }
```

You receive them via your choice of transport, HTTP/gRPC/WebSocket/MQTT, from the event generator we provide. Your job:

### Required outputs, queryable in real time

1. **Per-device health.** For every device, the latest heartbeat and a rolling availability over the last 5 minutes (heartbeats expected at ~1Hz).
2. **Per-room occupancy.** For every room, current `in_room` boolean (latest presence event wins) and the percentage of time the room was occupied over the last 1 minute, 5 minutes, and 1 hour.
3. **Fall warnings, deduplicated.** A device sometimes sends the same fall warning multiple times within a few seconds (sensor jitter). Emit each distinct fall event exactly once, and persist them with their original timestamp.
4. **Active alarms feed.** A real-time feed (long-poll, SSE, WebSocket, your choice) that consumers can subscribe to and receive new fall warnings as they happen, in order per room, within 1 second of ingestion.

### The complications you must handle

This is where the challenge is.

- **Per-device ordering.** Events from the same device arrive in order most of the time, but not always, devices buffer when offline and replay when reconnecting. Order by `ts`, not by arrival.
- **Clock skew.** Devices have wall clocks that drift. Trust `ts` for ordering and aggregation, but reject events more than 1 hour in the future (clearly broken) and accept events up to 1 hour in the past (offline buffer).
- **Late events.** A device may go offline for 20 minutes and replay every event when it reconnects. Your aggregations must update correctly when historical events arrive.
- **Backpressure.** When ingest spikes 10x for 30 seconds, you must not lose events. You may *delay* them. You may *prioritize* `fall_warn` over `heartbeat`. You must not drop them silently.
- **Restart correctness.** Kill the service; bring it back up. State for per-device health, per-room occupancy, and recent alarms must be recoverable. You decide how (persistent log, periodic snapshot, fresh from replay, whatever, but it must work).

## What "good" looks like

Not "passes the tests once". Good means:

- **At 10x burst rate** (50,000 events/sec sustained for 30s), the alarm feed still emits within 1s of ingest p95.
- **After a hard restart**, every consumer that was subscribed reconnects and resumes without missing alarms generated during the gap.
- **Late events from an offline device** correctly fix up the per-room occupancy history (i.e., if room was actually occupied during that gap, the 1h window reflects it after replay).
- **Adding a 5,001st device** doesn't require redeploying anything.

## What we evaluate

We run a grader that:

- Launches the event generator at baseline rate (5k devices × ~1 event/sec mixed) for 5 minutes.
- Spikes to 10x for 30 seconds, twice.
- Simulates 20% of devices going offline for 60 seconds and replaying their buffered events on reconnect.
- Hard-kills your service after 3 minutes and brings it back.
- At regular intervals queries: per-device health, per-room occupancy windows, dedup counts on fall warnings, and the live alarm feed.
- Checks for correctness against ground truth (we know exactly what the generator emitted).

## Scoring (out of 100)

| Category | Points |
|---|---|
| Correctness of aggregations under all conditions | 30 |
| Behavior under burst load and backpressure | 20 |
| Restart / recovery correctness | 15 |
| Alarm feed latency p95 | 15 |
| Code quality and design clarity | 15 |
| Observability (logs, metrics) | 5 |

**Pass bar:** 75. Below it we won't say yes, but we always reply.

## What's in this repo

```
.
├── README.md          - this file
├── SUBMISSION.md      - this solution's writeup
├── Makefile           - convenience targets (see `make help`)
├── event_generator/   - simulates N devices in baseline / burst / offline / adversarial modes
├── eval/              - scenario runner + scorecard
├── example_solution/  - a deliberately-bad stub service so you can see
│                        the read endpoints we expect. Replace with yours.
├── cmd/streamd/       this solution's service
└── docs/
    ├── event_schema.md  the full event spec
    ├── adr/             architecture decisions
    └── perf/            measurements
```

## This solution

`make run` starts the Go service on port 8080 and stores state in `./data`. In another terminal, `make smoke` reaches it without setting `SERVICE_URL`. `make help` lists Teton's scenarios and the service targets.

`make smoke` against that process is expected to report `HTTP failed 0` and "alarm count matches distinct falls", with no warnings. CI runs the same scenario and fails if the scorecard contains a warning (⚠).

### Architecture

```mermaid
flowchart LR
  gen["Generator or loadgen"] -->|"POST /events"| ingest["Ingest: parse and validate"]
  ingest -->|"group commit"| wal[("Segmented WAL")]
  wal --> aggLane["Aggregate consumer"]
  wal --> alarmLane["Alarm lane: only fall_warn"]
  aggLane --> aggState["Device rings and room timelines"]
  aggLane --> snaps[("Snapshots")]
  alarmLane --> dedup["Dedup on device_id and ts"]
  dedup --> alarmLog[("Alarm log")]
  alarmLog --> fanout["Broadcaster"]
  fanout -->|"SSE, id = alarm_id"| feedClients["Feed clients"]
  aggState --> readApi["Read API"]
  alarmLog --> readApi
```

Every event lands in a durable append-only log first and gets its `202` once the record is written. Everything else reads from that log, so ingest stays cheap and safe while consumers may fall behind under burst — they catch up from disk and nothing is lost. The log is the source of truth: aggregates, snapshots, and alarms can all be rebuilt from it.

### Live alarm feed

The live alarm feed is `GET /alarms/stream`, a Server-Sent Events stream. It emits one `event: fall_warn` per deduplicated alarm with an `id:` set to the alarm id and `data:` as the same JSON as `GET /alarms`. Add `?room_id=` to filter to one room, and resume by sending the last `id:` you saw as `Last-Event-ID` (or `?after_id=`); the server replays the gap and goes live without duplicating anything. The opening frame carries an `id:` without `data:`, so a client that is cut off before its first alarm can resume too. `GET /stats` reports the feed's server-side latency histogram (`alarm_feed_latency_seconds`, p50/p95/p99) and subscriber churn. `make feedprobe && ./bin/feedprobe -duration 30s` subscribes and prints gaps, duplicates, and client-observed latency. See `docs/adr/0009-feed-resume-cursor.md` and `docs/adr/0010-feed-latency-metric.md`.

### Observability and operations

Observability is built in. `GET /metrics` exposes Prometheus metrics: ingest and rejection counts by type and reason, request, WAL batch, fsync, apply-delay, recovery, snapshot, feed-latency and clock-skew histograms, consumer lag and SSE subscriber gauges, alarm and duplicate counters, and late-event counters — with no per-device or per-room labels. It stays available while recovery is running. `GET /stats` is a human-readable JSON summary:

```json
$ curl -s localhost:8080/stats
{
  "alarm_feed_latency_seconds": {"p50": 0.0005, "p95": 0.00095, "p99": 0.00099, "count": 23},
  "sse_subscribers": 0,
  "sse_disconnects": {"overflow": 0, "client": 0},
  "devices": 50,
  "rooms": 24,
  "alarms": 23,
  "runtime": {
    "events_per_second": 43.7,
    "consumer_lag_records": {"aggregates": 0, "alarms": 0},
    "ingest": {"limit": 256, "active": 0, "waiting": 0}
  }
}
```

`GET /healthz` is liveness, `GET /readyz` answers 503 until recovery has caught up, and `/debug/pprof/` is only mounted with `PPROF=true`. Logs are one JSON object per line via `log/slog`: startup config, log recovery and replay summaries, a stats line every 10 seconds with ingest rate, lag and alarm counts, and rate-limited warnings for rejected events — never one line per event. See `docs/adr/0012-observability-metrics-and-logs.md`.

### Design choices

- **Go, no database, no broker.** One Go binary backed by its own segmented write-ahead log: a record is length, CRC32C, offset, `received_at`, and the validated JSON ([ADR 0001](docs/adr/0001-go.md), [ADR 0002](docs/adr/0002-segmented-wal.md)).
- **Durability.** `202` means "written with `write(2)`" — safe against `kill -9`, which is what the grader does. `fsync` runs in the background every 100 ms by default; `FSYNC_MODE=always` buys power-loss safety at a serial-client throughput cost ([ADR 0006](docs/adr/0006-ack-and-fsync.md)).
- **Availability counts one-second slots**, not heartbeats, so duplicates and bursts can never push it above 1.0, and a late heartbeat fills its own slot ([ADR 0004](docs/adr/0004-availability-slots.md)).
- **Occupancy is a step function in event time.** A late presence event corrects the past, because percentages are computed at query time; equal `ts` is broken by log offset ([ADR 0005](docs/adr/0005-occupancy-step-function.md)).
- **Fall dedup on `(device_id, ts)`** yields exactly one alarm per distinct fall, independent of arrival order ([ADR 0003](docs/adr/0003-fall-dedup-key.md)).
- **The feed resumes on `alarm_id`** — the fall's WAL offset — not on `ts`, so a reconnect after a hard restart has no gaps and no duplicates ([ADR 0009](docs/adr/0009-feed-resume-cursor.md)).
- **Backpressure delays, never drops.** Ingest admits at most `INGEST_CONCURRENCY` requests and makes the rest wait; consumers that fall behind catch up from the log ([ADR 0011](docs/adr/0011-ingest-admission-delays-not-drops.md), [ADR 0007](docs/adr/0007-consumer-handoff.md)).
- **Restart.** Aggregates load a snapshot and replay the tail; alarms load their own log and reprocess idempotently ([ADR 0008](docs/adr/0008-recovery.md)). Retention deletes whole segments behind every checkpoint ([ADR 0013](docs/adr/0013-retention-of-the-event-log.md)).

### Measured numbers

| Number | Value | Source |
|---|---:|---|
| Sustained ingest | 50,660 events/s for 30 s at 5,000 devices; 0 rejected, failed, or ambiguous | [perf report](docs/perf/README.md) |
| Alarm feed latency | p50 1.1 ms / p95 4.6 ms / p99 8.2 ms, receipt to subscriber | [perf report](docs/perf/README.md) |
| Alarms | 19,817 of 19,817 expected; 0 missing, extra, or duplicate | [perf report](docs/perf/README.md) |
| Restart | 128 ms to ready at 1,000,000 events with a snapshot (676 ms full replay) | [perf report](docs/perf/README.md) |
| Chaos | 3 × 20 `SIGKILL` runs green: no acknowledged event lost, no alarm missed or duplicated | [perf report](docs/perf/README.md) |

Every number is reproducible: machine, commands, and raw output are in [docs/perf/README.md](docs/perf/README.md), and CPU/allocation profiles and flame graphs are in [docs/perf/profiles](docs/perf/profiles/).

### Known limitations

- **`FSYNC_MODE=interval` acknowledges after `write(2)`.** A power cut (not a `kill -9`) can lose the last `FSYNC_INTERVAL`. `FSYNC_MODE=always` closes the gap but costs one full sync per event with a serial client (~230 events/s on this Mac, vs ~2,000 with `interval`).
- **Clock skew is accepted, not corrected.** A device whose clock runs 30 s behind shows availability up to ~10 % too low. Per-device skew estimation is future work.
- **Fall dedup is exact on `(device_id, ts)`.** If a real sensor repeats a fall with a different `ts`, `FALL_DEDUP_WINDOW` enables windowed dedup — measured to merge ~27 % of real falls during a 10x burst ([ADR 0003](docs/adr/0003-fall-dedup-key.md)).
- **Only the event log is trimmed.** The alarm log is the queryable history and the dead-letter log keeps rejected events; both grow without bound ([ADR 0013](docs/adr/0013-retention-of-the-event-log.md)).
- **Two generator quirks worth knowing.** Teton's Python generator tops out around 2,000 events/s on this machine, so the 50,000 events/s number comes from our own load generator in `cmd/loadgen` (measured; see the perf report). And `make offline` with `DEVICES=50` takes *all* devices offline, not 20 % — the generator re-picks a random 20 % every loop — so never run `offline` or `adversarial` with `--duration` below ~95 s, or the scorecard will report "missing alarms" that are not the service's fault.

## Quickstart

You need Python 3.10+ (no pip dependencies) for the generator and eval, and Go to build the service. `go.mod` asks for Go 1.27.3; any Go from 1.21 downloads that toolchain by itself on the first build, which needs network access.

```bash
# Terminal 1: build and start the service on :8080 with state in ./data
make run

# Terminal 2: run the 30 s smoke scenario against it
make smoke
```

The smoke run takes ~30 seconds and prints a scorecard. It should read `HTTP failed 0`, "alarm count matches distinct falls", and no warning (⚠); CI runs the same check and fails on a warning.

Bigger scenarios: `make baseline`, `make burst`, `make offline`, `make adversarial`. Before each one, stop the service and start it on an empty data directory, for example `make run DATA_DIR=./data/run2`: alarms survive a restart, and the scorecard counts every stored alarm, so alarms from an earlier run show up as "extra alarms". Crank devices with `DEVICES=500 make baseline`. Point eval at your own service with `make smoke SERVICE_URL=http://localhost:9090`. `make chaos` runs the kill-and-restart test, and `make example` starts Teton's reference stub instead of this solution.

The eval expects these read endpoints on your service:

```
GET /devices/{device_id}/health
GET /rooms/{room_id}/occupancy?window=1m|5m|1h
GET /alarms?since=<ts>
```

The shape that `example_solution/service.py` returns is what the scorer reads. If your endpoints look different, the scorer will warn.

## What we are **not** looking for

- Kafka-just-because. Use it if it earns its place. Justify it briefly.
- Hand-rolled distributed consensus.
- A pretty dashboard. Your service exposes HTTP/gRPC endpoints; that's enough.
- Long architectural prose. Show the thinking, not the slideware.

## What to send us

Email **info@teton.ai** with subject **`Solution: Real-time streaming backend`** and:

1. Link to your fork (public) or a tarball.
2. Writeup (under 400 words):
   - Stack and storage choice, why.
   - How you handle late events and ordering.
   - How you handle backpressure.
   - One thing you would change if you had another week.
3. How to run your service against `event_generator/` locally.
4. Your **CV** (attached), plus **LinkedIn** and **GitHub** links so we can put the work in context.

**We reply with feedback within 7 days, every submission, no exceptions.** If your work hits the bar, the next step is a conversation with engineers.

## Notes

- Time: strong candidates spend 10–25 hours on this. Spend more if you want.
- Stack: any language, any database, any message broker. We will run it locally, say so if you need Docker Compose, Nix, or just `make run`.
- LLMs: use them as you would on any other day. We don't care how you got there. We care that you can explain every choice.

Good luck.

The Teton engineering team
