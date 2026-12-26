# Submission, Real-time Streaming Backend

**Your name:** Henrik Fog Bunzel
**Email:** henrik@fogbunzel.dk
**Link to your fork or solution:** https://github.com/HenrikFB/teton-streaming-backend

---

## Stack and storage

Go, one binary, no database, no broker. Events enter a segmented write-ahead log with CRC-framed records; a group-commit writer answers `202` after `write(2)`, so `kill -9` loses nothing acknowledged. Aggregates come from snapshots plus tail replay; alarms live in their own log.

## Ordering and late events

Aggregates index on event time, not arrival: health uses one-second heartbeat slots, occupancy is a step function computed at query time. A device replaying an hour of buffered events corrects the past; equal timestamps break ties by log offset. Alarms dedupe on `(device_id, ts)`, so each distinct fall yields exactly one alarm.

## Backpressure

Ingest never rejects under load: a semaphore bounds concurrent requests and the rest wait, since the generator treats any error as a lost event. Consumers that lag catch up from disk, and `fall_warn` has its own lane, so heartbeats never queue in front of alarms.

## Restart correctness

`202` means written to the OS, which survives `kill -9`. Restart loads the newest snapshot, replays the tail, and reprocesses alarms idempotently; ingest serves during recovery, and reads wait until it finishes (under 1 s at a million events).

## How to run it locally

```bash
make run      # terminal 1: service on :8080, state in ./data
make smoke    # terminal 2: 30 s scenario and scorecard
make baseline # or burst, offline, adversarial: restart with new DATA_DIR each time
```

Requires Python 3.10+ and Go 1.21+, which downloads the 1.27.3 toolchain on first build.

## Reported metrics

- Sustained ingest: 50,660 events/s over 30 s at 5,000 devices; 0 rejected, failed, or ambiguous.
- Alarm feed latency: p50 1.1 ms, p95 4.6 ms, p99 8.2 ms, receipt to subscriber (planned-send p95 387 ms). 19,817/19,817 alarms, 0 missing, extra, or duplicate.
- Hard kill and restart: three 45 s runs with 20 `SIGKILL` each were green; no acknowledged event lost, no alarm missed or duplicated.
- After restart: 5,000 device-health and 7,500 occupancy checks matched the oracle, 0 wrong.

Every number traces to [docs/perf/README.md](docs/perf/README.md).

## With another week

Per-device clock-offset estimation. Adversarial scenarios skew clocks ±30 s, and availability for a device running 30 s behind is undercounted ~10 %. An NTP-style min-filter on `received_at − ts` would correct it; the metric already exists.
