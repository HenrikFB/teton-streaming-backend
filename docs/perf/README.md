# Measurements

Numbers in this file are from this machine unless a later note says otherwise. Repeat a run before comparing it with a number taken on another day.

## Generator ceiling against an empty Go handler

The Teton generator is one thread and one request at a time, and it closes the connection after each event. This run asks how fast that client can go when the server does nothing but read the body and answer `202`.

| | |
|---|---|
| Machine | MacBook Pro (MacBookPro18,3), Apple M1 Pro, 8 cores, 16 GiB, macOS 27.0 |
| Go | go1.27.3 darwin/arm64 |
| Date | 9 November 2026 |
| Accepted | 30,393 |
| Failed | 0 |
| Generator window | 15 s (`--duration 15`) |
| Process real time | 16.26 s, including Python startup |
| Rate | 2,026 events/s over the 15 s window |

Command, with the handler listening on `:8080`:

```bash
python3 event_generator/generate.py --mode baseline --target http://localhost:8080 --devices 5000 --duration 15
```

The handler was a `net/http` server whose only route was `POST /events`. It discarded the body and returned `202`. It is not `streamd`. The same command should be repeated against `make run` once ingest does real work, so the overhead of the service is visible next to this ceiling.

An earlier run against an empty Node server on this Mac, recorded on 8 November 2026, was about 1,400 events/s. The Go handler is higher. Both numbers are the generator's ceiling, not a property of the service.

## Parsing and validation

`event.Parse` checks one JSON object, including the one-hour accept window. The walking skeleton does this on the request goroutine before the record is appended.

| Case | ns/op | B/op | allocs/op |
|---|---:|---:|---:|
| heartbeat | 2350 | 1849 | 29 |
| fall_warn | 2681 | 1873 | 32 |

| | |
|---|---|
| Machine | same Mac as the ceiling run above |
| Go | go1.27.3 darwin/arm64 |
| Date | 9 November 2026 |

```bash
go test -bench=BenchmarkParse -benchmem -count=1 ./internal/event/
```

A heartbeat costs about 2.4 µs. At the generator's ceiling of roughly 2,000 events/s that is well under a percent of the time between requests.

## Occupancy query

One room holds 3,600 presence events, one per second over the last hour. A query finds the window by binary search and walks the events inside it, so the cost follows the number of events in the window (ADR 0005).

| Window | Events in window | ns/op | B/op | allocs/op |
|---|---:|---:|---:|---:|
| 1m | 60 | 70 | 0 | 0 |
| 5m | 300 | 244 | 0 | 0 |
| 1h | 3,600 | 2,740 | 0 | 0 |

| | |
|---|---|
| Machine | same Mac as the ceiling run above |
| Go | go1.27.3 darwin/arm64 |
| Date | 11 November 2026 |

```bash
go test -run '^$' -bench=BenchmarkOccupancy -benchmem -count=3 ./internal/occupancy/
```

The table shows the middle of three runs.

## `GET /alarms` with 50,000 alarms

The benchmark fills `State` with 50,000 distinct falls and serves `GET /alarms?since=0` through the handler into a writer that discards the body. The response is about 10 MB, written one alarm per line through a 32 KiB buffer.

| | |
|---|---|
| Time per request | 53-60 ms over three runs |
| Allocated per request | 45 MB in 250,062 allocations |
| Requirement | under 1 s; eval's client times out after 5 s |
| Machine | same Mac as the ceiling run above |
| Date | 11 November 2026 |

```bash
go test -run '^$' -bench=BenchmarkAlarmsSince0 -benchmem -count=3 ./internal/api/
```

About 900 bytes are allocated per alarm, mostly the JSON line and the two formatted timestamps. That is far inside the requirement, so the encoder stays simple.

## Teton's scenarios against `streamd`

Each run used a fresh `streamd` process. State was still in memory at the time, so alarms from an earlier run would otherwise count against the next one. Since E3 the log is on disk and survives a restart, so a rerun needs a fresh `DATA_DIR` as well as a fresh process.

| Scenario | Devices | Events generated | HTTP ok | HTTP failed | Distinct falls | Alarms |
|---|---:|---:|---:|---:|---:|---:|
| baseline | 50 | 2,991 | 2,991 | 0 | 48 | 48 |
| offline | 50 | 5,993 | 5,993 | 0 | 86 | 86 |
| adversarial | 50 | 35,906 | 35,906 | 0 | 459 | 459 |
| baseline | 500 | 29,359 | 29,359 | 0 | 385 | 385 |
| offline | 500 | 52,126 | 52,126 | 0 | 622 | 622 |
| adversarial | 500 | 152,532 | 152,532 | 0 | 1,989 | 1,989 |

Every scorecard printed "alarm count matches distinct falls" and no warning (⚠).

| | |
|---|---|
| Machine | same Mac as the ceiling run above |
| Go | go1.27.3 darwin/arm64 |
| Date | 11 November 2026, 18:45-19:00 UTC |

```bash
make build
PORT=8080 DATA_DIR=/tmp/e2-scenarios/data ./bin/streamd &   # a new process for every run
make baseline DEVICES=50     # then offline and adversarial, then all three with DEVICES=500
```

The offline scenario does not take 20% of the devices offline (a generator quirk — details in the README). With 50 devices the generator picks a new random 20% about 200 times within half a second, so in practice every device goes offline at t ≈ 30 s for 60 s. With 500 devices the share was not measured. Either way, the devices come back before the run ends and send their buffered events with the original `ts`, so every fall reaches the service.

The availability values in the scorecards look low but are correct. Only 50 of the generator's 76 event weights are heartbeats, so a device that runs forever fills about 66% of its one-second slots. A 60 s run fills at most 60 of the 300 slots in the window. `dev_0000` showed 0.15 after the 60 s baseline with 50 devices, and 0.25 after the 120 s offline run, where the buffered heartbeats filled the seconds the device was offline.

## Group commit in the disk log

`BenchmarkDiskAppend` appends one heartbeat per `Append` from 1, 10, or 100 goroutines, the way concurrent HTTP handlers do, and measures each call. In `interval` mode an `Append` returns after `write(2)`; in `always` mode it returns after the batch is fsynced, which on macOS means `F_FULLFSYNC` (ADR 0006).

| Mode | Writers | Records/s | p50 | p99 |
|---|---:|---:|---:|---:|
| interval | 1 | 139,000 | 5 µs | 34 µs |
| interval | 10 | 274,000 | 25 µs | 165 µs |
| interval | 100 | 348,000 | 257 µs | 907 µs |
| always | 1 | 227 | 4.1 ms | 8.6 ms |
| always | 10 | 1,160 | 8.3 ms | 13.9 ms |
| always | 100 | 11,600 | 8.5 ms | 16.6 ms |

| | |
|---|---|
| Machine | same Mac as the ceiling run above |
| Go | go1.27.3 darwin/arm64 |
| Date | 9 December 2026 |

```bash
go test -run '^$' -bench BenchmarkDiskAppend -benchmem -count=3 ./internal/wal/
```

Each row is the run with the middle throughput of three. Every call allocates about 550 bytes in 7-8 allocations, most of it the JSON payload.

The writer does not wait for a batch to fill; whatever queued during the previous write or fsync becomes the next batch. In `always` mode that is visible directly: one writer gets one fsync per record, and 100 writers get about 50 times the throughput at twice the latency, because each fsync now covers about 100 records.

## Generator ceiling against `streamd` with the disk log

The ceiling command from the top of this file, run against `streamd` with the disk log in the default `interval` mode:

| | |
|---|---|
| Accepted | 30,415 |
| Failed | 0 |
| Generator window | 15 s |
| Rate | 2,028 events/s |
| Log size | 3.1 MiB in one segment, about 107 bytes per event |
| Date | 9 December 2026 |

```bash
make build
PORT=8080 DATA_DIR=/tmp/e3-ceiling/data ./bin/streamd &
python3 event_generator/generate.py --mode baseline --target http://localhost:8080 --devices 5000 --duration 15
```

That is the same as against the empty handler (2,026 events/s), so parsing, the log write, and the aggregates cost the serial generator nothing it can see.

## Restart after `kill -9`

`streamd` was started on an empty `DATA_DIR`, fed 10 s of the baseline scenario with 50 devices (454 events, 7 distinct falls), and killed with `kill -9`. It was then started again on the same directory.

| | |
|---|---|
| Records recovered | 454 of 454, no bytes truncated |
| Log recovery | 0.2 ms |
| Replay into the aggregates | 0.5 ms |
| `GET /alarms?since=0` | byte-identical before and after, 7 alarms |
| `GET /devices/dev_0003/health` | identical before and after |
| Date | 9 December 2026 |

`make smoke` against the disk-backed service printed "alarm count matches distinct falls" (23 of 23) with 0 failed requests and no warning.

That restart replayed the whole log. Since E4 the aggregates start from the newest snapshot and the alarm lane from its alarm log, as measured below.

## Recovery with a million events

`BenchmarkRecovery` restarts the service on a data directory that holds 1,000,000 events: 1,000 devices in 200 rooms over one hour, 65% heartbeats, 32% presence, and 3% falls, which give 30,469 alarms. The alarm log holds every alarm and a checkpoint at the head of the event log. One iteration opens the three logs, loads the snapshot and the alarm log, replays the rest, and stops when the gate opens, which is when `/readyz` would start answering `200`.

| Case | Records replayed | Time to ready | Allocated | Allocations |
|---|---:|---:|---:|---:|
| Snapshot at 900,000 | 100,000 | 128 ms | 76 MB | 497,000 |
| No snapshot | 1,000,000 | 676 ms | 184 MB | 3,512,000 |

| | |
|---|---|
| Requirement | under 1 s to ready with a million events |
| Machine | same Mac as the ceiling run above |
| Go | go1.27.3 darwin/arm64 |
| Date | 10 December 2026 |

```bash
go test -run '^$' -bench BenchmarkRecovery -benchmem -count=3 ./cmd/streamd/
```

Each row is the middle of three runs. A tail of 100,000 records is more than the default 30 s snapshot interval leaves at the generator's 2,000 events/s, so the snapshot row is the pessimistic case. A full replay, which is what happens when both snapshots are damaged, also stays under the requirement.

## Alarm feed latency (E5)

`streamd` was started on a fresh `DATA_DIR`, `bin/feedprobe` subscribed with `-duration 32s`, and the baseline scenario with 50 devices ran for 25 s. The server-side number is the lane's own time from `received_at` to broadcast (ADR 0010); the client number adds the trip to the probe.

| | |
|---|---|
| `GET /stats` p50 / p95 / p99 | 0.5 ms / 0.95 ms / 0.99 ms |
| feedprobe client p50 / p95 / p99 | 1 ms / 2 ms / 4 ms |
| Alarms | 20 of 20 distinct falls |
| Gaps / duplicates | 0 / 0 |
| Machine | same Mac as the ceiling run above |
| Date | 23 December 2026 |

```bash
make build && make feedprobe
PORT=8081 DATA_DIR=/tmp/e5-feed/data ./bin/streamd &
./bin/feedprobe -url http://localhost:8081 -duration 32s &
python3 event_generator/generate.py --mode baseline --target http://localhost:8081 --devices 50 --duration 25
```

The alarm feed is sub-millisecond from ingest to broadcast at the generator's ceiling; the 1 s p95 requirement is not the binding constraint at baseline rates (the high-rate number is E6-1).

**Resume across a restart.** The same setup was killed with `kill -9` after a 12 s baseline and restarted on the same `DATA_DIR`, then fed another 12 s baseline while feedprobe stayed subscribed. feedprobe reconnected with `Last-Event-ID` and reported `gaps=0 dups=0` over 8 alarms (6 before the kill, 2 after). Alarm ids are WAL offsets and survive the restart, so the feed resumes with no gap and no duplicate.

## 50,000 events/s for 30 s (E6)

The load generator is open loop: every event has a planned send time that does not move when a request is slow. This separates three numbers that are easy to conflate: how late the generator itself started a request (`plan-to-start`), how long the service took to acknowledge it (`ACK`), and how long an alarm took from the planned send until the subscriber had it (`plan-to-client`). The last one is also split at the server's `received_at`, which is the start of the requirement "from receipt to client".

| | |
|---|---|
| Machine | MacBook Pro (MacBookPro18,3), Apple M1 Pro, 8 cores, 16 GiB, macOS 27.2.1 |
| Go | go1.27.3 darwin/arm64 |
| Date | 23 December 2026 |
| Code | the submitted code |
| Target | 5,000 devices, 50,000 offered event slots/s, 30 s, seed 9 |
| Client | 128 workers, one event per request, keep-alive, no retries |
| Service | fresh data directory, ingest gate 256, interval fsync, profiling off during the measured run |

| Result | |
|---|---:|
| Offered generation slots | 1,500,000 |
| Events attempted (including fall-jitter copies) | 1,519,798 |
| Achieved event rate | 50,660/s |
| Accepted / rejected / failed / ambiguous | 1,519,798 / 0 / 0 / 0 |
| Plan-to-start p50 / p95 / p99 | 0.64 ms / 384.7 ms / 477.0 ms |
| ACK latency p50 / p95 / p99 | 1.05 ms / 4.90 ms / 9.16 ms |
| Plan-to-client p50 / p95 / p99 | 3.0 ms / 387.3 ms / 477.6 ms |
| `received_at`-to-client p50 / p95 / p99 | 1.12 ms / 4.59 ms / 8.18 ms |
| Distinct falls / alarms expected / observed | 19,817 / 19,817 / 19,817 |
| Missing / extra / duplicate / wrong alarm id | 0 / 0 / 0 / 0 |
| Feed gaps / duplicates | 0 / 0 |
| Consumer lag max / first zero sample after last response | 533 records / 49.7 ms |
| Ingest gate limit / max active / max waiting | 256 / 128 / 2 |
| Full oracle verification after restart | 5,000 devices and 7,500 room-window checks, 0 wrong |

The event rate is above 50,000/s because each logical fall emits one to three copies with the same `ts`, as in the challenge generator. The rate target applies to generation slots; the extra 19,798 requests are those copies.

The requirement is met with margin from receipt: p95 is 4.6 ms against 1 s. The planned-send number is deliberately harsher. It also includes time the loadgen spent not yet starting the request, which varies with CPU contention on this shared 8-core machine. An earlier run of the same 128-worker configuration had plan-to-client p95 of 99 ms; this final run had 387 ms, still below 1 s. With 256 workers on the same cores, a 30 s run reached the same rate and ACK target but the client fell progressively behind its own plan and plan-to-client p95 was 1.76 s; 512 workers made the server gate queue grow and caused client-side connection errors. The default of 128 was chosen from those runs, not assumed.

The consumer lag sample that first read zero was taken 49.7 ms after the last response, with `/stats` polled every 50 ms and the observation timed when the response arrived. The true drain happened between the previous sample and this one, so 49.7 ms is an upper bound. `/stats` showed only 533 records at the peak.

Raw output: [`m4-single-30s.txt`](m4-single-30s.txt).

```bash
make build loadgen feedprobe
PORT=18094 DATA_DIR=/tmp/m4-30s/data PPROF=true ./bin/streamd &
./bin/feedprobe -url http://localhost:18094 -truth /tmp/m4-30s/truth.jsonl -report /tmp/m4-30s/probe.json &
./bin/loadgen run -url http://localhost:18094 -scenario baseline -devices 5000 \
  -rate 50000 -duration 30s -workers 128 -seed 9 -truth /tmp/m4-30s/truth.jsonl
# After loadgen exits (it waits until both consumers report lag zero), stop feedprobe with SIGINT.
./bin/loadgen verify -url http://localhost:18094 -truth /tmp/m4-30s/truth.jsonl -wait 5s
```

### Same rate in batch mode

Batch mode answers a different question: whether the service can take 50,000 events/s when the client is not the bottleneck. It is not a single-event result.

| | |
|---|---:|
| Target / duration | 50,000 events/s for 10 s, seed 9 |
| Client | 32 workers, up to 10 due events per array request |
| Events accepted | 506,622 (50,662/s), no other outcomes |
| Plan-to-start p95 / p99 | 2.9 ms / 25.2 ms |
| ACK latency p95 / p99 | 1.8 ms / 4.6 ms |
| Plan-to-ACK p95 / p99 | 4.3 ms / 29.4 ms |
| Consumer lag max / drain sample | 310 records / 4.3 ms |

Raw output: [`m4-batch-10s.txt`](m4-batch-10s.txt).

```bash
./bin/loadgen run -url http://localhost:18095 -devices 5000 -rate 50000 \
  -duration 10s -workers 32 -batch 10 -seed 9 -truth /tmp/m4-batch/truth.jsonl
```

## Profiles under 50,000/s (E6-3)

A separate 12 s single-event run at 50,000/s with 256 workers was profiled with pprof while the service was also profiled for 10 s. Both processes used about 2.8 cores each on the 8-core machine.

| Process | Top of profile |
|---|---|
| `streamd` | `syscall.rawsyscalln` 78% flat; socket writes are the largest subtree. WAL commit is 16% cumulative. Parsing, aggregation, and the alarm lane are below the top nodes. |
| `loadgen` | `syscall.rawsyscalln` 72% flat; socket reads and timer/netpoll calls dominate. JSON and truth writing are not top nodes. |

The machine is CPU-bound on loopback socket work, not on the aggregate consumer. A 30 s run showed consumer lag peaking at a few hundred records and draining in milliseconds, so the aggregate consumer did not become the bottleneck and E6-5 (sharding it) stays "won't". No service hot-path optimization was made without a measured need.

The load generator's ground-truth writer was changed to a single buffered writer goroutine during this work. Before that change, workers encoded and wrote each truth line synchronously under one mutex; an early 10 s run at 256 workers had 7 ambiguous attempts and plan-to-start p99 of 979 ms. After the change a repeat had 0 ambiguous and plan-to-start p99 of 432 ms, and the 30 s numbers above followed from the worker-count tuning. The runs are not a controlled A/B because the machine was shared by client and server; the final result is the 128-worker run.

CPU profiles, allocation profiles, and `go tool pprof -top` output are in [`profiles/`](profiles/). The allocation profile of `streamd` was taken during an 8 s 50,000/s run and is dominated by request decoding, `io.ReadAll`, and HTTP header handling in `serveOne`; none of the server's aggregate state showed up near the top. The loadgen allocation profile is dominated by `net/http` request and response bookkeeping. These are reasons to leave the measured code alone, not a list of optimisations to try.

Flame graphs generated from those profiles are checked in alongside them:

- [streamd CPU](profiles/streamd-cpu-50k.svg) and [loadgen CPU](profiles/loadgen-cpu-50k.svg)
- [streamd allocations](profiles/streamd-allocs-50k.svg) and [loadgen allocations](profiles/loadgen-allocs-50k.svg)

They were rendered with Graphviz 16.1.2 (`dot`) and `go tool pprof`:

```bash
go tool pprof -svg -output docs/perf/profiles/streamd-cpu-50k.svg docs/perf/profiles/streamd-cpu-50k.pb.gz
go tool pprof -svg -output docs/perf/profiles/loadgen-cpu-50k.svg docs/perf/profiles/loadgen-cpu-50k.pb.gz
go tool pprof -svg -alloc_space -output docs/perf/profiles/streamd-allocs-50k.svg docs/perf/profiles/streamd-allocs-50k.pb.gz
go tool pprof -svg -alloc_space -output docs/perf/profiles/loadgen-allocs-50k.svg docs/perf/profiles/loadgen-allocs-50k.pb.gz
```

The raw profiles can also be explored interactively with `go tool pprof -http=:0 docs/perf/profiles/streamd-cpu-50k.pb.gz`.

## Chaos: 20 SIGKILLs under load (E4-5)

`make chaos` starts the three binaries as separate processes on a free port and a temporary directory. The service runs with a 500 ms snapshot interval and 256 KiB WAL segments, so kills hit snapshots and segment rotation as well as appends. Loadgen sends 500 events/s for 45 s without retries. The feed probe connects before the first event and stays connected. Each of 20 kills at seeded random times restarts the service on the same directory and waits for readiness.

After the run, the service is stopped before the WAL is read. Every 2xx event must be in that log. Log records without a 2xx must be explained one-for-one by attempts whose outcome was ambiguous; a definite failure or rejection may not appear. The oracle for the API is built from the final WAL, so a committed event whose response was lost is included in the expected state. The probe must have seen each alarm from the WAL exactly once.

| Seed | Accepted truth | WAL records | Missing 2xx | Matched ambiguous | Unexplained | Alarms expected / seen | Missing / extra / wrong / dups | Health / occupancy wrong |
|---:|---:|---:|---:|---:|---:|---:|---|---|
| 1 | 22,573 | 22,575 | 0 | 2 | 0 | 314 / 314 | 0 / 0 / 0 / 0 | 0 / 0 |
| 2 | 22,535 | 22,539 | 0 | 4 | 0 | 281 / 281 | 0 / 0 / 0 / 0 | 0 / 0 |
| 3 | 22,567 | 22,570 | 0 | 3 | 0 | 307 / 307 | 0 / 0 / 0 / 0 | 0 / 0 |

All three runs were green. The three seeds committed 2, 4, and 3 events whose client never saw a response; each is in the log, in the alarms and in the rebuilt aggregates, and the allowed extras are exactly those records. No run lost an acknowledged event, delivered a duplicate alarm, or had an alarm the probe did not see.

Raw output: [`chaos-seed1.txt`](chaos-seed1.txt), [`chaos-seed2.txt`](chaos-seed2.txt), [`chaos-seed3.txt`](chaos-seed3.txt).

```bash
make chaos CHAOS_SEED=1
make chaos CHAOS_SEED=2
make chaos CHAOS_SEED=3
```

Chaos is a correctness test at a moderate rate, not a performance run; its kill times and rate are not comparable with the 50,000/s table.
