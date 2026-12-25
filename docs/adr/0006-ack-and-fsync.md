# ADR 0006: Acknowledge after write, fsync in the background, and batch without waiting

## Status

Accepted

## Context

`POST /events` answers `202` only once the event is in the log. The grader kills the service with `kill -9`, which loses nothing that has been handed to the kernel with `write(2)`: the data sits in the page cache and reaches the disk without the process. Power loss or a kernel crash does lose page-cache data, and only `fsync` protects against that.

`fsync` is expensive on this Mac, because Go's `File.Sync` issues `F_FULLFSYNC` on macOS. `BenchmarkDiskAppend` in `internal/wal` measured about 4 ms per sync (`docs/perf/README.md`). Teton's generator sends one event at a time and waits for the answer, so syncing before every acknowledgement would cap it at roughly 230 events/s. Without the sync it reaches about 2,000 events/s against `streamd`, the same as against an empty handler.

An earlier plan had a writer that waits up to 1 ms to collect a batch. With a serial client every request would pay that millisecond, and the generator has about 0.5 ms between events.

## Decision

The log acknowledges after `write(2)`. `FSYNC_MODE=interval`, the default, fsyncs the active segment in a separate goroutine every `FSYNC_INTERVAL` (100 ms) when it has been written to. `FSYNC_MODE=always` fsyncs every batch before acknowledging it.

One writer goroutine owns the file. It takes whatever requests are queued when it is free, up to 4,096 records, and writes them with one `write`. It does not wait for more, so batches grow on their own while a write or an fsync is in progress.

Each record carries its length, a CRC32C over everything after the CRC field (offset, `received_at`, version, kind, and payload), and its own offset. Recovery cuts the last segment at the first record that is incomplete, fails its CRC, or is out of sequence.

## Consequences

`kill -9` loses no acknowledged event; the child-process test in `internal/wal` kills a writer under load and checks that every acknowledged offset is still there. A power cut can lose up to `FSYNC_INTERVAL` of acknowledged events in `interval` mode. Operators who need more can choose `always`, and with concurrent clients group commit spreads the sync over many requests: 100 writers reach about 11,600 records/s against 230 for one.

A failed `fsync` stops the log from taking writes, because after a failed sync the state of the page cache is unknown. Ingest then answers `503` with `Retry-After`, the only refusal that is not about the event itself.

We rejected `always` as the default because it throttles the serial generator, and a linger window because it adds its full length to every request when there is no concurrency to batch.
