# ADR 0013: Retention deletes whole segments behind both durable checkpoints

## Status

Accepted

## Context

The event log is append-only and would grow until the disk fills. Section 5.7
asks for whole segments older than `LOG_RETENTION` (default 2 h, minimum 1 h
plus margin) to be deleted once they are behind every consumer checkpoint and
snapshot. A segment may only go when neither a restart nor a live consumer
still needs its records.

## Decision

`Disk.Retain(keepFrom, now)` removes leading sealed segments when every record
in the segment lies below `keepFrom` and the segment's newest `received_at` is
older than `now − LOG_RETENTION`. A segment's age comes from the records, not
from the file's mtime: the writer tracks the newest `received_at` of the
active segment, and recovery reads it from the record headers. The active
segment is never removed. A segment that is not old enough stops the scan, so
a clock step never deletes a younger segment behind an older one.

The service calls retention every minute with `keepFrom` equal to the minimum
of the newest durable snapshot offset and the alarm lane's durable checkpoint.
The snapshot is the aggregate consumer's checkpoint and is updated only after
its atomic write succeeds. The alarm checkpoint is the offset the lane has
persisted to the alarm log. Until a snapshot exists the service deletes
nothing, because a restart without one has to replay from offset 0. The config
requires `LOG_RETENTION` to be at least 1 h plus the 5-minute occupancy margin,
so even if both snapshots are lost, the surviving log still covers every
aggregate window.

Deleted files are unlinked under the segment lock. Every reader holds a
reference on the segments its iterator snapshotted, so an iterator that was
open during the deletion keeps reading the unlinked file; the file closes when
the store and the last reader release it. The directory is fsynced after
removing files, and recovery starts at the first surviving segment's base
offset, which `recover` already supports.

## Consequences

Disk use is bounded by retention plus the active segment, and recovery still
works after a restart on a trimmed directory. Offsets no longer start at 0 once
the first segment has been removed, so callers must start reads at a checkpoint
or the first surviving offset; the service always starts from a snapshot or
alarm checkpoint. The alarm and dead-letter logs are not trimmed here: the
alarm log is the queryable history and the source of the dedup set. We rejected
file mtime (it reflects writes and copies, not event age), deleting parts of
segments or compacting them (unneeded complexity for whole-file retention), and
unlinking without reader references (it would either close a file under an
active iterator or leak descriptors).
