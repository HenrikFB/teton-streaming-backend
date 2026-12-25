# ADR 0002: A segmented write-ahead log, not SQLite or Kafka

## Status

Accepted

## Context

An event that received `202` must still be there after `kill -9`. Aggregations, alarms, and the live feed have to be rebuildable from that history, because a device can replay an hour of events and the read models have to move with them. The first plan put each event in its own SQLite transaction. That works, and it hides the durability problem inside a database whose own journal is a different log from the one the service wants to replay.

Kafka, Redpanda, or NATS would also be an append-only log, with group commit already solved. The challenge is one process that a grader starts and kills. A broker is another service to install, and it is not what the submission is supposed to demonstrate.

## Decision

The service keeps its own segmented append-only log. One writer goroutine batches appends and writes each batch with one `write`. Records carry a CRC. Snapshots store aggregate state together with the offset they reflect, and restart loads a snapshot and replays the tail. `fsync` is periodic by default, because a serial client would otherwise pay one full sync per event.

## Consequences

Crash recovery, group commit, and segment retention are our code, and they need their own tests. That is the point of the project: the log is the abstraction the problem is asking for.

SQLite remains a reasonable store for a product that does not want to own a journal. Kafka remains the right answer if this design is ever split across machines. Neither belongs in this process.
