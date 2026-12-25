# ADR 0011: Ingest concurrency is bounded by delaying requests, never by rejecting them

## Status

Accepted

## Context

The challenge generator sends one event per request, waits for each answer, and treats any failure as a lost event. It never retries. A `429` or `503` under load is therefore indistinguishable from a bug, and a request that waits longer than the client's 5 s timeout also loses its event.

At the same time, letting every arriving request read its body, parse, and wait for the WAL writer at once makes memory a function of client concurrency rather than of work in progress. A full body is allowed up to `MAX_BODY_BYTES`, so thousands of simultaneous requests can pin gigabytes before the writer sees a record. The WAL writer already batches whatever requests reach it, but it cannot bound what happens before that point.

## Decision

`POST /events` acquires a slot from a FIFO gate before it reads the body. The gate holds at most `INGEST_CONCURRENCY` requests (default 256). A request that finds no slot waits for one; it is not rejected because the service is busy. Waiting respects the request context, and a waiter has not allocated a body buffer.

The slot covers body reading, parsing, and the append that determines the outcome. It is released when that outcome is known and before the response is written, so a slow client cannot occupy ingest capacity while its answer is blocked. Read endpoints, the SSE feed, and the dead-letter log do not pass through this gate.

A `503` remains reserved for a log that cannot write (for example, a full disk). The service never answers `429`. If demand exceeds capacity for longer than a client is willing to wait, the client may time out while the request continues; that is visible as an ambiguous outcome in the load generator's ground truth and is not hidden with a server-side retry.

Consumer lag is separate backpressure. Consumers still read the log at their own pace and catch up from disk (ADR 0007); the gate keeps ingest work bounded without putting consumer speed on the request path.

## Consequences

Memory held by ingest is bounded by the concurrency limit and the maximum body size, and excess clients wait instead of receiving a rejection that the challenge generator would count as data loss. The WAL writer still sees concurrent appends and groups them; the gate does not replace group commit.

Waiting is real latency. The load generator records both time from planned send to actual start and time from actual start to acknowledgement, and samples the gate's active and waiting counts. Under sustained overload a queue can still exceed the client timeout; the design chooses to make that queue visible rather than to drop events, and capacity must be sized for the offered rate. A low limit lowers memory and can raise acknowledgement latency, so the default is set from a measured run rather than from a guess.
