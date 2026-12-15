# Event pipeline

An in-process pipeline for customer engagement events (chat, email and voice). It keeps each customer's events in the order they were accepted, retries temporary failures with backoff, sends events that keep failing to a dead-letter queue (DLQ) where they can be replayed, and never stores the same event twice.

The core is plain Java 17. A thin Spring Boot layer adds HTTP, configuration and clean startup and shutdown.

## Contents

- [Run it](#run-it)
- [Try it](#try-it)
- [API](#api)
- [Design](#design)
- [Decisions and trade-offs](#decisions-and-trade-offs)
- [Testing](#testing)
- [Limits](#limits)
- [Mapping to Kafka](#mapping-to-kafka)
- [At production scale](#at-production-scale)
- [With more time](#with-more-time)
- [Project layout](#project-layout)

## Run it

You need Java 17 or later. The Maven wrapper downloads Maven itself, and the application uses no external services.

```bash
./mvnw spring-boot:run
```

With Maven installed, `mvn spring-boot:run` works the same way. It was checked with Maven 3.10.3.

The server starts on port 8080. Stop it with Ctrl+C: it stops accepting events, finishes the pending ones (for up to 30 seconds), and only then stops the web server.

Run every test:

```bash
./mvnw test
```

There are 126 tests; they take about 5 seconds.

### Settings

All settings are in [`application.yml`](src/main/resources/application.yml) and can be overridden on the command line, for example `./mvnw spring-boot:run -Dspring-boot.run.arguments=--pipeline.workers=8`.

| Setting | Default | Meaning |
|---|---|---|
| `pipeline.workers` | `4` | Worker threads |
| `pipeline.max-pending` | `10000` | Events accepted but not finished, including those waiting to retry. Above it, `503` |
| `pipeline.retry.max-attempts` | `3` | Attempts in total, including the first |
| `pipeline.retry.first-wait` | `200ms` | Wait after the first failure; it doubles after each further failure |
| `pipeline.retry.max-extra` | `0.2` | Up to 20% random extra on each wait, so retries don't line up |
| `pipeline.simulated-failure-rate` | `0.10` | Share of events whose first attempt fails on purpose |
| `pipeline.throughput-window` | `60s` | Window for the throughput numbers in `/stats` |
| `pipeline.shutdown-timeout` | `30s` | How long shutdown waits for pending events |
| `pipeline.demo.enabled` | `true` | The `/demo` endpoints. **Turn them off in production** |
| `pipeline.tenants.*` | `acme`, `globex` | Known tenants and their settings, added to each record |

## Try it

These are the requests the README was checked with. Each one shows the answer you should get.

**1. Send an event.** It is accepted at once and processed in the background.

```bash
curl -i -X POST localhost:8080/events -H 'Content-Type: application/json' -d '{"eventId":"evt-1001","tenantId":"acme","customerId":"cust-42","channel":"CHAT","payload":"Where is my order?","timestamp":"2026-12-14T10:15:30Z"}'
```

`202 {"eventId":"evt-1001","status":"ACCEPTED"}`. Send it again and it is accepted again, but `/stats` counts it as a duplicate and only one record is stored.

**2. Send an invalid event.** Every problem is listed in one response.

```bash
curl -i -X POST localhost:8080/events -H 'Content-Type: application/json' -d '{"eventId":"evt-1002","tenantId":"acme","customerId":"cust-42","channel":"FAX","payload":"hi","timestamp":"yesterday"}'
```

`400` with `INVALID_EVENT`, naming `channel` and `timestamp`.

**3. Fail, inspect, fix and replay.** Make a customer always fail, send an event, and watch it reach the DLQ after 3 attempts:

```bash
curl -X PUT localhost:8080/demo/failing-customers/acme/cust-7
```

```bash
curl -X POST localhost:8080/events -H 'Content-Type: application/json' -d '{"eventId":"A1","tenantId":"acme","customerId":"cust-7","channel":"EMAIL","payload":"A1","timestamp":"2026-12-14T10:15:30Z"}'
```

```bash
curl localhost:8080/dlq
```

After about 0.6 seconds the DLQ holds `dlq-1` with `"attempts": 3`, `"failureType": "TEMPORARY"` and the reason. Now fix the customer, send two more events, and replay the first:

```bash
curl -X DELETE localhost:8080/demo/failing-customers/acme/cust-7
```

```bash
for e in A2 A3; do curl -X POST localhost:8080/events -H 'Content-Type: application/json' -d "{\"eventId\":\"$e\",\"tenantId\":\"acme\",\"customerId\":\"cust-7\",\"channel\":\"EMAIL\",\"payload\":\"$e\",\"timestamp\":\"2026-12-14T10:15:30Z\"}"; done
```

```bash
curl -X POST localhost:8080/dlq/dlq-1/replay
```

```bash
curl 'localhost:8080/records?tenantId=acme&customerId=cust-7'
```

The records come back as A2, A3, A1: the order they were stored. A1 keeps its original, lower `sequence`, which shows it ran late. Replaying `dlq-1` a second time gives `404`.

**4. Generate load.** 1,000 events across 50 customers, with 5% sent twice:

```bash
curl -X POST localhost:8080/demo/load -H 'Content-Type: application/json' -d '{"events":1000,"customers":50,"duplicatePercent":5}'
```

`200 {"accepted":1050,"rejected":0}`. Customers are `load-1` to `load-50`, and each customer's payloads are numbered (`load-3 #1`, `load-3 #2`, …), so `GET /records?tenantId=acme&customerId=load-3` shows at a glance that they were stored in order.

**5. Read the stats.**

```bash
curl localhost:8080/stats
```

Once nothing is moving, `accepted = processed + duplicates + queued + inFlight + dlqSize`. After the steps above, the run used to check this README gave `accepted` 1,054, `processed` 1,004, `duplicates` 50, `deadLettered` 1, `dlqSize` 0 and between 80 and 110 retries from the simulated failures (the number changes from run to run, because the failures are random).

## API

All bodies are JSON. Every error has the same shape: `{"error": "CODE", "details": [{"field": "...", "problem": "..."}]}`, with `details` only when there is something to add.

| Endpoint | Success | Errors |
|---|---|---|
| `POST /events` | `202` `{eventId, status}` | `400` `INVALID_EVENT` (every invalid field) or `MALFORMED_JSON`; `503` `PENDING_LIMIT_REACHED` or `SHUTTING_DOWN` |
| `GET /dlq` | `200` entries, oldest first: `id`, `event`, `sequence`, `reason`, `failureType`, `attempts`, `failedAt` | – |
| `POST /dlq/{id}/replay` | `202` `{eventId, status: "REPLAYED"}`. The event goes to the back of its customer's lane with fresh attempts | `404` `NOT_FOUND` (unknown or already replayed); `503` as above |
| `GET /stats` | `200` `accepted`, `processed`, `duplicates`, `queued`, `inFlight`, `retried`, `deadLettered`, `dlqSize`, `throughputPerSecond` per channel | – |
| `GET /records?tenantId=&customerId=` | `200` the customer's records in stored order: `processedNumber`, `sequence`, the event's fields, `attempts`, `tenantConfig` | `400` naming each missing parameter |
| `PUT /demo/failing-customers/{tenantId}/{customerId}` | `204`, the customer's events always fail | `404` when demo tools are off |
| `DELETE /demo/failing-customers/{tenantId}/{customerId}` | `204`, back to normal | `404` when demo tools are off |
| `POST /demo/load` `{events, customers, duplicatePercent}` | `200` `{accepted, rejected}` | `400` `INVALID_LOAD_REQUEST` (events 1–10,000; customers 1–events; duplicatePercent 0–100); `404` when demo tools are off |

An event has `eventId`, `tenantId`, `customerId`, `channel` (`CHAT`, `EMAIL` or `VOICE`), `payload` (may be empty) and `timestamp` (ISO-8601, such as `2026-12-14T10:15:30Z`). An event for an unknown tenant is accepted, then goes straight to the DLQ as a permanent failure.

**About the numbers in `/stats`:**

| Number | Meaning |
|---|---|
| `accepted` | Events accepted by `POST /events`, copies included. A replay doesn't add to it |
| `processed` | Events stored (counted once, even if an event runs again after a crash between storing and finishing) |
| `duplicates` | Events found already stored by an earlier copy |
| `queued` / `inFlight` | Waiting for a first attempt / started and not finished, including those waiting to retry |
| `retried` | Retries scheduled |
| `deadLettered` / `dlqSize` | Events ever sent to the DLQ / entries in it now |
| `throughputPerSecond` | New records per second for each channel over the last 60 seconds |

The numbers are read without pausing the pipeline, so they can disagree slightly while events are moving.

## Design

More detail is in [DESIGN.md](DESIGN.md), the user stories in [specs/user-stories.md](specs/user-stories.md), and diagrams D1–D7 in [specs/diagrams.md](specs/diagrams.md).

```text
POST /events → Lane (one per customer) → Worker pool → enrich → EventStore
                        ↑                     |
                        |                     ├─ temporary failure → timer → same lane resumes
                        └──── replay ──── DLQ ←┘ after 3 failed attempts, or a permanent failure
```

**Lanes keep each customer in order.** Each customer (`tenantId` + `customerId`) has a lane: a queue, a lock and a `closed` flag. A lane exists only while its customer has unfinished events.

- **Add:** under the lane's lock, append the event and give it a sequence number. Only the event that finds the queue empty hands the lane to the worker pool, so at most one worker ever holds a lane.
- **Process:** a worker runs one attempt at the front event **without** holding the lock. A slow event never blocks a producer.
- **Finish:** under the lock, remove the event. If the queue is now empty, close the lane in the same step; otherwise hand the lane back to the pool. A producer that finds a closed lane starts a new one.
- **Retry:** the event stays at the front, so nothing behind it can overtake it. No worker sleeps: a timer hands the lane back to the pool after the wait, and the worker serves other customers meanwhile.

Checking for an empty queue and closing the lane happen under the same lock. Done in two steps, an event added in between would sit in a lane no worker will ever pick up (a lost wakeup, diagram D6). A test aims at exactly that gap, and fails every time when the step is split.

**Why not one `BlockingQueue`.** A single shared queue feeding the workers would lose per-customer order: two workers could take one customer's events and finish them in either order. Fixed queues per worker (customer hashed to a worker) keep order but let one retrying customer hold up everyone on that worker. A lane per customer, an `ArrayDeque` guarded by a `ReentrantLock`, keeps order without that, and lets "the queue is empty" and "close the lane" happen in one locked step, which a `BlockingQueue` can't express. The workers are a plain `ExecutorService`, and retries wait on a `ScheduledExecutorService`.

**One atomic step prevents duplicates.** The store saves with `putIfAbsent` keyed by `tenantId` + `eventId`, never "check, then insert". If it finds a record, the sequence number tells the event's own earlier record (it crashed after saving and ran again: counted once as processed) from another copy's (a duplicate).

**Failures are counted, never stuck.** An unexpected exception counts as a temporary failure, so a lane can't be left with no worker. Temporary failures wait 200 ms, then 400 ms (plus up to 20%), and the third failure goes to the DLQ. Permanent failures, such as an unknown tenant, go there at once. The lane then carries on with the next event.

**Shutdown drains in order.** Stopping refuses new events and replays with `503 SHUTTING_DOWN`, waits up to 30 seconds for pending events (retries included), logs what was left, and then stops the thread pools. The pipeline stops in a higher lifecycle phase than the web server, so the server keeps answering during the drain rather than refusing connections.

**Spring stays at the edge.** Everything under `com.engagement.pipeline` is plain Java, and its tests run without Spring. Spring code lives only in `com.engagement.app`: controllers, configuration and the shutdown hook. Time, randomness and failures are passed in, so tests control them.

## Decisions and trade-offs

| Decision | Why | Cost |
|---|---|---|
| One lane per customer, not a fixed number of partitions | A failing or slow customer delays only themselves | Harder locking, especially when an empty lane closes |
| "In order" means the order the pipeline accepted events | Channel clocks disagree and late events can't be ruled out | An event that reaches us late is stored late |
| After an event goes to the DLQ, its lane carries on | Records are independent, so a gap is incomplete rather than wrong | A replayed event runs after events that came later. Its original sequence number shows this |
| In-memory store behind an `EventStore` interface | A database alone wouldn't make the queues safe from crashes | Everything is lost on restart |
| A limit on pending events, answered with `503` | Better to push back on senders than run out of memory | Senders must retry. Events waiting to retry still count |
| Lanes close as soon as they are empty | New lanes are cheap, and no cleanup timer is needed | A busy customer's lane may be created and closed often |
| Retry timer instead of sleeping workers | A retry wait doesn't use up a worker | One more moving part: a scheduled executor |
| Stats in the core, reported by the pipeline | Only the pipeline knows when an event starts, retries or finishes | The pipeline's constructor takes one more argument |
| Events checked by hand from plain strings | One `400` can list every bad field, including `channel` and `timestamp` | A little more code than annotations |

## Testing

`./mvnw test` runs 126 tests. Most of the effort went into the places where a concurrency bug would hide, rather than into coverage.

| What could go wrong | Test |
|---|---|
| One customer's events run out of order under load | `EventPipelineConcurrencyTest`: many customers on 8 workers, each customer's records checked against submission order |
| Two events of one customer run at the same time | `EventPipelineConcurrencyTest`: counts how many of a customer's events are running at once; it must never exceed 1 |
| An event added just as its lane closes is never picked up (D6) | `EventPipelineConcurrencyTest`: each producer waits until the worker has started its event, then adds the next one, aiming at the moment the lane closes |
| Simultaneous copies of an event create two records | `InMemoryEventStoreConcurrencyTest`: many threads save one event at once |
| A retrying customer blocks others, or a worker sleeps | `RetryAndDlqTest`: with one worker, B1 must run while A1 waits to retry |
| A failure after saving creates a second record | `RetryAndDlqTest`: the retry finds its own record and counts once |
| One DLQ entry is replayed twice | `ReplayTest`: 16 simultaneous replays, exactly one succeeds |
| Shutdown drops pending events or stops in the wrong order | `ShutdownTest`, `PipelineLifecycleTest`, and a phase check against the web server |
| The stats drift under load | `StatsInvariantTest`: 1,060 events on 4 workers with duplicates, random failures and DLQ events; every number checked exactly |
| The pieces don't fit together over HTTP | `EndToEndTest`: the fail, inspect, fix and replay steps from [Try it](#try-it), against the real server |

**Checking the tests themselves.** A concurrency test that passes proves little unless it fails when the code is wrong. Each one was run once against deliberately broken code, then the code was restored:

| Broken on purpose | Result |
|---|---|
| Check, then insert, instead of `putIfAbsent` | The simultaneous-save test failed |
| Hand the lane to the pool on every add, not just the first | "expected 1 but was 9" events of one customer running at once |
| Check for empty and close the lane in two separate locked steps | The lane-closing test failed in every run (13 of 13) |
| A worker sleeps through the retry wait | "B1 must run while A1 waits" |
| Take a DLQ entry with a separate read and remove | The simultaneous-replay test failed in every run |
| A dead-lettered event stays counted in `inFlight` | The stats test failed: "expected 0 but was 10" |
| One counter updated with a plain read-then-write | The stats test failed 5 of 5 runs, losing 3 to 13 updates |

No test guesses how long other threads take with a fixed `sleep`: threads are coordinated with latches, or a test checks a condition repeatedly, with a short pause between checks, until a time limit. Time, randomness and failures are passed in, so tests control them.

## Limits

- **A crash loses events.** Queued events, the DLQ and the records live in memory, so a crash loses them, even events that got a `202`. At-least-once delivery holds only while the process runs. Fixing this needs a durable log (see below).
- **One process only.** Two copies would each have their own lanes and store, so ordering and duplicate checks would break. See [At production scale](#at-production-scale).
- **A hanging event holds its lane and a worker.** There is no time limit on one attempt. With real I/O, each call would need its own timeout.
- **The DLQ isn't saved anywhere.** Entries still in it at shutdown are logged and lost.
- **No sign-in or per-tenant limits.** Any caller can send events for any tenant, and one busy tenant can use up the shared pending limit.
- **No paging.** `GET /dlq` and `GET /records` return everything.
- **No metrics system.** `/stats` is JSON only; there is no Prometheus endpoint.
- **No container image.** It runs with `./mvnw spring-boot:run` or `java -jar target/event-pipeline-0.1.0-SNAPSHOT.jar`.
- **Demo tools are on by default** so the steps above work. Anyone who can reach them can make customers fail, so `pipeline.demo.enabled=false` belongs in any real deployment.

## Mapping to Kafka

| Here | Kafka | Difference |
|---|---|---|
| Lane, keyed by `tenantId` + `customerId` | Partition, with the same key | A partition holds many customers, so one customer's retry delays others in that partition |
| Worker pool | Consumer group | No rebalancing here, because there is one process |
| Removing an event from its lane after storing it | Committing the offset | Nothing is on disk here, so there is no recovery after a crash |
| Retry timer | A retry topic, or pausing the partition | Here a retry holds back only its own customer |
| DLQ and replay | Dead-letter topic, and re-publishing from it | In memory only here |
| `putIfAbsent` on `tenantId` + `eventId` | A unique constraint in the database the consumers write to | The same idea; Kafka's own exactly-once doesn't cover writes to an outside store |
| `503` at the pending limit | Producer backpressure and consumer lag | Kafka can buffer far more on disk before pushing back |

## At production scale

The design that keeps the same guarantees across several instances is diagram D7:

- **HTTP instances** write each event to Kafka, keyed by `tenantId` + `customerId`, and return `202` only after Kafka confirms the write. Events then survive a crash.
- **Worker instances** in one consumer group each own some partitions and run the same lanes inside. An instance commits its position only when every earlier event in the partition has finished.
- **Postgres** replaces the in-memory store. The swap stays behind the `EventStore` interface: `putIfAbsent` becomes `INSERT … ON CONFLICT (tenant_id, event_id) DO NOTHING`, and a conflict means the event is already stored, exactly as `ALREADY_SAVED` and `DUPLICATE` work now. The unique constraint still matters, because a crash or a moved partition delivers events again. Tenant settings would come from a table, cached in each instance.
- **A dead-letter topic** replaces the in-memory DLQ, and a small tool replays from it.

What still needs care: while a partition moves, a slow old owner may keep writing for a moment, so strict order also needs the database to reject writes from it (for example with a version number per customer). Adding partitions later can move a customer while older events sit in the old partition, so that needs planning. Beyond that: sign-in, per-tenant limits, metrics in Prometheus with alerts on DLQ growth and consumer lag, and paging on the read endpoints.

## With more time

- Put the store behind a real database and run the existing store tests against it.
- Give each attempt a time limit, so a hanging call becomes a temporary failure instead of holding its lane.
- Add per-tenant limits on pending events, so one tenant can't starve the others.
- Export the stats to Prometheus and add alerts on DLQ growth and on the oldest pending event.
- Add paging and filters (by tenant, reason or time) to `/dlq`, and bulk replay.
- Run a longer soak test with random failures, timings and shutdowns, checking order and the stats after each run.

## Project layout

```text
src/main/java/com/engagement/
  pipeline/                  Plain Java core
    EventPipeline            Accepts events, runs lanes on the pool, retries, DLQ, replay, shutdown
    model/                   EngagementEvent, AcceptedEvent, StoredRecord, TenantConfig
    lane/                    Lane: queue, lock and closed flag for one customer
    store/                   EventStore and its in-memory version (atomic putIfAbsent)
    processing/              Enrichment, outcomes, and the failure simulator
    retry/                   RetryPolicy and the retry timer
    dlq/                     DeadLetterQueue
    stats/                   PipelineStats, StatsSnapshot, ThroughputWindow
    demo/                    LoadGenerator
  app/                       Spring Boot: the only code that uses Spring
    config/                  Settings, wiring and the shutdown lifecycle
    web/                     Controllers, request checks and JSON views
specs/                       User stories, diagrams and the four stage specs
DESIGN.md                    Decisions and trade-offs in short
```
