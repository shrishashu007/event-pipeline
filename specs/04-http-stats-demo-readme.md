# Spec 04: HTTP, stats, demo tools and README

**Status:** Done
**Stage:** 4
**Stories:** US8, US10, US11, and the HTTP parts of US1, US6, US7 and US9
**Diagrams:** D1

## Goal

Make the pipeline something a reviewer can run with one command and try over HTTP: send events, watch stats that add up, see failures in the DLQ, replay them, read a customer's records and generate load. Finish with a README that explains the design.

## How it fits together

```text
                       ┌──────────────── Spring (HTTP, configuration, startup) ────────────────┐
HTTP request ──► controller ──► request check ──► EventPipeline / DLQ / store / simulator ──► JSON
                       └────────────────────────────────────────────────────────────────────────┘
                                        plain Java core (stages 1–3, plus stats and load generator)
```

Spring appears only in the HTTP, configuration and startup code. The stats counters and the load generator are plain Java, like the rest of the core, so they are tested without Spring.

## Changes to earlier stages

| Change | Why |
|---|---|
| `EventPipeline` reports each step to a `PipelineStats` object passed into its constructor | "Every step updates the stats counters" (D1). Only the pipeline knows when an event is accepted, starts, retries or finishes |
| Earlier tests build the pipeline with a `PipelineStats` | Constructor change only. No stage 1–3 test changes what it checks |

## Stats

`PipelineStats` keeps these numbers. They match US8.

| Number | Kind | Changes when |
|---|---|---|
| `accepted` | Counter | `submit` accepts an event. A replay does **not** add to it |
| `queued` | Gauge | +1 when an event is accepted or replayed; −1 when its first attempt starts |
| `inFlight` | Gauge | +1 when an event's first attempt starts; −1 when it finishes, whatever the outcome |
| `processed` | Counter | An event finishes as `SAVED` or `ALREADY_SAVED` |
| `duplicates` | Counter | An event finishes as `DUPLICATE` |
| `retried` | Counter | A retry is scheduled |
| `deadLettered` | Counter | An event moves to the DLQ. Never goes down |
| `dlqSize` | Read from the DLQ | Goes down on replay |
| `throughputPerSecond` | Per channel | New records (`SAVED` only) per second over the last 60 seconds, or over the time since start if that is shorter. Every channel appears, with 0 if it has none |

When nothing is moving, `accepted = processed + duplicates + queued + inFlight + dlqSize`. A replay moves an event from `dlqSize` back to `queued`, so it keeps the sum unchanged without counting it as accepted again.

## HTTP API

All bodies are JSON. The shapes follow the examples in the user stories.

| Endpoint | Success | Errors |
|---|---|---|
| `POST /events` | `202` `{eventId, status: "ACCEPTED"}` | `400` `INVALID_EVENT` with every invalid field, or `MALFORMED_JSON`; `503` `PENDING_LIMIT_REACHED` or `SHUTTING_DOWN` |
| `GET /dlq` | `200` list: `id`, `event`, `sequence`, `reason`, `failureType`, `attempts`, `failedAt` | – |
| `POST /dlq/{id}/replay` | `202` `{eventId, status: "REPLAYED"}` | `404` `NOT_FOUND`; `503` `PENDING_LIMIT_REACHED` or `SHUTTING_DOWN` |
| `GET /stats` | `200` the numbers above | – |
| `GET /records?tenantId=&customerId=` | `200` list: `processedNumber`, `sequence`, the event's fields, `attempts`, `tenantConfig` | `400` naming each missing parameter |
| `PUT /demo/failing-customers/{tenantId}/{customerId}` | `204` | `404` when demo tools are off |
| `DELETE /demo/failing-customers/{tenantId}/{customerId}` | `204` | `404` when demo tools are off |
| `POST /demo/load` `{events, customers, duplicatePercent}` | `200` `{accepted, rejected}` | `400` naming each invalid number; `404` when demo tools are off |

Errors share one shape: `{ "error": "<CODE>", "details": [{ "field": "...", "problem": "..." }] }`, with `details` only where it helps.

### Checking an event

The request body is read into a record of plain strings, then checked by hand, so that one response can name every problem. Letting the JSON library convert `channel` and `timestamp` would stop at the first bad field.

| Field | Problem reported |
|---|---|
| `eventId`, `tenantId`, `customerId` | `must not be blank` if missing or blank |
| `channel` | `must be CHAT, EMAIL or VOICE` if missing or anything else |
| `payload` | `must not be missing`. An empty string is allowed |
| `timestamp` | `must be an ISO-8601 time, such as 2026-12-14T10:15:30Z` if missing or unreadable |

The tenant isn't checked here. An unknown tenant gets `202` and goes to the DLQ (US1 edge case).

## Load generator

`LoadGenerator` is plain Java. Given `events`, `customers` and `duplicatePercent`:

- It submits `events` unique events, assigned to customers `load-1` … `load-N` in turn, rotating through the three channels.
- Each payload is numbered per customer (`load-3 #1`, `load-3 #2`, …), so `GET /records` shows them in order (US11-AC5).
- It resends `round(events × duplicatePercent / 100)` of them, chosen at random, each straight after its original, so the copy always follows the original in the same lane and counts as a duplicate.
- Every generated event uses one tenant from configuration (default `acme`). Event IDs include a per-run prefix, so two runs never collide.
- It returns how many submits were accepted and how many were refused (`FULL` or `SHUTTING_DOWN`).
- Limits: `events` 1–10,000, `customers` 1–`events`, `duplicatePercent` 0–100. Anything else is a `400` naming the problem.

The random choice of duplicates is passed in, so tests are repeatable.

## Configuration

`application.yml` holds the defaults from the user stories. Every one can be overridden in the usual Spring ways.

| Property | Default |
|---|---|
| `pipeline.workers` | 4 |
| `pipeline.max-pending` | 10000 |
| `pipeline.retry.max-attempts` | 3 |
| `pipeline.retry.first-wait` | 200ms |
| `pipeline.retry.max-extra` | 0.2 |
| `pipeline.simulated-failure-rate` | 0.10 |
| `pipeline.throughput-window` | 60s |
| `pipeline.shutdown-timeout` | 30s |
| `pipeline.demo.enabled` | true |
| `pipeline.demo.load-tenant` | acme |
| `pipeline.tenants` | `acme` (PRO, eu-west), `globex` (FREE, us-east) |

## Startup and shutdown

- **Startup:** one configuration class creates the worker pool (named threads), a one-thread timer, the store, the tenant directory, the failure simulator, the retry policy, the DLQ, the stats and the pipeline.
- **Shutdown:** a lifecycle bean stops the pipeline **before** the web server stops. While the pipeline drains, the server is still up, so new requests get `503 SHUTTING_DOWN` instead of a refused connection (US9-AC1). After `shutdown` returns, the bean stops the timer and the worker pool. Spring's per-phase shutdown limit is set above the pipeline's 30 seconds, so Spring doesn't cut the drain short.
- **Demo tools off:** the demo controller isn't created at all, so its paths give `404` (US11-AC6).

## Requirements

| ID | Requirement | Story |
|---|---|---|
| **R1** | `POST /events` with a valid event returns `202` and the event ID, without waiting for processing | US1-AC1 |
| **R2** | An invalid event returns `400 INVALID_EVENT` naming **every** invalid field, and nothing is queued. Unreadable JSON returns `400 MALFORMED_JSON` | US1-AC2 |
| **R3** | At the pending limit, `POST /events` returns `503`. Once events finish, it accepts again | US1-AC3, AC5 |
| **R4** | `GET /dlq` lists entries oldest first with every field from US6, or an empty list | US6-AC1, AC4 |
| **R5** | `POST /dlq/{id}/replay` returns `202` when replayed, `404` for an unknown or already replayed id, and `503` when full or shutting down | US7-AC1, AC3, AC5, AC6 |
| **R6** | `GET /stats` returns every number in the US8 table | US8-AC1 |
| **R7** | Throughput is reported per channel over the configured window, with 0 for a channel with no records, and averaged over the time since start when that is shorter | US8-AC2 |
| **R8** | When all work has finished, `queued` and `inFlight` are 0 | US8-AC3 |
| **R9** | After a load test with duplicates, retries and DLQ events has finished, `accepted = processed + duplicates + queued + inFlight + dlqSize` | US8-AC4 |
| **R10** | The counting rules hold: a resent event adds 1 to `duplicates`; a retry adds 1 to `retried`; an event that finds its own record counts once in `processed`; a replay doesn't add to `accepted`; `deadLettered` never goes down while `dlqSize` drops on replay | US2-AC1, US5-AC1, US5-AC6, US8 |
| **R11** | `GET /records` returns only that tenant's customer's records, sorted by `processedNumber`, with the fields from US10, or an empty list | US10-AC1, AC2, AC3, AC4 |
| **R12** | `GET /records` without `tenantId` or `customerId` returns `400` naming each missing parameter | US10-AC5 |
| **R13** | `PUT` and `DELETE /demo/failing-customers/...` switch a customer to always fail and back, and return `204`, also when repeated | US11-AC1, AC2, AC3 |
| **R14** | `POST /demo/load` submits the requested unique events plus the requested share of duplicates, spread across the customers, and reports accepted and rejected counts. Each customer's records then show their numbered payloads in order | US11-AC4, AC5 |
| **R15** | `POST /demo/load` with numbers outside the limits returns `400` naming each problem | US11 |
| **R16** | With demo tools turned off, every `/demo` path returns `404` | US11-AC6 |
| **R17** | Every setting comes from configuration, with the defaults above | User stories, default settings |
| **R18** | When the application stops, the pipeline shuts down before the web server, so requests during the drain get `503`. Pending events finish within the configured limit, and the pools are then stopped | US9-AC1, AC2, AC3 |
| **R19** | `./mvnw spring-boot:run` starts the application, and `./mvnw test` runs every test | Exercise ground rules |
| **R20** | The README covers how to run and try it, the API, the design and its decisions, trade-offs, limits, the Kafka mapping, production scale and what more time would change | Exercise ground rules |

## Design notes

- **Stats are counters, not a lock.** `LongAdder` for counters and `AtomicLong` for gauges. Reading stats never pauses the pipeline, so numbers taken while events are moving may disagree briefly (US8 edge case). They add up once work has finished, which is when R9 checks them.
- **Throughput window:** one bucket per second per channel, kept in a ring of `window` seconds. The clock is passed in, so tests move time forward without waiting.
- **HTTP shapes are separate records.** Controllers turn core records into response records (`DeadLetterView`, `RecordView`, `StatsView`). The core types stay free of JSON concerns, and the JSON shape can follow the user stories exactly.
- **Missing query parameters are checked by hand**, so one `400` can name both if both are missing.
- **One HTTP test runs the real server** on a random port, using the JDK's own `HttpClient`. It follows the reviewer's path from US11, Example 1. The other HTTP tests use Spring's `MockMvc`, which is faster and checks status codes and JSON shapes.

## Files

```text
src/main/java/com/engagement/pipeline/
├── stats/      PipelineStats, StatsSnapshot, ThroughputWindow         (plain Java)
├── demo/       LoadGenerator, LoadResult                              (plain Java)
└── EventPipeline (changed: reports to PipelineStats)
src/main/java/com/engagement/app/                                      (Spring)
├── Application
├── config/     PipelineProperties, PipelineConfiguration, PipelineLifecycle
└── web/        EventController, DlqController, StatsController, RecordsController,
                DemoController, EventRequest, EventRequestCheck, ApiError,
                DeadLetterView, RecordView, StatsView, ApiExceptionHandler
src/main/resources/application.yml
src/test/java/com/engagement/pipeline/
├── stats/      PipelineStatsTest, ThroughputWindowTest
├── demo/       LoadGeneratorTest
├── StatsInvariantTest
└── earlier tests (constructor change only)
src/test/java/com/engagement/app/
├── web/        EventRequestCheckTest, EventApiTest, DlqApiTest, StatsApiTest,
│               RecordsApiTest, DemoApiTest, DemoDisabledTest
├── config/     PipelineLifecycleTest
└── EndToEndTest
README.md
pom.xml (changed: Spring Boot parent, web and test starters, Spring Boot Maven plugin)
```

**New dependencies:** Spring Boot's web starter and its test starter, at the latest Spring Boot release that supports Java 17. The exact artifacts and versions are confirmed on Maven Central and listed before coding.

## Tests

| Test | Covers |
|---|---|
| `POST /events` returns `202` with the event ID, and the record appears afterwards | R1 |
| A body with a blank ID, the channel `FAX` and an unreadable timestamp gets one `400` naming all three; nothing is queued. Broken JSON gets `MALFORMED_JSON` | R2 |
| With a limit of 1 and a held processor, the second event gets `503`; after release, `202` | R3 |
| `GET /dlq` shape and order; empty list | R4 |
| Replay: `202`, then `404` for the same id, `404` for an unknown id, `503` when full | R5 |
| `GET /stats` has every field, including all three channels | R6 |
| `ThroughputWindowTest`: with a fixed clock, rates over a full window, after old buckets expire, and over a short uptime | R7 |
| After work finishes, `queued` and `inFlight` are 0 | R8 |
| `StatsInvariantTest`: on 4 workers with the default 10% simulated failures, a load of 1,000 events over 50 customers with 5% duplicates, plus 10 events for two other customers set to always fail. Afterwards the sum holds, `accepted` = 1,060, `duplicates` = 50, `deadLettered` = `dlqSize` = 10, and `retried` ≥ 20 | R9 |
| `PipelineStatsTest` and pipeline tests for each counting rule, including a replay and an `ALREADY_SAVED` retry | R10 |
| `GET /records` order, fields, tenant separation and empty list | R11 |
| Missing one parameter, then both: each named | R12 |
| `PUT` twice then `DELETE` twice: always `204`, and an event for that customer reaches the DLQ only while switched on | R13 |
| `LoadGeneratorTest`: counts, duplicates follow their originals, payloads in order per customer, repeatable with a fixed seed | R14 |
| `events` = 0 and 10,001, `customers` = 0, `duplicatePercent` = 101: each named | R15 |
| `DemoDisabledTest`: with demo tools off, all three `/demo` paths give `404` | R16 |
| Settings from a test configuration reach the pipeline (for example 2 workers and a limit of 5) | R17 |
| `PipelineLifecycleTest`: stopping refuses new events, finishes pending ones, then stops the pools | R18 |
| `EndToEndTest`: real server; switch a customer to always fail, send A1, see it in `/dlq`, switch off, send A2 and A3, replay A1, and read records A2, A3, A1; stats add up | R1, R4, R5, R11, R13, R19 |
| README reviewed against R20's list before handing over | R20 |

**Checking the tests:**
- Let a dead-lettered event leave `inFlight` without being counted anywhere else. The R9 invariant test must fail.
- Replace one counter's atomic increment with a plain read-then-write. The R9 test runs on 4 workers and should fail; if it doesn't fail reliably, that will be reported rather than claimed.

Restore the code after each check and run every test again.

## Not in this stage

Sign-in, per-tenant limits, paging, saving anything to disk, metrics systems such as Prometheus, Docker images, and running several instances. The README explains each of these as a limit or a next step.

## Done when

- Every requirement has a passing test, and every earlier test still passes.
- Both checks above have been run and reported.
- `./mvnw spring-boot:run` starts the app, and the README's example requests have been run against it.
