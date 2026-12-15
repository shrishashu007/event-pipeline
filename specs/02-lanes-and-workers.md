# Spec 02: Lanes and workers

**Status:** Done
**Stage:** 2
**Stories:** US3, US4, and the parts of US1, US2, US5 and US6 that concern accepting and running events
**Diagrams:** D1, D3 (without the retry), D5, D6

## Goal

Accept events and run them on a shared pool of workers, so that each customer's events run one at a time in the order they were accepted, while different customers run in parallel.

## How it fits together

```text
submit(event) → reserve a pending slot → find or create the lane → add under the lane's lock
                                                                    │ first event in the lane?
                                                                    ▼
                                                   worker pool runs the lane's front event
                                                   (no lock held while processing)
                                                                    │
                                     under the lock: remove it; empty? close : back to the pool
```

## Data

| Type | Fields or values | Purpose |
|---|---|---|
| `LaneKey` | `tenantId`, `customerId` | Identifies a lane |
| `SubmitResult` | `ACCEPTED` with its sequence number, or `FULL` | What the sender is told |
| `Outcome` | `SAVED`, `ALREADY_SAVED`, `DUPLICATE`, `TEMPORARY_FAILURE`, `PERMANENT_FAILURE` | How one attempt ended |
| `ProcessingResult` | `outcome`, `reason` | An outcome, with a reason for failures |

## Components

| Component | Job |
|---|---|
| `Lane` | One customer's queue, its `closed` flag and its lock. Knows nothing about threads or the pool |
| `EventPipeline` | Accepts events, keeps the map of open lanes, hands lanes to the pool and runs one event per turn |
| `EventProcessor` | Interface: runs one attempt of one event and returns a `ProcessingResult` |
| `EnrichingEventProcessor` | Looks up the tenant's config, then saves through `EventStore` (stage 1) |
| `TenantDirectory` | Interface: finds a tenant's config, or nothing. `InMemoryTenantDirectory` holds a fixed map |
| `FailedEventHandler` | Interface: receives an event whose attempt failed. Stage 3 replaces this step with retries and the DLQ |

The worker pool is an `ExecutorService` passed in by the caller, so tests choose the number of workers.

## How a lane works

| Step | Under the lane's lock | Outside the lock |
|---|---|---|
| **Add** | If closed, report it. Otherwise give the event the next sequence number and append it. Report whether it was the first event | If first, hand the lane to the pool. If closed, remove that lane from the map and try again with a new one |
| **Run** | Read the front event, leaving it in the queue | Process it |
| **Finish** | Remove the front event. If the queue is empty, set `closed` | If closed, remove the lane from the map. Otherwise hand it back to the pool |

- **The front event stays in the queue while it runs.** A new event therefore never sees an empty queue while the lane is busy, so only a lane's first event hands it to the pool. That is what stops two workers running the same lane.
- **One event per turn.** After each event the lane goes to the back of the pool's line, so a customer with 1,000 events doesn't hold a worker until all of them finish (US4).
- **Removal from the map is conditional:** `remove(key, lane)` removes only that exact lane, never a newer one that replaced it.

## Requirements

| ID | Requirement | Story |
|---|---|---|
| **R1** | `submit` returns `ACCEPTED` without waiting for the event to be processed, even while that customer's previous event is still running | US1-AC1 |
| **R2** | Each accepted event gets a sequence number from one global counter, given out under the lane's lock. For one customer, a later accepted event always has a higher number | US3, DESIGN detail 3 |
| **R3** | One customer's events are processed in the order they were accepted | US3-AC1 |
| **R4** | No two events of one customer are processed at the same time, however many workers are free | US3-AC2 |
| **R5** | Different customers' events can be processed at the same time | US4-AC1 |
| **R6** | A customer with a long queue doesn't make another customer's single event wait for the whole queue | US4-AC3 |
| **R7** | The same `customerId` in two tenants gives two separate lanes | US4-AC4 |
| **R8** | An event added just as its lane closes is still processed, and never alongside another event of that customer | US3-AC4, D6 |
| **R9** | When a customer has no unfinished events, their lane is closed and removed. Their next event starts a new lane | US3-AC5 |
| **R10** | Processing looks up the tenant's config and saves the event with it. The stored record has the tenant config and `attempts` = 1 | US1-AC4 |
| **R11** | A second copy of a stored event finishes as `DUPLICATE`, and the record is unchanged | US2-AC1 |
| **R12** | An event for an unknown tenant finishes as `PERMANENT_FAILURE` with a reason, and is passed to the `FailedEventHandler` | US6-AC2 (in part) |
| **R13** | If processing throws, the attempt counts as a `TEMPORARY_FAILURE`, the event is passed to the `FailedEventHandler`, and the lane goes on to its next event | US5-AC4 (in part) |
| **R14** | When the number of pending events has reached the limit, `submit` returns `FULL` and nothing is queued. Once events finish, `submit` accepts again | US1-AC3, US1-AC5 |

## Design notes

- **The lock.** A `ReentrantLock` per lane, locked and unlocked in `try`/`finally`, so the code shows exactly what is protected. It covers the queue and the `closed` flag only. Processing, handing the lane to the pool and changing the map all happen outside it.
- **Sequence numbers under the lane lock.** Taking the number and appending the event in one locked step means queue order and number order always agree. A closed lane gives out no number, so retrying with a new lane doesn't waste one.
- **Pending limit.** A pending count goes up when an event is accepted and down when it finishes. `submit` reserves a slot first with `incrementAndGet`, and gives it back if that takes the count over the limit. Two senders racing for the last slot can't both get it.
- **Unexpected errors.** The worker catches `Exception` from the processor and from the `FailedEventHandler`, so the "finish" step always runs. A JVM `Error` such as running out of memory isn't caught; the process is unhealthy at that point.
- **Why `FailedEventHandler` exists.** Stage 2 has no retries and no DLQ, but a failed event must still finish and must not be dropped silently. Stage 3 swaps this one step for "retry or move to the DLQ" without changing how lanes work.

## Files

```text
src/main/java/com/engagement/pipeline/
├── lane/        LaneKey, Lane
├── processing/  Outcome, ProcessingResult, EventProcessor, EnrichingEventProcessor,
│                TenantDirectory, InMemoryTenantDirectory
└── EventPipeline, SubmitResult, FailedEventHandler
src/test/java/com/engagement/pipeline/
├── lane/        LaneTest
├── processing/  EnrichingEventProcessorTest
└── EventPipelineTest, EventPipelineConcurrencyTest
```

No new dependencies.

## Tests

| Test | Covers |
|---|---|
| While a processor is held on a latch, `submit` for the same customer returns `ACCEPTED` straight away | R1 |
| Sequence numbers rise in acceptance order for one customer | R2 |
| Many customers, 8 workers, random processing times: every customer's records come back in submission order | R3 |
| A processor that records how many events per customer are running at once never sees more than one | R4 |
| Two customers' processors are each held on a latch, and both are running at the same time | R5 |
| With 1 worker, customer A has 100 queued events, and customer B's single event finishes before A's queue does | R6 |
| `cust-1` in tenants `acme` and `globex` run at the same time | R7 |
| Stress: producers keep adding one event at a time to customers whose lanes keep emptying; every event is processed exactly once, never two at once per customer | R8 |
| After all work finishes, no lanes are open, and a new event for the same customer is still processed | R9 |
| A processed event's record has the tenant config and 1 attempt | R10 |
| Two copies of one event give one record and a `DUPLICATE` outcome | R11 |
| An unknown tenant reaches the handler as `PERMANENT_FAILURE`, and the next event in that lane still runs | R12 |
| A processor that throws: the handler gets `TEMPORARY_FAILURE`, and the next event in that lane still runs | R13 |
| With a limit of 2 and the processor held, the third `submit` gets `FULL`; after releasing it, `submit` accepts again | R14 |
| `LaneTest`: add to an empty lane reports "first", add to a busy lane doesn't, finishing the last event closes the lane, and add to a closed lane is refused | R2, R8, R9 |

Tests wait with latches or for a condition with a time limit, never a fixed sleep.

**Checking the concurrency tests:**
- Hand the lane to the pool on every add, not only the first. The R4 test must fail.
- Check for an empty queue and close the lane in two separate locked steps. The R8 stress test must fail, with an event never processed.

Restore the code after each check and run every test again.

## Not in this stage

Retries and the timer, the DLQ and replay, simulated failures, shutdown, stats counters, HTTP and configuration. Tests create the pool, the tenant directory and the limit directly.

## Done when

- Every requirement has a passing test.
- Both concurrency tests have been shown to fail when the code is broken.
