# Spec 03: Retries, DLQ, replay and clean shutdown

**Status:** Done
**Stage:** 3
**Stories:** US5, US6, US7, US9, the pipeline parts of US11 (AC1–AC3), and US3-AC3 and US4-AC2, which need retries to test
**Diagrams:** D3, D4, D5

## Goal

A failed event is tried again after a growing wait, without holding a worker or letting the customer's next event jump ahead. An event that can't succeed goes to the DLQ, its lane carries on, and an operator can replay it. A planned shutdown finishes the work already accepted.

## How it fits together

```text
runFront(lane) ── attempt n ──► success / duplicate ─────────────► finish the event
                       │
                       ├─ temporary failure, n < 3 ──► timer (~200 ms, ~400 ms) ──► lane back to the pool
                       │                                (the event stays at the front, no worker is used)
                       │
                       └─ permanent failure, or n = 3 ──► DLQ entry ──► finish the event, the lane carries on

replay(id) ── take the entry out of the DLQ ──► back of its lane, original sequence number, attempts start at 1
```

## Changes to stage 2

| Change | Why |
|---|---|
| `FailedEventHandler` is removed. The pipeline sends final failures to the `DeadLetterQueue` | This is the swap agreed in spec 02. Retrying needs the lane, so the decision belongs in the pipeline |
| `Lane` counts attempts for its front event | The attempt number must survive the wait between attempts |
| `Lane` can take an already-numbered event | A replayed event keeps its original sequence number |
| `Lane` can list its unfinished events | Shutdown must report them |
| `SubmitResult` gains `SHUTTING_DOWN` | US9-AC1 |
| `EventPipeline`'s constructor takes a retry policy, a timer, the DLQ and a clock | All time and randomness are passed in, so tests control them |
| The stage 2 tests for R12 and R13 check the DLQ instead of the handler | Same requirements, new place for failures. The other stage 2 tests only change how the pipeline is built |

## Data

| Type | Fields or values | Purpose |
|---|---|---|
| `FailureType` | `TEMPORARY`, `PERMANENT` | Tells the operator whether a replay alone may work |
| `DeadLetter` | `id` (e.g. `dlq-7`), `event` (with its sequence number), `reason`, `failureType`, `attempts`, `failedAt` | One DLQ entry |
| `ReplayResult` | `REPLAYED`, `NOT_FOUND`, `FULL`, `SHUTTING_DOWN` | What the operator is told |
| `ShutdownReport` | `completed`, `unfinished` (events), `deadLetters` | What happened when the pipeline stopped |

## Components

| Component | Job |
|---|---|
| `RetryPolicy` | 3 attempts in total. The wait before attempt *n* is 200 ms × 2^(n−2), plus up to 20% extra from a random source that is passed in |
| `RetryTimer` | Interface: run a task after a wait. `ScheduledRetryTimer` uses a `ScheduledExecutorService`. Tests use a manual timer that runs waiting tasks when told to |
| `DeadLetterQueue` | Holds entries in order of failure. `take(id)` removes an entry in one atomic step |
| `FailureSimulator` | Wraps an `EventProcessor`. Fails about 10% of first attempts as temporary failures, and fails every attempt for customers switched on as "always fail". The random source is passed in |
| `EventPipeline` | Decides between retry, DLQ and finish after each attempt; adds `replay(id)` and `shutdown(timeout)` |

The pipeline still doesn't own its thread pools. `shutdown` stops new work and waits; whoever created the pools stops them afterwards (stage 4 wiring).

## How a retry works

1. The worker takes the front event and its next attempt number from the lane, under the lane's lock.
2. It processes the event with no lock held.
3. On a temporary failure with attempts left, it asks the timer to hand the lane back to the pool after the wait, then returns. The event stays at the front and the lane stays open, so a new event for this customer is only queued behind it (D5 "Waiting").
4. When the wait is over, the timer's thread only hands the lane to the pool. It never processes anything itself.

No worker sleeps, so other customers' events run during the wait (D3).

## Requirements

| ID | Requirement | Story |
|---|---|---|
| **R1** | An event that fails temporarily is tried again, up to 3 attempts in total. If attempt 2 succeeds, there is one record with `attempts` = 2 | US5-AC1 |
| **R2** | The wait before attempt 2 is 200 ms and before attempt 3 is 400 ms, each plus between 0% and 20% extra | US5-AC2 |
| **R3** | After a third temporary failure there is no fourth attempt. The event goes to the DLQ as `TEMPORARY` with 3 attempts | US5-AC3, US6-AC1 |
| **R4** | While an event waits to retry, its customer's next event doesn't start, and no worker is used: with one worker, another customer's event is processed during the wait | US3-AC3, US4-AC2, D3 |
| **R5** | An exception thrown by processing is a temporary failure and is retried like any other | US5-AC4 |
| **R6** | If an event was saved but its attempt then failed, the retry finds its own record: there is one record and the result is `ALREADY_SAVED`, not `DUPLICATE` | US5-AC6 |
| **R7** | By default the simulator fails about 10% of events on their first attempt, and those events succeed on their second | US5-AC5 |
| **R8** | For a customer switched to "always fail", every attempt fails temporarily and the event reaches the DLQ after 3 attempts. Other customers are unaffected. Once switched off, the next attempt can succeed | US11-AC1, AC2, AC3 |
| **R9** | A permanent failure goes to the DLQ after one attempt, as `PERMANENT` | US6-AC2 |
| **R10** | A DLQ entry has the event, its sequence number, the reason, the failure type, the attempts and the time it failed. Entries are listed oldest first, and an empty DLQ gives an empty list | US6-AC1, AC4 |
| **R11** | Once an event has gone to the DLQ, the next event in its lane runs without waiting for a replay | US6-AC3 |
| **R12** | Replaying an entry removes it from the DLQ and adds the event to the back of its lane with fresh attempts. Its record keeps the original sequence number | US7-AC1, AC2 |
| **R13** | Of two replays of the same entry, even at the same moment, exactly one gets `REPLAYED`. The other, and any unknown id, gets `NOT_FOUND` | US7-AC3, AC6 |
| **R14** | A replayed event that fails 3 more times returns to the DLQ as a new entry | US7-AC4 |
| **R15** | At the pending limit, a replay gets `FULL`, and the entry stays in the DLQ | US7-AC5 |
| **R16** | Once shutdown has started, `submit` and `replay` get `SHUTTING_DOWN` | US9-AC1 |
| **R17** | Shutdown waits for pending events to finish, including ones waiting to retry, in their usual order. It returns as soon as they have finished | US9-AC2 |
| **R18** | If events are still pending at the time limit, shutdown returns and logs each one's `tenantId` and `eventId`. It also logs the DLQ entries that will be lost | US9-AC3 |

## Design notes

- **Attempts live in the lane.** The lane keeps the attempt count of its front event, and resets it when the event finishes. Only one worker or timer task owns a lane at a time, and the count is read and changed under the lane's lock.
- **Pending includes waiting retries.** The pending count only goes down when an event finishes, so an event waiting to retry still counts. That is also what lets shutdown wait for retries.
- **Replay order of checks:** refuse if shutting down; reserve a pending slot (refuse with `FULL` if none); then `take(id)` from the DLQ. If the entry is gone, give the slot back and answer `NOT_FOUND`. Reserving first means a `FULL` answer never removes the entry.
- **The DLQ is a `ConcurrentSkipListMap`** keyed by a rising number, so entries come out oldest first, and `remove(id)` lets only one of two simultaneous replays take an entry.
- **Shutdown and late senders.** `submit` reserves its pending slot *before* checking whether shutdown has started, and gives it back if so. Shutdown sets its flag, then waits for pending to reach zero. So once shutdown has seen zero, no sender can still slip an event in.
- **Waiting for shutdown.** The pipeline signals a condition whenever pending reaches zero, so shutdown waits on it with a time limit rather than checking in a loop.
- **Simulated failures happen before processing**, so a simulated failure never leaves a half-saved event. R6 is tested with a test processor that saves and then throws.
- **Randomness and time are passed in:** the jitter and the simulator take a `RandomGenerator`, and `failedAt` comes from a `Clock`. Tests use fixed seeds and a fixed clock.

## Files

```text
src/main/java/com/engagement/pipeline/
├── lane/        Lane (changed)
├── processing/  FailureSimulator
├── retry/       RetryPolicy, RetryTimer, ScheduledRetryTimer
├── dlq/         FailureType, DeadLetter, DeadLetterQueue
└── EventPipeline (changed), SubmitResult (changed), ReplayResult, ShutdownReport
    FailedEventHandler (removed)
src/test/java/com/engagement/pipeline/
├── lane/        LaneTest (extended)
├── processing/  FailureSimulatorTest
├── retry/       RetryPolicyTest, ManualRetryTimer (test helper)
├── dlq/         DeadLetterQueueTest
└── EventPipelineTest (adjusted), RetryAndDlqTest, ReplayTest, ShutdownTest
```

No new dependencies.

## Tests

| Test | Covers |
|---|---|
| A processor that fails once, then succeeds: one record with 2 attempts, nothing in the DLQ | R1 |
| `RetryPolicy` with the random source fixed at its lowest and highest values: waits of 200–240 ms and 400–480 ms, and no wait after attempt 3 | R2 |
| A processor that always fails temporarily: exactly 3 attempts, then one `TEMPORARY` DLQ entry with 3 attempts | R3 |
| One worker and a manual timer: A1 fails, B1 runs and finishes while A1 waits, A2 hasn't started; after the timer fires, A1 then A2 run | R4 |
| A processor that throws once: retried, then stored | R5 |
| A test processor that saves and then throws on its first attempt: the retry gives `ALREADY_SAVED` and there is one record | R6 |
| 10,000 events through the simulator with a fixed seed: 9–11% fail first time, all of those succeed on attempt 2 | R7 |
| Switch a customer on: their event reaches the DLQ after 3 attempts while another customer's events are stored. Switch off during the wait: the next attempt succeeds | R8 |
| Unknown tenant: one attempt, one `PERMANENT` DLQ entry | R9 |
| DLQ entries have every field, with `failedAt` from a fixed clock, listed oldest first; empty DLQ is an empty list | R10 |
| A1 always fails, A2 and A3 don't: A2 and A3 are stored while A1 is in the DLQ | R11 |
| Continue that example: replay A1, and the records are A2, A3, A1 with A1's original sequence number and 1 attempt | R12 |
| 16 threads replay the same entry at once: one `REPLAYED`, 15 `NOT_FOUND`, event processed once. An unknown id gives `NOT_FOUND` | R13 |
| A replayed event that still always fails: a second DLQ entry with a new id | R14 |
| At the pending limit, replay gets `FULL`, and the entry is still listed | R15 |
| After shutdown starts, `submit` and `replay` get `SHUTTING_DOWN` | R16 |
| Pending events, one of them waiting to retry, all finish before shutdown returns, and it returns well before the time limit | R17 |
| A processor held on a latch past a short time limit: shutdown returns, reports that event as unfinished, and reports the DLQ entries | R18 |

Tests wait with latches, the manual timer, or for a condition with a time limit, never a fixed sleep.

**Checking the concurrency tests:**
- Let a replay check that the entry exists and then remove it in a separate step. The R13 test must fail, with the event replayed more than once.
- Let the worker sleep through the wait instead of using the timer. The R4 test must fail, because B1 can't run while A1 waits.

Restore the code after each check and run every test again.

## Not in this stage

HTTP endpoints for the DLQ, replay and the demo switch, stats counters such as `retried` and `deadLettered`, configuration files and the Spring wiring that stops the pools. All of these are stage 4.

## Done when

- Every requirement has a passing test.
- Both concurrency tests have been shown to fail when the code is broken.
- All stage 1 and stage 2 tests still pass.
