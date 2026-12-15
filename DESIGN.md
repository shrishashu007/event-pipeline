# Event pipeline: design summary

Alternative 2. Core in plain Java, with a thin Spring Boot layer for HTTP, config and startup/shutdown.

## Flow

```text
POST /events → Lane (one per customer) → Worker pool → validate → enrich → EventStore
                        ↑                     |
                        |                     ├─ transient failure → timer → same lane resumes
                        └──── replay ──── DLQ ←┘ after 3 failed attempts
```

## Agreed decisions

| # | Decision | Why | Cost |
|---|---|---|---|
| 1 | One lane per customer, not fixed partitions | A failing customer delays only themselves | Trickier locking, especially when an empty lane closes |
| 2 | "In order" means the order we accept events | Channel clocks disagree; late events can't be ruled out | Events that reach us late stay late |
| 3 | After an event goes to the DLQ, its lane continues | Records are independent, so a gap is incomplete, not wrong | A replayed event runs out of its original order |
| 4 | In-memory store behind an `EventStore` interface | H2 alone wouldn't make the queues crash-safe | Everything is lost on restart |

## How a lane works

A lane has a queue, a `closed` flag and a lock. It exists only while its customer has unfinished events.

- **Add:** find or create the customer's lane. Under its lock, append the event. If it is the lane's first event, give the lane to the pool. If the lane is already closed, start again with a new one.
- **Process:** the worker handles the front event **without** holding the lock.
- **Finish:** under the lock, remove the event. If the queue is empty, close the lane and remove it; otherwise give the lane back to the pool.
- **Retry:** the event stays at the front and the lane stays open. A timer gives the lane back to the pool after the backoff.

Checking for an empty queue and closing the lane must happen under the same lock. Otherwise a new event can be stranded (a lost wakeup, shown in D6).

## Agreed details

Exact behaviour is in [specs/user-stories.md](specs/user-stories.md), with diagrams in [specs/diagrams.md](specs/diagrams.md).

1. **Lane key is `tenantId + customerId`**, because two tenants may use the same customer ID.
2. **Duplicate key is `tenantId + eventId`**, checked with one atomic `putIfAbsent` in the store.
3. **A sequence number** is assigned under the lane lock from one global counter, so it matches queue order and shows when a replayed event ran late. It also tells an event's own record apart from a duplicate.
4. **3 attempts in total**, with waits of about 200 ms and 400 ms plus a little randomness.
5. **Permanent failures skip retries.** Malformed requests get a `400`. An event that can never succeed, such as one for an unknown tenant, goes straight to the DLQ.
6. **Failures are simulated by a replaceable component.** About 10% of events fail on their first attempt. Those succeed on retry, so a demo switch can make a chosen customer always fail until it is turned off.
7. **There is a limit on pending events.** Above it, `POST /events` returns `503` instead of running out of memory.
8. **A lane closes as soon as it is empty.** New lanes are cheap, and this avoids a cleanup timer.
9. **Demo tools can be turned off in configuration.** They must be off in production.

## API

| Endpoint | Result |
|---|---|
| `POST /events` | `202` accepted, `400` invalid, `503` full or shutting down |
| `GET /dlq` | Failed events with reason, failure type, attempts and time |
| `POST /dlq/{id}/replay` | `202` moved to the back of its lane with fresh attempts, `404` unknown or already replayed, `503` full or shutting down |
| `GET /stats` | Accepted, processed, duplicates, queued, in-flight, retried, dead-lettered, DLQ size, per-channel throughput |
| `GET /records?tenantId=&customerId=` | One customer's records in the order they were processed |
| `PUT` or `DELETE /demo/failing-customers/{tenantId}/{customerId}` | `204`, makes a customer always fail or stops it |
| `POST /demo/load` | `200` with the number of generated events accepted and rejected |

## Failure scenarios

| Scenario | What happens |
|---|---|
| Two copies of an event arrive at once | Only one `putIfAbsent` succeeds; the other counts as a duplicate |
| Unexpected exception in a worker | Caught and treated as a failed attempt, so the lane can't get stuck |
| Failure after storing but before removal from the lane | The event runs again, finds its own record and counts once as processed |
| Same DLQ entry replayed twice | Only the first request can remove the entry |
| Normal shutdown | Stop accepting events, then give the workers up to 30 seconds to finish, and log anything left |
| Process crash | Queued events are lost, even those that got a `202`. Fixing this needs a durable log such as Kafka |
| Processing hangs | It holds one worker and its lane. Not handled; real I/O would need its own time limits |
| Several copies of the app run | Ordering and duplicate checks break. Not handled; D7 shows the production design |

At-least-once delivery therefore holds only while the process is running.

## Mapping to Kafka

| Here | Kafka | Difference |
|---|---|---|
| Lane | Partition, keyed by customer | A partition holds many customers, so one retry can delay others |
| Worker pool | Consumer group | No rebalancing, because there is one process |
| Removing an event after storing it | Offset commit | Nothing is saved to disk, so there is no recovery after a crash |
| DLQ | Dead-letter topic | In memory only |

## Tests that matter

1. Events for each customer are processed in order, with many customers, many threads and random failures.
2. While one customer is retrying, another customer's events still complete.
3. Many simultaneous copies of one event create one record.
4. An event that always fails reaches the DLQ after exactly 3 attempts, and its lane continues.
5. Replay works, and replaying twice runs the event once.
6. No event is stranded when producers add events while lanes are closing.
7. After a load test with duplicates, retries and DLQ events, the stats add up.
8. Shutdown finishes pending events.
9. One end-to-end test through HTTP.

## Build stages

1. Event model, store and duplicate handling
2. Lanes and workers
3. Retries, DLQ, replay and clean shutdown
4. HTTP endpoints, stats and README
