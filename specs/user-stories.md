# User stories

## Who uses the pipeline

| User | What they do | What they care about |
|---|---|---|
| **Channel system** | Sends events from chat, email or voice | Quick responses, and being able to resend safely |
| **Tenant** | The company whose customers the events belong to | Complete, correctly ordered customer histories |
| **Operator** | Keeps the pipeline healthy | Seeing problems, understanding them and recovering |
| **Reviewer** | Runs the project to see whether it works | Seeing each guarantee for themselves, quickly |

## Terms

| Term | Meaning |
|---|---|
| **Accepted** | The event is in a lane's queue and the sender has been told `202` |
| **In order** | The order in which the pipeline accepted the events, not their `timestamp` |
| **Lane** | The queue for one customer, identified by `tenantId` + `customerId`. It exists only while the customer has unfinished events |
| **Sequence number** | A number given to each event when it is accepted. Later events get higher numbers |
| **Temporary failure** | May succeed if tried again, such as a timeout. Unexpected errors are treated this way too |
| **Permanent failure** | Can never succeed as it is, such as an unknown tenant |
| **Finished** | Stored, ignored as a duplicate, or moved to the DLQ |
| **Duplicate** | An event whose `eventId` is already stored for that tenant from a **different** submission. An event that finds its own record, with the same sequence number, isn't a duplicate |
| **Queued** | Accepted, but its first attempt hasn't started |
| **In-flight** | Being processed, or waiting to retry |
| **Pending** | Queued + in-flight |

## Default settings

All of these can be changed in configuration.

| Setting | Default |
|---|---|
| Worker threads | 4 |
| Maximum pending events | 10,000 |
| Attempts per event | 3 in total |
| Wait before attempts 2 and 3 | 200 ms, then 400 ms, plus up to 20% extra at random |
| Simulated first-attempt failures | 10% of events |
| Throughput window | Last 60 seconds |
| Maximum wait when shutting down | 30 seconds |
| Demo tools (US11) | On |

## Overview

| Story | Summary | Exercise requirement | Diagram | Stage |
|---|---|---|---|---|
| US1 | Submit an event | 1, 2, 3 | D1 | 2, 4 |
| US2 | Resend safely | 4 (idempotency) | D2 | 1 |
| US3 | Keep each customer in order | 3, 5 | D3, D5, D6 | 2, 3 |
| US4 | Isolate customers from each other | 5 | D3, D5 | 2, 3 |
| US5 | Retry temporary failures | 4 (retry) | D3, D4 | 3 |
| US6 | Inspect failed events | 4 (DLQ) | D4 | 3, 4 |
| US7 | Replay a failed event | 4 (DLQ) | D4 | 3, 4 |
| US8 | See live stats | 6 | D1 | 4 |
| US9 | Shut down cleanly | 4 (at-least-once) | – | 3, 4 |
| US10 | View a customer's records | Extra, shows 5 | D1 | 4 |
| US11 | Try it out | 2 (load generator), 4 | – | 4 |

Each acceptance criterion has an ID, such as `US2-AC1`, for specs and tests to refer to. Diagrams are in [diagrams.md](diagrams.md). Stages 1–3 are tested directly against the pipeline, and their HTTP endpoints arrive in stage 4.

---

## US1: Submit an event

> As a channel system, I want to submit an event and get a quick response, so that I'm not kept waiting while it's processed.

**Why it matters.** A chat server can't pause a conversation while we process an event. Accepting an event and processing it are therefore separate steps.

**Example**

```http
POST /events
{
  "eventId": "evt-1001",
  "tenantId": "acme",
  "customerId": "cust-42",
  "channel": "CHAT",
  "payload": "Where is my order?",
  "timestamp": "2026-12-14T10:15:30Z"
}

202 Accepted
{ "eventId": "evt-1001", "status": "ACCEPTED" }
```

If `channel` were `"FAX"`:

```http
400 Bad Request
{ "error": "INVALID_EVENT", "details": [{ "field": "channel", "problem": "must be CHAT, EMAIL or VOICE" }] }
```

**Acceptance criteria**

- **AC1:** Given a valid event, when I send it to `POST /events`, then I get `202` without waiting for it to be processed.
- **AC2:** Given an event with a missing field, blank ID, unknown channel or unreadable timestamp, when I send it, then I get `400` naming every invalid field, and nothing is queued.
- **AC3:** Given the pipeline is at its pending-event limit, when I send an event, then I get `503`, and nothing is queued.
- **AC4:** Given an accepted event for a known tenant, when it is processed, then the stored record has all the original fields, the sequence number and the tenant's configuration.
- **AC5:** Given the pipeline was full, when pending events finish, then new events are accepted again.

**Edge cases**

| Situation | Behaviour |
|---|---|
| Unknown tenant | Gets `202`, then goes to the DLQ (`US6-AC2`). HTTP checks the event's shape; workers look up the tenant |
| Two requests for one customer arrive together | Whichever joins the lane first is first. A sender that needs a fixed order must wait for each `202` before sending the next event |
| `timestamp` is old or in the future | Accepted and stored as it is, because it doesn't affect ordering |
| The sender never receives our `202` | It can resend safely (US2) |

**Not included:** sending events in batches, sign-in, and per-tenant limits. One tenant could therefore use up the whole pending limit.

---

## US2: Resend safely

> As a channel system, I want to safely resend an event if I'm unsure it arrived, so that no duplicate record is created.

**Why it matters.** When a response is lost, the sender can't tell whether the event arrived. Resending is the only safe choice for the sender, so we must make it harmless.

**Example**

| Step | What happens | Records | Duplicates |
|---|---|---|---|
| 1 | `evt-1001` is sent and accepted, but the `202` is lost | 0 | 0 |
| 2 | `evt-1001` is processed and stored | 1 | 0 |
| 3 | The sender times out and resends `evt-1001`, which is accepted | 1 | 0 |
| 4 | The second copy is processed and found to be a duplicate | 1 | 1 |

**Acceptance criteria**

- **AC1:** Given an event is already stored, when I send it again, then I still get `202`, only one record exists, and the duplicate count goes up by one.
- **AC2:** Given many copies of one event are saved at the same moment, when all have finished, then exactly one record exists, and exactly one save reports that it created the record.
- **AC3:** Given two tenants use the same `eventId`, when both events are processed, then each tenant has its own record.
- **AC4:** Given an `eventId` is reused with different content, when it is processed, then the first stored record is kept unchanged.

**Edge cases**

| Situation | Behaviour |
|---|---|
| The second copy arrives while the first is queued or retrying | Both are accepted. The second waits its turn in the lane, then counts as a duplicate if the first was stored |
| An `eventId` is reused for two customers | The copies are in different lanes and may be saved at the same moment. The atomic save still lets only one through |
| The first copy is in the DLQ and a new copy is sent | The new copy is processed normally, because nothing is stored yet |

**Not included:** telling the sender that an event is a duplicate, since we only find out during processing. Duplicates are also not recognised after a restart, because the store is in memory.

---

## US3: Keep each customer in order

> As a tenant, I want each customer's events processed in order, so that their history makes sense.

**Why it matters.** "Conversation ended" must not be handled before "customer sent message". This is the heart of the exercise.

**Example.** Customer A sends A1, A2 and A3. Four workers are free, and A1 fails once.

| Without lanes | With lanes |
|---|---|
| Three workers take A1, A2 and A3 together | One worker takes A1, while A2 and A3 wait |
| A1 fails, and A2 and A3 finish | A1 fails and stays at the front |
| A1 is retried last: **A2, A3, A1** | A1 is retried, then the rest run: **A1, A2, A3** |

**Acceptance criteria**

- **AC1:** Given A1, A2 and A3 are accepted in that order for one customer, when they are processed, then they run in that order.
- **AC2:** Given many workers are free, when one customer has several events, then no two of them are processed at the same time.
- **AC3:** Given A1 is waiting to retry, when A2 is queued behind it, then A2 doesn't start until A1 succeeds or goes to the DLQ.
- **AC4:** Given a worker is finishing the last event in a lane, when a new event arrives at that moment, then it is still processed, and never alongside another of that customer's events.
- **AC5:** Given all of a customer's events have finished, when the last one finishes, then the lane is closed and removed, and the customer's next event starts a new lane.

**Edge cases**

| Situation | Behaviour |
|---|---|
| Timestamps disagree with arrival order | Arrival order is used |
| A new event arrives exactly as the lane closes | It joins the lane just before it closes, or starts a new one. D6 shows both |
| One customer uses several channels | All their events share one lane, so chat, email and voice stay in order together |
| An event goes to the DLQ | The lane continues, so a replayed event runs out of its original order (US7) |

**Not included:** ordering between different customers, sorting by `timestamp`, and stopping a lane after a DLQ event.

---

## US4: Isolate customers from each other

> As a tenant, I want one customer's problem not to delay my other customers.

**Why it matters.** A single failing or very busy customer shouldn't slow down everyone else. This is why we use one lane per customer instead of a few shared queues.

**Example.** There is **one** worker, each attempt takes 50 ms, and A1 fails once. Random extra waiting is left out.

| Time | Worker | Lane A | Lane B |
|---|---|---|---|
| 0 ms | A1, attempt 1 | Processing | B1 queued |
| 50 ms | B1 | A1 waiting 200 ms, A2 behind it | Processing |
| 100 ms | Free | Still waiting | Finished |
| 250 ms | A1, attempt 2 | Processing | – |
| 300 ms | A2 | Processing | – |

If the worker slept during A1's wait, B1 would start at 350 ms at the latest instead of 50 ms.

**Acceptance criteria**

- **AC1:** Given at least two workers, when customers A and B both have events, then they can be processed at the same time.
- **AC2:** Given only one worker and customer A is waiting to retry, when customer B has an event, then B is processed during A's wait.
- **AC3:** Given customer A has a long queue, when customer B sends one event, then B doesn't have to wait for A's whole queue to finish.
- **AC4:** Given two tenants use the same `customerId`, when both have events, then each has its own lane.

**Edge cases**

| Situation | Behaviour |
|---|---|
| One customer has 1,000 events | The lane goes to the back of the line after each event, so ready lanes take turns |
| More lanes are ready than there are workers | Lanes wait for a free worker. Isolation removes unfair delays, not a shortage of capacity |
| One event takes a very long time | It holds one worker and its own lane, and the other workers carry on |

**Not included:** priority customers and time limits on processing. If as many events hang as there are workers, the whole pipeline stops.

---

## US5: Retry temporary failures

> As a tenant, I want temporary failures retried automatically, so that events aren't lost to a brief glitch.

**Why it matters.** Most glitches pass within moments. Waiting longer each time gives a struggling system room to recover, and the random extra stops many events from retrying at the same instant.

**Example**

| Attempt | Starts | If it succeeds | If it fails |
|---|---|---|---|
| 1 | Immediately | Stored | Wait about 200 ms |
| 2 | After the first wait | Stored, 1 retry counted | Wait about 400 ms |
| 3 | After the second wait | Stored, 2 retries counted | Moved to the DLQ |

**Acceptance criteria**

- **AC1:** Given an event fails on its first attempt, when the second attempt succeeds, then one record is stored and the retry count goes up by one.
- **AC2:** Given an event keeps failing, when it is retried, then the wait grows each time (about 200 ms, then 400 ms).
- **AC3:** Given an event keeps failing, when its third attempt fails, then there is no fourth attempt.
- **AC4:** Given processing throws an unexpected error, when it is handled, then it counts as a failed attempt and the lane doesn't get stuck.
- **AC5:** Given the failure simulator is at its default setting, when many events are processed, then about 10% fail on their first attempt, and all of those succeed on their second.
- **AC6:** Given an event was stored but an error follows before it leaves its lane, when it runs again, then there is still one record, and it counts once as processed and not as a duplicate.

**Edge cases**

| Situation | Behaviour |
|---|---|
| The save works, but an error follows before the event leaves its lane | The event runs again and finds its own record, recognised by the sequence number (`AC6`) |
| Permanent failure | Not retried, because waiting can't help (`US6-AC2`) |
| Many customers are waiting to retry | None of them uses a worker, but all of them count as pending |

**Not included:** different retry settings per tenant or channel, and pausing all retries when a shared system is down.

---

## US6: Inspect failed events

> As an operator, I want to see events that kept failing, and why, so that I can fix the cause.

**Why it matters.** Giving up on an event is acceptable only if someone can find out about it. The DLQ makes sure an event is never dropped silently.

**Example**

```http
GET /dlq

200 OK
[
  {
    "id": "dlq-7",
    "event": { "eventId": "evt-1001", "tenantId": "acme", "customerId": "cust-42", "...": "..." },
    "sequence": 318,
    "reason": "Simulated timeout while loading tenant config",
    "failureType": "TEMPORARY",
    "attempts": 3,
    "failedAt": "2026-12-14T10:15:31Z"
  }
]
```

`failureType` tells the operator what to do next. `TEMPORARY` means replaying may be enough. `PERMANENT` means something must be fixed first.

**Acceptance criteria**

- **AC1:** Given an event has failed 3 times, when I call `GET /dlq`, then I see the event, the reason, the failure type, the number of attempts and the time it failed.
- **AC2:** Given an event can never succeed, such as one for an unknown tenant, when it is processed, then it goes to the DLQ after one attempt.
- **AC3:** Given A1 went to the DLQ, when A2 is next in the lane, then A2 is processed without waiting for A1 to be replayed.
- **AC4:** Given no events have failed, when I call `GET /dlq`, then I get `200` with an empty list.

**Edge cases**

| Situation | Behaviour |
|---|---|
| Two copies of one event both fail | Two entries, each with its own `id` |
| Several events from one customer fail | One entry each, listed oldest failure first |
| The process restarts | The DLQ is lost, because it is in memory |

**Not included:** alerts, deleting entries, filtering, paging and a size limit. Without a limit, a long outage could fill memory.

---

## US7: Replay a failed event

> As an operator, I want to replay a failed event after a fix, so that the customer's history is complete.

**Why it matters.** Seeing a failed event is only half the job. Replay recovers it without asking the sender to send it again.

**Example.** This continues the US6 example. A1 (`evt-1001`), A2 and A3 have sequence numbers 318, 319 and 320. A1 goes to the DLQ, and A2 and A3 are stored.

```http
POST /dlq/dlq-7/replay

202 Accepted
{ "eventId": "evt-1001", "status": "REPLAYED" }
```

| Processed | Event | Sequence number |
|---|---|---|
| 1st | A2 | 319 |
| 2nd | A3 | 320 |
| 3rd | A1 (replayed) | **318** |

A1's lower number shows that it ran late. Sorting the records by sequence number gives the original order.

**Acceptance criteria**

- **AC1:** Given an event is in the DLQ, when I replay it, then I get `202`, and it leaves the DLQ and joins the back of its lane with fresh attempts.
- **AC2:** Given a replayed event succeeds, when I look at its record, then it has its original sequence number, which shows that it ran late.
- **AC3:** Given two replay requests for the same entry, when both arrive, then the event is queued once, and the other request gets `404`.
- **AC4:** Given a replayed event fails 3 more times, when the last attempt fails, then it returns to the DLQ.
- **AC5:** Given the pipeline is at its pending-event limit, when I replay an event, then I get `503`, and the event stays in the DLQ.
- **AC6:** Given an unknown DLQ `id`, when I replay it, then I get `404`.

**Edge cases**

| Situation | Behaviour |
|---|---|
| The sender already resent the event and it was stored | The replay counts as a duplicate, and there is still one record |
| The customer has new events queued | The replayed event waits behind them |
| The customer's lane has closed | A new lane is created |
| A permanent failure is replayed before it is fixed | It returns to the DLQ after one attempt |

**Not included:** replaying everything at once, editing an event before replay, and putting it back in its original position.

---

## US8: See live stats

> As an operator, I want live stats, so that I can spot problems early.

**Why it matters.** Each number should point to a problem: a growing queue means too little capacity, rising retries mean an unstable dependency, and a growing DLQ means something needs fixing.

**Example**

```http
GET /stats

200 OK
{
  "accepted": 1250,
  "processed": 1200,
  "duplicates": 15,
  "queued": 22,
  "inFlight": 8,
  "retried": 124,
  "deadLettered": 6,
  "dlqSize": 5,
  "throughputPerSecond": { "CHAT": 12.4, "EMAIL": 5.1, "VOICE": 2.5 }
}
```

| Number | Meaning |
|---|---|
| `accepted` | Events accepted from senders. Replays aren't counted again |
| `processed` | Events that finished by being stored, each counted once |
| `duplicates` | Events that finished by being ignored as duplicates |
| `queued`, `inFlight` | As defined in [Terms](#terms) |
| `retried` | Retry attempts, so one event can add up to 2 each time it is submitted or replayed |
| `deadLettered` | Times an event has ever moved to the DLQ. Never goes down |
| `dlqSize` | Events in the DLQ now. Goes down on replay |
| `throughputPerSecond` | New records stored per second over the last 60 seconds |

**The numbers must add up.** When nothing is changing:

```text
accepted = processed + duplicates + queued + inFlight + dlqSize
1250     = 1200      + 15         + 22     + 8        + 5
```

If they don't, an event has been lost or counted twice. This makes it a strong check at the end of every load test.

**Acceptance criteria**

- **AC1:** Given events have been processed, when I call `GET /stats`, then I see every number in the table above.
- **AC2:** Given events from several channels, when I call `GET /stats`, then I see throughput for each channel separately, with zero for a channel that has none.
- **AC3:** Given no new events are arriving and all work is finished, when I call `GET /stats`, then queued and in-flight are both zero.
- **AC4:** Given a load test with duplicates, retries and DLQ events has finished, when I read the stats, then the numbers add up as shown above.

**Edge cases**

| Situation | Behaviour |
|---|---|
| Stats are read while events are moving | Numbers may disagree briefly, because we don't pause the pipeline to count |
| The pipeline has run for less than 60 seconds | Throughput is averaged over the time it has been running |
| The process restarts | All counts return to zero |

**Not included:** history, charts, per-tenant numbers and processing times.

---

## US9: Shut down cleanly

> As an operator, I want the pipeline to finish its work before it stops, so that a routine restart doesn't lose events.

**Why it matters.** Everything is in memory, so stopping at once would lose events we have already answered with `202`. A crash will still lose them, but a planned restart shouldn't.

**Example.** The operator stops the app while 20 events are pending.

| Step | What happens |
|---|---|
| 1 | New events and replays get `503` |
| 2 | Workers keep going, and waiting retries still run |
| 3 | All 20 events finish, and the app stops without using the full 30 seconds |

**Acceptance criteria**

- **AC1:** Given shutdown has started, when I send an event or replay one, then I get `503`.
- **AC2:** Given events are pending, when shutdown starts, then they are finished in the usual order, including retries, as long as the time limit isn't reached.
- **AC3:** Given events are still pending at the time limit, when the app stops, then the `tenantId` and `eventId` of each unfinished event are logged.

**Edge cases**

| Situation | Behaviour |
|---|---|
| An event hangs during shutdown | The app stops at the time limit and logs that event as unfinished |
| The DLQ isn't empty | Its entries are lost. They are logged too, so that an operator can follow up |
| The process crashes or is killed | Nothing is finished or logged. Surviving this needs durable storage, such as Kafka |

**Not included:** saving unfinished events to disk and loading them on the next start.

---

## US10: View a customer's records

> As an operator, I want to see a customer's stored records in the order they were processed, so that I can confirm nothing is missing or out of order.

**Why it matters.** Ordering is the heart of the exercise, and without this nobody can see it working outside the tests.

**Example.** This continues the US7 example, where A1 was replayed after A2 and A3.

```http
GET /records?tenantId=acme&customerId=cust-42

200 OK
[
  { "processedNumber": 902, "sequence": 319, "eventId": "evt-1002", "attempts": 1, "...": "..." },
  { "processedNumber": 903, "sequence": 320, "eventId": "evt-1003", "attempts": 1, "...": "..." },
  { "processedNumber": 977, "sequence": 318, "eventId": "evt-1001", "attempts": 1, "...": "..." }
]
```

| Field | Meaning |
|---|---|
| `processedNumber` | The order in which records were stored |
| `sequence` | The order in which events were accepted |
| `attempts` | Attempts used, counted afresh after a replay |

If nothing was replayed, `sequence` goes up from one record to the next. A drop, like 320 to 318 here, shows a replayed event.

**Acceptance criteria**

- **AC1:** Given a customer has records, when I request them, then I get that customer's records only, sorted by `processedNumber`.
- **AC2:** Given none of a customer's events were replayed, when I view their records, then `sequence` always goes up.
- **AC3:** Given two tenants use the same `customerId`, when I request one tenant's records, then I never see the other tenant's.
- **AC4:** Given a customer has no records, when I request them, then I get `200` with an empty list.
- **AC5:** Given `tenantId` or `customerId` is missing, when I request records, then I get `400` naming the missing field.

**Edge cases**

| Situation | Behaviour |
|---|---|
| An event was sent twice | It appears once |
| An event is still queued, retrying or in the DLQ | It doesn't appear |

**Not included:** paging, searching and sign-in. Anyone who can reach the API can read any tenant's records, so a real system would take the tenant from the caller's login.

---

## US11: Try it out

> As a reviewer, I want to create traffic and cause failures on demand, so that I can see the guarantees working within a few minutes.

**Why it matters.** Simulated failures normally succeed on their second attempt, so without help nothing would reach the DLQ. Sending hundreds of events by hand isn't practical either.

**The two tools**

| Tool | Request | Response |
|---|---|---|
| Make a customer always fail | `PUT /demo/failing-customers/{tenantId}/{customerId}` | `204` |
| Stop making them fail | `DELETE /demo/failing-customers/{tenantId}/{customerId}` | `204` |
| Generate traffic | `POST /demo/load` | `200` with the number accepted and rejected |

**Example 1: fail, fix and replay**

| Step | Action | What the reviewer sees |
|---|---|---|
| 1 | Make `cust-42` always fail, then send A1 | A1 is in `GET /dlq` after 3 attempts |
| 2 | Stop making `cust-42` fail, then send A2 and A3 | Both are in `GET /records` |
| 3 | Replay A1 | The records are A2, A3, A1, and the DLQ is empty |

**Example 2: traffic**

```http
POST /demo/load
{ "events": 1000, "customers": 50, "duplicatePercent": 5 }

200 OK
{ "accepted": 1050, "rejected": 0 }
```

Once the work has finished, `GET /stats` shows 1,050 more accepted, 1,000 more processed, 50 more duplicates and roughly 105 more retries.

**Acceptance criteria**

- **AC1:** Given a customer is set to always fail, when one of their events is processed, then every attempt fails as a temporary failure, and the event reaches the DLQ after 3 attempts.
- **AC2:** Given a customer is set to always fail, when other customers have events, then theirs are processed normally.
- **AC3:** Given a customer is no longer set to fail, when their event is tried again or replayed, then the switch no longer affects it.
- **AC4:** Given a load request, when it runs, then it submits the requested number of unique events plus the requested percentage of duplicates, spread across the customers.
- **AC5:** Given generated events have been processed, when I view a customer's records, then their numbered payloads are in order.
- **AC6:** Given demo tools are turned off in configuration, when I call a `/demo` endpoint, then I get `404`.

**Edge cases**

| Situation | Behaviour |
|---|---|
| The customer is fixed while an event is waiting to retry | The next attempt can succeed, because the switch is checked on every attempt |
| The same switch request is sent twice | The second changes nothing and still gets `204` |
| The load reaches the pending-event limit | The remaining events may be rejected, and the response counts them |
| More than 10,000 events, or other invalid numbers | `400` naming the problem |

**Not included:** generating traffic at a steady rate, and sign-in. Demo tools must be turned off in production.

---

## Explained, not built

The README will cover these limits and what we'd do about them in production.

| Limit | What can happen now | In production |
|---|---|---|
| **An event hangs** | It holds one worker and its lane. If every worker hangs, the pipeline stops | Set time limits on each database or API call, so the attempt itself ends. Simply starting a retry while the old attempt may still be running would break ordering |
| **One tenant sends too much** | It can fill the pending limit, and every tenant gets `503` | A pending limit per tenant, returning `429` to that tenant only |
| **The DLQ keeps growing** | It can fill memory during a long outage | Durable storage, an alert on its size and a limit on how long entries are kept |
| **The process crashes** | Everything in memory is lost | A durable log such as Kafka |
| **Several copies of the app run** | Ordering and duplicate checks break, because lanes and records aren't shared | Send each customer to one instance and share a database. See D7 in [diagrams.md](diagrams.md) |

---

## Choices that go beyond the exercise's wording

The README must explain these.

| Exercise | Our choice | Why |
|---|---|---|
| "Dead-letter queue after 3 failed attempts" | Permanent failures go to the DLQ after one attempt (`US6-AC2`) | Retrying can't help and would hold up the customer's lane |
| Order for the same `customerId` | Order for the same `tenantId` + `customerId` (`US4-AC4`) | Two tenants may use the same customer ID |
| Duplicate `eventId`s | Duplicates are checked per tenant (`US2-AC3`) | One tenant's IDs must not block another tenant's events |
| Events processed in order | A replayed event runs late (`US7-AC2`) | One bad event shouldn't block a customer indefinitely |
| Endpoints for events, the DLQ and stats | Extra endpoints for records and demos (US10, US11) | Reviewers can see the guarantees working without reading the tests |
