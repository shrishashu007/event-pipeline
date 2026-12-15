# Diagrams

Story IDs refer to [user-stories.md](user-stories.md). **D3 and D5 show the core of the design.**

## D1: The whole system

Covers US1 to US8 and US10. US9 (shutdown) and US11 (demo tools) have no diagram.

```mermaid
flowchart LR
    S[Channel system] -->|POST /events| API[HTTP layer<br/>400 if invalid, 503 if full]
    API -->|accepted, 202| L[Lanes<br/>one queue per customer]
    L -->|lane is ready| W[Worker pool]
    W --> P[Validate and enrich]
    C[(Tenant config)] --> P
    P -->|success| ST[(EventStore<br/>ignores duplicates)]
    P -->|temporary failure| T[Retry timer]
    T -->|wait is over| L
    P -->|3 failures, or can never succeed| D[(DLQ)]
    D -->|replay: back of the lane| L
    O[Operator] -->|DLQ, replay, stats, records| API
    API -.->|list or replay| D
    API -.->|read| X[Stats counters]
    API -.->|read records| ST
```

- The HTTP layer checks an event's shape. Workers look up the tenant, so an unknown tenant is found here and goes to the DLQ.
- Simulated failures happen in "Validate and enrich".
- Every step updates the stats counters. Those arrows are left out to keep the diagram readable.

D2 to D4 leave out the HTTP layer, so a request is shown going straight to the lane or the DLQ.

## D2: Two copies of one event

Covers US2. Both copies name the same customer, so they share a lane and run one after the other.

```mermaid
sequenceDiagram
    participant S as Channel system
    participant L as Lane A
    participant W as Worker
    participant ST as EventStore

    S->>L: A1
    L-->>S: 202
    Note over S: Unsure it arrived, so it resends
    S->>L: A1 again
    L-->>S: 202
    L->>W: A1
    W->>ST: save if absent
    ST-->>W: saved
    L->>W: A1 again
    W->>ST: save if absent
    ST-->>W: already exists
    Note over W: Count as a duplicate and move on
```

**What makes it a duplicate:** the stored record has a different sequence number. If the numbers match, the event has found its own record after an error (`US5-AC6`), so it counts as processed.

**Why the save must still be atomic (`US2-AC2`):** if a faulty sender reuses an `eventId` for two customers, the copies are in different lanes and two workers can save at the same moment. With a separate "check, then insert", both could pass the check.

## D3: Customer A retries while customer B carries on

Covers US3, US4 and US5. There is only one worker, to show that waiting for a retry doesn't use it up. It follows the timeline in US4.

```mermaid
sequenceDiagram
    participant A as Lane A
    participant B as Lane B
    participant W as Worker
    participant T as Timer
    participant ST as EventStore

    Note over A: Queue is A1, A2
    Note over B: Queue is B1
    A->>W: A1, attempt 1
    W--xA: temporary failure
    Note over A: A1 stays at the front and A2 waits
    A->>T: wake me in about 200 ms
    B->>W: B1
    W->>ST: save B1
    Note over B: Empty, so it closes
    T->>A: wait is over
    A->>W: A1, attempt 2
    W->>ST: save A1
    A->>W: A2
    W->>ST: save A2
    Note over A: Order kept, A1 then A2
```

## D4: Failure, DLQ and replay

Covers US5, US6 and US7.

```mermaid
sequenceDiagram
    participant L as Lane A
    participant W as Worker
    participant D as DLQ
    participant ST as EventStore
    actor O as Operator

    Note over L: Queue is A1, A2, A3
    L->>W: A1, attempt 1
    W--xL: fails, wait about 200 ms
    L->>W: A1, attempt 2
    W--xL: fails, wait about 400 ms
    L->>W: A1, attempt 3
    W->>D: A1 with reason and attempts
    Note over L: A1 removed, so the lane continues
    L->>W: A2
    W->>ST: save A2
    L->>W: A3
    W->>ST: save A3
    O->>D: GET /dlq
    D-->>O: A1 and why it failed
    Note over O: Fixes the cause
    O->>D: replay A1
    D->>L: A1 joins the back with fresh attempts
    L->>W: A1
    W->>ST: save A1 with its original sequence number
```

- A permanent failure, such as an unknown tenant, goes to the DLQ after attempt 1 (`US6-AC2`).
- If the replayed A1 fails 3 more times, it returns to the DLQ (`US7-AC4`).
- A second replay of the same entry gets `404` (`US7-AC3`).

## D5: Life of a lane

Covers US3 and US4.

```mermaid
stateDiagram-v2
    [*] --> Ready: first event for a customer
    Ready --> Processing: worker picks up the lane
    Processing --> Ready: event finished, more queued
    Processing --> Waiting: temporary failure, attempts left
    Waiting --> Ready: wait is over
    Processing --> Closed: event finished, queue empty
    Closed --> [*]
```

- **Ready, Processing and Waiting are "open".** An event that arrives for an open lane is only added to its queue. Only a lane's first event hands it to the worker pool, which is what stops two workers from running the same lane.
- **"Finished" means saved, ignored as a duplicate, or sent to the DLQ.**
- **Every state change happens under the lane's lock**, but the lock isn't held while an event is being processed.
- **There is no idle state.** A lane closes and is removed as soon as it is empty, so memory doesn't grow with every customer ever seen.
- **A closed lane is never reused.** The customer's next event starts a new lane (`US3-AC5`).

## D6: A new event arrives as a lane closes

Covers `US3-AC4`. A worker has just finished A1, the only event in the lane, when A2 arrives.

**Without a shared lock, A2 is lost.** The check and the close are two separate steps, and A2 arrives between them.

```mermaid
sequenceDiagram
    participant S as Sender
    participant L as Lane A
    participant W as Worker

    W->>L: is the queue empty?
    L-->>W: yes
    S->>L: add A2
    Note over S: The lane is open, so its worker will handle A2
    W->>L: close the lane
    Note over L: Closed with A2 inside, so A2 never runs
```

**With one lock around the check and the close, only two orders are possible.** Both are safe.

```mermaid
sequenceDiagram
    participant S as Sender
    participant L as Lane A
    participant N as New lane A
    participant W as Worker

    alt Sender gets the lock first
        S->>L: add A2
        W->>L: remove A1, then check the queue
        L-->>W: A2 is there
        Note over W: Keep the lane open and run A2 next
    else Worker gets the lock first
        W->>L: remove A1, queue is empty, close
        S->>L: add A2
        L-->>S: closed
        S->>N: start a new lane with A2
        N->>W: A2
    end
```

This kind of bug is called a **lost wakeup**. In the second case, order is still safe because the old lane had no work left when it closed.

## D7: Several instances (not built)

Our lanes and store live inside one process. If two copies of the app ran, both could process the same customer at once, and neither would know about the other's records. This is the production version.

```mermaid
flowchart LR
    S[Channel systems] --> API1[HTTP instance 1]
    S --> API2[HTTP instance 2]
    API1 -->|key: tenant + customer| P1[Kafka partition 1<br/>customers A and C]
    API2 -->|key: tenant + customer| P2[Kafka partition 2<br/>customer B]
    API1 --> P2
    API2 --> P1
    P1 --> W1[Worker instance 1<br/>lanes A and C]
    P2 --> W2[Worker instance 2<br/>lane B]
    W1 --> DB[(Shared database<br/>unique tenantId + eventId)]
    W2 --> DB
    W1 --> DLQ[Dead-letter topic]
    W2 --> DLQ
```

| Guarantee | One process | Several instances |
|---|---|---|
| **Order per customer** | One lane per customer | The same key always goes to the same partition, and one instance in the group reads each partition. Lanes still work inside that instance |
| **No duplicate records** | Atomic save in memory | Unique constraint in the shared database |
| **Nothing lost in a crash** | Not guaranteed | Kafka keeps events on disk. An instance commits its position only when every earlier event in the partition has finished |

**What can still go wrong**

- **An instance crashes or a partition moves:** events since the last commit are delivered again, so duplicate handling is still needed.
- **A slow instance loses its partition but keeps working:** for a short time, two instances may process the same customer. The unique constraint prevents duplicate records, but strict order also needs the database to reject writes from the old owner.
- **Partitions are added later:** a customer may move to a different partition while older events are still in the first one, so this needs planning.
