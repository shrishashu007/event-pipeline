# Spec 01: Events and store

**Status:** Done
**Stage:** 1
**Stories:** US2, and the parts of US1, US5 and US10 that concern stored records
**Diagram:** D2

## Goal

Define the event and the store, so that saving the same event any number of times, from any number of threads, creates exactly one record.

## Data

| Type | Fields | Purpose |
|---|---|---|
| `Channel` | `CHAT`, `EMAIL`, `VOICE` | The allowed channels |
| `EngagementEvent` | `eventId`, `tenantId`, `customerId`, `channel`, `payload`, `timestamp` | What the sender gives us |
| `AcceptedEvent` | `event`, `sequence` | An event after we have accepted and numbered it |
| `TenantConfig` | `plan`, `region` | What enrichment adds |
| `StoredRecord` | `event`, `sequence`, `tenantConfig`, `attempts`, `processedNumber` | The final result |

All of them are immutable.

## The store

`EventStore` is an interface with two operations:

| Operation | Takes | Returns |
|---|---|---|
| `save` | An accepted event, its tenant config and the attempts used | One of the results below |
| `findByCustomer` | `tenantId`, `customerId` | That customer's records |

| Result of `save` | Meaning | How the pipeline will count it |
|---|---|---|
| `SAVED` | A new record was created | Processed |
| `ALREADY_SAVED` | The record exists with the **same** sequence number, so this event saved it earlier | Processed, once |
| `DUPLICATE` | The record exists with a **different** sequence number, so it came from another submission | Duplicate |

The store only reports the result. Counting comes in stage 4.

## Requirements

| ID | Requirement | Story |
|---|---|---|
| **R1** | An event can't be created if a field is missing, or if `eventId`, `tenantId` or `customerId` is blank. An empty `payload` is allowed | US1-AC2 |
| **R2** | Saving a new event creates a record with all its original fields, its sequence number, tenant config and attempts | US1-AC4 |
| **R3** | When many threads save the same `tenantId` + `eventId` at once with different sequence numbers, one record exists, one caller gets `SAVED` and all the others get `DUPLICATE` | US2-AC2 |
| **R4** | A duplicate never changes the stored record, even if its content is different | US2-AC1, US2-AC4 |
| **R5** | Saving an event again with the same sequence number returns `ALREADY_SAVED` and changes nothing | US5-AC6 |
| **R6** | The same `eventId` in two tenants creates two records | US2-AC3 |
| **R7** | `findByCustomer` returns only the records of that tenant and customer, sorted by `processedNumber`, or an empty list | US10-AC1, AC3, AC4 |
| **R8** | If one customer's events are saved one after another, each gets a higher `processedNumber` than the last | US10 |

## Design notes

- **Atomic save:** use `ConcurrentHashMap.putIfAbsent`. It checks and inserts in one step, and returns the existing record if there is one. Its sequence number then tells `ALREADY_SAVED` from `DUPLICATE`.
- **Key:** use a small `record` of `tenantId` and `eventId`, not a joined string. Joined with `:`, tenant `a:b` with event `c` would clash with tenant `a` with event `b:c`.
- **`processedNumber`:** take it from an `AtomicLong` before the insert. A duplicate uses up a number, so there can be gaps. Only the order matters.
- **`findByCustomer` checks every record.** That's slow with a very large store, but it's only used for viewing. A second index would have to be kept in step with the first on every save.
- **R1 is a safety net.** In stage 4, the HTTP layer will check requests first and report every invalid field at once.

## Files

```text
pom.xml, mvnw, .mvn/                project setup
src/main/java/com/engagement/pipeline/
├── model/    Channel, EngagementEvent, AcceptedEvent, TenantConfig, StoredRecord
└── store/    EventStore, SaveResult, InMemoryEventStore
src/test/java/com/engagement/pipeline/
├── model/    EngagementEventTest
└── store/    InMemoryEventStoreTest, InMemoryEventStoreConcurrencyTest
```

Maven with JUnit 5 only. Spring Boot is added in stage 4.

## Tests

| Test | Covers |
|---|---|
| Each missing or blank field is rejected, and an empty payload is accepted | R1 |
| A saved record has every expected field | R2 |
| 32 threads released together save the same event, repeated 200 times with a new event each time | R3 |
| A duplicate with different content leaves the first record as it was | R4 |
| The same accepted event saved twice gives `SAVED`, then `ALREADY_SAVED` | R5 |
| Two tenants with the same `eventId`, including IDs that would clash if joined | R6 |
| Records from other customers and tenants are left out, and an unknown customer gives an empty list | R7 |
| Events saved one after another come back in that order | R8 |

**Checking the concurrency test:** replace `putIfAbsent` with a separate check and insert, and confirm that the R3 test fails. Then restore it.

## Not in this stage

Lanes, workers, retries, the DLQ, HTTP, stats, giving out sequence numbers and looking up tenant config. Tests supply those values directly.

## Done when

- Every requirement has a passing test.
- The concurrency test has been shown to fail when the code is broken.
