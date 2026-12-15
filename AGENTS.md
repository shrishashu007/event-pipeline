# Project rules

An in-process event pipeline in Java: it keeps each customer's events in order, retries failures and never stores an event twice.

## Where things are

| File | What it holds |
|---|---|
| `specs/user-stories.md` | What the system must do, with acceptance criteria such as `US3-AC2` |
| `specs/diagrams.md` | How it works, D1 to D7 |
| `DESIGN.md` | Decisions and trade-offs |
| `specs/01-…` to `specs/04-…` | What to build in each stage, with numbered requirements |

If these files disagree with each other or with the code, stop and ask. Don't pick one silently.

## How we work

1. **Ask before writing code.** List the files you would create or change, then wait for a clear yes. An approved spec isn't permission to code.
2. **Spec first.** Build only what an approved spec asks for. If something is missing, propose a change to the spec.
3. **One stage at a time.** Finish, test and explain a stage before starting the next.
4. **Be honest about results.** Report failing or skipped tests as they are.

## Design rules

- Never hold a lane's lock while processing an event. The lock protects only the lane's queue and state.
- Checking for an empty queue and closing the lane happen under the same lock (D6).
- A worker never sleeps to wait for a retry. A timer hands the lane back to the pool.
- Check for duplicates and save in one atomic step, never as "check, then insert".
- An unexpected error counts as a failed attempt. It must never leave a lane stuck.
- Lanes are keyed by `tenantId` + `customerId`, and records by `tenantId` + `eventId`.
- The core pipeline is plain Java. Only the HTTP, configuration and startup code may use Spring.
- No external services.

## Code style

- Java 17 language features only, so that it runs on 17 and later.
- Small classes with one job, and immutable data as `record`s.
- Comments explain why, especially around locks. They don't repeat the code.
- Pass in anything random or time-based, such as clocks, waits and simulated failures, so tests can control it.

## Tests

- Every requirement in a spec has at least one test, and the test names the requirement it covers.
- Never use a fixed `sleep` to wait for other threads. Use latches or wait for a condition with a time limit.
- For concurrency tests, break the code on purpose once and check that the test fails.
