---
name: implement-spec
description: Build one stage of the event pipeline from its spec in specs/. Use when the user asks to implement, build or start a spec or stage, such as "implement spec 01" or "start stage 2".
---

# Implement a spec

## 1. Check that it's ready

- Read the spec, the stories it covers and any diagrams it names.
- Its status must be **Approved**. If it's still a draft, go through it with the user first.
- If anything is unclear or contradictory, ask. Don't guess.

## 2. Ask before coding

Tell the user:
- each file you would create or change, with one line on what it does
- which requirements each file covers
- anything you would need to download

Then **wait for a clear yes**.

## 3. Build in small steps

- Build only what the spec asks for.
- Write each requirement's test together with its code.
- Run all the tests after each step.
- If the spec turns out to be wrong, stop and propose a change to it.

## 4. Prove it

- Run the full test suite and report the real result.
- For each concurrency test, break the code on purpose, check that the test fails, then restore the code and run the tests again.
- Check that every requirement has a test.

## 5. Hand it over

- Summarise what was built, in reading order, with the key decisions and how each requirement is tested.
- List anything left out or changed from the spec.
- Once the user accepts the stage, set the spec's status to **Done**.
