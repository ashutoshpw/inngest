# Ownership operation restart obligations — implementation draft

**Date:** 2026-10-28.
**State:** draft for review; no activation acceptance.

The accepted schedule effect-dispatch contract covers a pending scheduling
outbox whose prepared witness was committed before EVAL. It explicitly does
not cover a later partial queue ownership operation after that outbox completes.
Ownership and continuation integration must provide the equivalent durable
obligation before enabling those writers.

## Proposed bounded mechanism

Use additive native-ledger operation-intent storage for the complete serialized
operation bytes/hash, run/item/source association, expected owner tuple, fixed
server-time send deadline, and reconciliation state. Commit it before sending;
never hold its SQL transaction over network I/O. Keep the intent and operation
receipts through M2; no garbage collection or regeneration of UUIDs/arguments.
A separate table avoids treating an ownership witness as a schedule witness.
Any appended migration shifts the proposed adoption version rather than editing
an already-applied migration or the shared Goose ledger.

Inspect pending ownership intents before execution admission, including ones
whose items are absent from ready or scavenger indexes. A partial claim can
remove ready membership before adding scavenger membership. Scanner discovery
alone therefore cannot carry this recovery obligation. Bound reads and fail
closed on overflow, malformed input, SQL errors or unconfirmed global blocks.

A read-only operation inspector must prefer a matching immutable operation
receipt and validate its identity/digest/result. A missing receipt can permit
retry only when the complete mutation-relevant prestate is proven unchanged
and every prior envelope has lost authority. Any partial change or ambiguous
lineage halts the run/shared queue; never repair it by overwriting a new owner.
The latest item hash/generation/normalized started-time guards are necessary
preconditions, not proof that an undiscovered partial operation cannot exist.

## Deadline requirement to resolve

Live-owner renew/mark_started/continuation already lose authority at owner
expiry. Ownerless claim and expired-owner scavenge currently have no independent
send deadline; a delayed command can remain eligible while its expected state
is unchanged. The integration must pin an operation deadline in its serialized
plan and check Valkey TIME at execution, without giving a replayed historical
ALREADY result HTTP authority. No retry may redraw that deadline implicitly.

One candidate implementation adds a private server-observation timestamp to a
scan candidate. Claim/scavenge plans derive a fixed bounded deadline from that
observation; live-owner plans cannot exceed the owner expiry. The full plan
hash covers the deadline. New permits require current durable intent ownership
and exact inspected prestate. This is a proposal to review, not an accepted
change to the frozen ownership API.

## Primary acceptance owner

A real operation dispatcher must prove claim/renew/mark_started/scavenge crash
boundaries, first-write-to-receipt gaps, failed SQL block persistence, missing
ready/scavenger membership, delayed command expiry, applied-receipt precedence,
stale takeover and unchanged user attempts. Continuation adds its checkpoint,
metadata, successor, predecessor-ack and duplicate branch matrix at the same
owning boundary. A's schedule proof map cannot substitute for these proofs.

There is no proposal to weaken a live-owner check, swallow an ambiguous error,
reclassify partial work as a user failure, or activate a worker from this draft.
