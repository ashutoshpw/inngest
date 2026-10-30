# Ordinary continuation integration discovery

**Date:** 2026-10-28. **State:** discovery accepted for implementation planning; native ownership artifact and service dispatcher acceptance remain prerequisites.

Discovery `m2-ordinary-continuation-integration-discovery-20261028-01` applies the already accepted [r4 contract](m2-recovery-design.md) and [ownership recovery contract §7](ownership-operation-recovery-contract.md). It changes none of the settled duplicate semantics and proves no implementation. This is one coherent native StepRun continuation package, not separate SaveStep/enqueue/ack calls.

## Required integration

Extend the prepared-operation catalog with a versioned ordinary continuation mutation and capture, preserving the frozen outer envelope and old ownership vectors. Reuse the accepted raw output formatter and existing Go-compatible enqueue encoder. Actual decoded StepRun facts supply ID/data and negotiated version; neither the caller nor a fixture supplies save disposition, pending answers or expected enqueue outcome.

The payload pins source/schedule/full metadata identifier, latest confirmed owner, opcode and wrapped output, negotiated metadata update, actual metadata-owner delta, generated group/trace facts and successor bytes from one pinned server-time sample, all explicit keys/prestate, UUID and owner-bounded deadline. Feed the encoder the unprefixed metadata key: it already prefixes the function UUID before hashing. Resolved incoming is the pinned HTTP step ID, outgoing is opcode ID, kind=edge, attempt=0, generation=1 and step retries+1.

Atomic observation extends ownership's 13-key catalog to targeted actions/inputs/stack/pending, full metadata/accounting/config fields, predecessor/successor items, ready/scavenger/run/status members, seen/peek values and absolute expiry, and all bounded pointer/head/dequeue dependencies. Preserve absence and empty distinctly. Derive actual Go dequeue backlog keys even in the admitted partition profile; observe unsupported topology and refuse it rather than substitute unrelated enqueue placeholders. Expanded captures require explicit version and bound qualification.

Preflight the complete plan and receipt before the first write. Then one commit applies first-save or duplicate disposition, negotiated metadata, new successor or preservation of a verified viable duplicate, acknowledgement of only our predecessor, owner release/new current item and immutable receipt. First save subtracts input byte length but does not delete input; duplicate saves preserve output, input, stack, pending and counters. Same-byte duplicate reports actual pending; different-byte duplicate reports false pending. Unrelated pending is preserved and blocked. An existing action still in target-only pending must preserve Go's true-pending answer and be explicitly classified under the single-step topology restriction, never forced to false.

Cross each save disposition with new distinct successor, viable unleased same-run successor with its actual group/time/trace retained, and self/seen-only/well-formed foreign collisions with no viable next work. The latter preserve Go save/metadata effects, acknowledge only our predecessor, release into blocked/empty-current state with duplicate_no_viable_successor, and create no finish or resurrection retry. Malformed topology refuses Go effects. Use the accepted profile's predecessor seen TTL of 3,600 seconds, not Go's general 12-hour default.

## Shared lineage and recovery

A single versioned OwnerLineage contract must cover A replay, A inspector, B factory/writer/authorization and B inspector. Support initial schedule, owned current work, released successor, released blocked with no current item, and blocked retaining a predecessor after no-Go-effects refusal. Do not fabricate item hashes/generations when current is empty. Preserve original schedule hashes; current-item identity/edge/job/hash/provenance belongs to operation lineage.

Current ownership-only loaders bind current to the original start item and release only after scavenge; those constraints must change together before Continue is enabled. Historical receipt lookup must precede requiring the old current item, so prior claim/continuation proof survives legitimate advancement. Fresh authority still requires latest tuple/lineage/item and time margin. Continuation releases ownership and never returns an active lease.

Expanded continuation versus ownership captures need an explicit retirement compatibility check, not whole-prestate string equality. Expired continuation retains its abandoned output/successor and retires only through a linked eligible scavenger under the service's original-snapshot CAS contract. No old result is transplanted into a new owner.

## Qualification dependencies

Current native and temporary SQL codecs validate opaque tokens through Value and therefore reject some raw Go-valid output representations. Qualify raw output syntax in the native codec and switch SQL to that codec in one integrated artifact, without numeric decoding or reserialization. Until then, block unrepresentable output before effects without consuming user retries.

The native owner must derive expected effects independently from actual Go output/key/queue owners and unchanged Go Lua: save results/accounting/pending, enqueue arguments, indexes/pointers, expiry and acknowledgement. Cover the full save×successor matrix, input/metadata-delta/counter boundaries, 64KiB/raw/escape/depth cases, negotiation, malformed/leased/extra-work refusal and viable-successor byte preservation. Reuse existing output fixtures.

The service coordinator owns the distinct file-SQLite/authenticated-Valkey/RESP-fault/process-restart boundary: before-effect journal, SQL acknowledgement loss/cancellation, partial mutation with every diagnostic failing, commit-before-reply reconciliation, historical proofs after later progress, current-owner renewal during HTTP and expired continuation retirement. Native fixtures do not establish these lifecycle claims. Retry/error continuation, terminal/finalization, genuine Go adoption, activation and M2 completion remain later gates.
