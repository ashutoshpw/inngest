# Native ownership operation integration

**Date:** 2026-10-28. **State:** discovery accepted for inactive implementation; not code acceptance.

This brief applies the [accepted operation recovery contract](ownership-operation-recovery-contract.md) to the [SQL foundation](operation-intent-sql-foundation.md). The read-only discovery `m2-native-operation-factory-discovery-20261028-01` found no schema blocker and recommends extending the existing ownership kernel. Root accepts that bounded approach.

## Dependency sequence

1. Preserve and repair the new native-4 source/run retention guards. Independent SQL review found REPLACE bypasses delete-only guards with recursive triggers disabled. This remains a storage acceptance blocker; old native 1–3 and preserved experimental v4 artifacts stay unchanged. No old-v4 upgrade is claimed by correcting the unreleased migration source.
2. Implement native-owned canonical envelope definitions, exact-byte codec, atomic read-only preparation and inspection for claim, renew, scavenge and mark_started. Canonical outer bytes, not the older inner Operation serialization, define SQL/EVAL/receipt identity. The SQL codec remains unchanged while native is staged; subsequent service integration must replace duplicated definitions with native re-exports and demonstrate byte compatibility without changing migration 4.
3. Build a private service adapter binding native proof to the original SQL snapshot/revision. It validates pinned source, exact schedule witness and real unique BLOB run/event associations, then provides conditional storage attestations. Ordinary public data constructors never become HTTP or send authority.
4. Extend the existing shared EffectDispatcher to own every admitted A/B client. Inspect A prepared and B journal obligations before every mutation; even unindexed partial B work must block recovery. Confirm positive B reconciliation before arming the next B operation. A proven pending schedule remains admissible.
5. Implement bounded actual-owner renewal and ordinary atomic continuation after ownership recovery acceptance. Continuation extends the observation catalog before enabling its writer and extends common A/B/inspector lineage together. The accepted output formatter supplies raw bytes only; state loading, input subtraction, positive metadata delta and effect accounting remain continuation-owned.

## Native contract

The initial native package owns one exact canonical envelope vector, bounded to 4 MiB, with the existing tagged source authority and opaque UTF-8 JSON fields. SQL stores and EVAL receives it verbatim; permanent operation receipts bind SHA-256 of that entire vector. Adoption remains explicitly unsupported until its later manifest/schema package.

Atomic EVAL_RO preparation captures the complete mutation-relevant 13-key ownership catalog, original item/partition bytes, source/schedule bindings, owner and latest receipt, metadata including the witness's full identifier key, targeted memberships, bounded pointer heads, and explicit absolute expiry. Do not use HGETALL on permanent receipt hashes. Preserve absence versus empty. Equality-bearing prestate excludes clock samples, decreasing TTLs and the target operation ID so a controlled carry replacement is possible.

Claim/scavenge deadlines equal private scan-time server observation plus 30 seconds and never refresh implicitly. Owned-operation deadlines do not exceed exact owner expiry. The writer validates bounded source/catalog/envelope, reads matching operation receipt first as historical proof, otherwise compares complete prestate, then checks server TIME and current authority before all preflight/planning and the existing mutation sequence.

The independent EVAL_RO inspector returns Proven from matching immutable receipt evidence; otherwise exact prestate yields Wait before the immutable deadline and UnchangedExpired at/after it. Any difference or unsupported observation is uncertain. Private proofs bind bytes/hash/source/deadline/prestate/server observation. The service additionally binds the original SQL snapshot, without attaching old proof to a newer revision.

Carry replacement is limited to claim/scavenge with unchanged source/prestate/semantic facts and a new ID/deadline. Expired renew/mark_started/continue retires only through an independently eligible linked scavenge for the same source/current item, after owner expiry, retaining abandoned saved-output/successor facts. No result is transplanted onto a new owner.

## Qualification boundaries

Native ownership tests remain the primary Go-effect matrix; preparation must produce their actual snapshots instead of tests supplying the expected proof. A new service integration owner must prove exact SQL/EVAL/receipt bytes, lost replies, deadlines, controlled replacement, hidden partial effects after ready removal, all failed diagnostic writes, cancellation and restart against file-backed SQLite and authenticated Valkey. Neither SQL-only attestations nor a valid A receipt proves B completion. The first package does not activate workers or implement continuation, HTTP, terminal or adoption.

An independent read-only native status route can proceed concurrently under r4. It reads existing durable truth and must not introduce another execution writer or imply completed Rust runtime parity.

## Service adapter constraints for the following package

Extend the existing coordinator instead of wrapping independent queue clients in a caller-provided policy. Its shared State must own the native operation factory/client/inspector; A publication, B preparation, one-send authority and classification all use the same mutex. A child module can implement the private adapter without exposing arbitrary native mutation through an AdmissionGuard. Keep the read-only status route outside this writer set.

For fresh insertion, preserve the exact arm-time operation identity and expected initial SQL revision. Consume the storage acknowledgement before constructing the native send future. If a snapshot must be loaded for reconciliation, compare it to that original identity/revision/bytes/deadline; never attach an old native proof to an arbitrary newer revision. Recovery starts from the original loaded pending snapshot and retains that pairing through inspection, CAS and replacement. Interrupted insert/COMMIT acknowledgement yields inspection, never another fresh permit.

A stale reply after the immutable deadline does not fit the storage API's fresh-before-deadline negative-evidence contract. Retain the operation, inspect it and use the controlled unchanged-expired replacement/retirement route. Do not redraw the deadline or reinterpret unchanged absence as a no-effects terminal outcome. A public conditional storage proof constructor does not relieve the private adapter of these checks.

During HTTP, release the execution mutex and let the single controller own the rotating lease tuple. Renewal re-enters the same journal/gate every eight seconds. Unresolved renewal closes execution, cancels HTTP and prevents checkpoint/terminal writes before the five-second authority margin is lost. Stop and join that controller before continuation selects the latest confirmed owner; a successful HTTP response does not authorize use of an older captured lease. Scheduling another run cannot bypass a pending operation to keep a request alive.

The initial native codec preserves the SQL foundation's current syntax-admission range for opaque tokens: it validates through serde_json Value, so Go-valid large exponents or deeply nested raw checkpoint tokens can still be refused. This is a staging qualification limit, not proof that all accepted decoder/output bytes are journalable. Continuation integration must either qualify raw syntax without numeric conversion across both codecs together, or explicitly block unsupported representations without consuming user retries. No frozen wire bytes may be silently regenerated or normalized to get past that boundary.

## Confirmed snapshot and fresh-negative bridge decisions

The service must obtain the original inserted pending snapshot with the confirmed storage acknowledgement, including replacement `supersedes`. The current acknowledgement exposes only the operation, so the following narrow SQL refactor should add this original revision-0 snapshot rather than reload arbitrary latest state after EVAL. Confirmed COMMIT remains the boundary; ignored inserts and unconfirmed acknowledgements never produce authority. Native proof getters remain private-constructor evidence and require no public proof factory.

A new native timestamped negative API is optional. The service may privately produce a fresh no-effects attestation only within the control flow of its exact fresh `QueueClient.apply` call, after an authenticated prewrite negative Stale/Busy/NoRecord/Foreign/NotDue/Conflict/Preflight, followed by successful same-client server TIME with observation strictly before the immutable deadline. Under the retained monotone-clock assumption this is conservative freshness evidence. Bind it to the original armed snapshot and keep the attestation constructor private. Deadline/Wait/UnchangedExpired/NotSent/Blocked/Unknown never qualify; a later TIME failure leaves the pending obligation unresolved. A public enum value alone supplies no evidence.

Canonical codec re-export should use existing native getters and explicit local SQL kind/authority matching rather than expose extra native helpers solely for SQL labels. Map native codec errors explicitly. Ownership-only catalogs still reject Continue and later operation kinds until their coordinated implementation exists.

Service discovery `m2-b-service-coordinator-integration-discovery-20261028-01` confirms the staged native API needs no additional public methods for this coordinator. Parent accepts its bounded service integration sequence. The confirmed original-snapshot acknowledgement is now a separate implementation package before native codec re-export; the full combined coordinator fault suite remains a later acceptance boundary.
