# B operation-intent SQL foundation

**Date:** 2026-10-28. **State:** implemented, inactive; parent acceptance and native/coordinator implementation remain open.

Implements the additive SQLite portion of the [approved recovery contract](ownership-operation-recovery-contract.md), including the parent's subsequent exact-envelope, UTF-8, 4 MiB, retirement-route and future-adoption refinements. Central plan/status linking remains the parent's responsibility.

## Scope and artifact

Only these source files changed in this package:

- `rust/crates/inngest-service/src/operation_store.rs` — new inactive public internal-library storage API, including its owner-boundary tests.
- `rust/crates/inngest-service/native_migrations/000004_operation_intents.sql` — new native 4, 15-column journal and guards/indexes.
- `rust/crates/inngest-service/src/migrations.rs` — registration, validation against the catalog's actual latest version, persisted-operation validation and migration tests.
- `rust/crates/inngest-service/src/lib.rs` — only `pub mod operation_store;`.

No changes to A store/dispatch/preparation, intake, native owners, SDK, Go or Goose migration files. No activation, worker, coordinator or native operation sender was added. All Cargo commands and source publication/formatting used `/tmp/inngest-rust-core-01-cargo.lock`.

An initial unaccepted native-4 draft was copied and compile-checked before the parent's format refinements arrived. The parent explicitly authorized revising that **new, unapplied** migration in place before the first database application. The earlier draft is retained under the receipt directory's `draft-before-refinements/`; it is not evidence of an old schema-4 database. Historical native 1–3 remain unchanged. Adoption stays native 5.

## Exact format and public API

`SourceAuthority::{Schedule { outbox_id }, Adoption { manifest_id }}` is a tagged enum. `SourceFacts` retains that authority, BLOB16-compatible `run_id`, exact `source_payload`, `source_sha256` and `schedule_sha256`. The source payload carries the complete pinned identity/event/function/HTTP facts; the stored prepared schedule supplies the exact metadata identifier. The SQL owner validates the actual retained outbox and both real run associations, never mutable registration or an arbitrary duplicate run/event association.

`StorageEnvelopeV1` contains `storage_version`, `operation_id`, closed `OperationKind`, `source`, `send_deadline_ms`, opaque `prestate`, and `SemanticFacts`. Semantic facts contain optional expected owner/expiry, predecessor lineage, explicit keys, mutation, optional saved output and prepared successor. Prestate/owner/lineage/mutation/output/successor are **exact UTF-8 JSON token strings**, checked for valid syntax without rewriting whitespace, object order, numeric spelling or escapes. Binary/corrupt input fails closed. Absence remains distinct from empty JSON values.

`StoredOperation::new` constructs canonical struct-order outer JSON, bounded to **4,194,304 bytes**. `from_bytes` requires exact canonical-byte equality and SHA-256 equality. **The operation hash is SHA256(exact complete operation_payload envelope bytes). The future native catalog/EVAL and `op:<id>.digest` must bind those same bytes/hash.** No separate unbound legacy hash is supported. Current `PreparedQueueOperation` v1 is not directly storable; it lacks this deadline/envelope contract.

Public storage operations are:

- `pending_operations(pool) -> Vec<OperationSnapshot>`: at most 33 IDs from a sparse recovery index, including halts/illegal terminal combinations; refuse overflow, more than one unresolved row, malformed bytes/hash/columns or bad source associations before admission. Payload loading checks BLOB types/lengths first and loads at most the one admitted unresolved payload, rather than 32 × 4 MiB. Startup validates permanent rows one at a time as well.
- `arm(pool, operation, AdmissionInput) -> ArmResult::{Inserted(InsertedPermit), Existing(snapshot), Lost}`: only a successful new INSERT affecting exactly one row followed by confirmed COMMIT returns the private-field, non-Clone storage acknowledgement. Equal reloads validate all immutable fields; changed bytes under the same ID are `InvariantConflict`. `InsertedPermit::consume` produces non-Clone `ArmedOperation`. These acknowledge storage only; the future coordinator must privately wrap them into a one-send capability.
- `reconcile_proven(snapshot, OperationProof)` and `resolve_fresh_no_effects(snapshot, FreshNoEffectsProof) -> CasResult`: snapshot-bound operation ID/hash/revision/deadline and bounded evidence, then exact CAS of revision/state/payload/hash/run/source/deadline plus old evidence/halt/supersedes. Negative evidence must be known fresh before the immutable deadline; absence inspection is not inferred as negative evidence here.
- `replace_expired(snapshot, ReplacementInput, admission)`: `CarryEquivalent` admits only same-kind claim/scavenge with identical source/prestate/semantic facts. `RetireThroughScavenge` admits only renew/mark_started/continue → scavenge, requires identical source/saved-output/prepared-successor facts, and allows the necessary different scavenge prestate/semantics. Both require snapshot-bound native-owner unchanged-expired attestation, new operation ID and later deadline; old-row supersession and linked replacement insert commit together. Failures roll back both.
- `halt_operation(snapshot, reason)`: exact CAS into permanent halt, both existing `native_recovery_blocks` resource keys and the run's blocked reason commit in one SQLite transaction. Failed or silently ignored second-block insertion rolls everything back, leaving the prior pending obligation discoverable. The coordinator must close memory first.

`AdmissionInput`, `ScheduleAdmission::VerifiedPending`, `NativeEvidenceInput`, `OperationProof`, `FreshNoEffectsProof`, `UnchangedProof` and `ReplacementInput` are explicitly **conditional-trust storage inputs from a verified native owner**. Their public construction/deserialization does not verify native effects or grant native/HTTP authority. No native proof constructor, sender or inspector is implemented by this package. No SQL transaction spans native/network I/O. Interruptions/errors/unconfirmed commit acknowledgements cannot return new permission; reload returns Existing.

The source schema reserves `source_kind`, `source_reference` and nullable `source_outbox_id` FK. Schedule references are canonical decimal outbox IDs and require the real FK/source association. Adoption references reserve canonical UUIDs with a NULL outbox; native 4's insertion guard rejects adoption and both its reader and readiness return `UnsupportedSource`. No FK points to a nonexistent future manifest table. Native 5 must add the manifest table and actual validation/reader support before removing that refusal; no fake schedule outbox is required.

## Dated correction: owner retirement (2026-10-28)

The earlier `RetireThroughScavenge` description above is historical for
Continue, Renew and MarkStarted: the native-validated scavenger carries neither `saved_output`
nor `prepared_successor`. The original superseded intent retains its exact
payload, hash, saved output, successor and reconciliation evidence. The linked
replacement is admitted only with the original snapshot and independently
verified unchanged-expired native proof; it must not transplant either fact,
even byte-identically. Task 13 owns the real expired-owner regression and the
storage-level transplant rejection. This correction does not rewrite existing
rows, receipts, schema or Goose history.

## Storage invariants and test gate

SQL enforces immutable identity/source/payload/hash/deadline/supersedes, monotone one-transition revision, insert-once evidence, legal state/evidence/halt combinations, no online delete, retained source/run rows, and one unresolved pending/halted operation for the shared single-active-item queue. Insert guards also prevent SQLite REPLACE from erasing an existing operation. Terminal proven rows remain permanent and outside the sparse pending inventory. The existing migrator compares actual table/index/trigger SQL and PRAGMA shapes, refuses future/gapped/altered layouts, and validates persisted canonical operation bytes and source associations.

The audit-test-cases authoring gate was applied after read-only discovery. These tests protect the new independent storage/migration contract; credible failures are duplicate send acknowledgements, stale CAS updates, split supersession/halt transactions, mutable evidence/deadlines, acceptance of mismatched SQL associations, hidden malformed rows, or migration history/data rewrites. Existing A/native tests did not own this new journal. Tests use the actual file-backed SQLite boundary, two independent pools and real SQL constraints/triggers; no production-only test seam or allow-dead-code escape was added. Most coverage is new DDL/API contract work. Final self-review found successful-but-ignored SQLite inserts could falsely acknowledge insertion or complete a halt without both resource blocks. Both real-trigger tests demonstrably failed on the pre-fix implementation for those exact reasons (`ignored-insert-prefail.log`, `ignored-block-prefail.log`), then passed after requiring exactly one inserted operation row and verifying actual durable block rows/run status before COMMIT. No synthetic native-effect fixture was used.

**Final validation:**

- `cargo test --manifest-path rust/Cargo.toml -p inngest-service`: **98 passed** — 78 library tests, 13 existing effect-dispatch integration tests, 1 schedule-admission, 1 preparation, 5 startup/shutdown; binary/doc targets have zero tests. The 78 include **16 new operation-store tests** and **12 migration tests** (one new native 3→4 preservation test).
- `cargo clippy --manifest-path rust/Cargo.toml -p inngest-service --all-targets -- -D warnings`: passed.
- `rustfmt --edition 2024` for owned Rust implementation/migration files and `git diff --check`: passed.
- Historical native 1–3 and Goose migration 1–5 SHA-256 checks: all unchanged.

The 16 operation tests cover equal-ID and distinct-run insertion races; stale/wrong-proof reconciliation and terminal races; competing supersession; replacement rollback via real failing trigger; explicit owner retirement and retained saved facts; atomic halt/block rollback and restart; SQL immutability/no-delete/REPLACE guards; real association corruption including BLOB-vs-TEXT; proven-pending A storage attestations; malformed/overflow inventory; exact opaque tokens/hash/cap; cancellation waiting on an actual SQLite lock; unsupported adoption at SQL/API/readiness; source/witness/active-state guards; and ignored SQL inserts that cannot mint acknowledgements or split supersession. The native 3→4 fixture preserves every pre-existing table row's quoted SQLite storage values, nonempty prepared witness bytes/hash, legacy source bytes, tokens/deadlines/diagnostics/finalization evidence/blocks, all old schema SQL, native 1–3 ledger rows, and full Goose 0–5 history.

Fixtures label evidence as **SQL-only attestations**. They prove no B Valkey effects. Abandoning a confirmed storage acknowledgement followed by restart proves reload cannot rearm; it is not transport-level SQLite COMMIT-reply-loss injection. The existing A process/RESP tests ran unchanged as compatibility coverage. Strong B native/process fault evidence belongs to the next dispatcher package.

## Remaining native/coordinator gates

- Implement native factory, atomic bounded prestate observation and independent read-only inspector using this exact outer format/digest, native receipt precedence and deadline fencing (including equality and backward-clock assumptions).
- Construct opaque verified proofs and trusted source/metadata/HTTP facts privately; validate replacement eligibility, owner retirement and all duplicated native facts before supplying the storage attestations.
- Build the one coordinator across A and the full B writer set; pending/halts/global blocks win before every mutation, and a storage acknowledgement is consumed before one send. No reload or historical receipt grants HTTP permission.
- Prove B commit/cancellation/reply-loss/partial-error/process-restart cases, including all failed diagnostic/block writes and unindexed partial effects, against actual authenticated native stores. This package's SQL fixtures are not those proofs.
- Implement current-owner authorization, eight-second renewal during HTTP, cancellation margins, latest-owner continuation, ordinary continuation dispositions and coordinated schedule/owner lineage.
- Keep retry/terminal/finalize packages, native-5 adoption manifests/readers, GC, workers, activation, SDK changes, performance/pilot and M2 completion separately gated.

## Receipts and hashes

Receipts and exact source copies: `/home/ashutosh/.cache/m2-operation-intent-sql-20261028-02/` (`manifest.json`, final test/clippy logs, `sha256sums.txt`, historical migration hashes and initial unaccepted draft copies).

| File | Lines | SHA-256 |
| --- | ---: | --- |
| `src/operation_store.rs` | 1905 (935 before test module; 970 test/module lines) | `c6a557bf0496658a310ddd7cd50023addbcd5073f1a54357b7a03734b34fd22f` |
| `native_migrations/000004_operation_intents.sql` | 113 | `dd6a1068a07e38684aec4554d41c5d11da9170a997da46d89914b502d3097d36` |
| `src/migrations.rs` | 1210 | `4f128490e211175bbdc0cd0154a77e2387607cd4e41dbf34f85cee0e18112632` |
| `src/lib.rs` | 3624 | `5a84fe1bf78aad38cb6777830737563f2bdebe5f66e2c93eb4c1ec0c53a2b203` |

The earlier `m2-operation-intent-sql-20261028-01/` cache is preserved as an intermediate 97-test artifact; it is superseded by the final `-02` artifact and the successful-but-ignored-insert fixes above. No commit, PR, delegation or activation was performed. Parent acceptance remains open.
