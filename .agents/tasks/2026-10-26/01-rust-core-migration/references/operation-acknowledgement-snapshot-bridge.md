# Original operation snapshot acknowledgement bridge

**Date:** 2026-10-28. **State:** implemented and locally qualified; parent independent review pending. Inactive storage prerequisite only. The accepted [native integration decisions](native-operation-integration-brief.md#confirmed-snapshot-and-fresh-negative-bridge-decisions) control this package. Frozen SQL04 is independently parent-accepted and unchanged.

## Result and scope

`InsertedPermit` and `ArmedOperation` now retain the actual inserted `OperationSnapshot`, including replacement `supersedes`. Both remain non-Clone; their original `operation()` getters remain available, `snapshot()` borrows the original snapshot, and `consume()` moves it into `ArmedOperation`.

The private insertion helper reads the actual row inside the same BEGIN IMMEDIATE transaction after INSERT and its triggers. It validates exact operation equality (including bytes and hash), pending state, revision 0, absent evidence/halt, and exact expected supersedes (None for arm, predecessor ID for replacement). Only a confirmed COMMIT returns the acknowledgement. Existing/equal rows, ignored inserts, failed/cancelled/unconfirmed commits and terminalized inserted rows cannot produce one. Trigger-validation failure rolls replacement's old supersession back with the insertion.

Only `rust/crates/inngest-service/src/operation_store.rs` acknowledgement code and owning tests changed, plus this new reference and an external evidence cache. Wire codec definitions, migrations, source validation, retention guards, native code, service lib/status/dispatch and manifests were not edited by this package. Concurrent native publication, its root-owned service-test adapter, and an external service README edit are identified separately in the evidence manifest; none were edited by this package. The controlling plan remains parent-owned under the narrow scope; parent should link this reference when recording acceptance.

## Test authoring gate and behavioral proof

The distinct new risk is acknowledgement provenance, not SQL CAS or retention. The two existing actual file-backed, independent-pool insertion/replacement tests now assert exact initial snapshot fields and immutable snapshots after another pool reconciles. The arm owner retains `InsertedPermit` across reconciliation then consumes it; the replacement owner consumes before reconciliation and checks `ArmedOperation` afterward. Expectations bind to the originally submitted operations and explicit initial fields. Existing ignored-insert, rollback, block and cancellation tests remain intact. No production seam or mocked storage fact was added.

One parameterized actual AFTER INSERT trigger performs a schema-legal pending-to-proven revision-1 update with BLOB evidence. Against the exact original production source, the new test compiled and failed behaviorally for both cases: arm returned Inserted with [(Proven, 1)], while replacement returned Inserted with [(Superseded, 1), (Proven, 1)]. This uses baseline APIs and does not depend on missing getters. After repair the unchanged regression passes: InvalidSnapshot, no acknowledgement, and full rollback (empty arm inventory or unchanged original pending predecessor).

## Qualification and evidence

All Cargo commands and source publication ran under `flock /tmp/inngest-rust-core-01-cargo.lock`. Tests began with `--lib` owner scopes after the native peer completed its atomic batch. Strict all-target service Clippy followed confirmed peer compile readiness.

- [x] Preserve exact original source and entire original SQL04 cache before owner edits.
- [x] Demonstrate the compiled baseline behavior failure for arm and replacement.
- [x] Implement transaction-local original-snapshot acknowledgements and extend owning tests.
- [x] Pass the trigger regression, all 22 operation-store tests and all 12 migration tests.
- [x] Pass `cargo check --manifest-path rust/Cargo.toml -p inngest-service --lib`.
- [x] Pass `cargo clippy --manifest-path rust/Cargo.toml -p inngest-service --all-targets -- -D warnings` and targeted rustfmt check.
- [x] Freeze exact final Rust context, source diff, commands, source-bracketing hashes, negative proof and prior-cache preservation receipts.

Evidence cache: `/home/ashutosh/.cache/m2-operation-snapshot-bridge-20261028-01/`. `manifest.json`, `commands.json`, `baseline-after-insert.log`, `sources/` and `verify-evidence.py` provide the review entry points. Original source SHA-256: `b0c407bd418b37ac0195456417719eaf0a24bce197397c5e0f18d6ad7fdf8b83`. Final source SHA-256: `cf87fd36741f607a2153177875150222786e20b6a008b8e29895a0fc17b72ff1`. Production delta: +35/-18; owning-test delta: +116/-6.

## Limits and handoff

This is SQLite acknowledgement provenance only; it proves no native effect, SQL/EVAL/receipt integration, fresh-negative attestation, or coordinator fault behavior. Cancellation/COMMIT-reply loss was not newly fault-injected; existing lock-wait cancellation and ignored-insert/block regressions pass, and the API still returns an acknowledgement only after awaited successful COMMIT. No full service runtime suite was repeated: integrated owner qualification follows in the parent package. No activation, deployments, captures, commits or PRs occurred. Native codec re-export and private coordinator integration remain later work, gated on parent independent review of this exact source/evidence.
