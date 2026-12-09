# Operation SQL P2 retention repair

Date: 2026-10-28. State: follow-up repair complete; native 4 remains NEW,
UNRELEASED, UNACCEPTED and inactive. Parent review/acceptance remains open.

This bounded follow-up addresses independent review
`m2-operation-retention-repair-review-20261028-02`, following the original
`m2-operation-sql-independent-review-20261028-01` repair. It changes native
migration 4, operation-store tests, migration refusal tests and this reference.
Production Rust prefixes, APIs and wire codecs are byte-identical to final-03.
Service/status/effect/native peers, native 1–3 and Goose migrations are untouched.

## Discovery and test authoring gate

`native_outbox.id` is INTEGER PRIMARY KEY (a rowid alias); its dedupe key is
UNIQUE. `native_run_status` has a BLOB primary key plus independent rowid.
REPLACE can erase multiple conflict victims, and its DELETE triggers run only
with recursive triggers enabled. Foreign keys protect references, not retained
source, witness or blocked-reason bytes.

The exact-03 source BEFORE INSERT guard rejected safe IGNORE, DO NOTHING and
progress-only UPSERTs. The run AFTER INSERT guard missed UPDATE OR REPLACE,
which dispatches UPDATE and may silently erase the referenced row. A run-ID
replacement can keep foreign_key_check clean while losing diagnostic bytes.

Discovery used 44 ephemeral SQL trials across all four foreign-key/recursive
pragma combinations, recording actual key metadata and trigger dispatch. Safe
conflicts never dispatch AFTER INSERT; progress UPSERTs dispatch UPDATE. Native-3
outbox immutability already rejects UPDATE changes to either conflict key.
UPSERT DO UPDATE uses its own ABORT conflict behavior even under an outer
OR REPLACE, so a UNIQUE failure is not accepted as retention proof. The repair
does not rely on ordering among triggers of the same timing.

The real-SQL owner tests protect retained bytes, associations and statement
atomicity across pending, proven, no_effects, superseded and halted states.
Existing insertion coverage missed UPDATE dispatch and safe conflict handling.
All expectations come from actual committed SQLite values, with diagnostic
bytes pinned before the attempted mutations. No production seam is introduced.

## Repair and controls

The outbox guard now runs AFTER INSERT and rejects either a referenced NEW.id
or a missing referenced source after replacement. This catches both unique
conflict paths, including multiple victims, while allowing ignored insertions
and UPDATE-based progress through the existing native-3 immutability guards.

The added run AFTER UPDATE guard rejects a different OLD.run_id replacing a
referenced NEW.run_id, or any missing referenced run. Ordinary in-place progress
and harmless rowid movement with unchanged run_id remain possible. The existing
run AFTER INSERT and both DELETE guards remain. RAISE(ABORT) restores all victims
and earlier allowed rows of the same multi-row statement.

- [x] Read guidance, schema/conflict paths and existing owner boundary.
- [x] Preserve exact 03 sources and all 02/03 evidence before editing.
- [x] Demonstrate both fresh regressions against exact 03 for intended reasons.
- [x] Verify trigger dispatch and repair only the new native-4 migration.
- [x] Run owner/migration tests, strict Clippy and compile-ready full service.
- [x] Freeze 04 source copies, hashes, commands, diffs and handoff.

## Validation receipts

The original 02 and 03 evidence trees remain byte-identical. New evidence is
`/home/ashutosh/.cache/m2-operation-intent-sql-20261028-04`; `prior-final-03/`
contains exact pre-edit owner/reference sources. All Cargo and source publication
operations use `/tmp/inngest-rust-core-01-cargo.lock` exclusively.

`exact-03-final-regressions-prefail.log` records both new owner groups failing:
UPDATE replacements change actual stored bytes (including clean-FK-check
primary-ID paths), while 140 safe outbox conflict combinations fail with the old
source-retention diagnostic. Existing INSERT replacement groups still pass.
The exploratory first prefail log is retained separately; its unrelated UNIQUE
probe was corrected before the final regression prefail run.

The repaired matrix covers 440 rejection combinations (180 outbox INSERT/UPDATE,
100 run INSERT and 160 run UPDATE/UPSERT), all with the intended retention or
native-3 immutability diagnostic, exact full-row preservation and clean FK checks.
Failed statements are checked before transaction commit, then committed and
checked again; multi-row failures restore earlier statement work. The original
explicit negative-rowid rejection and unreferenced/progress controls also pass.

All 340 safe-conflict/progress combinations pass over four pragma pairs and five
states. These compare actual SQLite storage values, allowing only explicitly
requested attempts/status progress and AUTOINCREMENT bookkeeping. Each safe trial
uses a rollback solely to isolate its next independent control.

- Operation-store: **21 passed**; migrations: **12 passed**.
- Full service: **110 passed**: 83 library, 13 effect dispatch, 7 native run status,
  1 admission, 1 preparation and 5 startup/shutdown. All-target Clippy was clean
  before the full service run; no peer compile blocker or compatibility stub.
- Strict all-target service Clippy, targeted rustfmt and diff checks pass.
- Native 3→4 preservation and old experimental 02/03 native-4 refusal pass.
- Recovery inventory, operation PK reload and schedule candidate EXPLAIN plans
  match exact 03 on Python SQLite 3.37.2; this is not a benchmark.
- Historical native 1–3/Goose 1–5, donor 58/archive and all 54 Go Lua sources match
  preservation receipts. Production prefixes match exact 03 byte-for-byte.
- The workspace Rust delta since this task began contains only the three owned
  files; peer sources did not change during this validation window.

## Compatibility boundary

Native migration 4 remains new, unreleased and unaccepted; the parent authorized
this in-place correction only with exact experimental sources preserved. Applied
old experimental native-4 schemas are refused without rewriting schema or ledger.
This is **not a 4→4 upgrade**. No preserved applied-v4 database was opened,
migrated or rewritten; tests use fresh temporary databases. Future adoption stays
reserved for native 5. SQL evidence grants no native authority or effects proof.
No activation, deployment, capture, commit, PR or delegation was performed.

Exact source hashes, command lines, logs and copies are in the new cache's
`manifest.json`, `commands.json`, `sha256sums.txt`, `sources/` and `HANDOFF.md`.
The parent owns root plan/status linking and independent acceptance.
