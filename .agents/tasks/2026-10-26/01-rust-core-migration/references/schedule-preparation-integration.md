# Schedule source and durable preparation integration

**State:** inactive source/preparation boundary accepted after independent review;
complete effect dispatch and Package A activation remain open.
**Date:** 2026-10-28.

Intake now constructs the native kernel's typed `ScheduleSourceV1` from the
admitted registration and normalized event. App/function identities, function
version/step/retries and receipt/scheduled times are captured before commit.
It emits no effect-shaped queue/group ID. Future event time delays queue `at`,
while the SQL outbox is eligible at receipt time. Unsupported source facts roll
back admission; legacy unversioned rows are never translated by guessing.

`src/schedule_dispatch.rs::prepare_next` samples Valkey TIME before claiming,
uses two-second SQL deadlines, validates canonical source and tenant binding,
persists the complete prepared bytes under the claim, and exposes only the
returned durable witness after its source digest is checked. Existing prepared
bytes win without regenerating UUIDs or timestamps. It performs no EVAL and
starts no worker. A source with an unrecognized schema and a prepared witness
is an invariant halt, not a proven no-effect result.

The preparation boundary's production API is separate from effect dispatch,
native BlockingPolicy wiring, native receipt verification, status association,
and restart policy after an unconfirmed global-block write. Those remain
integration obligations; this document does not accept complete Package A.

## Evidence and primary test owners

`/home/ashutosh/.cache/m2-schedule-source-root01-20261028/` retains commands,
failures and logs. The HTTP/SQLite future-date test also covers inclusive
1980/2100 boundaries, adjacent rejection without writes and immediate outbox
availability. The old preserved root04 binary fails the new process-level
future-availability assertion; its two owned children were reaped. The first
Cargo pre-fix attempt failed for a missing peer module and is explicitly not
counted as a behavior regression.

The current source adaptation passed 60 service unit tests and five startup
process tests before the new preparation module. The additional
`tests/schedule_preparation.rs` real-store integration test passes through
actual Axum registration/intake, file-backed SQLite and authenticated standalone
Valkey TIME/topology admission. It checks newly persisted bytes, recovery of an
existing recipe, retained unsupported source, and a correctly hashed witness
for the wrong source. Preparation leaves Valkey's database empty. The fixture
uses an explicitly seeded prepared row to model recovery; it does not claim
process-crash or lost-ACK effect coverage.

A targeted control removes the witness/source digest binding. The integration
test then fails at the expected invariant assertion; restoring the owner makes
it pass. Strict all-target service Clippy passed. Earlier compilation failures
(missing peer Lua file and an incorrect test Redis convenience method) remain
retained and are not counted as contract evidence. Final source hashes and
updated artifact/proof receipts will qualify their exact snapshot, without
rewriting the accepted historical root04 evidence.

There is no active consumer, SDK execution, Go-store adoption, performance
capture, benchmark, deployment or full migration acceptance here.

## Completed source/artifact qualification

A new frozen run at
`/home/ashutosh/.cache/rust-package-a-source-root01-20261028/` passed all ten
commands: formatting, strict Clippy, the current service suite (60 unit, five
startup process and one preparation integration test), release build, actual
Go SDK checker, smoke/restart, both actual Go/Rust SQLite directions including
native migration 3, and the real TCP source/availability/registration-change
probe. Owned probe children were reaped and no queue item was dispatched.

`source-before.json` and `source-after.json` match. `source-inputs.tar.gz`
archives every declared build/proof input, including the exact Cargo lock,
native source and checked Go Lua inputs. The preserved `inngest-service` SHA-256
is `3adee0a60932000b3d379cfcce2b899806d9a7ff4ab16e7dcbf1a58362a50016`.
`validation-receipt.json` and `evidence-sha256.json` bind the archive, binary,
commands and logs. Later peer changes remain outside this snapshot. No component
review or active worker acceptance is inferred from successful compilation of
inactive B sources in this artifact.

Independent review `m2-schedule-preparation-review-20261028-01` reran both
focused owner tests and found no blocking finding. It verified all 43 evidence
hashes and 110 archived input hashes plus the preserved release binary. Parent
acceptance covers this source/preparation boundary, not the inactive native B
files later changed outside the frozen artifact or the remaining effect gates.
