# M1 service foundation validation

> **Historical snapshot:** The original M1 validation below recorded the
> pre-M2 service boundary. Its 15-test count, file hashes, 501 event response,
> and no-native-ledger statements do not describe the current tree. M2 added
> event intake and a separate `native_schema_version` ledger. Current code
> has since received further shutdown, decoding and registration corrections.
> The 40-test addendum below is also a preserved earlier snapshot; its hashes
> are not a current-tree claim. Current integration validation is being bound
> to frozen source manifests and artifacts before acceptance.

**State:** frozen root04 qualification accepted after independent evidence review; subsequent worker packages remain unqualified.  
**Date:** 2026-10-28.  
**Checkout:** `/home/ashutosh/.t3/worktrees/inngest/rust-core-01-compatibility-baseline`.  
**Branch/base:** `rust-core/01-compatibility-baseline` at
`000a5b344d7cba6ffbcbf2bb55596e5f14e7a2e8`; implementation is uncommitted.  
**Scope:** M1 standalone service foundation only.

## Delivered boundary

The binary in `rust/crates/inngest-service` owns startup/configuration, process
health, authenticated SQLite + Valkey readiness, bounded authenticated function
registration/readback over the existing SQLite schema and Goose migration
ledger, explicit unsupported-event rejection, and graceful shutdown. It does
not call or launch Go. Its checked-in Rust-owned migration SQL files are
byte-identical to the five current Go migration files, and the binary build no
longer reads Go source. The package has no declared license metadata; the
repository's SSPL/Apache status is unresolved and this work makes no distribution
claim.

At the original M1 boundary, the event route returned HTTP 501 and did not
mutate event/run tables. M2 later added transactional intake and schedule
outbox rows. There is still no queue consumer, SDK HTTP request, checkpoint,
or run execution. This unreleased binary must use an isolated SQLite
file and must not run as a second migration owner beside Go. The scope is a
functional foundation, not the first complete event-to-result slice.

## Validation run

- `cargo +1.94.0 check --manifest-path rust/Cargo.toml -p inngest-service` —
  passed.
- `cargo +1.94.0 test --manifest-path rust/Cargo.toml --locked -p inngest-service`
  — **15 passed, 0 failed, 0 ignored**. Coverage includes config/secret handling,
  auth, migration parsing and ledger behavior, schema idempotence/upgrade,
  readiness, failed Valkey startup, stable registration, restart readback,
  unsupported-event non-mutation, and graceful shutdown.
- `cargo +1.94.0 build --manifest-path rust/Cargo.toml --locked --release -p inngest-service`
  — passed; output is `rust/target/release/inngest-service`.
- `cargo +1.94.0 clippy --manifest-path rust/Cargo.toml --locked --workspace --all-targets -- -D warnings`
  — passed.
- `cargo +1.94.0 fmt --manifest-path rust/Cargo.toml --all -- --check` — passed.
- `cargo +1.94.0 metadata --manifest-path rust/Cargo.toml --locked --no-deps --format-version 1`
  — passed. `inngest-service` is the only workspace member; its `license` field
  is null.
- Rust migration copies compared byte-for-byte with Go migration versions
  `000001`–`000005` — all five matched. Their SHA-256 values are recorded below.
- Real authenticated-Valkey service/restart smoke:

  ```sh
  python3 rust/scripts/m1_live_smoke.py \
    --valkey-server /home/ashutosh/.cache/valkey-8.0.11/source/src/valkey-server \
    --service-bin rust/target/release/inngest-service \
    --descriptor-output /tmp/inngest-m1-function-config.json
  ```

  Passed with health 200, readiness before and after restart, registration
  readback after restart, event route 501, unchanged database counts, and both
  service exit codes 0. The smoke owns temporary loopback ports, SQLite, Valkey,
  and child cleanup.
- Actual persisted descriptor decoded through the repository's Go reader:

  ```sh
  /home/ashutosh/.cache/go1.26.4/go/bin/go run \
    ./rust/scripts/m1_go_function_config_check.go \
    /tmp/inngest-m1-function-config.json
  ```

  Passed: `Go inngest.Function readback passed`. It checked function UUID/version,
  name/slug, event trigger, canonical step URI, and retry count. The Go reader is
  transitional migration tooling and must be removed at the final zero-Go gate.
- `gofmt -d rust/scripts/m1_go_function_config_check.go`,
  `python3 -m py_compile rust/scripts/m1_live_smoke.py`, and `git diff --check`
  passed.
- `scripts/check-plan-status.sh` still fails only on the previously known,
  unchanged invalid status in `docs/plans/run-ai-debugging.md`.

Toolchains were Rust/Cargo 1.94.0 and Go 1.26.4 on Linux amd64. SHA-256 at
final M1 validation time:

| Artifact | SHA-256 |
|---|---|
| Release service binary | `101676ce3f77ca185d8e31e89fe50968550e3f8d0821b3332b643e9eaaf4de73` |
| `rust/Cargo.toml` | `e6c1d36ce4682f24c77624f142e57b20b2c23577522302e62cadaa42489bbe13` |
| `rust/Cargo.lock` | `ee2a6cdfb2945c9a9b895ea6b001deb6d028427f5c8c9d65f5fda4bd75c33d74` |
| Migration runner | `e173924cce361e037763c3fcab3ccc6d559926bba52e462f87bd3654e70c30ae` |
| Service library | `c786db7a811032d67b8daf979750a3d016bd1991a7d9b206f34f5d921772bdf9` |
| Rust migration `000001` | `bb1ad040b0fc9e681c4e8e3305f6156a8ce43ff20de88c47fd9f224e445db61b` |
| Rust migration `000002` | `fc8327bf00fe817fe34ae6078da700d08018347b6fb0f762922186dce0377579` |
| Rust migration `000003` | `49b391639ce3bfb5cbee5de1e37b01efa877d525fef28d1a8b9427fa0a3f4f0a` |
| Rust migration `000004` | `18bc37a681eacc7fe9fd6452d46b623f995681815fd90c7d63acb91b0ee39061` |
| Rust migration `000005` | `05ea8cebb0f51c092a04f2012aac4465b9a6fd4d9c379f15aecb7d97b4aaad0b` |
| Live smoke harness | `07f763ad521dfdebb131e9cce3f8ea87dfcd20d78a525bf7f671339fb17b6ce5` |
| Temporary Go reader | `da8ba7dd4eca72b2af0715487b4611bd8e7de7f69ac2f1cdeae476752de7848a` |

An initial attempt to run the Go reader through `/usr/bin/go` failed because that
binary is Go 1.18.1 and cannot parse this repository's Go 1.26.4 `go.mod`; the
cached Go 1.26.4 toolchain above succeeded. This is an environment selection
issue, not a Rust descriptor failure.

## Current tree revalidation (2026-10-28)

The initial M1 snapshot above is preserved as history. After M2 intake and the
M1 review follow-up, the current service tree was revalidated with Rust/Cargo
1.94.0, Go 1.26.4, and the local authenticated Valkey 8.0.11 binary on Linux
amd64:

- `cargo +1.94.0 fmt --manifest-path rust/Cargo.toml --all -- --check` — passed.
- `cargo +1.94.0 test --manifest-path rust/Cargo.toml --locked --offline -p inngest-service` — **40 passed, 0 failed, 0 ignored**.
- `cargo +1.94.0 clippy --manifest-path rust/Cargo.toml --locked --offline -p inngest-service --all-targets -- -D warnings` — passed.
- `cargo +1.94.0 build --manifest-path rust/Cargo.toml --locked --offline --release -p inngest-service` — passed.
- `python3 -m py_compile rust/scripts/m1_live_smoke.py`, Go `gofmt -d`, and `git diff --check` — passed.
- Authenticated Valkey restart smoke passed. It checked health 200, readiness
  before and after restart, registration/readback persistence, clean service
  exits, and empty-event-key 503 rejection with unchanged event/run counts.
- The resulting persisted descriptor passed the current Go checker through
  `pkg/inngest.Function`: typed validation, Go-computed deterministic function
  ID, Go `slug.Make` for an omitted SDK ID, Go `NormalizeAppURL` for the raw
  step URL, step retry conversion, and the idempotency-to-RateLimit mapping.
- SQLite refusal paths leave an existing database in its prior journal mode;
  successful migration enables WAL only afterward. `/ready` bounds SQLite
  pool wait at 250 ms. Valkey plaintext is loopback-only with bounded probe
  timeouts, and graceful shutdown has a 30-second drain deadline.

SHA-256 values of the earlier 40-test revalidation (historical; superseded by
subsequent code repairs and not current-tree evidence):

| Artifact | SHA-256 |
|---|---|
| Release service binary | `7b66c8c75baab3b187d658246205e07b177100a28aadffb3a9247ab87ea5d4bc` |
| `rust/Cargo.toml` | `e6c1d36ce4682f24c77624f142e57b20b2c23577522302e62cadaa42489bbe13` |
| `rust/Cargo.lock` | `20cd6b21187bebb3718852b1661e8e561249af0ac44cae34d152540fb332f063` |
| Service library | `5799e4e98f50681d9421cf9a345b9ce99b3b023d089d5c5355aea2d75b9d9135` |
| Event intake | `2b05603ffe6afd6616ca29753f0045f4c7680f8082fc9235b2fc962bb3c2c06d` |
| Configuration | `05525d0d8511466dac2e225377248d9d1569a742ee97121ead4e7021313417e4` |
| Authentication | `ce51614c3752ee7c1b9edd0e9ac07e65a8b4595e3d518204c0fcd51fee172149` |
| Valkey adapter | `ab99618f47e4d9184d4e7019d9978b7fea0fe4141840eb6211a3ee2c71f43e7d` |
| Migration runner | `74d9954bce331c6490907bf8998e5102d9abb03f67646310e2f6550344972ea3` |
| Binary entry point | `760003903e0b3945bfb2eb8f3494c008e005c31a9299cf044abe7519e487f7f7` |
| Live smoke harness | `728395d42c3be1db4e53026e9ae68c174d08cb956455afa52bea273a85c9728e` |
| Temporary Go readback checker | `7e3b9d3614ecb9eaf4a29b677f8785f04638d61b2d4b17466d0861c79fdc54d3` |

The old 501 event-route expectation and the “no native ledger” statement are
historical only. Current event admission and the separate M2 ledger are
documented in the service README and M2 recovery design. Queue-consumer and SDK
execution remain unimplemented and blocked on independent design acceptance.

## Remaining migration work

M1 review fixes above are author-validated and await fresh independent review.
Registration validation is intentionally a literal-event, single-step subset.
Postgres, production API/gateway coverage, supported SDK
policy, private-cloud inventory, worker/queue recovery and fencing, telemetry
parity, zero-Go tooling/artifact enforcement, platform/release qualification,
licensing, performance, cutover, and rollback retirement remain open. M2 queue
consumer work must wait for an explicit intake/enqueue, checkpoint/discovery,
lease-loss/expiry, lost-ACK, and failed-finalization recovery design. The
response-owner collector remains STOPPED; no measurement or pilot was run.

## Frozen root04 qualification, 2026-10-28

This addendum supersedes earlier validation counts for its recorded snapshot.
It qualifies M1 foundation and the bounded M2 intake boundary, with no active
queue consumer or SDK worker. Evidence root:
`/home/ashutosh/.cache/rust-service-frozen-root04-20261028/`.

- Rust 1.94.0 offline/locked: 51 unit tests and five real-process startup tests
  passed; formatting, strict all-target Clippy, and release build passed.
- Real authenticated Valkey smoke/restart and the actual Go 1.26.4 SDK
  conversion/identity checker passed.
- Actual Go SQLite migrations and BLOB-keyed typed readers passed in both
  sequential creation/reopen directions; see [SQLite qualification](m2-sqlite-compatibility.md).
- All nine command receipts exit zero, and all 34 declared input hashes remained
  unchanged throughout. The release artifact is preserved as `inngest-service`
  under that evidence root, SHA-256
  `084fc79df451dadf80b202a01684a1e037c069ccee389b646a7906c158968d1f`.
- `validation-receipt.json`, `source-before.json`, `source-after.json`,
  `artifact-preservation.json`, and `evidence-sha256.json` bind commands, logs,
  source and binary. The independent root03 review found no additional bounded
  production blocker; its two validation objections are addressed by the
  corrected six-row assertion and these completed executions. Independent
  evidence closure remains pending.

The workspace lock subsequently changed for inactive library ports. This is
snapshot/artifact evidence, not certification of later workspace changes.
No exact source archive is claimed for the original lock. Startup cancellation
is exercised during AUTH/PING and SQLite connection contention, not midway
through DDL or COMMIT. Arbitrary filesystem failures, concurrent migration
ownership, full registration/JSON parity, Postgres, worker recovery, performance,
and complete migration remain open. Transitional Go oracles must leave the final
zero-Go product/tooling repository.

Independent review `m1-service-evidence-closure-20261028-04` verified all 37
indexed hashes, preserved binary, both actual migrated databases and sequential
ownership proofs. It closes both root03 validation objections for this artifact.
Parent acceptance is recorded for this bounded source/evidence scope only.
At review time 33/34 source inputs matched; only the later workspace lock differed.
Subsequent Package A source changes require their own qualification.
