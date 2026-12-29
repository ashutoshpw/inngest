# Convert the Go Execution Core to Rust

**Date:** 2026-10-26 (rewritten 2026-12-18)

**Task:** 01-rust-core-migration

## Objective

Replace the Go backend with a Rust service by porting the Go behaviour directly,
keeping compatibility with the TypeScript SDK and with existing persisted state.
No shipping Go at completion (external infrastructure such as Valkey, Postgres
and NATS stays external). The user authorized staged implementation; deployment,
production traffic and cutover still need explicit approval.

## Reset — port, don't reinvent (2026-10-30)

The user directed that the migration port Inngest's Go core to Rust rather than
build bespoke infrastructure. Work from 2026-10-28 to 2026-10-30 drifted into
custom low-level mechanisms (a child-process DNS resolver with NSS/glibc
provenance, a forked hyper-util with a custom wake/revocation kernel, a bespoke
OTLP observation crate) and per-change evidence packets. That work is removed
from this branch. It is preserved on branch `rust-core/archive-pre-reset-20261030`
and in `~/.cache/rust-core-archive/uncommitted-20261030.tar.zst` (includes the
large hash inventories omitted from the branch).

Kept: `native-step-state` (state/queue Lua semantics), `inngest-service`
(service, SQLite/Valkey stores, terminal/retry/schedule components) and
`sdk-transport` (SDK request/response codecs, reqwest client). The native-DNS
path was stripped from `sdk-transport`; it uses ordinary reqwest/Tokio
resolution with the existing address policy.

Working rules from here:

- Port the Go behaviour directly; mirror the Go package being replaced and cite
  it. Use standard ecosystem crates (tokio, reqwest/hyper, axum, sqlx, redis,
  tracing/opentelemetry) as-is. No vendored forks, custom executors, wakers,
  resolvers or transport-custody layers.
- Cancellation means dropping futures / aborting tasks; accept the library's
  guarantees rather than engineering stronger ones.
- One reviewable change per task with `cargo test`, clippy and fmt, plus Go
  parity fixtures where a Go oracle already exists. No hash inventories,
  syscall traces or frozen packets.
- Implementation subagents run on Sonnet (Haiku for mechanical work); a single
  independent review per change.
- Run workspace tests with `-- --test-threads=4`; several
  `runtime_accounting` storage tests and
  `operation_dispatch::partial_b_all_failed_sql_diagnostics_process_death_*`
  are timing-sensitive under load (known issue, to fix).

## Milestones

Detail and current status are in the [roadmap](references/full-rust-backend-roadmap.md).

- [x] Foundation and event-to-result slice: registration, intake, outbox, queue worker,
  multi-step/parallel runs, retries, sleep, waitForEvent, invoke, cancelOn, run status,
  real TypeScript SDK end-to-end driver (`rust/scripts/ts_sdk_e2e`).
- [ ] M1 Flow control (partial: function concurrency and its direct semaphores, throttle, rate limit, idempotency, priority, timeouts, singleton, debounce and batch are implemented; account concurrency, function-run concurrency, step throttle, and cross-process constraint/backlog behavior remain)
- [ ] M2 Cron, signals, lifecycle (partial: cron triggers, signals, onFailure done; defers, remaining lifecycle events pending)
- [ ] M3 CEL (partial: the `cel` 0.16.1 crate is in use; Go compatibility gaps in expression parsing, bindings and SQL lowering remain in status.md)
- [ ] M4 REST, GraphQL, CLI (partial: signed event/run/trace queries and legacy FunctionRun event/batch/history readback are implemented; production history writes, GraphQL mutations/cancel/rerun, remaining REST routes and CLI commands remain)
- [ ] M5 Postgres and throughput
- [ ] M6 Connect, realtime, observability (partial: dev Connect worker routing/debug gRPC and dev HTTP/WebSocket Realtime are implemented; cross-process Realtime, SSE/tee, durable endpoints and full traces/metrics remain)
- [ ] M7 Release and cutover
  - Before handback, review all open repository PRs: merge those that are ready and close the rest with a comment, leaving no PRs open.

## Direct-worker cancellation acceptance gate

- [ ] Close the response check-to-write race with a native direct-mode fence.
  The direct mode installs idempotent pause, run-state/idempotency and queue
  wake markers in that order; local Lua guards reject mutations after their
  domain marker, and startup/resumer recovery replays partial installs. The
  remaining gate is to bind invoke publication to the active direct-run and
  consumed-cancellation authority in its SQLite transaction, then test a
  cancellation committed between the final SQL check and first executor
  mutation, including pause resume, a would-be successor and replay. Preserve
  the Go-shared scripts for the legacy worker.

## Direct worker start rollout and rollback

`inngest dev` and `inngest start` now select the worker mode automatically.
An empty migrated store starts direct and writes the durable marker in the same
immediate SQLite transaction that acquires the service lease. A marked store
restarts direct. An unmarked store with any existing application or workflow
rows, including a fully drained Go-only store, remains legacy automatically and
refuses `--direct-worker`. Active legacy leases and unfinished legacy work also
keep automatic startup on legacy. Existing populated stores require the
reviewed, explicit `inngest store transition` offline command, which rechecks
blockers, creates and verifies a no-clobber backup, syncs its directory, and
writes the marker before a direct restart. Marker/owner inconsistencies fail
closed. The transactional classification and operator-facing inspector are
documented in [Rust worker mode](../../../../docs/RUST_WORKER_MODE.md).

Both mode flags remain available for startup: `--legacy-worker` selects the
compatibility dispatcher for an unmarked store, and `--direct-worker` starts a
fresh unmarked store or restarts a marked one. The flags cannot be combined. A
direct marker is durable; downgrading after direct writes requires stopping
service processes and restoring the matching pre-transition SQLite and Valkey
backups as a pair.

The no-flag default is verified by a clean isolated release binary against the
default Go and TypeScript SDK suites. The exact binary fingerprint and dirty
source archive status are recorded in [status](status.md); the test-only retry
seam is limited to scaling the default backoff table in service harnesses and
defaults to Go timing in production.

## References

- [Roadmap](references/full-rust-backend-roadmap.md) — milestones, scope, status, known debts.
- [Behavior and persistence contracts](references/behavior-contracts.md) — observable Go behaviour to preserve; a porting checklist.
- [R022 CLI scope](references/r022-cli-scope.md) — accepted command, flag, and validation boundaries for the Rust CLI.
- [R023 config scope](references/r023-config-scope.md) — Go config precedence, discovery, defaults, and Rust environment compatibility.
- [R024 test API scope](references/r024-test-api-scope.md) — test routes, timing flags, and safe reset/pause boundaries.
- [R025 Go e2e scope](references/r025-go-e2e-scope.md) — isolated Go test harness, baseline, and known gaps.
- [Status](status.md) — one dated note per ported feature, newest first.
