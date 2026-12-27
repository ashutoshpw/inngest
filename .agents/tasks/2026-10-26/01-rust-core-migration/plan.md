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
- [ ] M1 Flow control (partial: function concurrency, throttle, rate limit, idempotency, priority, timeouts, singleton, debounce, batch done; account concurrency pending)
- [ ] M2 Cron, signals, lifecycle (partial: cron triggers, signals, onFailure done; defers, remaining lifecycle events pending)
- [ ] M3 CEL (blocked 2026-12-18: no CEL crate in the offline cargo cache; see status.md)
- [ ] M4 REST, GraphQL, CLI (partial: REST read APIs for events, runs, run jobs and functions done; cancel, cancellations, GraphQL, CLI pending)
- [ ] M5 Postgres and throughput
- [ ] M6 Connect, realtime, observability
- [ ] M7 Release and cutover
  - Before handback, review all open repository PRs: merge those that are ready and close the rest with a comment, leaving no PRs open.

## References

- [Roadmap](references/full-rust-backend-roadmap.md) — milestones, scope, status, known debts.
- [Behavior and persistence contracts](references/behavior-contracts.md) — observable Go behaviour to preserve; a porting checklist.
- [R022 CLI scope](references/r022-cli-scope.md) — accepted command, flag, and validation boundaries for the Rust CLI.
- [R023 config scope](references/r023-config-scope.md) — Go config precedence, discovery, defaults, and Rust environment compatibility.
- [R024 test API scope](references/r024-test-api-scope.md) — test routes, timing flags, and safe reset/pause boundaries.
- [R025 Go e2e scope](references/r025-go-e2e-scope.md) — isolated Go test harness, baseline, and known gaps.
- [Status](status.md) — one dated note per ported feature, newest first.
