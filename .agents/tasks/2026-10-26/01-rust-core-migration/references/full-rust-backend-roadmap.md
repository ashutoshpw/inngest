# Rust backend roadmap

**State:** active. Last updated 2026-12-18.

## Goal

Replace the Go execution core and backend with a Rust service by porting the Go
behaviour package by package. Go source is the reference and is never modified
by this work. The service must keep working with the unmodified TypeScript SDK
and with existing Go-written persisted state (SQLite, Valkey).

Completion also means no shipping Go (runtime, subprocess, Cgo or required
build tooling). External infrastructure (Valkey, Postgres, NATS) stays
external. Cutover, deployment and production traffic are separate decisions
that need the user's explicit go-ahead.

## Process

Defined in the plan's "Reset — port, don't reinvent" section:

- Read the Go package being replaced, port its behaviour, cite it in the code
  and in the status note. Prefer a thin vertical slice that works end to end.
- Standard crates only (tokio, reqwest, axum, sqlx, redis, tracing). No forks,
  custom executors/resolvers/FFI, hash inventories or frozen evidence packets.
- Port the Go Lua scripts unchanged (embedded by `native-step-state/build.rs`).
- One small commit per feature. Before each commit: `cargo fmt --all --check`,
  `cargo clippy --workspace --all-targets --offline -- -D warnings`,
  `cargo test --workspace --offline -- --test-threads=4`.
- SDK-visible features add a case to `rust/scripts/ts_sdk_e2e` and run it
  against the real TypeScript SDK (`python3 rust/scripts/ts_sdk_e2e/run.py --with-retry`).
- Record each ported feature in `status.md` with the Go functions it mirrors and
  the differences from Go.

## Workspace

| Crate | Role |
| --- | --- |
| `rust/crates/native-step-state` | State and queue Lua semantics (Valkey): enqueue, save step, continue, retry, finalize. |
| `rust/crates/inngest-service` | The service: HTTP intake/registration/run status, SQLite stores, outbox, queue worker, pauses, cancellation. |
| `rust/crates/sdk-transport` | SDK request/response codecs, signed HTTP client, retry policy, opcode option decoding. |

## Done (foundation and event-to-result slice)

Verified by `cargo test` and the real TypeScript SDK driver (16 cases):

- Registration with Go-compatible URL/ID normalization; event intake with
  exact-trigger matching, 24h run dedupe on `event.data.id`; SQLite migrations
  shared with Go's Goose ledger; native run status.
- Queue worker pool (`INGEST_QUEUE_WORKERS`, default 100), per-item leases,
  scavenging; multi-step runs, `Promise.all` parallel steps.
- Opcodes: StepRun, StepError/StepFailed (replayed to the SDK), Sleep, WaitForEvent
  (with `if` expressions, see M3), InvokeFunction, RunComplete.
- Retry/backoff (`TableBackoff`, `Retry-After`), terminal failure with the SDK's
  error, `function.finished`/`function.cancelled` events, `cancelOn`.

## Milestones

Status values: not started, partial, done.

### M1 — Flow control (partial)

Go: `pkg/execution/queue` (partition/backlog/constraints), `pkg/execution/state`
throttle/rate-limit/debounce/batch/singleton packages, executor `Schedule`.

- Done: worker concurrency, per-run item leases, event-ID idempotency, retries,
  function concurrency (number/object/array, custom keys, claim gate), rate limit
  (drops events at schedule), throttle (delays starts at claim), function
  idempotency key (rate limit of one run per 24h per key), run priority
  (`priority.run`, queue score and item time), function timeouts (start/finish,
  `timeouts.rs`), singleton (skip/cancel, `singleton.rs`), debounce
  (`debounce.rs`), event batching (`batch.rs`).
- Not started: account concurrency.
  Registration refuses these options.

### M2 — Cron, signals, lifecycle (partial)

Go: `pkg/execution/runner` (cron), `pkg/execution/state` signals,
`executor` finalize/lifecycle, defers (`docs/defer.md`).

- Done: `function.finished`/`function.failed`/`function.cancelled`, `cancelOn`,
  `waitForEvent`, `step.invoke`, `step.sleep`, cron triggers
  (`inngest-service/src/cron.rs`), `step.waitForSignal` with `POST /v1/signals`
  (`signals.rs`, `pause.rs`), `onFailure` handlers (event trigger
  expressions on `inngest/function.failed`).
- Not started: defers, `step.sendEvent` verification, lifecycle events beyond
  finished/failed/cancelled, wildcard event triggers.

### M3 — CEL (not started)

Go: `pkg/expressions`, `pkg/run/cel.go`.

- Today `inngest-service/src/expression.rs` evaluates only the simple forms the
  TypeScript SDK emits for `waitForEvent` (field access, comparisons, boolean
  operators). It is a stopgap, not CEL. No CEL crate is available offline;
  porting needs one added to the vendor cache, otherwise this milestone is blocked.
- Needed: event trigger `if`, cancelOn `if`, idempotency, concurrency/throttle keys,
  batch/debounce keys, and SQL lowering of filters.

### M4 — REST, GraphQL, CLI (REST read APIs done 2026-12-18)

Go: `pkg/api` (v1/v2), `pkg/coreapi` (GraphQL `/v0/gql`), `cmd`, dev server UI APIs.

- Today: `/health`, `/ready`, `/fn/register`, `/e/{key}`, `/v1/apps/{id}/functions`,
  `/native/v1/runs/{id}`, `/v1/events[/{id}[/runs]]`, `/v1/runs/{id}[/jobs]`, `/v1/functions`.
- Needed: dev-server routes, run/event/function REST and GraphQL reads, `invoke`,
  `/fn/remove`, the CLI (`start`, `dev`).

### M5 — Postgres and throughput (not started)

- Postgres storage (the Go CQRS layer already supports it) beside SQLite.
- History/trace persistence, block store, queue sharding, Redis/Valkey cluster.
- Load tests against the Go service for throughput parity.

### M6 — Connect, realtime, observability (not started)

Go: `pkg/connect`, `pkg/execution/realtime`, `docs/durable-endpoints`, tracing/metrics.

- Connect gateway and worker sessions, realtime SSE/WebSocket, Durable Endpoints,
  OpenTelemetry traces/metrics (`/metrics`).

### M7 — Release and cutover (not started)

- Rust release builds and packaging (including the npm wrapper), CI.
- Retire Go: remove first-party Go code, vendored modules and the Go oracle
  helpers (`*.go` fixtures under `rust/`) once their behaviour is covered by
  recorded fixtures.
- Staged rollout and rollback plan; requires explicit user approval.

## Known debts

- `runtime_accounting` storage tests and
  `operation_dispatch::partial_b_all_failed_sql_diagnostics_process_death_*` are
  timing-sensitive under load; run with `--test-threads=4`.
- `rust/crates/inngest-service/src/runtime_accounting.rs` is storage that no
  runtime path uses yet.
- `rust/scripts/m2_sqlite_compatibility.py` is a Go/Rust SQLite reopen check with
  its own receipt format; simplify when the Go checker is retired.
- Supported SDK version policy and cloud-only behaviour are undecided.
