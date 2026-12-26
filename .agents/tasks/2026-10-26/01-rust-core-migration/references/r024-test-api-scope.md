# R024 Test API and timing controls

**Date:** 2026-12-26
**Task:** 01-rust-core-migration / R024

## Objective

Port Go `pkg/testapi` behind `TEST_MODE=true`, plus `--tick` and
`--retry-interval`; keep `--queue-workers` in R022 because the worker setting
already exists there.

## Accepted behavior

- `GET /test` and `/test/`: `200 OK`.
- `POST /test/function/pause?fnId=`: validate UUID (`400 Invalid fnId`), then
  pause that function's queued work and return `200 OK`.
- `GET /test/queue/function-queue-size?accountId=&fnId=`: validate both UUIDs;
  return `{"count":N}` for due work through now plus two years, excluding
  leased items; failures return `500 Internal server error`.
- `POST /test/function/runs/cancel?accountId=&fnId=&runId=`: validate fields,
  pause the function, request cancellation, and return `200 OK` or a clean 500.
  Do not repeat Go's fall-through bug that writes 500 and then attempts 200.
- `POST /test/reset`: expose only in test mode. Never flush a configured
  external Valkey database without proving it is dedicated to test data. If a
  safe scoped reset cannot be implemented, return an explicit unsupported
  response and document the gap rather than claim Go parity.
- `--tick` is milliseconds (default 150; zero means 150) and controls worker
  polling. `--retry-interval` is seconds (default 0); zero keeps the Go table
  backoff, positive values use a fixed delay without jitter, and a valid
  `Retry-After` still wins. The test-only backoff divisor must not scale a
  configured fixed delay.
- `--queue-workers` stays 100 by default and maps to the existing worker pool.

## Implementation notes

Use a service-session tick setting so it can later map to the native Redis
consumer. Keep retry interval state near lifecycle scheduling. A function pause
must not prevent the cancellation operation from being processed; the worker's
claim path and cancellation wake-up need separate treatment. Prefer testable
service setters over new required `Config` fields because tests construct
`Config` directly.

R022 owns CLI parsing and binary startup. R024 only adds and wires its `tick`
and `retry-interval` settings. R008 later changes the worker to the Redis
consumer and must carry the same settings forward.

## Verification

Port the Go pause/cancel integration behavior, add server response-table tests,
and exercise fixed retry delay, pause, cancellation, and queue size through the
Rust service. Run focused server/service-dispatch tests, the TypeScript SDK
suite, formatting, strict Clippy, and the full four-thread workspace suite.

## Known gaps to track

- Go's reset flushes in-memory Redis only; Rust requires external Valkey and
  also stores related state in SQLite. An unscoped Redis flush is unsafe.
- The existing Rust worker polls at 200 ms and cron at 500 ms; neither is yet
  wired to Go's `--tick` default of 150 ms.
- Go tests that rely on GraphQL cannot run against Rust until GraphQL is ported.
