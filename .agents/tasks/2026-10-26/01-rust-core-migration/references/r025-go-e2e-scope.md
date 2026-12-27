# R025 Go end-to-end harness

**Date:** 2026-12-27
**Task:** 01-rust-core-migration / R025

## Objective

Run the existing `tests/golang` cases against the Rust `inngest dev` binary,
record each top-level test and file result, and keep non-trivial product gaps
as separate migration backlog items.

## Prerequisites and baseline

- R022 must provide the `inngest` binary and `dev` command.
- R024 must provide `/test` endpoints.
- GraphQL remains unported, so many tests will stop at `/v0/gql` 404. R025's
  acceptance is the committed harness and honest per-test reporting, not a
  green suite before the missing API work lands.
- Initial per-file probe: 7/42 files passed; 20/85 top-level tests passed, 44
  failed, and 21 did not run after a nil-pointer panic killed their file's test
  binary. This was superseded by the isolated top-level test harness below.

## Harness baseline

The first full run used the R021 `inngest-service` behind a temporary command
line stand-in because R022's `inngest` binary was not available yet. It
recorded 25/85 top-level tests passing, 60 failing, none skipped or timed out,
and 7/42 files passing. The run took about 17 minutes. First blockers were 46
GraphQL 404s, six `/test/reset` 404s, three Connect/realtime/AIGateway gaps,
and five reproducible runtime gaps. R111–R115 record those runtime gaps.

The R022 `inngest` binary now builds, but the baseline has not yet been rerun
through it. The stand-in run establishes that the harness works and the
failures are reported per test; it is not acceptance against the real CLI.

## Harness design

Build Rust on the host with `cargo +1.94.0 build --offline --bin inngest`.
Compile `tests/golang` once inside `golang:1.26` with network disabled and the
repository mounted read-only. Run each top-level Go test in an isolated pair:
one Valkey container and one fresh SQLite directory. Join the Rust service to
the Valkey container network namespace to preserve its `127.0.0.1:8288` API
address without host port collisions. Start with `dev --no-discovery --no-poll
--redis-uri redis://127.0.0.1:6379` and the SQLite directory flag from R022.

Use the Go e2e environment (`API_URL`, `INNGEST_DEV`, event key, signing key,
`TEST_MODE`, `DEBUG`, and `TEST_DATABASE=sqlite`). Keep the Rust dev server
keyless unless auth behavior is deliberately under test: Rust enables auth if a
signing key is set even in dev mode.

Pipe `go test -v` through `go tool test2json`. Write a TSV with file, test,
PASS/FAIL/SKIP/TIMEOUT and elapsed seconds; keep per-test server and Go logs.
Add `--only` for focused runs and optional `--strict` for callers that want
test failures to fail the harness. Mark file results `PARTIAL` when `--only`
selects only some tests in a file. Clean uniquely named containers on exit.

## Existing backlog gaps

| Failure | Existing phase |
|---|---|
| GraphQL, run trace reads | R065, R067–R069, R051–R053 |
| `/test/*` | R024 |
| Connect, worker concurrency, debug API | R079–R086, R088 |
| `/v1/realtime` | R076–R078 |
| `checkpoint` 404 and `UnsupportedParallel` | R046, R042 |
| `infer` AIGateway unsupported | R044 |

R021's Go end-to-end tests may stop at GraphQL before reaching step/state-limit
behavior; its focused Rust integration tests remain the current evidence.

## Reproducible product gaps

These failures reproduced in isolation; R025 should report them and leave fixes
to their own phases:

1. `TestSendIdempotentRetry` repeatedly logs `schedule dispatch Store` and
   executes neither function. The suspected seeded-ID collision is unconfirmed;
   check whether unrelated events also stall. The retry loop is in
   `inngest-service/src/lifecycle.rs`.
2. Singleton cancel mode fails at `singleton_test.go:236`.
3. Keyed throttle fails at `throttle_test.go:179`; transport errors are present
   but their cause is not yet isolated.
4. The streaming test function is not scheduled and the service reports it as
   outside the M2 schedule profile; the exact rejection condition is unknown.
5. `TestManyWaitInvalidExpressions` (`wait_test.go:476`) delivered only 18 and
   24 of 51 handler calls within 20 seconds in two runs; the cause is unknown.

`TestSingletonDifferentKeysBothRun` and `TestTimeoutFinish` failed in file
runs but passed alone. One top-level test per process avoids state leakage.

## Validation

- `python3 -m py_compile rust/scripts/go_e2e/run.py`.
- A focused debounce case passes; a known failing case is reported without
  aborting the harness.
- A full baseline run records exactly 85 top-level result rows.
- No harness containers remain after exit.
- The baseline so far used a CLI stand-in; R025 remains partial until the real
  R022 binary passes through the harness.
