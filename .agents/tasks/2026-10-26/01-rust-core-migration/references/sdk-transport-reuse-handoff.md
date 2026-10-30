# Selective SDK transport reuse handoff

**Date:** 2026-10-28. **State:** implemented, author-validated, uncommitted;
independent review and service integration remain open. This package does not
complete M2 or qualify the full zero-Go backend.

The controlling [full roadmap](full-rust-backend-roadmap.md),
[r4 recovery design](m2-recovery-design.md), and
[reuse assessment](runtime-reuse-assessment.md) govern this package. Parent
plan/status acceptance and all worker/startup/store changes remain parent or
peer ownership.

## Scope and source delta

New inactive library: `rust/crates/sdk-transport/`. Its public interfaces take
stored source values for initial/replay bodies, bounded signed HTTP calls,
response transport metadata, and pure retry decisions/timestamps. No dependency
on native-step-state or sdk_response, no service manifest/source activation,
and no worker, queue, intake/outbox or migration import was introduced.

Only donor `sdk_request.rs`, `sdk_http.rs` and `retry.rs` were adapted. Source
headers and `SOURCE-INVENTORY.json` retain exact source hashes and HEAD
`5a451ff9362f252be22461d00ad57c9d98775501`. Final read-only verification matched
all 58 files in the parent's preservation manifest. Current checkout Go sources
and fixture hashes are inventoried separately; existing literal fixtures are
read directly, so no donor fixture or FFI experiment was copied. No historical
test claim transfers.

The workspace member was appended/merged under
`/tmp/inngest-rust-core-01-cargo.lock`; peer native-step-state membership was
preserved. All manifest mutations, lockfile generation and Cargo validation
were serialized with that shared flock. The service's async Redis manifest
was untouched. The parent still owns final frozen service/workspace checks.

Corrections relative to the donor:

- Inline request cap is 1 MiB inclusive, with a raw source budget before
  construction; oversize state/body errors before DNS/network. No use_api
  fallback or state endpoint client exists. Raw saved-step duplicate keys now
  reject as in the Go corpus; event last-key-wins and raw input-prefix behavior
  remain distinct. Initial version is fixed at -1; replay uses the negotiated
  64-bit version supplied from actual metadata.
- Caller deadlines include construction/DNS/connect/body, capped at r4's 20s
  whole exchange and 2s dependencies. The caller supplies a real cancellation
  future for ownership loss/shutdown. Public egress is default; explicit
  loopback admission never grants arbitrary private-network access. DNS results
  are validated and pinned; proxies, redirects, pooling and hidden HTTP retries
  are disabled. The decoded HTTP response cap is explicitly 1 MiB for this
  profile, replacing the donor's unexamined 8 MiB limit.
- HTTP 201 stream envelopes normalize status/body/header overlays before
  SDK/version/NoRetry/RetryAt decisions. Raw body JSON and legacy double encoding
  follow Go transport behavior without importing a generator/response owner.
- Pure retry policy distinguishes request/user, infrastructure and ownership
  loss. Go defaults are four retries/five effective dispatch attempts, with 21
  initial scheduling attempts. TableBackoff and 0..29,999ms caller-sampled jitter
  replace hidden randomness; valid RetryAt replaces backoff and stays separate
  from NoRetry. Go date layouts, year-69 pivot, UTC local-profile named zones,
  whole-second reference clocks and 1s–24h clamps are explicit.

## Fresh validation and test ownership

Cached Rust **1.94.0** completed the following with no network dependency and
with the shared lock held for each command:

```sh
cargo +1.94.0 test --offline --frozen --manifest-path rust/Cargo.toml -p sdk-transport
cargo +1.94.0 build --offline --frozen --manifest-path rust/Cargo.toml -p sdk-transport
cargo +1.94.0 clippy --offline --frozen --manifest-path rust/Cargo.toml -p sdk-transport --all-targets -- -D warnings
cargo +1.94.0 fmt --manifest-path rust/Cargo.toml -p sdk-transport -- --check
```

**10 integration tests passed.** The primary wire owner is a real local HTTP
peer comparing actual signed initial and negotiated replay bodies against the
independent Go literals, including identity headers and query encoding. Other
cases cover malformed corpus inputs; inclusive 1 MiB/pre-network limits; actual
SSRF admission; HTTP retry metadata and 201 overlays; decoded gzip limits;
unknown encodings; redirects; closed connections/truncated bodies; deadlines
and cancellation of stalled body reads. Pure retries are guarded against Go
source constants and independent date/attempt answers. There is no Go process
in these library tests or in the library.

The test-authoring gate retained distinct wire, transport/fault, security and
retry contracts at their strongest boundary. Donor private-helper predicates,
self-comparisons and redundant request assertions were not copied. Public APIs
are future worker interfaces rather than test-only exports. Production Rust
is 1,109 lines; test Rust is 786 lines at this snapshot.

The saved-step duplicate-key regression was also run with donor-style
permissive Value decoding: the independent corpus test failed with exit 101
because duplicate-key state was incorrectly accepted. After exact source
restoration, the same targeted frozen test passed. Mutation and restored source
hashes and both logs are retained.

Evidence cache:
`/home/ashutosh/.cache/rust-runtime-reuse-root01-20261028/sdk-transport/`.
`receipt.json` records commands, exit codes, source hashes, toolchain, donor
verification and source-delta SHA-256; `validation.json` links full logs;
`source-delta.patch` records the exact donor-to-library change;
`duplicate-key-regression.json` links the negative and restored proof. These
are author evidence for this source snapshot, not independent acceptance.

## Required follow-up and qualification limits

The future reviewed worker must bind deadlines/cancellation to lease authority,
persist negotiated rv and retry witnesses, use parsed HTTP RetryAt without
recomputing relative headers on a later clock, and fence every continuation,
retry and terminal write. Transport cancellation cannot undo an SDK side effect.
Real DNS rebinding/fault resolver campaigns, TLS/certificate/platform behavior
and dependency/license/security qualification remain open; a localhost pinned
connector test does not establish all of them.

Generator opcode parsing, semantic successful/fatal output handling, individual
64 KiB output bounds, StepError/StepFailed transitions, defers, full SDK response
effects, queue/checkpoint/terminal recovery and actual Go-store resumed execution
are deferred to their reviewed packages. Existing opcode/httpdriver corpora
remain mandatory inputs to that work. Full state API/use_api is **mandatory M4
scope**, not waived by this bounded inline package. SDK language/version support
policy and dependency pins remain separate qualification decisions.

No service activation, broad service suite, benchmark/performance capture,
deployment, traffic, commit, PR or delegation was performed by this package.

## P2 query/date compatibility addendum — 2026-10-28

**State:** both inactive SDK review P2s repaired and author-validated; writes
stopped for fresh independent review. The original receipt above remains an
unaltered historical snapshot. This addendum supersedes its query/date
qualification only; it does not grant service integration or M2 acceptance.

The change owns only `src/sdk_http.rs`, `src/retry.rs`, the existing
`tests/contracts.rs`, and this addendum/evidence. No dependency, manifest,
lockfile, service, worker, store, capture, benchmark, commit, PR, or delegation
change was made.

- Query construction now follows the actual Go driver at
  `pkg/execution/driver/httpdriver/httpdriver.go`: `url.ParseQuery` errors discard
  only invalid fields, `Set` replaces every decoded `stepId`, and `Values.Encode`
  sorts raw byte keys while preserving duplicate value order. The private byte
  decoder rejects invalid percent escapes, skips fields containing unescaped
  semicolons, and preserves non-UTF-8 bytes. The encoder leaves `~` literal and
  emits `%2A` for `*`, with Go's space/plus and uppercase percent semantics.
- Date parsing now implements the field grammar of the layouts actually tried
  by `pkg/dateutil/dateutil.go`, using Chrono only for calendar construction.
  It validates numeric field widths, calendar bounds, hours 0–23, minutes and
  seconds 0–59, named-zone shapes and signed zone-name bounds. Go's valid
  exceptions remain: numeric offset hours through 24 and minutes through 60,
  UTC overriding a numeric offset in Time.String, unknown/GMT+N names preserving
  the UTC instant in this UTC local profile, ignored weekday consistency,
  year-69 pivot, and comma/period fractions truncated to nanoseconds. No API
  exports, flags, wrappers, injection hooks, or test-only production seams were
  added.

The authoring gate retained exact query bytes at the existing signed local TCP
peer and a distinct retry-date rejection/valid-control table at the public retry
API. The peer now includes punctuation, duplicate keys, replacement step IDs,
partial invalid-query recovery, escaped semicolons, invalid escapes, empty
fields, and raw non-UTF-8/NUL bytes. Date coverage adds **68 cases: 40 invalid and
28 valid controls**, including leap-second rejection across every seconds-bearing
layout, zone-name families, date/clock/offset/year boundaries, and valid offsets,
fractions and weekday controls. The existing 10 contract tests remain, with one
new date contract: **11 passed, 0 failed**.

The new regressions ran against the pre-fix production files and both exited
**101**, each with **0 passed / 1 failed / 10 filtered**. The peer failure was
exactly `token=%7E*` versus `token=~%2A`; the date failure included both reported
bad timestamps (`1700000040000` for second 60 and `1700000010000` for `banana`)
instead of `None` and fallback `1700000015130` (15,000ms backoff plus 7ms jitter).
After repair, each focused command passed **1 / 0 / 10 filtered**. The unchanged
reviewer repro at `/tmp/sdk-transport-review-7m9a9lmw/tests/reviewer.rs` passed
**4 / 0 / 11 filtered**, including its `GMT+1` valid control.

A temporary Go oracle **was executed**, using cached **Go 1.26.4**, the actual
repository `pkg/dateutil.ParseString`, and standard-library `net/url` with
`time.Local=UTC`. It supplied **6 query answers and 81 distinct date answers**
(the 68 new date cases plus 13 additional existing valid controls). Rust tests
retain literal answers; neither the package nor its tests invoke Go.

Every Cargo invocation held `/tmp/inngest-rust-core-01-cargo.lock`. Final frozen,
offline Rust **1.94.0** validation passed the full package test, build, clippy
`--all-targets -- -D warnings`, and package format check. The full package had
**11 integration tests**, **0 unit tests**, and **0 doc tests**. Exact commands,
exit codes and logs are in the new `validation.json`; both focused negative and
positive proofs and the original reviewer result are linked by `receipt.json`.
The original reviewer files and prior SDK evidence directory were not modified.

New evidence (separate from the historical receipts):
`/home/ashutosh/.cache/rust-runtime-reuse-root01-20261028/sdk-transport-p2/`.
`before.json` and three `.before` files freeze the authorized baseline;
`source-delta.patch` is the exact three-file repair; `source-deltas.json` records
per-file hashes and line deltas; `oracle*.json`, `existing-controls*.json` and
`oracle.go` preserve the executed oracle; `preservation-check.json` confirms all
**58 donor files**, donor HEAD, and prior receipt hashes. `receipt.json` records
final source/addendum hashes and evidence hashes. No historical receipt was
rewritten or transferred as proof of this snapshot.
