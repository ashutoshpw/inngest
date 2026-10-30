# Pure SDK response decoder handoff

**Date:** 2026-10-28. **State:** bounded implementation and author validation
complete; writes stopped for independent review. This does not accept M2 or
activate any worker, queue, store, SDK server, deployment or traffic path.

## Owned changes and source baseline

Only these repository paths were written:

- `rust/crates/sdk-transport/src/sdk_response.rs` (new).
- `rust/crates/sdk-transport/src/lib.rs`: one `pub mod sdk_response;` declaration.
- `rust/crates/sdk-transport/tests/response_contracts.rs` (new).
- `rust/crates/sdk-transport/tests/fixtures/response-v1/` (new literal inputs,
  Go answers, generator source retained as `.txt`, and provenance README).
- This new reference. Parent plan/status documents remain parent-owned.

The accepted P2 HTTP/retry/request implementations and frozen 11-test contract
file were not edited or rerun as a new qualification claim. No dependency,
manifest, lockfile, service, worker, state, SQL, Valkey or queue change was made.
No commit, PR, delegation, pilot or benchmark was performed.

Read the r4 SDK/continuation and retry/error contracts and
[runtime reuse assessment](runtime-reuse-assessment.md). Donor source was read
only at `/home/ashutosh/.worktrees/inngest/t3-rust-m1-foundation`, HEAD
`5a451ff9362f252be22461d00ad57c9d98775501`; donor response-file SHA-256 is
`25f64365a71df4aeec71e4600225c3f312a817b0ac7de653af87ce9fce5fdfd9`.
Selectively reused the response boundary, header-policy intent, and HTML escape
handling. Removed its preparation-config dependency, PreparedStep dispositions,
test-only decoder export, request-version restrictions and M3 opcode handlers.
Go remains the source for framing, validation and output representations:

- `pkg/execution/driver/httpdriver/{httpdriver,parse}.go`.
- `pkg/execution/state/{opcode,driver_response}.go`.
- `pkg/enums/{opcode,opcode_enumer}.go` and metadata enum sources.
- `pkg/execution/executor/{executor,util}.go` StepError/StepFailed handling.
- Accepted `httpdriver/testdata/compatibility/generator-parser-v1.json` corpus.

## Public API and worker boundary

`decode(SdkHttpResponse)` consumes the transport's normalized source facts.
HTTP 201 stream decoding stays exclusively in the frozen `sdk_http` owner.
Success and failure retain the complete original response, including body,
status, SDK/version detection, negotiated 64-bit request version, NoRetry,
raw Retry-After and already parsed RetryAt milliseconds. Failure boxes the
source to keep the Result error small. No caller supplies a disposition,
prepared output, effect witness, operation ID, queue recipe or terminal answer.
There is no state/preparation dependency or effect execution.

The admitted generator dispositions are one `StepRun`, `StepError` or
`StepFailed`. They retain exact opcode JSON, raw data/opts and raw error
Data/Cause. Absence and explicit null remain distinct. Data never passes
through Value for checkpoint construction. Timing/userland facts stay in the
original opcode. A valid parser result is not automatically profile admission.

Go object/array framing, Unicode outer whitespace, absent-op default None,
empty-array None, case-insensitive enum/struct fields, null member rejection,
required StepError.Error and typed-field validation are observed before profile
classification. Unknown enum values are protocol errors; recognized legacy
Step, None, Sleep, StepPlanned, RunComplete and other broader opcodes are
`UnsupportedOpcode`. Multiple operations and recognized wait/race parallel
modes return `UnsupportedParallel`. Nonempty metadata and nonordinary StepRun
types have explicit unsupported results. SDK detection remains mandatory for
completion and generators. Non-generator SDK 2xx responses follow Go; HTTP
204 empty output is distinguished from raw JSON null.

StepError copies the response NoRetry over the wire error field, including
clearing a wire true value. Explicit StepFailed retains its wire field, as Go
does, and Go permits a nil Error there. `step_error_action(attempt,max_attempts)`
classifies source queue facts only: retry the current StepError while
`attempt+1 < max_attempts` and not NoRetry, otherwise discover the error;
StepFailed always discovers. No checkpoint, attempt increment, error-discovery
job or terminal failure is produced here. The worker still owns the fenced
transition, exhaustion conversion and duplicate error-save asymmetry.

`FailureClass::Request` identifies request/protocol failures; `retryable()`
applies retained NoRetry. `UnsupportedProfile` is distinct from malformed JSON
and does not consume retries here. `Unrepresentable` covers M2 bounds and
unqualified JSON shapes: preserve the source/result for infrastructure BLOCKED
handling rather than inventing a user failure. The worker must branch on class
before choosing existing retry policy or terminal behavior. NoRetry and
RetryAt remain independent. Go's non-generator 2xx plus parsed RetryAt becomes
a request error; generator RetryAt remains attached to its disposition.

`ParsedOutput` retains Go's dynamic Empty/Object/RawJson/Text distinction.
`json()` means `json.Marshal(ParseResponse(body))`, with Go HTML escaping;
it is not a finish row, trace wrapper or terminal receipt. Only a leading
object or narrowly framed double-encoded object uses float64 and UTF-8 map-key
ordering. Arrays, scalars, JSON strings, leading-space objects and trailing-space
double encoding preserve raw JSON number/escape tokens. Empty body and raw null
both marshal to null but remain distinct. Non-JSON remains text. SDK non-2xx
errors retain parsed output; non-SDK non-2xx uses the actual Go fatal-upstream
representation, including content-type, 8192-byte truncation and string fields.

The decoder bounds source bytes at the transport's 1MiB cap. It checks Go's
4MiB opcode output validation and the M2 64KiB output profile using raw-token
compaction/HTML escaping without returning a prepared checkpoint. The 64KiB
boundary includes wrappers/escaping. Output construction and immutable effect
witnesses remain with their owners.

## Evidence and test authoring gate

Five public decoder contract tests passed. The test-authoring gate retained
independent protocol/output, retry/error-discovery, metadata-preservation and
profile-boundary contracts. Credible regressions are donor normalization of raw
numbers/negative zero, dropped RetryAt/rv, trusting StepError wire NoRetry,
malformed opcodes classified as unsupported, and escaped output overrunning its
profile. Existing frozen contracts exercise HTTP/request/retry behavior, not
response decoding. No production seam or test-only export was introduced.

Checked-in fixtures contain **44 actual Go ParseGenerator cases (19 failures),
25 ParseResponse cases and 5 HandleHttpResponse cases**. Every accepted parser
corpus input is included. The transitional generator was executed with cached
Go **1.26.4**, actual repository packages and vendored dependencies; no SDK,
server, owner or store was started. Rust tests consume literal answers only.
The generator also records actual `GeneratorOpcode.Output` answers. Tests
compare public dispositions, raw data/error facts, parser failures, response
representations/JSON and profile admission rather than generating expected
answers with a Rust rendering helper.

A credible donor regression was demonstrated through the real public decoder:
only its array branch was temporarily routed through the donor's extracted
final-output algorithm. The unchanged literal-oracle test failed with exit
**101**, specifically because the array changed `9007199254740993` to
`9007199254740992`, `1e+06` to `1000000`, and `-0` to `0`. Restoring the source
byte-for-byte made the same focused test pass. Negative/restored logs, source
hashes, exact extraction script and scope are retained; donor files were never
modified. This mutation is evidence of the donor algorithm's bug, not a claim
that the entire donor runtime was rebuilt or qualified.

Final Rust **1.94.0** validation, each under
`flock /tmp/inngest-rust-core-01-cargo.lock`:

```sh
cargo +1.94.0 test --offline --frozen --manifest-path rust/Cargo.toml -p sdk-transport --test response_contracts
cargo +1.94.0 clippy --offline --frozen --manifest-path rust/Cargo.toml -p sdk-transport --all-targets -- -D warnings
cargo +1.94.0 fmt --manifest-path rust/Cargo.toml -p sdk-transport -- --check
```

All passed. `git diff --check` passed. Clippy compiles existing test targets;
this package does not claim a fresh run of the frozen 11 tests or service suite.
Production response source is 722 lines; new contract tests are 365 lines at
this snapshot (receipt gives exact final counts and hashes).

New evidence only:
`/home/ashutosh/.cache/rust-runtime-reuse-root01-20261028/sdk-response/`.
`receipt.json` records source/fixture/Go-owner hashes and commands;
`preservation-check.json` verifies all **58 donor file hashes**, donor HEAD,
**43 prior evidence files**, frozen SDK/workspace hashes, and the one-line
lib change. `source-delta.patch` records exactly this bounded repository write
set. Existing donor archives, patches, receipts and P2 evidence are untouched.

## Independent review and open integration decisions

Writes stop with this handoff. No M2 worker-design review result was available
in this implementation context, and no activation decision is inferred.

- Review class-to-worker retry/unsupported/BLOCKED mapping before integration.
  Recognized unsupported operations (including None/empty-array and explicit
  generator RunComplete) are returned explicitly for the later owner; no
  Sleep/StepPlanned, parallel, metadata or broader StepRun behavior is activated.
- Ordered duplicate struct fields, duplicate object-map outputs/options,
  non-ASCII struct-field aliases and invalid decoded Unicode remain explicitly
  unqualified/fail-closed. Raw generator Data and error Data/Cause do preserve
  duplicate keys and exact number/escape tokens. This is not full Go ordered
  duplicate/Unicode qualification. Go-compatible JSON depth beyond the admitted
  parser representation is also fail-closed; full JSON compatibility remains
  open rather than silently switching a map result into raw output.
- The worker must preserve negotiated metadata and RetryAt in fenced retry and
  continuation witnesses; handle retryable StepError without saving its error;
  convert exhaustion/NoRetry to StepFailed/error discovery; retain source/result
  on unrepresentable bounds; and apply Go's error-save duplicate asymmetry.
- Final checkpoint/finish/trace wrapping, operation and receipt ownership,
  terminal error serialization, real SDK/restart/fault witnesses, supported SDK
  language/version policy and actual Go-written-store resumed execution remain
  unqualified owner/integration work. Pure decoder tests do not establish them.


## Repair 4 bounded review addendum — 2026-10-28

This addendum supersedes only the reviewed decoder gaps above. Author validation
is complete and the full owned set is frozen for fresh independent review. It
does not change the r4 worker contract or activate integration. The repair read
`/tmp/inngest-sdk-response-review-la6m8xoa/{findings.json,oracle.go,probe.rs,run.py}`
and its Go/probe inputs and results, the current r4 SDK/retry sections, repository
AGENTS, and the audit-test-cases authoring gate. The explicit implementation
request already authorized the five public-boundary regressions and repairs.

- [x] Reproduce all four findings with actual Go controls and public decoder
  regressions; depth has separate generator and final-marshal tests.
- [x] Publish only compile-ready owned source sets under
  `flock /tmp/inngest-rust-core-01-cargo.lock`, including negative-control
  publication. Five focused tests fail before repair with exit 101, respectively
  on whole opcode-array depth, raw final depth 10001, surrogate schema-key
  classification, array-root duplicate opts, and split UTF-8 JSON bytes.
- [x] Apply the four bounded repairs and rerun all ten decoder contracts,
  package clippy with warnings denied, package formatting check, and whitespace
  check. No frozen HTTP/request/retry contract test execution is claimed.
- [x] Re-execute original actual Go answers: all 44 generators, 25 final outputs
  and 5 HTTP responses match. Add 40 generator cases (12 failures), 10 final
  outputs and 6 HTTP responses: totals **84 generators (31 failures), 35 final
  outputs, 11 HTTP responses**. The original five Rust tests remain unchanged;
  five additional regressions make ten.
- [x] Freeze the complete owned set with exact SHA-256 hashes, line/case counts,
  source delta, commands, negative/pass logs and preservation checks in the new
  evidence directory below. Verify all 58 donor hashes, 43 prior evidence files,
  original response evidence, accepted SDK transport/request/retry/contracts,
  manifests/lockfile, and the existing lib declaration remain untouched.

Repairs: a nonrecursive lexical scan bounds every validated generator input at
Go's 10000-container depth, including unknown/raw fields and enclosing opcode
arrays. Raw data/error payloads never pass through Value. The same bound blocks
raw final values whose actual Go marshal fails. Schema keys decode as bytes
before strings, so valid lone-surrogate and non-ASCII keys are explicitly
Unrepresentable rather than request-retry failures. Whole JSON/escape syntax
validation runs first, so malformed JSON still fails as InvalidGenerator.
The opts uniqueness guard now applies to all root kinds after all opcodes have
been parsed; it excludes raw Data and error Data/Cause. Go-valid opts beyond
serde's representation limit are also explicitly Unrepresentable. Upstream
truncation uses bytes and emits one `\ufffd` escape per invalid UTF-8 byte, exactly
matching Go rather than Rust's grouped lossy replacement.

Depth scope: Go accepts a raw final value of depth 10000 and marshals it, but
its actual object-wrapped encoding has depth 10001 and fails Go `json.Valid`.
The additional oracle records both facts. This decoder promises only standalone
`json.Marshal(ParseResponse(body))` encoding. Complete checkpoint/finish/trace
wrappers require validation by their eventual owner. Go map/interface values
beyond serde's lower representation bound remain BLOCKED; that bound is not
claimed as Go depth parity. The fixture `Op` type intentionally does not consume
Go's `GeneratorOpcode.Output` field: those recorded outputs are provenance, not
checkpoint-byte qualification. Tests protect public raw facts, output encoding
and classification. Complete invalid-UTF-8 source bodies remain excluded; the
split-at-truncation case is now matched rather than excluded.

The repair changes only `src/sdk_response.rs`, `tests/response_contracts.rs`,
the response-v1 fixture README and three new repair4 fixture files, and this
handoff addendum. No HTTP/retry/request/accepted-contract/lib/Cargo/manifest,
service/native, SDK owner/store, pilot/capture/benchmark, PR, commit, or delegated
work was performed. Existing evidence directories are read-only. All source
publication and Rust commands use the shared Cargo lock; Go runs are bounded
and use actual packages with vendored dependencies and networking disabled by
Go environment settings.

New evidence:
`/home/ashutosh/.cache/rust-runtime-reuse-root01-20261028/sdk-response-repair4/`.
`receipt.json` is the final freeze: exact owned hashes/counts and command results;
`negative-test.log` proves five intended failures on the original source,
`fixed-test.log` proves the ten passing public contracts, `original-go-check.json`
confirms the frozen 44/25/5 answers, `preservation-check.json` lists preservation
counts/mismatches, and `source-delta.patch` records only this repair. Earlier
worker/integration limitations and independent-review requirements still apply.
