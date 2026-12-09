# SDK transport (inactive library)

This package selectively adapts the preserved SDK request encoder, HTTP
transport, and retry policy. It is a future worker interface, with no service
dependency or activation. The controlling contract is the parent's
`.agents/tasks/2026-10-26/01-rust-core-migration/references/m2-recovery-design.md`
(r4), under the full Rust backend roadmap. Independent integration review and
M2 acceptance remain open.

`SOURCE-INVENTORY.json` identifies the dirty donor source hashes, preserved
donor HEAD, current Go contract sources and immutable fixture hashes. Source
headers preserve attribution. The donor was only read; its intake, outbox,
worker, migrations, FFI experiments and prior test claims were not imported.
The current checkout already contains all required request fixtures.

## Worker interface

`InitialRequest` and `ReplayRequest` take actual stored source values: identities,
event JSON, raw memoized steps, stack, attempts and negotiated request version.
They never accept a caller-prepared SDK body, response, signature or effect
answer. Initial calls always send `rv=-1`; the response version defaults to zero
when absent/invalid and must be persisted by the worker before replay.

The encoder retains Go MarshalV1's duplicated primary event, null/absent user,
UTF-16 JCS ordering, float64 numbers, optional IDs, stack filtering, raw
`{"input"` prefix semantics and missing-state errors. Raw saved steps reject
duplicate keys as Go's JCS does; event objects keep Go's last-key-wins behavior.
The inline encoded body is at most **1 MiB, inclusive**. Raw source lengths
(including identities, step keys and stack entries) are also bounded before
cloning/parsing. This bounds construction without claiming a 1 MiB process
memory ceiling. Oversize state or bodies return an error before DNS/network.
The package offers no `use_api` request or state-endpoint client.

The worker supplies a real absolute deadline and a cancellation future to
every call. Budgets reject exchanges above **20s** or DNS/connect budgets above
**2s**, per r4. A worker must shorten the deadline to its remaining ownership
authority and resolve cancellation on lease loss or shutdown. For example:

```rust,ignore
let budget = CallBudget::new(
    owner_deadline.min(Instant::now() + Duration::from_secs(20)),
    Duration::from_secs(2),
)?;
let response = client.execute_initial(call, budget, owner.cancelled()).await?;
```

No detached HTTP task is spawned. Cancellation/deadline drops the in-flight
future and closes its per-call connection; it cannot undo an external effect.
DNS validates every returned address (maximum 64 retained), then pins that
exact result into reqwest's connector. Proxies, redirects, connection pooling
and HTTP retries are disabled. `PublicOnly` is the normal egress policy;
`AllowLoopback` explicitly admits local SDK/test peers while continuing to deny
other private/link-local/NAT64 ranges. This is intentionally narrower than the
donor's blanket private-network flag. URL/edge/signing-key lengths are bounded.

HTTP 201 stream envelopes resolve the actual status/body and overlay headers
before metadata and retry decisions, preserving raw JSON or decoding a legacy
string body as Go does. HTTP responses retain status, decoded body, content type, SDK detection/version,
request version, NoRetry, raw Retry-After and parsed RetryAt. The response body
limit is **1 MiB after gzip/Brotli decoding**, replacing the donor's unexamined
8 MiB cap for this profile. Unknown encodings reject. Individual 64 KiB stored
step-output admission belongs to the future response owner.

`function_max_attempts` accepts the currently admitted 0–20 configured retries
and maps R to R+1, default 4 to 5. Go's initial scheduling limit remains 21.
`decide_retry` distinguishes user/request retries, infrastructure recovery
without attempt consumption, and lost ownership (stop). HTTP/protocol failures
consume user attempts; SQL/Valkey/enqueue failures are infrastructure. Cancellation
from ownership loss must never be translated into a user failure.

`retry_at_ms` accepts a caller-sampled uniform integer jitter in 0..30,000 and
matches Go TableBackoff's ten entries and cap. The caller must sample once and
persist the selected timestamp in its operation witness. For an HTTP response,
use its parsed `retry_at_ms` directly when present; do not reparse a relative
header against a later clock sample. Valid RetryAt replaces
backoff independently of NoRetry; invalid dates fall back. Go dateutil layouts,
its UTC local-profile interpretation of named zones, year pivot, truncation and
1s–24h clamps are explicit. No random generator or hidden retry loop is present.

## Validation and deferred scope

The single integration suite owns canonical initial/replay bytes at a real HTTP
peer, independent HMAC verification, query/headers, actual retry metadata,
malformed Go corpus inputs, inclusive request bounds, pre-network rejection,
SSRF admission, decompression limits, redirects, broken connections/truncated
bodies, caller deadlines and lease cancellation. Pure retry policy is tested
against Go source constants and independently written date/attempt answers.
Copied donor self-comparisons and redundant private-helper tests were omitted.
No production export exists only to serve a test.

All Cargo operations use the shared lock, including frozen checks:

```sh
flock /tmp/inngest-rust-core-01-cargo.lock cargo +1.94.0 test --offline --frozen --manifest-path rust/Cargo.toml -p sdk-transport
flock /tmp/inngest-rust-core-01-cargo.lock cargo +1.94.0 build --offline --frozen --manifest-path rust/Cargo.toml -p sdk-transport
flock /tmp/inngest-rust-core-01-cargo.lock cargo +1.94.0 clippy --offline --frozen --manifest-path rust/Cargo.toml -p sdk-transport --all-targets -- -D warnings
flock /tmp/inngest-rust-core-01-cargo.lock cargo +1.94.0 fmt --manifest-path rust/Cargo.toml -p sdk-transport -- --check
```

These checks run no Go process. The package does not parse generator opcodes,
successful/fatal SDK outputs or perform response-state effects. HTTP status/body alone never establishes function completion; the
reviewed response owner must apply the current opcode/httpdriver fixtures,
enforce individual output limits, and preserve RetryAt/NoRetry. Defers, full state API/use_api (**mandatory
M4 work**), SDK support/version policy, TLS/platform/security/license
qualification, worker fencing/renewal, queue/checkpoint/terminal effects,
Go-store resumption and whole-service acceptance remain open. Dependency/SDK
pins qualify this build only. No benchmark, performance capture, activation,
deployment, commit or PR is part of this package.


## Functional native DNS HTTP consumer (GNU Linux x86_64)

`NativeSdkHttpHost::register(&actual_main_owner)` binds an existing `SdkHttpClient`
through `bind` into `NativeSdkHttpClient`. Its four ordinary initial/replay and
unit/detailed execution methods use the same encoder, signature and HTTP response
owner as legacy execution. The native result is validated in full and pinned on
the original hostname; an unpinned connector name fails closed without another
DNS lookup. Legacy `SdkHttpClient` execution keeps its existing resolver behavior.

A supported embedding uses a plain synchronous main: dispatch native roles first,
then bootstrap the actual native owner before runtime/threads/peers or extra FDs.
Retain that owner outside caught/request scopes. Register the host in the original
IO/time-enabled runtime before any SDK entry, then bind and retain its real client.
The API adds no Send/Clone/Unpin/static bound to supplied cancellation futures;
execution is conditionally Send when its actual inputs are Send. Original C is
polled first, original D spans the call, and DNS-only R retires before HTTP.

At first stop latch one original 30-second shutdown cutoff. Close admission,
drop local calls or abort **and join** owned request tasks, drop every client Arc,
then consume `try_dispose` in the original live runtime. A busy disposal returns
the same host; retain it, the runtime and native root. End the root borrow before
mutable native drain; carry every returned native owner and the same cutoff until
actual `try_finish`. The root reference alone does not prevent embedder misuse.

This is functional SDK library execution only. HTTP responses, future Drop,
native acknowledgment and local infrastructure disposal do not prove background
HTTP/H2/TLS driver/socket completion or SDK Joined. Hidden HTTP owners remain
physically incomplete/unknown. HTTP profiles remain empty and attribution NULL;
observed service refusal cannot fall back to this API. Product main/owned SDK
adoption, Task09 transport extensions, R4 and service authority remain separate.
