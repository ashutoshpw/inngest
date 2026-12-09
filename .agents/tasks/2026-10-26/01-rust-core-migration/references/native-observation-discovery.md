# Native Rust observation discovery

**Date:** 2026-10-28. **State:** design discovery; code and runtime integration remain unaccepted.

The complete read-only discovery result follows. Parent integration decisions will be recorded separately; proposed exporter/configuration choices are not silently enabled by this document.

Recommend a small `native-observation` crate, integrated by the service/runtime owners. It should export real OTLP logs, metrics and spans on the existing Tokio runtime, preserve durable trace context, and never participate in execution authority.

This is a design handoff only. I made no edits, installed nothing, and ran no builds, tests, services, captures or delegates.

**Findings that control the implementation**

The [r4 observation contract](/home/ashutosh/.t3/worktrees/inngest/rust-core-01-compatibility-baseline/.agents/tasks/2026-10-26/01-rust-core-migration/references/m2-recovery-design.md:736) requires native observations before M2 closes. Durable receipts/status remain authoritative; telemetry delivery can be missing or duplicated.

Current source confirms:

- `main.rs` and `AppState` own startup, HTTP serving and resource shutdown. There is no observation provider/configuration lifecycle.
- [ScheduleSourceV1](/home/ashutosh/.t3/worktrees/inngest/rust-core-01-compatibility-baseline/rust/crates/native-step-state/src/schedule.rs:55) persists event/configuration facts **without a request trace parent**.
- [PreparedScheduleV1](/home/ashutosh/.t3/worktrees/inngest/rust-core-01-compatibility-baseline/rust/crates/native-step-state/src/schedule.rs:389) contains validated, immutable generated trace/run/discovery IDs. Preparation currently generates them independently of ingress.
- SDK request context carries run, attempt, queue, request and generation identities. [Outbound HTTP construction](/home/ashutosh/.t3/worktrees/inngest/rust-core-01-compatibility-baseline/rust/crates/sdk-transport/src/sdk_http.rs:258) currently injects no trace headers.
- The accepted native status route already exists and must remain read-only.
- The legacy response helper requires `trace_disabled=true`. The accepted `prepare_step_run_output` bridge avoids that admission restriction. The real runtime must use that bridge and its response owner, without pretending tracing is disabled.

The donor’s atomic counters and JSON-record shape are useful references. Its SQL trace writer is unsuitable for this package: it writes Go-compatible read models, includes input/output data and derives different identities. Preserve both donor files unchanged.

**Durable parent and pinned-ID design**

Use the additive source-field approach:

```rust
#[serde(default, skip_serializing_if = "Option::is_none")]
pub parent_trace: Option<ParentTraceV1>
```

`ParentTraceV1` should contain a canonical `traceparent` and optional sanitized `tracestate`, with unknown fields refused. Validate nonzero 32-digit trace IDs, nonzero 16-digit span IDs, supported flags/version, and bounded tracestate. Do not accept arbitrary metadata maps or baggage.

The integration rules should be:

1. Ingress creates a real native request span. Intake receives its validated context through an internal typed parameter and persists it in the existing source JSON transaction.
2. New preparation with `Some(parent)` inherits that trace ID, generates distinct run/discovery span IDs once, and persists the complete witness under the existing CAS before effects or publication of candidate run spans.
3. Witness loading validates the parent/generated-trace relationship. Recovery loads the winning witness verbatim.
4. Existing source with `None` retains today’s preparation behavior. Existing prepared witnesses retain their original IDs and hashes; they acquire no invented ingress parent.
5. Malformed persisted carriers produce an explicit validation/block disposition. They must not be “repaired” by generating another trace.

Appending an omitted optional field preserves the serialization of existing canonical source values. That still needs byte-for-byte tests covering **both source and enclosing witness serialization, digests, validation and CAS reload**. `null`, malformed fields and noncanonical representations need explicit negative coverage because service preparation compares canonical bytes.

This uses existing source/witness storage and requires **no migration slot**. Adoption migration 5 remains reserved. Older binaries with `deny_unknown_fields` will reject newly populated sources; document that downgrade boundary before enabling the writer.

For HTTP propagation, distinguish three identities:

- Persisted run/discovery carrier IDs.
- The logical queue-attempt span ID.
- A physical send/request identifier distinguishing repeated sends of the same attempt.

Go’s `queue.Item.SpanID()` hashes Go JSON containing job ID and attempt, then uses the big-endian XXH64 bytes. Preserve that algorithm where SDK propagation depends on it; use independent literal answers to verify ordering, escaping and byte order. Infrastructure recovery must not change the attempt merely to get another span ID.

Do not treat fixture labels such as `TRACE…` or `DISCOVERYSPAN…` as valid contexts. Those fixtures prove structural wire compatibility only. Observation tests need separate valid hexadecimal contexts and explicit placeholder rejection.

OpenTelemetry 0.33.1 introduces a concrete integration constraint: `SpanBuilder` no longer exposes span-ID overrides. Extracting a parent context alone generates a new child ID. Use a narrowly scoped `IdGenerator` adapter: install validated one-shot IDs in an OpenTelemetry context, synchronously build the span, verify the resulting IDs, then remove the scope **before any await**. Pass contexts explicitly afterward. This adapter needs concurrent-task, nested-start and cancellation tests. The current upstream [builder source](https://github.com/open-telemetry/opentelemetry-rust/blob/main/opentelemetry/src/trace/tracer.rs) and [ID-generator interface](https://github.com/open-telemetry/opentelemetry-rust/blob/main/opentelemetry-sdk/src/trace/id_generator/mod.rs) support this distinction.

Do not change initial `rv=-1`, response negotiation, canonical bodies, signing or SDK-version handling. Inject only validated trace headers. Preserve Go’s relevant `inngest@app`/`inngest@fn` tracestate behavior; do not fabricate an `inngest@traceref` read-model reference.

**Minimal package and dependencies**

Proposed direct pins:

- `opentelemetry = =0.33.1`: `default-features=false`, `trace,logs,metrics`.
- `opentelemetry_sdk = =0.33.1`: `default-features=false`, `trace,logs,metrics,experimental_metrics_custom_reader`.
- `opentelemetry-otlp = =0.33.1`: `default-features=false`, `http-proto,trace,logs,metrics`.
- `opentelemetry-http = =0.33.1`: `default-features=false`; supplied HTTP client adapter.
- `opentelemetry-proto = =0.33.1`: `default-features=false`, `gen-tonic-messages,trace,logs,metrics`.
- `prost = =0.14.4`.
- `reqwest = =0.13.5`: `default-features=false`, `rustls`.
- `async-trait = =0.1.89`, for `HttpClient`.
- Existing Tokio, serde and XXH64 versions where needed; retain the workspace’s resolved Tokio 1.54.1.

Use three narrowly scoped components:

- SDK tracer/logger providers with small counting processors that perform bounded `try_send`; no exporter I/O in application callbacks.
- SDK cumulative counters, collected through `ManualReader` using a small shared-reader forwarding adapter.
- A service-owned Tokio export task using the official OTLP exporters for all three signals.

The experimental custom-reader feature is deliberate: it permits explicit collection/final export on the existing runtime. It avoids adding a second runtime or relying on SDK periodic-reader shutdown behavior. No observable callbacks, custom aggregation framework, sampler project, tracing bridge or gRPC stack is needed.

The inspected 0.33.1 manifests declare Rust 1.75 MSRV; prost and reqwest declare Rust 1.85. The official [OTLP manifest](https://github.com/open-telemetry/opentelemetry-rust/blob/main/opentelemetry-otlp/Cargo.toml) confirms the matching 0.33.1 family, HTTP protobuf features and reqwest 0.13 dependency range.

Locally, Rust **1.94.0 is installed**, including the four configured Linux GNU/musl target libraries. All direct pins above have source/archive cache entries; the inspected observation-package index entries exist. OpenTelemetry/prost are **not currently in this workspace lockfile**. This establishes available inputs, not a resolved offline build: complete dependency closure, feature unification and target compatibility remain future gates.

**Exporter/configuration lifecycle**

Default/local mode should be **enabled OTLP/HTTP protobuf**, with a native export path to `http://127.0.0.1:4318` and the three standard signal paths. Tests supply a Rust receiver. An absent local receiver produces visible export failures; it does not silently switch to a discard exporter or start infrastructure.

Configuration should support a documented, bounded subset: base/per-signal endpoints, exporter headers, TLS trust, queue/export limits and flush budget. Parse owned keys through the current configuration mechanism; never echo credentials or full configuration values in errors. Set resource attributes explicitly rather than collecting arbitrary environment/process data.

Use HTTPS verification outside explicitly admitted local HTTP, no automatic proxy use or redirects, bounded connect/whole-export timeouts, bounded response bodies and explicit retry policy.

A controlled `off` setting can be an operator policy, but:

- it must be explicit and reported;
- it must retain durable context creation/propagation;
- exporter failures must never activate it;
- disabled runs cannot satisfy M2 observation evidence;
- it must never be selected to satisfy legacy helper admission.

Initialize observations before opening service resources, and retain the owner through startup failures, bind failures, normal shutdown and serving errors. No global provider installation should happen implicitly from a library constructor.

**Instrumentation and counter semantics**

Use typed events with fixed names, severity, timestamp, trace/span context, run/request/step identities, attempt ordinal, bounded outcome/error codes and ownership epoch. Do not accept arbitrary JSON event fields.

Required integration boundaries:

- **Ingress:** request span, accepted/rejected/error log, durable intake outcome.
- **Preparation/publishing:** witness persisted/reloaded, claim loss, send, unknown reply, inspection and reconciliation.
- **Execution:** ownership acquired/lost, logical attempt, transport send, response/protocol error and retry disposition.
- **Step:** actual decoded StepRun identity, checkpoint outcome, continuation handoff and duplicate classification.
- **Recovery/finalization:** scavenging, blocked decisions, reconciliation stages and confirmed terminal publication.

Keep counters distinct:

- User attempts: initial committed start and committed user-retry advancement; `ALREADY` and infrastructure retries do not advance them.
- HTTP sends: transport dispatch starts after preflight/DNS/request construction. The hook belongs at the actual execute/send polling boundary, not at `execute_initial()` entry.
- Infrastructure retries and uncertain effects.
- Blocked decisions, scavenges and reconciliation attempts/results.
- Export attempts, failures, rejections, drops and shutdown losses.

A dispatch-start counter cannot prove bytes reached the SDK. Cancellation after dispatch remains potentially externally effective; a Rust peer separately establishes received requests. Crashes can lose observations.

For spans, retain the pinned run identity as the logical lifecycle anchor. Emit actual bounded ownership/attempt/request/step intervals. Reconstruct a terminal lifecycle span only from durable timestamps, clearly including queue/finalization time. Do not maintain an unbounded in-memory map of sleeping runs, invent a terminal result after lease loss, or confuse repeated observations of a logical span with exactly-once delivery.

**Bounds, secrets and loss accounting**

Suggested initial bounds: 256 queued spans, 512 queued logs, 32-record batches, 16 KiB maximum retained record, 256 KiB encoded batch and 64 KiB exporter response. Enforce byte limits before enqueueing; item-count limits alone do not bound memory.

Metric dimensions should be fixed enums: operation, outcome, dependency, reason, HTTP status class and signal. Keep run/job/request IDs, tenant/function IDs, names, URLs and messages out of metric labels. Logs/spans may contain bounded canonical identities.

Never export auth/signing/event/Valkey credentials, raw URLs/query strings, event data, user objects, saved outputs or arbitrary SDK/exporter error bodies.

Count queue-full, oversized, closed-pipeline and shutdown drops locally. Decode OTLP partial-success responses in the supplied HTTP adapter: the inspected official exporter can report overall success while merely logging rejected records. Malformed acknowledgements and transport uncertainty need separate outcomes. Do not retry partially rejected batches wholesale. These distinctions follow the [OTLP delivery specification](https://opentelemetry.io/docs/specs/otlp/).

Failure diagnostics must update fixed counters without recursively logging through the failing pipeline.

**Shutdown**

The current service uses a 30-second budget; r4 specifies a **10-second total M2 drain**. The integration owner must resolve that centrally.

Recommended sequence: stop admission/claims, cancel SDK work, end active observation scopes, stop producers, drain queues, explicitly collect/export final metrics, shut down exporters and join the observation task. Reserve at most two seconds of the shared deadline for observations; never append another independent budget.

Every export is bounded and cancellable. Deadline expiry drops remaining telemetry with accounting, cancels in-flight exports and closes tasks. It grants no queue ACK, lease extension or finalization authority. `Drop` is a cancellation fallback, not a successful-flush claim.

**Ownership and parallel work**

The observation owner can independently implement the new crate’s context validation, pinned-ID adapter, typed events/counters, bounded processors, exporters and Rust OTLP test peer.

Shared edits remain with their owners:

- Integration owner: workspace/service manifests and lockfile; `main.rs`, service lifecycle/config/router wiring.
- Intake/schedule owner: optional parent field, validation, preparation inheritance and old-byte preservation.
- SDK transport owner: validated header argument and send-boundary observation hook.
- Queue/dispatcher/continuation owners: observations after their existing authority and receipt classifications.

The observation package owns no queue/schema changes, scanners, claims, dispatch admission or status writes. Current workers remain inactive.

**Evidence gates before acceptance**

1. **Component proof:** Rust peer decodes real protobuf requests for logs, metrics and spans, checks identities/parents/errors, and exercises partial rejection, malformed replies, unavailable exporters, bounded queues, cancellation and final flush.
2. **Persistence proof:** old bytes/hashes unchanged; new parent survives restart; losing candidates are not published; prepared IDs never redraw; invalid/placeholder contexts never become valid spans.
3. **Real runtime proof:** the eventual actual SDK slice demonstrates request → persisted parent → run/attempt/step → outbound headers, negotiation, retry versus repeated-send accounting, checkpoint recovery, scavenging, blocked/finalization reconciliation and shutdown.
4. **Build boundary:** Rust 1.94 offline resolution/build and required tests pass with no Go tooling; platform qualification remains separate.

The first two establish reusable components. They do **not** accept actual request/run/step instrumentation or close M2.

Before coding, record decisions on the additive source compatibility/downgrade policy, the pinned-ID adapter and experimental reader feature, explicit-disable policy, shared shutdown budget, and the actual SDK fixture/version selected for runtime qualification.

No collector is required tooling. An optional OpenTelemetry Collector is [implemented in Go](https://github.com/open-telemetry/opentelemetry-collector); it may remain separately inventoried external observability infrastructure under the accepted boundary. It must not become a shipped product component or required build/test tool.


## Parent component implementation decisions

Accepted for isolated component implementation, not service activation:

- Use the proposed pinned OpenTelemetry 0.33.1 family and protobuf HTTP export on the existing Tokio runtime, with explicit bounded processors/reader. Qualify the experimental reader and synchronous pinned-ID adapter through real protocol/concurrency tests before acceptance. Preserve Rust 1.94 compatibility and the workspace's existing package versions.
- Default local export is enabled OTLP/HTTP to loopback 4318. An absent receiver is a visible export failure, never an implicit discard mode or an execution-authority signal. Explicit off policy retains context generation/propagation and cannot satisfy M2 observation evidence. No collector is required build/test tooling; optional Go collector infrastructure stays outside the product boundary and explicitly listed.
- The additive optional parent field is the preferred later persistence integration, subject to exact old source/witness bytes and digest tests plus an explicit downgrade refusal boundary. Component work does not edit the native source schema or draw replacement contexts during recovery.
- Observation shutdown receives the caller's remaining deadline and consumes at most two seconds of it. It must not append another independent drain allowance. Existing M1 startup/serving code is unchanged in this component; M2 runtime integration must honor r4's ten-second total drain while preserving safe startup cancellation.
- Use the recorded repository SDK v4.3.0 pin for the first actual SDK runtime proof; this is a test input rather than a supported-version policy. Existing v3/legacy compatibility obligations and eventual platform/product parity are retained.
- Stage the complete component outside the active workspace. No workspace manifest/lock or existing owner source changes until explicit publication coordination after native repair and codec work. Component tests are not request/run/step runtime instrumentation acceptance.
