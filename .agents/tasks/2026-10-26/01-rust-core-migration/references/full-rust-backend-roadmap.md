# Full Rust backend replacement roadmap

**State: ACCEPTED ROADMAP — staged implementation underway.**
**Review and acceptance (2026-10-27):** Independent Luna review
`zero-go-roadmap-review-01` found no architecture or plan blockers; parent
acceptance is recorded. This does not authorize deployment, traffic, or cutover.
**Scope amended:** 2026-10-27. The task's original planning date remains 2026-10-26.

## Controlling goal and evidence boundary

Replace the complete backend with a Rust primary process and native Rust service
owners: startup, HTTP APIs, gateways, CLI, scheduling, execution, workers,
persistence, recovery, telemetry, and operational tooling. The user's expanded
goal overrides the earlier exclusions for management APIs and gateways. A Go
host calling a Rust kernel, a Go subprocess, Cgo, or a Rust helper called by Go
does not satisfy this goal. The final delivered backend and required build path
must contain no Go runtime or Go-dependent tools.

**ACCEPTED zero-Go boundary (2026-10-27):** zero Go in the product repository,
backend artifacts (including production binaries/images), and required
build/test/codegen/release tooling.
Remove first-party Go implementation/tests, generated and vendored Go, Go module
and workspace manifests, Go generators, Cgo, shipping Go libraries and runtime
Go execution. Prebuilt Go product generators or required `gh`-dependent release
logic do not satisfy this boundary.

External infrastructure, including Docker/Moby and NATS, may retain its current
implementation when explicitly listed in the dependency inventory. Rewriting
those external implementations is not required. Inventory the service/engine,
role, implementation, version/image provenance and operational dependency;
classifying something as external cannot conceal a required Go product tool.
The entire developer host is not the product boundary. External Go SDK clients
remain protocol-supported; vendored Go SDK code and Go conformance tooling must
leave the final repository. This does not require porting external SDKs. The
TypeScript UI and npm wrapper may retain their languages while installing the
Rust artifact. Private cloud inventory remains a separate unknown.

Go remains authoritative during the transition. Production cutover requires
correctness, storage/replay compatibility, recovery, fencing, and release gates.
An existing Go rollback artifact may be retained in an external archive for an
agreed rollback window, then retired. No Go ships at final completion. At
acceptance on 2026-10-27 this roadmap authorized implementation planning only.
On 2026-10-28 the user directed staged implementation to continue until full
migration gates and tests are verified. M1 is implemented and author-validated;
M2 recovery design and implementation are in progress. See the [M1 validation
record](m1-service-foundation-validation.md) and [M2 recovery design](m2-recovery-design.md).
This direction does not authorize production traffic, deployment, capture,
performance claims, or cutover.

Research was read-only against clean checkout
`/home/ashutosh/.t3/worktrees/inngest/t3-7411bca6`, branch
`t3/readiness-comparator-harness`, exact HEAD
`a2246820037edf47396adf9a9b5ac7186f77613f` (lowercase as returned by Git).
Documentation is written only in the original layer-one checkout, whose HEAD
was `a4592cde49cab4c4a1afc5488cf39345514d5ed7`. No checkout was switched or
advanced. Paths below describe the research snapshot; later-stack Rust files
and references need not exist in layer one. Existing source links are pinned to
that snapshot. Proposed Rust paths are explicitly future paths, not working
layer-one links. No test/build/capture was rerun.

This is a source-grounded OSS/self-host map, not a complete cloud inventory.
`pkg/execution/runner/README.md` explicitly describes separate cloud services;
interfaces and comments identify cloud hooks without establishing their private
implementations, topology, or availability. Cloud remains in the replacement
goal, with discovery and owner confirmation outstanding.

## Architecture decision and stopped experiments

Build a new Rust backend composition with a real service binary. Prefer one
modular service first, with explicit internal owners for ingress/registration,
scheduler, queue worker, executor, stores, API/gateway, and telemetry. This
mirrors the runnable product boundary in `pkg/devserver/devserver.go` without
porting its legacy runner structure wholesale. Split independently deployable
Rust services only when a measured scaling, isolation, or confirmed cloud
contract needs it. Separate crates are a code-organization choice, not proof of
service ownership or readiness.

The existing `rust/Cargo.toml` contains opcode, continuation, bridge, and native
step-state packages. Its binaries are an opcode worker and a feature-gated
`native-step-test-helper`; there is no registration/event API plus scheduler and
consumer service composition. Create that composition deliberately. Reuse
accepted algorithms and fixtures selectively after checking admission, effects,
licensing, platform, and build assumptions. Do not promote the entire
experimental stack or its one-shot helper into the service foundation.

Preserve `FFI_NO_GO` and `SCREEN_NO_GO`. They reject the screened boundaries at
their recorded scopes; they do not show that a full Rust backend is infeasible.
Stop collector work as a recorded decision. Capture is STOPPED; grants are
closed/spent, memory remains INCONCLUSIVE, and no further pilot is authorized.
The latest audit retains these open findings:

- P1: synchronous provenance hashing delays passive observation of short owners.
- P1: normal store teardown conflicts with final live-store verification.
- P2: publication/journal/receipt/discovery/reaping lack a coordinated handoff
  and an atomic guarantee against the next spawn after stop.
- P2: runner/provenance descendant traversal retains short-exit races.

These findings constrain that measurement apparatus. They do not block writing
a functional Rust service with ordinary correctness and fault validation.
Revisit matched measurement tooling after a runnable service path exists,
under a separate bounded decision. Do not weaken the collector or convert
partial samples into a performance verdict to unblock implementation.

## Consolidated accepted inventory (snapshot, not progress)

The runtime/worker and API/CLI/build inventories both recommend standalone Rust
product composition first, rather than another FFI microkernel. This section is
the durable consolidation of their accepted findings, not a copy of chat history.
Read-only verification used the exact source HEAD above; no private cloud source
was available. Counts are facts at that snapshot, not completion metrics.

- **Tracked source:** 9,656 `.go` files: 1,287 nonvendor (478 tests), 8,369 vendor;
  one root `go.mod` (`go 1.26.4`), no `go.work`. Eight ordinary nonvendor mains:
  `cmd/main.go`, `cmd/tygo-collect/main.go`, `tests/conformance/golang/main.go`,
  `tools/convert-openapi/main.go`, `tools/model-prices/main.go`,
  `tools/protoc-gen-inngest-includes/main.go`, `tools/release-notes/main.go`,
  `tools/schema-dump/main.go`. A ninth `package main` file,
  `pkg/tracing/meta/generate_extracted_values.go`, is build-tagged `ignore` and
  remains a generator replacement obligation, not an ordinary product binary.
- **Product composition:** `cmd/main.go`, `cmd/start/`, `cmd/devserver/`,
  `pkg/devserver/devserver.go`, `pkg/devserver/service.go`, `pkg/service/` and
  config packages own startup, dependencies and drain. The legacy runner is a
  current boundary to replace, not the target Rust architecture.
- **Mounted surfaces:** `/health`, `/e/{key}`, `/invoke/{slug}`, `/fn/register`,
  `/fn/remove`, `/dev` (plus limit/trace handlers), `/v1`, `/api/v2` and `/v2`,
  GraphQL `/v0/gql`, `/metrics`, MCP/debug and conditional test/cloud-sandbox
  mounts. Include operation catalogs and UI-facing reads. REST/gRPC/Connect
  **API gateways** are distinct from `pkg/connect` worker WS/gRPC sessions and
  routing, and from `pkg/execution/realtime` SSE/WS plus Durable Endpoint
  streaming. All three families need native product owners.
- **Runtime contracts:** registration normalization/checksum/stable app/function/
  version IDs and validation in SQL; persisted/tracked event publication,
  auth/signatures and redelivery; executor schedule constraints/rate/debounce/
  state/enqueue with exact atomic reservation. CEL/SQL missing/null/coercion and
  custom functions require explicit parity. Include cron/batch/singleton,
  throttle/concurrency/capacity/semaphores and their background owners.
- **Queue/state/recovery:** partition scans and item leases, extend/requeue/
  dequeue/scavenge, backlog migration in both modes; StateV2 is an adapter over
  legacy V1, not a clean independent store. Preserve input/output/stack/pending/
  metadata, shard/cluster and JIT migration, pause/signal/invoke/timeout/cancel,
  block-store blobs/Redis, finalization claim/finish publish/cleanup, defers and
  checkpoint reconstruction. SDK HTTP canonical body/sign hash versions,
  response parse/retry/streaming, HTTP v2 and Connect outbound/gateway security
  are separate obligations, not covered by opcode fixtures alone.
- **Persistence:** SQLite and Postgres CQRS/history/traces and Goose ledgers
  already exist. Active plan 005 CQRS and plan 003 Connect lifecycle work is
  unfinished; do not freeze their intended architecture as completed behavior.
  Rust must own a compatible migration runner with one ledger/lock owner, no
  dual auto-migrators and no implicit replacement schema. Messaging supports
  configurable memory, NATS, GCP Pub/Sub and SQS (SNS publication configuration).
  Embedded Go miniredis must be replaced for zero-config dev parity.
- **Build/release:** generated Go lives under `proto/gen/` and `proto/proto/gen/`;
  also replace sqlc, gqlgen, enums, tracing types/API selectors and tygo Go→TS,
  buf Go plugins, GoReleaser, Makefile/Nix/CI/CodeQL Go workflows and the Go SDK
  vendor updater. Retain neutral SQL/Lua/proto/GraphQL schemas explicitly where
  compatible; replacing a generator does not require deleting its schema.
  `npm/postinstall.ts` must install the Rust artifact while preserving binary
  name `inngest`, flags/ports, checksums, Homebrew and Docker release contracts.
  Qualify all six Linux/macOS/Windows × amd64/arm64 binaries, plus both Linux
  image architectures. TypeScript UI/npm wrapper remain valid non-Go product code.
- **Binary provenance:** tracked `api.test` is a Mach-O arm64 executable;
  provenance is unknown. Audit its origin/runtime and required use; do not
  blindly delete or assume it satisfies final artifact gates.
- **Rust reuse:** five workspace crates provide opcode/contracts/continuation/
  bounded native preparation/save/enqueue and bridges, not a product server.
  Qualify each reused component's owners/effects/platform/build assumptions;
  the synchronous native helper is not a complete production stack.

Snapshot evidence links below resolve in the source checkout, not assumed
layer-one paths. Existing inventory families still require per-route/job/provider
acceptance ledgers, and private cloud discovery remains separately open.

## Ownership and replacement matrix

All current owners in this table are Go unless explicitly described otherwise.
M1–M7 refer to the product milestones below. Both accepted inventories are
consolidated here and in the durable inventory section above. These are
source-evidenced families; per-operation parity ledgers and private cloud
discovery remain required before full completion.

| Product responsibility and current entrypoints | Contracts, storage, and dependencies to preserve | Proposed Rust owner and dependency order |
| --- | --- | --- |
| Process, CLI, configuration, lifecycle: `cmd/main.go`, `cmd/root.go`, `cmd/devserver/`, `cmd/start/start.go`, `cmd/internal/config/`, `pkg/config/`, `pkg/service/service.go`, `pkg/devserver/devserver.go` | UTC/timezone handling; flag/env/file precedence; signing/event keys; ports; startup errors; service pre/run/stop; signal drain; local persistence; static UI embedding. `start` and `dev` share the composition but differ in persistence/security. | Service composition and config in M1; working native path M2; complete CLI modes and commands M4; packaging/platform closure M6. |
| Registration and discovery: `pkg/devserver/api.go` (`POST /fn/register`, removal and limits), `pkg/devserver/service.go`, `pkg/devserver/discovery/`, `pkg/deploy/deploy.go`, `pkg/sdk/` | Normalization/checksum; stable app/function IDs and versions; SDK registration validation; polling/discovery; function loader; persisted apps/functions in SQL; outbound registration signing currently uses `inngestgo.Sign`. `pkg/sdk` is server registration/model code, not the external public Go SDK. | Registration store and loader in M1/M2; full discovery/sync/version behavior M3/M4. No Go registration/signing callback. |
| Event ingress and invocation: `pkg/api/api.go` (`GET /health`, `POST /e/{key}`, `POST /invoke/{slug}`), `pkg/event/`, `pkg/eventstream/`, `pkg/devserver/service.go` (`HandleEvent`) | Auth, body/stream limits, batch and partial error behavior, event-ID seed/idempotency, timestamps, HTTP status/body/headers, durable event record, tracked pubsub, key/signature validation, publish/ack ordering and redelivery. | HTTP ingress and event recording in M2; full ingress modes and errors M3/M4. Event acceptance must correspond to durable accepted work. |
| Event routing, trigger evaluation and scheduling: `pkg/execution/runner/runner.go`, `pkg/event_trigger_patterns/`, `pkg/execution/executor/executor.go` (`Schedule`), `pkg/expressions/`, `pkg/run/cel.go`, `pkg/run/cel_sql.go` | Function lookup, event/cron triggers, CEL missing/null/coercion/custom functions, errors/types/time, run IDs, exact atomic idempotency/reservations; matching SQL filter behavior in SQLite and Postgres. CEL and SQL translation are separate compatibility obligations. | Bounded event-name trigger and scheduling M2; full trigger/CEL/query parity M3 with SQL adapters M5. No stale read may authorize a reservation. |
| Scheduling policies and background jobs: `pkg/execution/cron/`, `batch/`, `debounce/`, `singleton/`, `ratelimit/`, `pkg/constraintapi/` | Cron timing; batch flush/migration; debounce replacement; singleton modes; rate/throttle/concurrency/capacity/semaphore leases, scavenging and release; queue routes and Lua atomicity. These are active service owners, not library-only utilities. | Explicit rejection outside the M2 slice; each complete policy and its worker in M3; native storage/fault ownership M5. |
| Queue production, scanning, consumption and recovery: `pkg/execution/queue/{queue,enqueue,processor,requeue,item}.go`, `pkg/execution/state/redis_state/{queue,queue_processor}.go`, `proto/queue/v1/` | Queue JSON/protobuf kinds, compact fields, hash/base36 IDs, dedupe, Redis keys/hash tags/Lua, clocks and scores, partition/item lease acquire/extend/requeue/dequeue/scavenge, attempts, priority, partitions/backlogs/shards, backlog migration in both queue modes. Enqueue alone is not a consumer. | Native producer **and** running scanner/lease/consumer M2; all modes/jobs M3; concurrency, cluster, active-lease and crash recovery M5. |
| SDK request/response execution: `pkg/execution/executor/{executor,service}.go`, response owner/effect files, `pkg/execution/driver/{driver,request}.go`, `driver/httpdriver/`, `driver/httpv2/`, `driver/connectdriver/` | Actual outbound HTTP, canonical-body/signature hash versions, real initial request-version negotiation, raw JSON/numeric/escape behavior, response parsing and generator order; SavePending/SaveStep/discovery ordering; retry/no-retry; coalescing; step/size limits; cancellation and finalization. | End-to-end ordinary HTTP StepRun plus terminal response M2; all opcode/lifecycle behavior M3; HTTP v2/durable endpoint and Connect coverage M4. Rust owns effects and cancellation, with no host-supplied prepared recipe. |
| Run/step state and pauses: `pkg/execution/state/redis_state/redis_state.go`, `v2_adapter.go`, `lua/`, `pkg/execution/state/v2/`, `pkg/execution/pauses/`, `pkg/execution/defers/`, executor `finalize.go` | StateV2 wrapping legacy V1 adapters; events, inputs/outputs, pending/stack/meta, shard/cluster/JIT migration and accounting; pause/signal/invoke/timeout/cancel races, block-store blobs and Redis; finalization claim, finish publish, cleanup, defers and checkpoint reconstruction ordering; TTLs and uncertain writes. Save and enqueue are separate commits today. | Initial state/checkpoint/replay/finalize M2; full feature state M3; storage topology and fault recovery M5. Existing Lua may be retained as a reviewed storage contract; native ownership must include key/argument generation and results. |
| SQL/CQRS/history and migrations: `pkg/db/{sqlite,postgres}/`, their `migrations/*.sql`, `pkg/cqrs/{manager,base_cqrs}/`, `pkg/execution/history/`, `pkg/history_reader/` | Apps/functions/events/runs/traces/history, pagination and cursor semantics, JSON/time/null conversion, pooling/transactions, schema dumps and query generation. Both `Open` paths currently run Goose migrations. Go `modernc.org/sqlite`/pgx/goose are replaceable clients/runners, not the SQL engines. | Minimal durable registry/event/run record M1/M2; complete SQL/read models and native migration ledger/locking handoff M5. Exactly one migration owner at any time. |
| Management APIs, GraphQL and agent surfaces: `pkg/coreapi/coreapi.go`, `pkg/coreapi/graph/`, `pkg/api/apiv1/`, `pkg/api/v2/{service,endpoints}.go`, `proto/api/v2/service.proto`, `pkg/devserver/mcp.go`, `pkg/api/v2/apiv2mcp/` | `/v0/gql`, `/v1`, `/api/v2` and `/v2` aliases, operation catalogs, REST/protobuf/Connect mappings, errors, field presence, includes, pagination, keys/scopes, cancellation/replay/pause/scores, traces/metadata/checkpoints, MCP tools/docs. Preserve actual gateway strict-query/body rules, not only schema signatures. | All native API/resolver/MCP owners M4, against M2/M3 runtime and M5 stores. Full UI compatibility without requiring a UI rewrite. No permanent Go API gateway. |
| Connect gateway, routing and executor transport: `pkg/connect/gateway.go`, message handlers, `routing/`, `grpc/`, `rest/v0/`, `auth/`, `state/`, `proto/connect/v1/` | WebSocket/session JWT/protobuf and gRPC contracts; handshake, readiness, heartbeat, request ACK, lease extension, routing, reconnect, buffer/drain, history/semaphore callbacks, Redis connection state. | Native gateway/router/driver M4; multi-owner disconnect/recovery and topology M5. May later be a separately deployed Rust service if confirmed contracts demand it. |
| Realtime and Durable Endpoint streaming: `pkg/execution/realtime/`, `pkg/execution/realtime/docs/broadcaster.md`, `docs/durable-endpoints/streaming.md` | Redis topic hashing, structured/`RAW:`/`CHUNK:` frames, JWT topics, SSE/WebSocket keepalive and close, subscription-ready ordering; separate publish/subscribe clients; tee stream cancellation/backpressure and outbound URL restrictions. Existing pubsub has no late replay guarantee. | Native broadcaster/streaming HTTP owners M4; fault/resource/shutdown qualification M5/M6. Preserve documented retry/drop behavior rather than inventing delivery guarantees. |
| Pubsub and adapters: `pkg/pubsub/broker.go`, `pkg/pubsub/broker/nats.go`, `pkg/config/messaging.go` | In-memory, NATS, GCP Pub/Sub and AWS SNS/SQS configurations; body/metadata, ACK/NACK/redelivery, topic setup, concurrency and drain. Go Cloud and NATS Go clients must disappear; configured backends are not all proved active deployments. | Native local delivery M2; native supported broker adapters M5. External brokers may remain under the accepted policy; deployment dependencies must be listed. |
| Native observability and lifecycle effects: `pkg/tracing/`, `pkg/telemetry/{trace,metrics,logs}/`, `pkg/execution/history/lifecycle.go`, `pkg/api/{metrics,logging}.go`, `pkg/api/apiv1/apiv1.go` lifecycle hooks, `pkg/api/tel/tel.go` | OTLP, propagation, spans/IDs, metrics/labels, history callbacks, sync/async ordering and failures, redaction and shutdown flush. Kafka log/trace and optional dual-write hooks need deployment inventory; the `pkg/execution/dualwrite` path mentioned in API comments is absent from this snapshot. `pkg/api/tel` currently uses `inngestgo`. | Real native request/run/step spans, logs, metrics and history in M2; full observers/exporters/hooks M3–M5. Production observers cannot be disabled to admit the reduced StepRun experiment. |
| Operator/developer commands, diagnostics and conformance: `cmd/{auth,doctor,debug,conformance,apiv2cli,version}/`, `pkg/debugapi/`, `pkg/conformance/`, `cmd/internal/{auth,cloudsandboxes}/`, `pkg/testapi/` | Exit/status/output/auth and credential storage; queue/debug operations; conformance fixtures/signing; API CLI; dev cloud sandbox proxy; test-only gates. Dev/UI convenience endpoints are part of product inventory, not automatically dispensable. | Rust CLI/debug/conformance clients M4; security/platform and deployment-dependent integrations M6. Cloud sandbox servers themselves are not established by this checkout. |
| Build, generation, testing and releases: `Makefile`, `Dockerfile`, `Dockerfile.goreleaser`, `.goreleaser.yml`, `flake.nix`, `buf.gen.yaml`, `proto/**/buf.gen.yaml`, `tools/`, `proto/gen/`, `.github/workflows/`, `go.mod`, `go.sum`, `vendor/`, `tests/` | Go build/test/race/codegen, gqlgen/tygo/sqlc/schema/OpenAPI and custom protoc generators, embedded assets, release version/hash, six configured OS/arch binaries and two Linux images, signing/checksums, dependencies/licenses and CI. Prebuilt Go generators are still Go tooling. | Native build/test/generation path develops alongside M1–M5; reproducible supported releases M6; all Go-source/tooling deletion and enforcement M7. UI builds may remain Node-based if their transitive required tools satisfy the zero-Go policy. |

## Product milestones and migration packages

The sequence is based on dependency and observable behavior, not calendar dates
or estimated completion percentages. Each PR must deliver running behavior and
its relevant compatibility evidence. A larger milestone can use several small
stacked PRs; fixture-only or library-only work does not close the milestone.

### M1 — Contracts, inventory, and a runnable Rust service foundation

Use the incorporated inventories to bind routes, job kinds, data/schema owners,
build tools and deployment modes to named migration packages. Confirm supported
SDK/request/hash versions and enumerate external infrastructure under the accepted
policy; those confirmations do not block architecture/foundation work.
Define internal ports for registration/function loading, event recording,
scheduling, queue leases, run state, SDK HTTP, history and telemetry. Give each
mutation/effect one owner and document cancellation and error propagation.

Deliver a new service binary with config parsing, real HTTP health, durable
function registration/readback, dependency readiness, signal handling, and
graceful shutdown. Use **SQLite + Valkey as the first local profile**, preserving existing SQL
schema and migration history. The runtime inventory preferred Postgres first;
the API inventory preferred SQLite for local development. SQLite reduces local
setup and matches the dev product; Postgres qualification is required before
parity completion. Valkey is an explicit local service prerequisite for this
initial profile, not a claim of zero-config dev parity. A non-Go replacement for
embedded miniredis is a separate mandatory zero-config gate, with no hidden
Docker dependency exception. No new storage model is implied.

Select and qualify dependencies for HTTP/async, serialization,
SQL, Redis, TLS, protobuf/GraphQL, expressions, and telemetry through their
contracts. Existing versions or crate names are not claims of suitability.
Resolve license/provenance before distributing reused implementation or Lua.

**Acceptance:** the Rust executable starts without Go, serves health with
truthful readiness, registers an SDK-described function into durable storage,
reads it after restart, and closes all owned resources. Unsupported execution
features are explicit errors; there is no successful placeholder event ACK.
The inventory, accepted source/build boundary and remaining product decisions
are reviewable records.

### M2 — First complete native event-to-result vertical slice

Depends on the relevant M1 contracts and minimal native SQL/Redis adapters;
it does not wait for every later adapter or the stopped memory campaign.

Deliver one registered ordinary HTTP function: authenticated event ingress →
durable event/run creation → event-name trigger match and scheduling → queue
enqueue → normal scanner/claim/lease and dispatch → initial SDK request and actual version negotiation → signed SDK HTTP request →
ordinary StepRun response → durable checkpoint → discovery enqueue → fresh
 request carrying the memoized result → terminal response and native run status. Include
native logs/metrics/spans and an owned shutdown path. Reuse accepted StepRun
preparation/save/enqueue semantics only where their restrictions fit; implement
missing state loading, worker, SDK call and finalize behavior natively.

**Acceptance:** a real SDK HTTP exchange completes that path in a disposable
local environment, with no Go host/helper/consumer and no manually injected
continuation job. Independent persisted-state inspection and wire fixtures
establish the checkpoint and replay. Stop after checkpoint/before discovery,
restart the Rust service, and verify bounded recovery without re-running the
memoized step; also resume a compatible Go-written fixture/store after its Go
owner has stopped. Cover duplicate intake, the create/enqueue gap, lease expiry/loss, process death
and scavenging, the checkpoint/discovery gap, lost ACK, retry exhaustion and
finalization-publish failure. Use stable IDs, bounded I/O/retries and explicit
uncertain-write classification. The reviewed M2 design now requires a separate
native schema ledger, intake/schedule outbox, continuation intent and run-fence
handoff; integrated proof remains open. These witnesses do not establish
exactly-once external effects, simultaneous-owner fencing, or all crash durability.

This milestone must own production-shaped observation/effects within its
declared feature domain. The existing experiment's absence of observers,
metadata, traces and capacity leases cannot become the service's general
admission policy. Publish an accepted feature subset (single event, ordinary HTTP function);
constraints outside it are rejected before scheduling or mutation, never silently
ignored. Include event-key authentication and observable native run status for
this bounded path. Existing Go trace-backed v2 run
reads and the separate Go `history` reader remain M4 compatibility gates with
their required trace/history write owners; M2 does not claim them. The running
service remains an unreleased development artifact.

### M3 — Complete workflow semantics and background owners

Depends on M2. Extend in complete behavior packages: trigger/CEL/cron and schedule
constraints; batch/debounce/singleton; retries/backoff and errors; parallel and
coalesced steps; sleeps, waits, pauses/signals, invoke and completion; cancellation
and timeouts; failure handlers; defers and finalize; async/checkpoint/step
metadata, AI/experiment metadata and lifecycle listeners. Inventory every queue
kind and its system worker/scavenger rather than implementing only start/edge.

**Acceptance:** each package passes its independently specified SDK, effect
ordering and persistence/replay contracts, including failure paths and races.
The feature matrix has no unexplained omission against the confirmed product
surface. A deferred run's emission precedes destructive finalization as the
current contract requires. Adding a fixture is insufficient without a native
service behavior that consumes it.

### M4 — API, gateway, realtime, and CLI product parity

Depends on M2 and the relevant M3 behaviors; API contract work can run alongside
M3. Replace all evidenced public/dev/internal-facing Go handlers and resolvers,
REST/gRPC/Connect gateway generation, GraphQL, operation catalogs/MCP, Connect
workers/gateway/routing, realtime and Durable Endpoint streaming. Port `dev`,
`start`, auth, debug, doctor, conformance and API CLI commands. Keep UI clients
working through the preserved contracts.

**Acceptance:** route/operation/command inventory is reconciled against Rust
startup mounts and executable behavior, including auth, errors, field presence,
streaming cancellation, reconnect/drain, and legacy aliases. Supported SDK
language/version combinations and UI flows work with only the Rust backend.
No route can secretly proxy to a Go service. Cloud-only providers remain open
items until their source/owners and contract evidence are supplied.

The first service profile's explicit admission restrictions are completion work,
not retired behavior: registration userinfo/IPv6/escaped-host handling, Unicode
slug derivation, full SDK JSON/checksum and CEL validation, and Go's ordered
duplicate-field decoding must be qualified before full API parity. M1/M2 may
reject these forms before effects while their bounded slices are developed.

### M5 — Full native adapters, migration ownership, and recovery

Minimal adapters start in M1/M2; full qualification proceeds alongside M3/M4.
Complete SQLite/Postgres queries and schema histories, Redis/Valkey state/queue
and cluster key semantics, supported pubsub and telemetry stores/exporters,
local development persistence, topology and sharding. Replace embedded Go
`miniredis`: either implement a qualified native local-store mode or make an
explicitly approved external-store product change; requiring Redis silently
would change the current out-of-box dev experience.

Transfer migration ownership from Goose through an explicit ledger, version,
locking and transaction-compatibility design, not a second auto-migrator racing
at startup. Keep one owner across transitional releases and rollback. Preserve
Lua provenance and semantics even if files move out of Go package directories.

**Acceptance:** both SQL adapters and confirmed Redis/broker configurations
pass native round-trip, upgrade/restart and fault contracts. Verify process
death with active leases, stale workers, lost ACKs, timeout/cancellation,
duplicate delivery, partial checkpoint/enqueue/finalize, store restart and
unavailable stores, key-queue/shard modes, history consistency and migration
contention. Prove fencing and safe ownership transfer; do not infer them from
drained-owner replay. No dual consumer or dual migration owner is allowed.

### M6 — Supported releases, security, licensing, and performance

Depends on the complete runtime paths and relevant M3–M5 packages. Validate the
confirmed target matrix; existing release configuration covers Linux/macOS/
Windows on amd64/arm64 and Linux images on amd64/arm64. Cross-compilation alone
does not prove native execution. Validate config/secrets, signing/JWT/key rotation,
tenant/workspace authorization, outbound HTTP/redirect/SSRF policy, TLS,
limits/backpressure, resource cleanup and drain. Resolve repository SSPL/future
license versus workspace Apache metadata and all reused dependency notices.

Replace required Go tooling for generation, test/conformance, documentation,
packaging and release; inspect Go-implemented tools as well as `go` commands.
Keep plan 004's release metadata contract. Build image/binary SBOMs and bind
compatibility and security evidence to the actual release artifact.

**Acceptance:** real startup/functional behavior on confirmed supported targets,
security and license review, reproducible generation/build/release without Go,
and matched whole-service latency/throughput/CPU/memory/recovery measurements
against the retained authoritative baseline. Agree workloads/environment and
thresholds before applying them. Reuse valid existing evidence only at its
scope; repair or replace measurement architecture separately if necessary.
Neither historical microbenchmarks nor inconclusive captures establish speed,
memory superiority, or production readiness.

### M7 — Fenced cutover, retirement, and literal zero-Go enforcement

Depends on M3–M6 and an explicit rollout decision, which this task does not
grant. Rehearse migration and rollback with a single partition/run owner;
isolate comparative execution so it cannot emit duplicate effects. Validate
drain/fence/lease handoff and schema compatibility. Production rollout, if
authorized later, expands only after its correctness/recovery/performance gates.

Archive the known-good Go rollback release externally through an owner-agreed
window, then retire it. Delete Go runtime/API/gateway/CLI/worker implementations,
Go test/oracle executables, generated/vendor Go, manifests, Cgo/FFI bridges,
Go-dependent tooling, CI jobs, images and launch fallbacks. Keep portable fixture
data, evidence and historical docs without requiring the Go oracle to run.
Reconcile the external infrastructure inventory and external SDK protocol
compatibility under the accepted boundary before claiming completion.

**Acceptance:** all objective checks below pass on the final tree and artifact;
every inventory entry is migrated, explicitly retired with product approval, or
classified under a user-approved external policy. A partial cloud inventory
cannot close full-backend/cloud parity.

## Implementation ownership and remaining pre-coding gates

The parent integration owner (the current orchestrator) coordinates the Rust
service and staged migration. The [M1 service foundation brief](m1-service-foundation-brief.md)
defines startup/config, health/readiness, drain, SQLite ledger, Valkey,
registration, and unsupported-event boundaries. M1 is implemented and
author-validated; independent review remains open.

Before M2 queue-consumer implementation, make these contracts precise and
reviewable:

- **Service foundation follow-up:** close any M1 review findings and keep
  registration limitations explicit. The bounded M1 service does not implement
  event acceptance or execution and cannot share its SQLite file with Go.
- **SDK policy:** current test pins are facts about tested versions only. A
  policy owner must confirm supported/minimum and legacy SDK versions plus
  request/hash compatibility before any parity claim. This confirmation does
  not block service-foundation planning or implementation.
- **Intake and consumer recovery:** a bounded design now records recovery
  semantics for intake-to-enqueue, checkpoint-to-discovery, lease expiry/loss,
  lost ACK, and finalization failure in [M2 recovery design](m2-recovery-design.md).
  Its separate Rust schema ledger avoids advancing shared Goose history beyond
  the transitional Go binary. Independent review and integrated proof remain
  open; no queue consumer is accepted until they close. No exactly-once effects
  are assumed.
- **Bounded admission:** publish the supported feature subset and reject
  unsupported features before scheduling or mutation; never return a successful
  placeholder ACK. The M2 recovery design gate is a prerequisite to consumer
  implementation, not work deferred to its final PR.
- **Collector:** remain STOPPED. Do not resume collector work or pilots as part
  of roadmap implementation; its open measurement findings do not block the
  functional service foundation.

Private-cloud inventory, supported SDK policy, and performance acceptance
remain open; roadmap acceptance does not mark them complete.

## Implementation packages and later parallel streams

M2 is a milestone acceptance boundary, **not one oversized PR**. The path
`rust/crates/inngest-service` now contains the M1 service foundation. The
following packages extend that service; M2 is underway but not accepted. Each
package needs its own reviewable contract and evidence. Production
traffic, deployment, capture, performance claims, and cutover remain separately
gated:

1. **`feat(runtime): add Rust service foundation`** — implemented and author
   validated on the accepted baseline; independent review remains open. It owns
   startup/config, health and readiness, SQLite schema/ledger-compatible
   migrations, authenticated Valkey, and graceful drain. It has no event ACK or
   execution owner.
2. **`feat(runtime): persist registration and authenticated ingress`** — depends
   on foundation stores/config; real SDK registration validation, normalization,
   checksums/stable IDs, readback after restart, event key/signature validation,
   durable intake and the declared trigger/constraint subset. Provides observable
   registration/intake behavior and explicit rejection of unsupported execution.
   Establish intake/run/enqueue reconciliation design before accepting work.
3. **`feat(runtime): consume native queue leases and call SDK HTTP`** — depends
   on registration plus identity/state/lease contracts, and the revised recovery
   design above after fresh independent acceptance for intake, checkpoint, lease,
   ACK and finalization; real
   scheduling/reservation, enqueue, scan/claim/extend, bounded dispatch and actual
   initial SDK request negotiation/signing/parse/retry. Exposes working execution
   of the admitted subset. No consumer implementation starts before that design
   is accepted.
4. **`feat(runtime): persist checkpoints and expose terminal run status`** —
   depends on consumer/transport and checkpoint/finalization contracts; ordinary
   StepRun save/discovery/replay, terminal finish/publish/cleanup and native
   status reads. Runs event to result; no precreated loaded-v2 request substitute
   or manually injected continuation. Preserve working earlier behaviors.
5. **`fix(runtime): reconcile bounded slice recovery`** — depends on the running
   path and explicit reconciliation design; close every M2 fault witness listed
   above, including restart/scavenging and failed finalization publication.
   Basic retry/ownership safety belongs to each earlier package; this package
   qualifies integrated recovery rather than deferring all safety until the end.

M1 foundation and registration acceptance spans packages 1–2; M2 closes only when
packages 2–5 collectively meet end-to-end and recovery acceptance. Each package
includes its behavior evidence and stable interface changes; split further when
needed for review without replacing product delivery with FFI microkernels.
Reuse accepted opcode/contracts/bounded preparation/save/enqueue only after
product-owner qualification. No synchronous helper becomes the production stack.
Use conventional titles and plan 004's `Description`, `Release note`, and
`Migration note` sections in future PRs.

After foundation interfaces are fixed, API/GraphQL/CLI handlers, workflow/policy
extensions, storage/migration qualification (including Postgres), and release/
security/tooling can proceed as parallel streams with named dependencies and
one integration owner. Runtime-dependent endpoints wait for their behavior;
contract extraction and storage design need not wait for all workflow work.
During implementation, independent Sol review should cover current-Go/wire/store
interoperability and missing owners; independent Luna code review should cover
Rust semantics, lifecycle/cancellation, security/resources/build and integrated
behavior before each implementation acceptance. The architecture/plan review
`zero-go-roadmap-review-01` is complete. This docs-only task launches no agents,
performs no implementation review, and stops documentation writes at handoff.

## Reusable evidence and its limits

The PR1–22 stack supplies compatibility data, extraction seams, reduced-domain
native behavior and experimental controls. It does not deliver a full Rust
runtime. Current production authority remains Go.

| Existing evidence at the research snapshot | Useful for | Does not establish |
| --- | --- | --- |
| SDK wire corpus in `pkg/execution/driver/testdata/sdk-request-v1/`, generator/opcode fixtures and [layer-one baseline](opcode-plan-baseline.md) | Literal request bytes, parser/opcode ordering and replay-shaped inputs | All supported SDK versions, full SDK response/lifecycle parity or a Rust service |
| [cel-sql-compatibility.md](https://github.com/ashutoshpw/inngest/blob/a2246820037edf47396adf9a9b5ac7186f77613f/.agents/tasks/2026-10-26/01-rust-core-migration/references/cel-sql-compatibility.md), [queue-state-compatibility.md](https://github.com/ashutoshpw/inngest/blob/a2246820037edf47396adf9a9b5ac7186f77613f/.agents/tasks/2026-10-26/01-rust-core-migration/references/queue-state-compatibility.md), portable JSON fixtures, [go-service-baseline.md](https://github.com/ashutoshpw/inngest/blob/a2246820037edf47396adf9a9b5ac7186f77613f/.agents/tasks/2026-10-26/01-rust-core-migration/references/go-service-baseline.md) | Selected CEL/SQLite/Postgres and persisted format contracts; recorded service-backed Go behavior | Complete expression support, every job/state format, Rust adapters, all cloud stores |
| [recovery-baseline.md](https://github.com/ashutoshpw/inngest/blob/a2246820037edf47396adf9a9b5ac7186f77613f/.agents/tasks/2026-10-26/01-rust-core-migration/references/recovery-baseline.md), [native-step-replay.md](https://github.com/ashutoshpw/inngest/blob/a2246820037edf47396adf9a9b5ac7186f77613f/.agents/tasks/2026-10-26/01-rust-core-migration/references/native-step-replay.md), `tests/execution/executor/` recovery fixtures | Checkpoint/discovery failure, drained fresh-owner replay and real HTTP/store readback | Crash/active lease recovery, fencing, exactly-once effects, disk/fsync durability |
| [response-continuation.md](https://github.com/ashutoshpw/inngest/blob/a2246820037edf47396adf9a9b5ac7186f77613f/.agents/tasks/2026-10-26/01-rust-core-migration/references/response-continuation.md), `rust/crates/response-continuation/` | Accepted isolated continuation/effect ordering contract | Integrated native scheduler/worker/transport or all workflow semantics |
| [native-save.md](https://github.com/ashutoshpw/inngest/blob/a2246820037edf47396adf9a9b5ac7186f77613f/.agents/tasks/2026-10-26/01-rust-core-migration/references/native-save.md), [native-enqueue.md](https://github.com/ashutoshpw/inngest/blob/a2246820037edf47396adf9a9b5ac7186f77613f/.agents/tasks/2026-10-26/01-rust-core-migration/references/native-enqueue.md), [native-response-owner.md](https://github.com/ashutoshpw/inngest/blob/a2246820037edf47396adf9a9b5ac7186f77613f/.agents/tasks/2026-10-26/01-rust-core-migration/references/native-response-owner.md), `rust/crates/native-step-state/` | Bounded ordinary StepRun preparation/raw bytes, native Redis save/enqueue, constructed response owner and Go interoperability | Full response owner with observers/traces/capacity/metadata; native consumers, run creation/finalize, production admission or general recovery |
| [bounded-preparation-memory.md](https://github.com/ashutoshpw/inngest/blob/a2246820037edf47396adf9a9b5ac7186f77613f/.agents/tasks/2026-10-26/01-rust-core-migration/references/bounded-preparation-memory.md) and later clock corrections | Independent retained output buffer caps and declared clock-binding semantics | Whole-input/parser/process memory bounds or full separate-clock equivalence |
| FFI screens and [response-owner-capability-pilot-05-audit.md](https://github.com/ashutoshpw/inngest/blob/a2246820037edf47396adf9a9b5ac7186f77613f/.agents/tasks/2026-10-26/01-rust-core-migration/references/response-owner-capability-pilot-05-audit.md) | Negative boundary evidence, retained partial observations, accepted audit classification and known apparatus flaws | Whole-service performance, native arm64 execution, complete memory capture or activation permission |

Historical reviews and command results retain their original authorship, scope
and source snapshot. No reviewer execution or new validation is inferred from
reading them. External cache paths are provenance locations, not portable
release dependencies. Export necessary language-neutral fixtures and evidence
metadata before deleting the Go harnesses or retiring local caches.

## Critical unknowns and explicit policy decisions

- **Accepted source inventories:** both accepted OSS/runtime inventories are
  incorporated above. Reconcile per-operation and job parity as implementation
  proceeds; an unlisted owner is not retired. The private-cloud inventory remains
  unknown, and no inventory count is a migration progress metric.
- **Cloud coverage:** obtain deployment/service inventory, source access or
  owner-supplied contracts for private ingress, workers, stores, auth/billing,
  quotas and observability. Comments about ClickHouse/Kafka/dual-write and
  separate runner services establish leads, not a complete deployment list.
  Record what cannot be inspected. Do not declare cloud parity from OSS tests.
- **External infrastructure — ACCEPTED boundary:** explicitly list Docker/Moby,
  NATS/JetStream, Redis/Valkey, SQLite/Postgres services/libraries, AWS SNS/SQS,
  GCP Pub/Sub, Kafka/observability and build/CI services when actually used, with
  role/version/provenance. Their implementations need not be rewritten. Exact
  deployed dependencies remain to be inventoried; this is not a blanket claim
  that every named service is deployed. Entire-host zero Go is not required.
- **Required product tooling — no Go:** replace `buf` Go plugins, `sqlc`,
  GoReleaser, custom generators, Nix `buildGoModule` generators and required
  Go-based CLI/CI helpers. Audit `gh`-dependent release logic and replace required
  execution with a non-Go path. Calling a product generator an external service
  or installing a prebuilt Go binary does not satisfy the accepted boundary.
- **Go SDK clients — ACCEPTED:** preserve external Go SDK protocol compatibility,
  without automatically porting that SDK. Remove vendored `inngestgo`, Go SDK
  examples/tests and conformance tooling from the final tree; replace server
  signing/telemetry/checkpoint uses natively. Export portable protocol fixtures;
  required release compatibility checks must not depend on an external Go oracle.
- **Supported product contracts:** confirm SDK language/minimum/legacy versions,
  request/hash versions, supported stores/messaging modes and the actual
  OS/arch/release matrix. Dependency pins and cross-builds do not answer these.
- **Store and migration transfer:** baseline the full Goose ledger/locking
  semantics and deployed schema versions, mixed-release compatibility, local
  persistence/import/export and rollback window. Existing save/enqueue commits
  are separate; define reconciliation before claiming transactional behavior.
- **Dependency qualification and licensing:** no HTTP/async/SQL/CEL/GraphQL/
  protobuf/TLS stack is selected by this plan. Verify semantic coverage,
  cancellation, native targets, build graph, audit/license obligations and
  performance. Workspace Apache metadata does not relicense repository code.
- **Performance acceptance:** whole-service workloads, hardware/quota,
  thresholds, fault load and memory observation method remain uncalibrated.
  The stopped collector is neither a service implementation blocker nor an
  accepted performance gate result.

## Objective definition of done

The final CI/release evidence must establish all of the following, not merely
that Cargo compiles:

- A filesystem and tracked-tree check covers first-party, generated, vendored,
  ignored and newly generated build inputs for `*.go`, `go.mod`, `go.sum`,
  `go.work`, and `go.work.sum`. Literal repository zero means no remaining Go
  source/manifests in the final product tree, including SDK examples and fixtures
  that are Go programs. Git history and retained prose/evidence are history,
  not required executable inputs; the external rollback archive is retired
  through the agreed window.
- Inspect manifests, scripts, CI, generators, editor/dev environment and
  transitive build tools for required `go`/gofmt/go generate/go test, Go-based
  generators, Cgo, Go hosts, Go test-oracle helpers and subprocess fallbacks.
  Exercise generation, clean build and required tests in an environment with
  no Go toolchain and no prebuilt Go tooling. Include UI/docs/release workflows.
- Inspect the actual runtime and build-image SBOMs and executable provenance,
  plus a real startup/process tree and observed child execution. No Go runtime,
  Go executable, Go subprocess or Cgo bridge may be required or shipped. A
  filename scan or absence of a dynamically linked Go library is insufficient
  for statically linked Go binaries. External infrastructure is explicitly inventoried under the accepted boundary;
  required product tools remain subject to the no-Go gate. Unclassified
  dependencies keep completion open.
- Run full confirmed API/GraphQL/MCP/CLI/Connect/realtime/SDK compatibility,
  workflow effects, schema/store/replay, migration/recovery/fencing and native
  platform acceptance against that release artifact. Portable independent
  fixture answers survive Go deletion. No required compatibility oracle runs
  Go after final completion.
- Every persistence mutation, queue lease/consumer, migration and external
  effect has one native Rust owner with fault-validated handoff. No dual
  consumer, dual migrator or hidden Go gateway remains. Complete cloud parity
  only after the missing cloud inventory and contracts are closed.
- Production correctness/recovery, security, licensing and agreed performance
  gates pass; authorized cutover and the rollback window finish; the archived
  Go release is retired. No deployment or traffic action is authorized by this
  roadmap.

## Evidence references

Read the [original contracts](behavior-contracts.md),
[SDK/deployment matrix](sdk-deployment-matrix.md),
[validation/rollout history](validation-rollout.md), and
[runtime-map history](runtime-map.md) as historical scoped evidence. This
amendment controls the expanded goal when their exclusions conflict.

Later-stack references are pinned to the researched commit, rather than
presented as files already delivered in this layer-one checkout:

- [Runtime lifecycle](https://github.com/ashutoshpw/inngest/blob/a2246820037edf47396adf9a9b5ac7186f77613f/pkg/devserver/service.go) — snapshot evidence.
- [Ingress routes](https://github.com/ashutoshpw/inngest/blob/a2246820037edf47396adf9a9b5ac7186f77613f/pkg/api/api.go) — snapshot evidence.
- [Registration and dev routes](https://github.com/ashutoshpw/inngest/blob/a2246820037edf47396adf9a9b5ac7186f77613f/pkg/devserver/api.go) — snapshot evidence.
- [Schedule and execution](https://github.com/ashutoshpw/inngest/blob/a2246820037edf47396adf9a9b5ac7186f77613f/pkg/execution/executor/executor.go) — snapshot evidence.
- [StateV2 adapter over V1](https://github.com/ashutoshpw/inngest/blob/a2246820037edf47396adf9a9b5ac7186f77613f/pkg/execution/state/redis_state/v2_adapter.go) — snapshot evidence.
- [SQLite migration runner](https://github.com/ashutoshpw/inngest/blob/a2246820037edf47396adf9a9b5ac7186f77613f/pkg/db/sqlite/migrations.go) — snapshot evidence.
- [Postgres migration runner](https://github.com/ashutoshpw/inngest/blob/a2246820037edf47396adf9a9b5ac7186f77613f/pkg/db/postgres/migrations.go) — snapshot evidence.
- [Messaging configuration](https://github.com/ashutoshpw/inngest/blob/a2246820037edf47396adf9a9b5ac7186f77613f/pkg/config/messaging.go) — snapshot evidence.
- [Go module snapshot](https://github.com/ashutoshpw/inngest/blob/a2246820037edf47396adf9a9b5ac7186f77613f/go.mod) — snapshot evidence.
- [Release matrix](https://github.com/ashutoshpw/inngest/blob/a2246820037edf47396adf9a9b5ac7186f77613f/.goreleaser.yml) — snapshot evidence.
- [npm artifact installer](https://github.com/ashutoshpw/inngest/blob/a2246820037edf47396adf9a9b5ac7186f77613f/npm/postinstall.ts) — snapshot evidence.
- [Unfinished CQRS plan 005](https://github.com/ashutoshpw/inngest/blob/a2246820037edf47396adf9a9b5ac7186f77613f/docs/plans/005-remove-base-cqrs.org) — snapshot evidence.
- [Connect lifecycle plan 003](https://github.com/ashutoshpw/inngest/blob/a2246820037edf47396adf9a9b5ac7186f77613f/docs/plans/003-connect-gateway-lifecycle-controller.org) — snapshot evidence.
- [Runtime composition](https://github.com/ashutoshpw/inngest/blob/a2246820037edf47396adf9a9b5ac7186f77613f/pkg/devserver/devserver.go) — actual service mounts, stores, adapters, background owners and lifecycle.
- [Rust workspace](https://github.com/ashutoshpw/inngest/blob/a2246820037edf47396adf9a9b5ac7186f77613f/rust/Cargo.toml) — current libraries/experimental packages, not a backend service.
- [Constructed native response owner](https://github.com/ashutoshpw/inngest/blob/a2246820037edf47396adf9a9b5ac7186f77613f/.agents/tasks/2026-10-26/01-rust-core-migration/references/native-response-owner.md) — accepted reduced domain and later qualifications.
- [Native enqueue](https://github.com/ashutoshpw/inngest/blob/a2246820037edf47396adf9a9b5ac7186f77613f/.agents/tasks/2026-10-26/01-rust-core-migration/references/native-enqueue.md) — native key/argument/effect contract and separate-commit limits.
- [Fresh-owner replay](https://github.com/ashutoshpw/inngest/blob/a2246820037edf47396adf9a9b5ac7186f77613f/.agents/tasks/2026-10-26/01-rust-core-migration/references/native-step-replay.md) — recovery evidence and excluded fault guarantees.
- [Consolidated pilot05 audit](https://github.com/ashutoshpw/inngest/blob/a2246820037edf47396adf9a9b5ac7186f77613f/.agents/tasks/2026-10-26/01-rust-core-migration/references/response-owner-capability-pilot-05-audit.md) — accepted retained evidence, STOPPED/incomplete capability and open P1/P2 findings.
- [Latest plan/status history](https://github.com/ashutoshpw/inngest/tree/a2246820037edf47396adf9a9b5ac7186f77613f/.agents/tasks/2026-10-26/01-rust-core-migration) — prior experiment history at the research snapshot; preserve it as historical evidence.

**Handoff:** both accepted source inventories and the user's accepted zero-Go
boundary are incorporated. Independent Luna review `zero-go-roadmap-review-01`
and parent acceptance on 2026-10-27 found no architecture or plan blockers for
implementation planning.
Private-cloud inventory, SDK support policy, and performance acceptance remain
open. Preserve all experiment history; collector work remains STOPPED with no
further pilots. This acceptance does not authorize deployment, traffic, or
cutover. This docs-only task performed no implementation, tests, builds, capture,
commits, PRs, or delegation.
