# Convert the Go Execution Core to Rust

**Date:** 2026-10-26

**Task:** 01-rust-core-migration

## Scope amendment — 2026-10-27

The user now requires a full Rust backend: the primary process, APIs, gateways,
CLI, workers, storage and operational owners, with no shipping Go runtime,
subprocess, Cgo or required Go build tooling at completion. This overrides the
earlier API/gateway exclusions and narrower core-only completion criteria below;
those sections remain historical. The accepted boundary is zero Go in the
product repository, backend artifacts (including production binaries/images),
and required build/test/codegen/release tooling. External infrastructure may
remain with an explicit dependency inventory; external Go SDK
clients remain protocol-supported. Vendored Go SDK code and Go conformance
tooling must leave the final repository. Private cloud coverage remains unknown.

The [full Rust backend roadmap](references/full-rust-backend-roadmap.md) was
accepted for implementation planning after independent Luna review on
2026-10-27. On 2026-10-28 the user authorized staged implementation and directed
that work continue until the full migration gates and tests pass. The roadmap
proposes standalone Rust product composition, then the complete event-to-result
milestone and remaining backend/API/tooling work. SQLite + Valkey is the first
local profile; Postgres is required before parity completion. Private-cloud
inventory, supported SDK policy, and performance acceptance remain open.
Collector work is STOPPED. This authorization does not include production
traffic, deployment, capture, performance claims, or cutover.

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
(M1 service, SQLite/Valkey stores, terminal/retry/schedule components) and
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

Next milestone: finish M2 — wire the queue consumer/executor loop in
`inngest-service` to call SDKs through `sdk-transport`, persist step results via
`native-step-state`, and run one event-to-result function end to end against
the TypeScript SDK.

## Implementation continuation — M1 service foundation (2026-10-28)

The user has continued the accepted zero-Go objective into staged
implementation. On this accepted roadmap baseline (`rust-core/01-compatibility-baseline`,
starting HEAD `000a5b344d7cba6ffbcbf2bb55596e5f14e7a2e8`), the M1 standalone
Rust service has been added under `rust/crates/inngest-service`. It provides
process liveness, SQLite + authenticated-Valkey readiness, authenticated
registration/readback, repository SQLite migrations, bounded event intake and
schedule outbox writes, and graceful shutdown. The executable does not host,
call, or launch Go.

The original M1 test, live-smoke, and Go-reader evidence, plus the current
revalidation, are recorded in
[M1 service foundation validation](references/m1-service-foundation-validation.md).
The M1 source repairs and frozen root04 artifact qualification are accepted
after independent source/evidence review. The service is an isolated unreleased artifact and must
not share its SQLite file with the Go service. R4 Package A scheduling design is approved and inactive native scheduling,
SDK transport and SQL claim/witness packages are being adapted. Full M2
continuation, terminal, adoption and fault qualification and M3–M7 remain open. No deployment, production traffic, capture, benchmark, or cutover is
included.

## Implementation continuation — M2 event intake and recovery contract (2026-10-28)

The revised bounded M2 design is recorded in
[m2-recovery-design](references/m2-recovery-design.md). It defines a single
event, exact-name trigger, ordinary HTTP StepRun profile; durable SQLite intake
and outbox records; Redis ownership fencing; checkpoint/discovery recovery; and
terminal-intent reconciliation. The Rust-only additive schema uses its own
migration ledger so it does not advance the Goose version beyond what the
transitional Go binary understands. M2 implementation and independent review
are in progress. The initial independent design review found five P1 recovery
gaps and one P2 normalization gap; the design and intake normalization have
been revised; Package A design is independently approved. Durable single-event intake has
been implemented and tested, but no queue consumer or SDK execution is accepted
until the recovery design and its integrated fault proofs are independently
accepted.

- [x] Incorporate both accepted inventories and the accepted zero-Go boundary.
- [x] Complete independent Luna review and record parent acceptance (2026-10-27); collector remains STOPPED.
- [x] Implement and revalidate the M1 service foundation, including actual Go-reader compatibility; independent source/evidence acceptance applies to the frozen root04 artifact, not later whole-workspace changes.
- [ ] Implement and validate the M2 event-to-result profile and continue M3–M7 until the zero-Go gates are verified.
- [x] Qualify actual Go/Rust SQLite migrate-and-reopen behavior in both directions, including BLOB-keyed event/run readers and unchanged Goose/native ledgers.
- [x] Independently review and integrate the inactive Completed T1–T4 service component, sole atomic T2 writer, lifecycle children and process-fault recovery; [Root357 publication](../../2026-10-29/02-service-terminal-completion/references/publication.md) records full357/0/1 and strict root qualification. Retry/failure, worker activation and full M2 remain open.
- [x] Independently review and integrate native error checkpoint primitives and strict archival/execution service guards; [Root371 publication](references/native-error-guard-publication.md) records371/0/1 and strict checks. Native preparation grants no service D/error HTTP authority; accounting/transport, service retry/failure and full M2 remain open.
- [x] Independently review and integrate the inactive native6 accounting storage foundation and migration fixture closure; [Root385 publication](../../2026-10-29/10-runtime-accounting-storage/references/publication.md) records385/0/1 and strict checks. Runtime accounting integration, physical HTTP attribution and service D remain open.

## Historical core-only plan

The original plan below is retained as history. The scope amendment and roadmap
override its API exclusions, bridge-first sequencing and Go migration ownership
at completion. Its completed baseline evidence retains its original scope.

## Objective

Migrate the Inngest execution core from Go to Rust in behavior-preserving stages, retaining persisted-state and SDK replay compatibility. Completion means the covered runtime has no Go execution or queue algorithm owner.

## Decisions and scope

- Target the OSS/self-host runtime evidenced here. First bridge validation targets Linux amd64/arm64. macOS and Windows validation is deferred, not retired, and is required before broader release or Go retirement. Cloud parity is a separate gate.
- Preserve currently implemented SDK request, request-version, and replay behavior. The configured SDK pins do not confirm minimum supported SDK versions; see the [SDK and deployment matrix](references/sdk-deployment-matrix.md).
- Eventual Rust scope includes trigger/CEL and schedule decisions, run/step transitions, queue coordination, state adapters, and recovery. UI, SDK implementations, and management API rewrites remain out of scope; gateways may stay behind explicit ports.
- No Rust workspace or bridge is selected. Compare FFI and a local process at the bridge spike; keep decision logic deterministic and I/O-free.

## Delivery

Use dedicated worktrees and small stacked PRs. Verify and record the first layer's base before implementation; each later layer targets its preceding branch. Follow the repository's conventional-title and PR-text rules in [validation and rollout](references/validation-rollout.md).

## Work packages

- [ ] **1. Freeze baseline — partial.**
  - [x] SDK request wire and replay-shaped input corpus implemented and independently Luna-reviewed with no blockers; malformed-case and reset-overhead-label findings are fixed. See the [corpus README](../../../../pkg/execution/driver/testdata/sdk-request-v1/README.md).
  - [x] Opcode-plan and generator-parser fixtures accepted after independent Sol-high review found no blockers; three P2 findings were fixed, with Go validation and mutation evidence in the [opcode baseline](references/opcode-plan-baseline.md).
  - [ ] Complete SDK-response replay, CEL/SQL, queue/state persistence, recovery and broader lifecycle/fault coverage, full performance baselines, and owner-confirmed SDK/platform policy.
- [ ] **2. Bridge spike.** Compare FFI and process prototypes on Linux amd64/arm64; measure correctness, packaging, cancellation, memory, startup, and end-to-end cost.
- [ ] **3. First Rust slice.** Port pure SDK-opcode classification/grouping and step-plan intents; Go remains the sole owner of writes, SDK calls, and effects.
- [ ] **4. CEL/SQL and core parity.** Stack CEL evaluation plus SQLite/Postgres filter parity next, then migrate the remaining trigger, schedule, and run/step decisions.
- [ ] **5. Persistence and recovery.** Port queue/state algorithms only after persisted formats, atomicity, ownership, and recovery pass parity; Go remains the sole Goose migration owner.
- [ ] **6. Fenced rollout.** Expand shadow and production ownership by run/partition only after parity and recovery gates pass.
- [ ] **7. Retire Go core.** Retire Go algorithms after parity, deferred-platform validation, release, recovery, and rollback gates pass; retain a validated Go rollback artifact.

## Acceptance criteria

- [ ] Full wire/replay, CEL/SQL, queue/state, fault, recovery, and lifecycle corpus has no unexplained differences; effect ordering and idempotency behavior match.
- [ ] Matched Go/Rust/bridge performance is measured and gates calibrated; no migration performance threshold is inferred from the current Go microbenchmarks.
- [ ] Supported-target builds, compatible persisted state, single ownership, staged rollout, and rollback are validated before Go retirement.

## References

- [Full Rust backend roadmap — accepted for implementation planning](references/full-rust-backend-roadmap.md) — controlling scope amendment, ownership matrix, seven product milestones, five M2 PR packages, pre-coding gates and explicit zero-Go completion criteria.
- [M1 service foundation brief](references/m1-service-foundation-brief.md) — bounded M1 service, storage, registration, readiness, shutdown, and unsupported-event contracts.
- [M1 service foundation validation](references/m1-service-foundation-validation.md) — implementation provenance, Rust checks, authenticated Valkey smoke, Go model readback, and open gates.
- [M2 recovery design](references/m2-recovery-design.md) — bounded event-to-result scope, durable owners, fencing, restart reconciliation, and required fault evidence.
- [Historical M2 recovery r3](references/m2-recovery-design-r3-historical.md) — preserved superseded design and review context; r4 controls new work.
- [Existing runtime reuse assessment](references/runtime-reuse-assessment.md) — frozen advanced M2/M3 source inventory, confirmed recovery gaps, and selective integration decision.
- [M2 SQLite compatibility](references/m2-sqlite-compatibility.md) — sequential Rust/Go migration and typed-reader qualification using both database creation directions.
- [Runtime map and proposed boundary](references/runtime-map.md) — ownership, bridge scope, and decision boundary.
- [Behavior and persistence contracts](references/behavior-contracts.md) — observable replay, CEL, lifecycle, queue, and storage behavior.
- [SDK and deployment matrix](references/sdk-deployment-matrix.md) — configured CI/build coverage, first Linux bridge targets, and deferred gates.
- [Opcode-plan baseline](references/opcode-plan-baseline.md) — fixture scope, review status, test evidence, mutations, and benchmarks.
- [Phase 1 baseline discovery](references/baseline-discovery.md) — source-grounded coverage and remaining baseline work.
- [Validation and rollout](references/validation-rollout.md) — stack order, parity commands, rollout, release, and rollback gates.

## Current bounded component handoffs

- [SDK transport reuse](references/sdk-transport-reuse-handoff.md): inactive
  request/HTTP/retry component; query/date repairs independently accepted.
- SQL schedule store: `/home/ashutosh/.cache/rust-package-a-sqlite-20261028/HANDOFF.md`;
  independent integration acceptance, coordinator/activation still pending.
- Native schedule kernel: `/home/ashutosh/.cache/native-schedule-r4-20261028/manifest.json`;
  initial and residual findings repaired; admission and coordinated proof-validator repairs independently accepted within their bounded scopes.
- Source adaptation: `/home/ashutosh/.cache/m2-schedule-source-root01-20261028/`;
  typed preparation accepted with its preserved artifact; later dispatcher qualification remains scoped.

- [Schedule preparation integration](references/schedule-preparation-integration.md):
  typed intake source and persisted-witness boundary, independently accepted within inactive scope.

- [Native schedule repair](../../2026-10-28/01-native-schedule-repair/references/handoff.md):
  kernel and admission repairs retained; latest coordinated lineage repair awaits review.

- [SDK response decoder](references/sdk-response-reuse-handoff.md): pure inactive
  framing/output/error-policy component, independently accepted within Repair 4 scope.

- [Schedule effect dispatch contract](references/schedule-effect-dispatch-contract.md):
  accepted read-only recovery inspection, one-send permits and execution gate design.

- [Queue ownership handoff](../../2026-10-28/02-native-queue-ownership/references/handoff.md):
  historical ownership portion of B; metadata repairs accepted, then extended by the canonical factory below. Ordinary continuation remains unimplemented.

- [Ownership operation recovery draft](references/ownership-operation-recovery-draft.md):
  historical B before-effect proposal; accepted recovery contract below governs new implementation.

- [Schedule effect dispatcher handoff](../../2026-10-28/03-schedule-effect-dispatch/references/handoff.md):
  inactive implementation and process fault evidence; inspector repairs accepted, with the remaining complete fault matrix and B integration still open.

- [Ownership operation recovery contract](references/ownership-operation-recovery-contract.md):
  accepted journal, deadline, trusted source and continuation implementation design.

- [Operation intent SQL foundation](references/operation-intent-sql-foundation.md):
  inactive native-v4 journal storage, exact envelopes, supersession and durable halt; retention, original-snapshot and codec follow-ups below accepted within storage scope.

- [StepRun output bridge](references/step-output-bridge.md): inactive decoder-to-raw-output formatting, Go byte literals and wrapper bounds; independently accepted within scope.

- [Native operation integration](references/native-operation-integration-brief.md): accepted discovery, native codec/prestate/inspection and private coordinator dependencies; implementation underway.

- [Operation retention repair](references/operation-intent-sql-p2-retention-repair.md): new-v4 source/run retention; final UPDATE replacement and safe-conflict repair independently accepted within inactive SQL storage scope.

- [Native run status](../../2026-10-28/04-native-run-status/references/handoff.md): authenticated read-only status and consistency guards; independently accepted after nine HTTP tests and a real deadline/lock-release probe.

- [Ordinary continuation integration](references/ordinary-continuation-integration-brief.md): accepted discovery for atomic Go effects, shared lineage and raw-output qualification; ownership/coordinator prerequisites remain open.

- [Original operation snapshot bridge](references/operation-acknowledgement-snapshot-bridge.md): confirmed insertion acknowledgements retain the original pending snapshot; independently accepted within storage scope.

- [Native operation factory](../../2026-10-28/05-native-operation-factory/references/handoff.md): immutable canonical operations, atomic native preparation, inspection and replacements; initial review findings resolved by the FIFO/history and temporal repairs below. Service coordinator authority remains a separate gate.

- [Native observation discovery](references/native-observation-discovery.md): accepted Rust OTLP component design and separate durable context/lifecycle integration gates.

- [Isolated observation component](../../2026-10-28/06-native-observation-component/references/component-handoff.md): frozen off-tree OTLP implementation with Rust protocol peers; review found local/remote parent provenance drift, now under repair. Workspace and lifecycle integration remain pending.

- [Native FIFO/history repair](../../2026-10-28/05-native-operation-factory/references/review-repair.md): initial FIFO admission and immutable SHA1/entropy findings independently resolved; later timestamp finding addressed below.

- [Canonical codec re-export](references/operation-canonical-codec-reexport.md): exact independently reviewed service bytes published, byte/evidence verified and runtime-qualified; no coordinator authority follows.

- [Historical timestamp proof repair](../../2026-10-28/05-native-operation-factory/references/temporal-proof-repair.md): immutable-input feasibility bounds and preserved valid takeover history; independently accepted with Rust 1.94 native 56/56 and service 13/13. Scan-time provenance and in-window corruption limits remain explicit.

- [Real SDK fixture](../../2026-10-28/07-real-sdk-fixture/plan.md): off-tree actual JavaScript v4.3.0 StepRun/replay fixture for the forthcoming Rust runtime proof; no backend activation.

- [Observation parent provenance repair](../../2026-10-28/06-native-observation-component/references/parent-provenance-repair.md): frozen off-tree context/start repair; 11 original plus one wire contract pass, fresh independent review active.

- [Actual SDK fixture handoff](../../2026-10-28/07-real-sdk-fixture/references/handoff.md): real v4.3.0 signed registration, negotiated StepRun and memoized replay after fixture restart; author-validated off-tree and under independent review. Rust transport/runtime integration remains open.

- [Observation workspace integration](../../2026-10-28/08-observation-workspace/plan.md): independently accepted member/feature-isolation assembly published and qualified; service instrumentation and durable parent wiring remain separate.

- [Combined coordinator/observation publication](../../2026-10-28/08-observation-workspace/references/publication.md): exact accepted allowlists published, combined inactive checkout qualified with 228 top-level passes and one inherited ignore.
- [Ownership coordinator](../../2026-10-28/07-service-ownership-coordinator/references/implementation.md): accepted four-kind service journal authority and process recovery; genuine SQL COMMIT acknowledgement loss and later writers remain unqualified.
- [Numeric-journal SDK HTTP proof](../../2026-10-28/07-real-sdk-fixture/references/http-integration-numeric-journal.md): independently accepted actual Rust signing/negotiation/replay boundary, with backend authority still separate.
- [Native ordinary continuation](../../2026-10-28/09-native-continuation/plan.md): atomic save/successor/ack and shared lineage under implementation off-tree.
- [Owned SDK HTTP controller](../../2026-10-28/10-owned-sdk-http/plan.md): accepted inactive product component with current-owner authorization, real state loading, renewal, reservation and cancellation; checkout qualification passes 242 tests.
- [Terminal integration discovery](../../2026-10-28/11-terminal-integration/plan.md): source-grounded T1–T4/internal-event integration, concrete review and parent schema decisions.
- [Terminal canonical codec](../../2026-10-28/12-terminal-codec/plan.md): inactive finish/publication/delivery projections and exact canonical data wire under implementation.
- [Service continuation integration](../../2026-10-28/13-service-continuation/plan.md): sealed proposal/reservation transfer, SQL projection and actual checkpoint-replay boundary, awaiting accepted component prerequisites.
- [Terminal retention foundation](../../2026-10-28/14-terminal-retention/plan.md): append-only native 5, indexed retained associations and safe conflict/skipped-child behavior under off-tree implementation; no terminal authority or T2 execution acceptance.
- [Native terminal effects](../../2026-10-28/15-native-terminal/plan.md): staged T1 intent and T3 cleanup/finalizing recovery, with separate native proof and service SQL authority gates.
- [Internal lifecycle source admission](../../2026-10-28/16-internal-source-admission/plan.md): trusted source/witness v2 through every native, SQL, status and SDK reader, preserving public v1 behavior.
- [SQLite COMMIT acknowledgement recovery](../../2026-10-28/17-commit-ack-recovery/plan.md): test-only real driver-boundary commit/reply-loss qualification; visibility and recovery, not power-loss durability.
- [Retry and failure authority discovery](../../2026-10-28/18-retry-failure-authority/plan.md): source-bound Package D gap map, sealed error authority, fenced retry and caught-error continuation; no implementation or activation claim.
- [Actual SDK error fixture](../../2026-10-28/19-real-sdk-error-fixture/plan.md): independently accepted protocol/restart replay, including the pinned SDK's absent StepError RetryAfter header; no backend error-save or disposition authority.
- [Native Retry implementation](../../2026-10-29/01-native-retry/plan.md): scoped PublicV1 Root307 implementation approved after Terra capacity fallback; reader-aware assembly and service authority remain separate gates.
- [Sole Completed terminal writer](../../2026-10-29/02-service-terminal-completion/plan.md): actual sealed SDK completion through atomic T2, finalizing cleanup and T4, independently reviewed and integrated in inactive [Root357](../../2026-10-29/02-service-terminal-completion/references/publication.md).
- [Concrete service retry/failure design](../../2026-10-29/07-service-retry-failure-design/plan.md): sealed actual-outcome authority, native Retry/error checkpoint routing, C Failed handoff and proposed accounting/transport prerequisites; independent design review precedes implementation.
- [Service send-accounting design repair](../../2026-10-29/08-service-send-design-repair/plan.md): explicit supersession of socket activity as actual HTTP transmission, truthful SQL/report states and unchanged physical-accounting gate; fresh independent review precedes implementation.
- [Request transmission observation design](../../2026-10-29/09-http-send-observation-design/plan.md): concrete HTTP1/h2/TLS attribution and structured stop/join proposal; independent design review and unresolved DNS completion precede full-profile implementation acceptance.
- [Post-cancellation send qualification repair](../../2026-10-29/12-http-send-qualification-repair/plan.md): same-client/runtime subsequent genuine SDK send after stop/drop, cross-exchange isolation and compiled controls; fresh review precedes prototype authorization.
- [Actual Go error checkpoint oracle](../../2026-10-29/03-go-error-checkpoint-oracle/plan.md): independent saved-error bytes, idempotency and state effects for future failure continuation; no service authority or default Go test dependency.
- [Reader-aware Retry integration](../../2026-10-29/04-native-retry-reader-integration/plan.md): accepted native Retry plus InternalV2 readers in a new staged assembly; independent integration review and root qualification remain required.

- [Runtime accounting storage](../../2026-10-29/10-runtime-accounting-storage/plan.md): independently accepted and qualified in inactive Root385; physical send profiles stay empty and no D authority follows.

- [Actual Go StandardError oracle](../../2026-10-29/11-go-standard-error-oracle/plan.md): independently accepted43-row method/data corpus; executor selection and HTTP error mapping remain unexecuted.

- [Bounded system resolver feasibility](../../2026-10-29/13-bounded-system-resolver/plan.md): strict system NSS/address behavior and actual owner termination/reaping design, without a weaker completion contract.

- [Structured terminal error codec design](../../2026-10-29/14-terminal-error-codec-design/plan.md): sole codec representation proposal using accepted Go literals; no Failed or service authority.
- [Native6 migration fixture closure](../../2026-10-29/15-native6-migration-fixtures/plan.md): five test literals independently accepted with the storage assembly; full Root385 is green.
- [Terminal quote-grammar repair](../../2026-10-29/16-terminal-error-quote-repair/plan.md): independently accepted finite Q1 grammar and refusal design; implementation qualification remains open.
- [Resolver residual-owner contract](../../2026-10-29/17-resolver-residual-owner-contract/plan.md): explicit optionC lifecycle proposal, with synchronous HTTP authority revocation and truthful incomplete reaping; new independent review precedes implementation.
- [Structured terminal error codec](../../2026-10-29/18-structured-terminal-error-codec/plan.md): stage-only sole codec implementation against released Root385; no service Failed authority.
- [Go HTTP error oracle](../../2026-10-29/19-go-http-error-oracle/plan.md): actual request-owner observations for later Go/Rust failure mapping; no executor or physical-send authority.

- [Resolver prototype readiness](../../2026-10-29/20-resolver-prototype-readiness/plan.md): original review requires corrections; effective bounded Task23 repair is independently accepted, SDK notification hold stays open.
- [Terminal aggregate repair](../../2026-10-29/21-terminal-error-aggregate-repair/plan.md): P2 independently closed; full retained workspace/root qualification remains open.
- [SDK request diagnostics design](../../2026-10-29/22-sdk-request-diagnostics/plan.md): independently approved bounded SDK-only preservation contract, no Go mapper or service authority.
- [Resolver role/retirement repair](../../2026-10-29/23-resolver-role-retirement-repair/plan.md): independently approved resource-only design reference, not runtime/profile proof.
- [Retained qualification diagnosis](../../2026-10-29/25-retained-qualification-diagnosis/plan.md): parent-owned actual SQLite/reader failure isolation before codec publication.

- [x] Integrate the four independently reviewed inactive error-DATA/SDK/fixture scopes; [Root395 publication](../../2026-10-29/28-evidence-byte-profile-fixture/references/publication.md) records395/0/1 and strict checks. Dense canonical4MiB HTTP availability and historical503 cause remain open.
- [SDK diagnostics implementation](../../2026-10-29/24-sdk-request-diagnostics/plan.md): scoped accepted in Root395; no service error mapper/authority.
- [Resolver resource prototype](../../2026-10-29/26-system-resolver-resource-prototype/plan.md): off-tree implementation; no SDK/profile/unsafe or NSS/ARM acceptance.
- [Typed Hyper context design](../../2026-10-29/27-sdk-typed-error-context/plan.md): independently approved finite V2 protocol flags, dependency application/code remain separate.
- [Evidence fixture separation](../../2026-10-29/28-evidence-byte-profile-fixture/plan.md): independently reviewed explicit raw-wire versus dense-dispatch coverage, root395 qualified.
- [x] [Hyper context implementation](../../2026-10-29/29-sdk-hyper-error-context/plan.md): independently accepted and integrated; [Root397 publication](../../2026-10-29/29-sdk-hyper-error-context/references/publication.md) records397/0/1 and strict checks, V1 compatibility and one feature-empty existing Hyper edge. Go mapping and runtime authority remain open.
- [Resolver notification repair](../../2026-10-29/30-resolver-sdk-notification-repair/plan.md): P2-03 contract independently accepted; frozen native API audit and SDK implementation remain gated.
- [x] [NSS source availability](../../2026-10-29/32-nss-provider-source-provenance/references/parent-acceptance.md): exact Ubuntu2.35-0ubuntu3.15 source chain/selected bodies accepted; installed payload, full context/runtime/profile gates remain open.
- [x] [Resolver Incomplete repair](../../2026-10-29/31-resolver-incomplete-sticky-repair/plan.md): independently approved; [bounded component acceptance](../../2026-10-29/31-resolver-incomplete-sticky-repair/references/parent-acceptance.md) joins both implementation partitions. Product/SDK integration remains held.
