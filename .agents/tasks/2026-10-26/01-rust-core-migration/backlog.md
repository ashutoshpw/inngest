# Migration backlog: port the Go backend to Rust

Ordered, dependencies first. One item per sitting. Go sources are the read-only
spec. Every item: port the cited Go behaviour, cite it, add tests (Go `_test.go`
cases as the model), add a `rust/scripts/ts_sdk_e2e` case when SDK-observable,
and add a status.md note with remaining differences. `it` below means
`rust/crates/inngest-service`. Local Go is 1.18 (go.mod needs 1.26): run Go
oracles/e2e in a throwaway `golang:1.26` container.

## A. Foundations

- [x] R001 **CEL evaluator**. `pkg/expressions/{expressions,parser,env}.go`. Replace `it/src/expression.rs` with the `cel` crate for event/async/output bindings at every current call site. Accept: all current expression tests plus cases from `pkg/expressions/expressions_test.go` (macros, `in`, ternary, arithmetic, string functions).
- [x] R002 **CEL Go semantics**. `pkg/expressions/{custom_funcs,unknowns,coerce}*`, `evaluator.go`. Missing attributes and null comparisons, int/uint/double coercion, custom functions (date etc.), macro limits, registration-time validation errors. Accept: table tests ported from the Go tests give identical results/errors.
- [x] R003 **Expression interpolation and aggregate matching** (interpolation and `InvalidExpression` ported; Go's aggregate tree is an index, matching stays a per-pause evaluation, to be revisited with R037). `pkg/expressions/interpolate*`, `executor` waitForEvent/cancel `if` interpolation, InvalidExpression failing the run. Accept: stored pause expression equals Go's; invalid expression fails the run as Go; `event` values are frozen at pause creation.
- [x] R004 **Delete dead code: runtime_accounting**. `it/src/runtime_accounting.rs` (no runtime user; keep migration 6 SQL, drop the module and its tests only as dead-code removal, say so in the commit). Accept: workspace gates and TS e2e pass; schema unchanged.
- [x] R005 **State on Go's Lua: create/save/metadata**. `pkg/execution/state/redis_state/{redis_state,v2_adapter}.go`, `lua/{new,saveResponse,savePending,updateMetadata,setStatus}.lua`, `includes/`. Implement a `RunStateStore` in native-step-state that runs these scripts with Go key names. Accept: real-Valkey tests reading back Go's key layout; existing Go-fixture parity tests pass.
- [x] R006 **Queue on Go's Lua: enqueue/lease/extend/requeue/dequeue**. `redis_state/queue.go`, `lua/queue/{enqueue,lease,extendLease,requeue,requeueByID,dequeue,removeItem}.lua`, `pkg/execution/queue/item.go`. Accept: real-Valkey tests for idempotent enqueue, lease conflict/expiry, requeue with attempt, dequeue cleanup.
- [x] R007 **Queue consumer on Go's Lua: partition peek/lease/requeue and scavenger**. `queue/{processor,process,process_partition,scavenger}.go`, `lua/queue/{partitionPeek,partitionLease,partitionRequeue,peek,cleanupEmptyAccount,accountPeek}.lua`. Accept: two consumers never run one item; expired leases are reclaimed; fairness test across partitions.
- [ ] R008 **Switch the worker to R005-R007**. Replace journaled operations in `owned_sdk.rs`, `lifecycle.rs`, `operation_dispatch.rs`, `effect_dispatch.rs` with executor-style direct calls (`executor.go` HandleResponse, maybeEnqueueDiscoveryStep, job IDs). Accept: all service_dispatch behaviour tests and TS e2e pass.
  - Partial (2026-12-25): `it/src/executor.rs` has `prepare`, `handle_response` and discovery for start, edge, sleep and edge-error items with Step, StepRun, StepError, StepFailed, StepPlanned, Sleep and None, tested with the R007 consumer. The service does not call it. A run's state cannot be split between the two stores, so the switch waits for, in this order: (1) WaitForEvent/WaitForSignal/InvokeFunction and pause timeouts on Go's pause store (R037, R036); (2) finalization (R010, done: `finalize.rs`), including cancel and finish events; (3) scheduling on `RunStateStore::create` plus a start item (`executor.Schedule`, R026) for events, invoke, cron, batch and debounce, with flow control on queue item fields; (4) the service's consumer run function calling the SDK between `prepare` and `handle_response`, and its readback (run_status, rest_api) from Go state; then delete the journaled path (R009).
- [ ] R009 **Delete leftover custom machinery**. `native-step-state` journals, inspectors, custom Lua (`src/lua/*`), test helper bin, `operation_store`, `terminal_store`, `terminal_retention`, `internal_source`, `internal_child`, `schedule_store` witnesses once unused after R008. Delete only tests of deleted internals. Accept: gates and e2e pass; no unused modules.
  - Partial (2026-12-25): the test helper bin and what only it used are gone (`native-step-state` `helper.rs`, `response.rs`, `runtime.rs`, `prepare_response`, `SaveRequest`, `EnqueueRequest::new`). Everything else listed still runs in the service, because R008 has not switched it: the journals and `src/lua/*` (`queue.rs`, `continuation.rs`, `schedule.rs` and their inspectors), `operation_store`, `terminal_store`, `terminal_match`, `terminal_retention`, `internal_source`, `internal_child`, `schedule_store`, the dispatch modules, `json.rs`/`enqueue.rs` output encoding and the three service Lua scripts. Delete them, their `native_*` table use and their tests in the commit that makes the switch (R008 step 4, after R037, R036, R010 and R026).
- [x] R010 **Finalization port**. `executor/finalize.go` (`Finalize`, `finalizeEvents`), `state` delete, job removal by run. One function for completed/failed/cancelled; retried when it fails. Accept: finished/failed/cancelled events match Go payloads (including batch `events`); fault-injected finalize is retried.
  - Done (2026-12-25): `it/src/finalize.rs` on Go's state and queue; event bytes match a Go 1.26 recording, batch included; publish, load and delete failures are injected. The running service still finalizes through the journals: R008 step 4 switches it, and needs the finish publisher and a TS e2e case then. Semaphore release (R030), defers (R045), run spans (R052) and the fast invoke resume (R037) stay with those items.
- [x] R011 **Valkey connection options**. `cmd/start` `--redis-uri`, `devserver.connectToOrCreateRedisOption`. Accept a redis:// / rediss:// URI (TLS, user, non-loopback) with the redis crate; keep INGEST_* vars. Accept: URI parsing tests, TLS compile feature.
  - Done (2026-12-25): `INGEST_REDIS_URI` (`it/src/redis_uri.rs`, rueidis `ParseURL` semantics) with TLS over rustls and system roots. The `--redis-uri` flag and `INNGEST_REDIS_URI` come with R022/R023. Cluster (`addr`) and Sentinel (`master_set`) URIs are refused; see status.md.

## B. SDK-facing HTTP (Go paths)

- [x] R012 **Server shell and auth modes**. `pkg/api/api.go`, `pkg/api/service.go`, `pkg/authn`, `pkg/headers`. Mounts, CORS, `X-Inngest-Server-Kind`, `/health` body, dev mode without keys, self-host requireKeys errors (503/401 texts). Accept: HTTP table tests against Go responses.
  - Done (2026-12-25): `it/src/server.rs`, table tests in `it/src/server/tests.rs`, TS e2e `health` and `dev-keyless`. The other mounts (`/v0`, `/api/v2`, `/dev`, `/metrics`, `/test`) have no handlers yet and join the router with their own items; CLI key validation is R022. See status.md.
- [ ] R013 **Event API parity**. `pkg/api/api.go` ReceiveEvent, `pkg/eventstream`, `pkg/api/apiutil`, `event.NormalizeInbound`, `event.SeededIDFromString`. Arrays up to 5000, form and NDJSON parsing, 512KiB/3MiB limits, per-event ids with partial failure, reserved `inngest/` names, sessions fields. Accept: Go eventstream test cases; TS `send([..])` e2e.
  - Partial (2026-12-25): `it/src/{eventstream,inbound}.rs`, `intake::receive`; TS e2e `send-many`, `send-partial`, `send-too-large`. Go has no NDJSON parsing (such a body is a 400). Go applies no 512 KiB limit at this endpoint (3 MiB per event). Left: an event over 64 KiB that a function (trigger, debounce, batch) or a waiting run would consume is refused (501), where Go takes it; tick after R008 step 4 drops the journaled path (limits R021). See status.md.
- [x] R014 **Registration validation parity**. `pkg/sdk/sdk.go`, `pkg/registration/process.go`, `inngest.Function.Validate`, `pkg/util` URL/slug code. Full Go decoding (case-insensitive fields, multiple errors), unicode slugs, IPv6 URLs, checkpoint config, step/function limits. Remove the M1 refusals. Accept: extended `registration_compat` fixtures.
  - Done (2026-12-25): `it/src/registration/` and `go_url.rs`; 330 Go-generated fixtures. Left, owned elsewhere: reply shape and checksum (R015); `concurrency.fn` semaphores are still refused (no constraint execution); an empty slug or step ID, or a name over 1024 bytes, registers but cannot be scheduled. See status.md.
- [x] R015 **Registration sync behaviour**. `pkg/devserver/api.go` Register/register/RemoveApp. `sdk.RegisterRequest.Checksum`, unchanged-checksum short-circuit, app error column, blocked SDK versions, placeholder-row adoption, expected server kind, reply shape, `DELETE /fn/remove`, cron sync. Accept: ported `devserver/api_test.go` cases.
  - Done (2026-12-25): `it/src/sync.rs` (`devserver.register`, `RemoveApp`) with `devserver/api_test.go` ported in `it/src/sync/tests.rs`; TS e2e `app-sync`. Not ported: the semaphore case (R030), the `UpsertApp` placeholder case (R016) and `/dev`. See status.md.
- [x] R016 **In-band sync, discovery and polling**. `devserver/service.go` (`runDiscovery`, `pollSDKs`), `pkg/devserver/discovery`, `pkg/deploy`. PUT sync to SDK URLs from `-u`, autodiscovery port scan, poll interval, errored-app rows. Accept: TS app registers without a manual PUT; Go `poll_test.go` cases.
  - Done (2026-12-25): `it/src/discovery.rs` (`deploy.Ping`, `pollSDKs`, `runDiscovery`, `upsertErroredApp`), settings from `INGEST_SDK_URLS`, `INGEST_NO_DISCOVERY`, `INGEST_NO_POLL`, `INGEST_POLL_INTERVAL` (R022 turns them into the Go flags); TS e2e `dev-poll-sync`. Go's server never asks for an in-band sync, so none is ported. See status.md.
- [x] R017 **Wildcard triggers**. `pkg/inngest` trigger matching, `runner.FindInvokedFunction`/initialize, `event_trigger_patterns`. Accept: `a/*` trigger tests from Go; TS e2e case.
  - Done (2026-12-25): `intake::matching_patterns` for public and `function.*` events; timer and invocation events now match triggers too (`trigger_published`). Go `patterns_test.go` ported; TS e2e `wildcard-slash`, `wildcard-dot`, `wildcard-neighbour`. See status.md.
- [ ] R018 **Outbound SDK request parity**. `pkg/execution/driver/{driver,request}.go`, `httpdriver`, `httpv2`, `exechttp`. ctx fields, `use_api`, request versions, headers (server kind, job id, generation id, force step plan, request id), redirects, gzip, timeouts, streaming/keepalive body, blocked addresses. Accept: byte comparison with `driver/testdata/sdk-request-v1`.
  - Partial (2026-12-25): the body matches every `sdk-request-v1` case (4 MiB limit, `use_api`, defer shape, empty `env`); the response body cap is now 8 MiB and per-step output admission is in R021. Headers, redirects, 2 h call bound and address policy follow Go. Left: `traceparent`/`tracestate` headers (tracing items); `X-Inngest-Force-Step-Plan` and the other httpv2 sync (API function) behaviour (no sync functions yet). See status.md.
- [x] R019 **SDK large-payload APIs**. `pkg/coreapi/coreapi.go` GetEventBatch/GetActions, CancelRun, TrackEvent. `GET /v0/runs/{id}/batch|actions`, `DELETE /v0/runs/{id}`, `POST /v0/telemetry` (accept, no upload). Accept: TS run with >4MiB state completes via use_api.
  - Done (2026-12-25): `rust/crates/inngest-service/src/sdk_api.rs`; TS e2e `big-state`. To get a run past 4 MiB the service's operation envelope limit is raised to fit Go's 32 MiB state bound; near-limit capacity and latency are still unverified. As Go, `DELETE /v0/runs/{id}` does not stop the run. See status.md.
- [x] R020 **`POST /invoke/{slug}`**. `pkg/api/api.go` Invoke, `event.NewInvocationEvent`. Accept: HTTP test starts the function once.
  - Done (2026-12-26): `rust/crates/inngest-service/src/invoke_api.rs` creates Go-shaped invocation events, routes targets by ID or slug, and retains the unauthenticated route. Unknown targets still return the accepted event ID and emit `function.finished`. REST integration verifies a target runs once without a matching event trigger. See status.md.
- [x] R021 **Step, state and payload limits**. `pkg/consts`, `executor.validateStateSize`, step limit checks, `/fn/step-limit`, `/fn/state-size-limit`. Accept: ported `tests/golang/{step_limit,state_size_limit}_test.go` scenarios.
  - Done (2026-12-26): Go request/response/output caps, default and per-function step/state limits, signed dev routes, and end-to-end overflow behavior are covered. Verification: strict workspace clippy and `cargo +1.94.0 test --offline --workspace -- --test-threads=4` passed. Overrides above 10,000 still differ from Go's pre-run absolute-limit error; near-32-MiB finalization capacity and latency are unverified. See status.md.

## C. CLI and test harness

- [x] R022 **CLI skeleton**. `cmd/{main,root}.go`, `cmd/{dev,start,version}`: clap binary `inngest` with `dev`, `start`, `version`, the Go flags and global log flags, TZ UTC. Valkey comes from `--redis-uri`. Accept: help/flag parsing tests; TS e2e runs through `inngest start`.
  - Done (2026-12-27): CLI parsing and startup tests pass (6 CLI unit, 5 CLI integration and 6 startup tests); the TypeScript SDK e2e suite passes with retries enabled against the built binary. Full-workspace fmt, strict clippy and four-thread Rust tests pass.
- [x] R023 **Config files and env**. `cmd/internal/config`, `pkg/config`. INNGEST_* env, inngest.{json,yaml} discovery, precedence. Accept: ported `config_test.go`.
  - Done (2026-12-27): six settings tests cover config discovery, precedence, conversion behavior, typed lists and legacy `INGEST_*` fallback. CLI integration verifies raw list values reach server config and polling unchanged. Full-workspace fmt, strict clippy and four-thread Rust tests pass.
- [ ] R024 **Test API**. `pkg/testapi` (`/test`), retry-interval linear backoff, `--tick`, `--queue-workers`. Accept: endpoint tests.
  - Partial (2026-12-27): `/test` routes, pause-aware claims, queue size, cancellation, tick and retry interval are implemented. The test API test passes 1/1; `service_dispatch` passes 78/78 including fixed retry interval and Retry-After precedence. Routes are exposed for both server kinds when `TEST_MODE=true`, outside signed middleware. `/test/reset` is Go-compatible for externally managed stores: it returns 200 without flushing SQLite or Valkey; sentinel-preservation tests pass. Queue size and cancellation use the selected keyspace in direct mode. Full pause/cancel behavior and the complete Go endpoint set remain open.
- [x] R025 **Run Go e2e suite against the Rust binary**. `tests/golang/*.go`, `.github/workflows/e2e.yml`. Script that runs it in a golang container against `inngest dev`; record pass/fail per file in status.md; fix only trivial gaps, append new items for the rest. Accept: script committed and runs.
  - Initial baseline (2026-12-27): the real-binary harness ran all 85 top-level tests and recorded 25 pass, 60 fail, 0 skip/timeout; 7/42 files passed fully. The results, blocker categories and cleanup are recorded in status.md and `references/r025-go-e2e-scope.md`. The next snapshot after R065 and R111 is recorded below; subsequent slices are listed separately.
  - Later full-suite snapshot (2026-12-27): `rust/target/go_e2e/current-full-20261227/results.tsv` contains 43 PASS, 42 FAIL and 1 SKIP (86 rows including the opt-in benchmark; 43/85 ordinary tests passed). Its binary SHA is `96cdfb956f5de31825957ca72c2cb8289178283af5d3c666cc3b17e0590a8c0b`. The artifact does not record build profile or worker mode and predates R067/R046: `TestEventList` reports unknown `eventsV2` and both checkpoint selectors fail. Use the later focused artifacts documented below for those slices, not this run as their current gate.
- [x] R111 **Send retries with a seeded event ID**. `TestSendIdempotentRetry`: the server repeats `schedule dispatch Store` and neither function runs. Reproduced against the real CLI (expected two runs, observed zero). Accept: the Go test passes under `go_e2e/run.py`.
  - Done (2026-12-27): `retained_source_in` now streams all rows for the pinned BLOB16 association and accepts only when a row matches the schedule's event ID, name, version, time, data and user. This handles Go's duplicate seeded retry rows without a candidate cap and still refuses a missing or mismatched source. Rust tests cover more than 32 rows with the matching row first and last, and reject all-mismatched or missing rows. `TestSendIdempotentRetry` passes against the real CLI.
- [ ] R112 **Singleton cancel mode under Go's test**. `TestSingletonCancelMode` fails at `singleton_test.go:236` against the real CLI (success counter 0 instead of 1; function does not complete). Accept: the Go test passes under `go_e2e/run.py`.
- [ ] R113 **Keyed throttle under Go's test**. `TestThrottle` fails at `throttle_test.go:179` against the real CLI (keyed case expected 3, observed 0); server logs `owned SDK transport` errors. Accept: the Go test passes under `go_e2e/run.py`.
- [ ] R114 **Streaming function is not scheduled**. `TestStreaming` returns 501 (`unknown status code sending event`); server logs `registered function is outside the M2 schedule profile`. Accept: the Go test passes under `go_e2e/run.py`.
  - Diagnosis (2026-12-27): the normalized test function has a valid one-step HTTP function but its `SDKStep.ID` is empty. Go `Function.Validate` accepts this and the executor forwards `Steps[0].ID` unchanged. Rust's `ScheduleFunction::is_admissible` rejects an empty step ID before the SDK is called. The release `--direct-worker` selector still fails 0/1 in 3.33s; HTTP 201 stream-envelope decoding is not reached. Preserve the empty ID instead of inventing the registration map key, then verify the request and transport error against Go.
- [ ] R115 **Runs with invalid wait expressions start too slowly**. `TestManyWaitInvalidExpressions` (`wait_test.go:476`) reached 18/51 and 24/51 in two earlier runs, then 22/51 against the real CLI within 20s; cause not isolated. Accept: the Go test passes under `go_e2e/run.py`.

## D. Flow control and scheduling

- [ ] R026 **Schedule path parity**. `executor.Schedule` (idempotency key, skip reasons, paused function, run metadata), `runner.go` handleEvent. Skipped runs are recorded with SkipReason. Replaces the SQLite dedupe with Go's state idempotency. Accept: ported scheduling tests; skipped singleton run is queryable.
  - Partial (2026-12-27): Added an isolated `DirectScheduleConsumer` for persisted `schedule_run` intents. It validates the source and prepared-witness binding, then creates the native run state and start item through `RunStateStore` and `QueueStore`; retries repair a state-to-queue gap from the persisted witness. A foreign queue-item collision is recorded as a queryable skipped run. Real SQLite+Valkey integration tests pass 4/4 for creation, state-to-queue replay, collision handling, and durable halt on a same-run state mismatch. Invariant halt writes honor the outbox claim CAS; internal-source SQL and deadline errors remain retryable. The consumer is not service-wired; SQLite still owns function-event idempotency, rate limits, singleton admission and cancellation pauses. Move singleton/cancel pause admission to Valkey and select one admission owner before cutover. Full R026 parity remains open.
- [ ] R027 **Constraint API: check/acquire/extend/release**. `pkg/constraintapi/{acquire,check,extend,release,constraints,config}.go`, `lua/`. New module running Go's Lua unchanged. Accept: ported acquire/extend/release tests against real Valkey.
- [ ] R028 **Constraint lease scavenger and queue integration**. `constraintapi/scavenge.go`, `queue/{constraints,lease_item,throttle}.go`. Function concurrency and throttle enforced through leases at claim. Accept: existing concurrency/throttle tests plus crash-releases-capacity.
- [ ] R029 **Account and function-run concurrency; step throttle**. `inngest/concurrency*`, `queue/constraints.go`. Account/env/fn scope and custom keys evaluated at schedule and stored on the item. Accept: ported `tests/golang/concurrency_*` scenarios.
- [ ] R030 **Semaphores**. `constraintapi/{semaphore,semaphore_manager}.go`, `registration/process.go` SetSemaphoreCapacity, `{fn, step}` concurrency form, `stepSemaphores`. Accept: ported semaphore tests; app/function semaphores released on completion.
- [ ] R031 **Rate limit on Go's Lua**. `pkg/execution/ratelimit/`. Move from SQLite GCRA, apply to lifecycle-triggered runs, idempotency. Accept: existing tests; two processes share the limit.
- [ ] R032 **Singleton in Redis**. `pkg/execution/singleton`, enqueue/dequeue lock. Lifecycle-triggered runs included. Accept: existing singleton tests across two processes.
- [ ] R033 **Debounce in Redis**. `pkg/execution/debounce`, `lua/debounce/*`, KindDebounce item, `executor.handleDebounce`, skipped records. Accept: ported `debounce_test.go`; existing tests.
- [ ] R034 **Batching in Redis**. `pkg/execution/batch/{batch,buffer,redis,lua}.go`, schedule-batch item, run identifiers carry all event IDs. Accept: ported batch tests; existing tests.
- [ ] R035 **Cron as system queue items**. `pkg/execution/cron`, `runner` cron jobs, health check. Replace `native_cron_schedules`; fix DST differences from robfig. Accept: two processes fire each tick once.
- [ ] R036 **Delayed system jobs: sleep, timeouts, pause expiry**. KindSleep/KindPause/KindCancel items, `handlePauseTimeout`, eager timeout cancellation. Replace polling loops. Accept: existing sleep/timeout tests; no SQLite timers.
- [ ] R037 **Pause store in Redis**. `redis_state/{pause,pause_store}.go`, `lua/{savePause,deletePause}.lua`, `pkg/execution/pauses/manager.go`. Wait/invoke/signal/cancel pauses move from `native_pauses`. Accept: existing pause tests; Go key layout.
  - Partial (2026-12-27): `native-step-state::pause_store` executes Go's save/delete Lua and supports Go-layout pause, event, invoke, signal, and run indexes. Four real-Valkey tests pass, covering Go `Metadata` casing and legacy creation-time fallback, invoke lookup, signal conflict/replacement/delete, expiry/index cleanup and duplicate saves. The service still uses `native_pauses`; no live cutover, pause timeout queue items (R036), or block-store support (R038) are included.
- [ ] R038 **Pause blocks flushing**. `pauses/{block,buffer,flush_enqueuer,iterator,serializer}.go` with a local-file/fs blockstore via the `object_store` crate, as Go configures it. Accept: ported block tests.
- [ ] R039 **Priority, delays and continuation hints**. `queue/{continuation,item_hints,sequential}.go`, promotion of future events, `ts` scheduling. Accept: ported ordering tests.
- [ ] R040 **Key queues: backlog refill**. `queue/{key_queues,backlog,shadow_partition,shadow_process,backlog_normalization}.go`, `lua/queue/backlog*,shadow*` behind EXPERIMENTAL_KEY_QUEUES_ENABLE. Accept: ported backlog tests; e2e with flag on.

## E. Execution opcodes

- [ ] R041 **Response parsing parity**. `httpdriver.ParseGenerator`, `state/driver_response.go`, `opcode.go`. Object or array, legacy `OpcodeStep` wrapping, OpcodeNone, DiscoveryRequest, lazy ops beside a host op. Accept: Go parse test cases.
- [ ] R042 **Parallel gaps**. `HandleGeneratorResponse`, `OpcodeGroup`, ParallelMode race, mixed batches (StepRun, invoke, signal, None), coalesce keys, ForceStepPlan reset, 1000-step limit. Accept: TS `Promise.race` and mixed-parallel e2e; `tests/golang/{parallel,step_pause_deadlock}` scenarios.
- [ ] R043 **Gateway opcode (step.fetch)**. `handleGeneratorGateway`, `GatewayOpts`, `exechttp` serializable request and security. Accept: TS `step.fetch` e2e against a local server.
- [ ] R044 **AIGateway opcode (step.ai.infer/wrap)**. `handleGeneratorAIGateway`, `state` AIGatewayOpts, `pkg/execution/driver` ai parsing (`aigateway` package). Accept: TS `step.ai.infer` e2e against a stub provider.
- [ ] R045 **Defers**. `docs/defer.md`, `pkg/execution/defers`, `lua/{saveDefer,setDeferStatus,saveRejectedDefer}.lua`, `handleGeneratorDefer*`, finalize loads defers. Accept: ported defer tests; TS e2e if 4.26 supports defer, otherwise stub-SDK test.
- [x] R046 **Async checkpointing (direct worker)**. `pkg/execution/checkpoint` CheckpointAsyncSteps and both `/v1/checkpoint/{runID}/async` and `/v1/http/runs/{runID}/async` aliases.
  - Done (2026-12-27, commit `eb8cff9d6`): direct SDK dispatch registers a request/generation token against the exact queue item, generation, tenant, source and live lease. Each operation and the final attempts reset recheck that fence with Redis time. Step writes are idempotent and trace projection uses durable receipts. The legacy decoder remains unchanged; only direct decoding admits checkpoint yield and fallback results. `checkpoint_api` tests pass 2/2, the direct transport contract passes 1/1, and Go `TestFnCheckpoint` plus `TestCheckpointMaxDuration` pass 2/2 under `--direct-worker` against release binary SHA `d1d3296a4fb999f4ddb6bb74c2f9ed10003e089fa76546a4785a7e59cdeb00b8`. This evidence is scoped to the opt-in direct worker; it is not evidence that the default legacy worker uses the route.
- [ ] R047 **Sync checkpoint runs (Durable Endpoints)**. `checkpoint.CheckpointSyncSteps`, `POST /checkpoint/`, `/steps`, `/output` with run JWT, SyncRunComplete, `httpv2` driver, `apiresult`. Accept: TS durable endpoint e2e.
- [ ] R048 **Cancel, rerun and replay in the executor**. `executor.Cancel`, rerun-from-step `reconstruct*`, `devserver/replay_provider.go`. Accept: ported tests; rerun replays memoized steps.
- [ ] R049 **Function pause/resume**. `devserver/function_pause.go`, partition paused getter, FunctionPaused skip. Accept: ported `function_pause_test.go`.

## F. Lifecycle, history, traces

- [ ] R050 **Lifecycle listener trait and call sites**. `pkg/execution/{lifecycle,sync_lifecycle,evt_lifecycle}.go`. Trait with all On* hooks invoked from the executor. Accept: recording-listener test asserts Go order for run/step/wait/invoke/sleep.
- [ ] R051 **History writer**. `pkg/execution/history`, `cqrs/base_cqrs/history_driver.go`. Persist `history`, `function_runs`, `function_finishes`, `events`, `event_batches` rows as Go. Accept: row comparison for a multi-step run.
- [ ] R052 **Run and step spans**. `pkg/tracing/{tracer,tracer_sqlc,execution_processor}.go`, `tracing/meta`. `spans` rows with Go names/attributes via the opentelemetry SDK plus a sqlx exporter. Accept: span tree for retries/sleep/invoke matches Go's shape.
- [ ] R053 **Trace read model**. `cqrs/manager` GetTraceSpansByRun/trace runs, span tree assembly, output lookup, `trace_runs` listing with cursors and CEL filters (`pkg/run/cel.go` SQL lowering). Accept: ported cqrs_test and cursor tests.
- [ ] R054 **Userland and SDK traces**. `apiv1/traces.go` `/v1/traces/userland`, `devserver` `/dev/traces` OTLP, using `opentelemetry-proto`. Accept: protobuf/JSON/gzip ingest tests.
- [ ] R055 **Step metadata and scores**. `apiv1` addRunMetadata, `handleGeneratorMetadata`, `pkg/tracing/metadata`, `api/v2` CreateScore, `score_provider.go`. Accept: ported metadata and score tests.

## G. REST v1 writes and readback

- [ ] R056 **v1 cancel and run reads**. `apiv1` cancelFunctionRun, GetFunctionRun from history, GetAppFunctions Go shape, publicerr, response cache headers. Accept: HTTP tests; TS `runs cancel`.
- [ ] R057 **Bulk cancellations**. `apiv1/cancellations.go`, `pkg/execution/cancellation`, executor `cancellationChecker`. POST/GET/DELETE `/v1/cancellations` with `if`. Accept: ported cancel tests.
- [ ] R058 **Prometheus endpoints**. `apiv1/prom.go` `/v1/prom/{env}`, `pkg/metrics` `/metrics` queue depth via `prometheus` crate. Accept: scrape parses; queue depth test.

## H. REST v2 (`/api/v2` and `/v2`)

- [ ] R059 **v2 scaffolding**. `api/v2/{service,errors,util}.go`, `apiv2base`, `proto/api/v2/service.proto`. axum routes with grpc-gateway JSON (names, enums, errors), authz paths, path normalization, body limit, health. Cloud-only RPCs return Go's 501/Unimplemented. Accept: ported `http_test.go`.
- [ ] R060 **v2 account, envs, keys, webhooks**. `endpoints.go`, signing/event key providers. Accept: ported key tests.
- [ ] R061 **v2 apps and functions**. `endpoints_app.go`, `endpoints_function.go`, providers, pause/resume, function_ids. Accept: ported endpoint tests.
- [ ] R062 **v2 events and invoke**. `endpoints_event.go` SendEvent, InvokeFunction (sync/async wait modes), include selectors. Accept: `tests/api/v2_invoke_test.go` scenarios.
- [ ] R063 **v2 runs**. `endpoints_runs.go`, `run_provider.go`: get/list/function runs/event runs/cancel/rerun with cursors. Accept: `endpoints_runs_test.go`, `run_cursor_compatibility_test.go`.
- [ ] R064 **v2 traces and replays**. GetFunctionTrace (`function_trace_reader.go`), CreateReplay. Accept: ported replay tests.

## I. GraphQL (`/v0/gql`) with async-graphql

- [x] R065 **GraphQL server and apps/functions**. `pkg/coreapi/{coreapi.go,gql.*.graphql}`, resolvers app/functions, loaders, playground. Accept: schema SDL diff against Go's for implemented types; query tests.
  - Done (2026-12-27): `/v0/gql` GET/POST, the public `/v0` playground, and the app/function query slice now match Go's implemented SDL and archive/filter behavior. GraphQL integration and SDL tests pass. Remaining GraphQL mutations, event, run and trace queries are R066–R069.
- [ ] R066 **App mutations and invoke**. `app_mutations.go` create/update/delete/deleteByName (triggers sync), invokeFunction. Accept: ported `app_test.go`.
- [x] R067 **Event queries**. `event*.go`, `events_connection.go`, `events_v2.go`, `stream*.go`. Accept: cursor/filter tests with CEL.
  - Done (2026-12-27, commit `62fe74adf`): `/v0/gql` `eventsV2` implements filtering, cursor pagination, raw event payloads, and function-run associations from persisted SQLite rows. Rust GraphQL tests cover filtering/pagination and associations; Go `TestEventList` passes 1/1 in `rust/target/go_e2e/current-r067-batch-20261227/results.tsv`. The whole-suite artifact below predates this commit, so its `eventsV2` failures are not a regression result for this slice.
- [ ] R068 **Legacy functionRun and history, cancelRun, rerun**. `function.go`, `function_run.resolver.go`, history reader. Accept: resolver tests on seeded data.
- [ ] R069 **Runs V2 and trace queries**. `runs_v2.go`, `function_run_v2.resolver.go`: runs, run, runTrace, runTrigger, spanOutput. Accept: tests on real executed runs; schema diff complete except connect.
  - Partial (2026-12-27): persisted run/root/step and output readback, `runTrigger`, and direct wait/sleep trace lifecycles are implemented. The latest focused `TestFunctionSteps` selector still fails on the wait-step output/span, so this is not complete. R068's legacy `functionRun` history, cancel and rerun resolver is still separate and unimplemented.

## J. Dashboard and MCP

- [ ] R070 **Serve the dev-server UI**. `pkg/devserver/{ui.go,api.go}`, `ui/apps/dev-server-ui`, Makefile `build-ui`. rust-embed of static/client, SPA fallback and HTML injection, `/dev` info + feature flags, `--no-ui`. Accept: route tests; browser smoke of runs list and run detail.
- [ ] R071 **Dashboard walkthrough**. Drive every UI page against Rust with a browser; fix missing GraphQL/REST fields. Accept: no network errors on any page; notes in status.md.
- [ ] R072 **MCP server**. `devserver/mcp.go` with the `rmcp` crate: send_event, get_run_status, poll_run_status, invoke_function_sync at `/mcp`. Accept: ported `mcp_test.go`.
- [ ] R073 **MCP docs tools**. grep_docs, read_doc, list_docs over the same embedded docs. Accept: ported tests.
- [ ] R074 **Operations catalog**. `mcp_operations.go`, `api/v2/{apiv2mcp,apiv2operations,apiv2endpoint}`, `/v2/operations`. Accept: catalog equals Go's for implemented operations.

## K. Realtime

- [ ] R075 **Broadcaster**. `pkg/execution/realtime/{broadcaster,realtime,sub_memory}.go`, streamingtypes, Redis pub/sub, docs/broadcaster.md. Accept: ported broadcaster tests.
- [ ] R076 **Tokens and SSE**. `realtime/{token,api_token_auth,sub_sse,api}.go`: `/v1/realtime/token`, `/sse`. Accept: ported token and SSE tests.
- [ ] R077 **WebSocket and publish**. `sub_websocket.go`, `/realtime/connect`, `/publish`, `/publish/tee` (axum ws). Accept: ported tests; TS realtime e2e.
- [ ] R078 **Executor publish integration and Durable Endpoint streaming**. `addRequestPublishOpts`, lifecycle publishing, `docs/durable-endpoints/streaming.md`. Accept: `tests/golang/{realtime,streaming}_test.go` scenarios.

## L. Connect

- [ ] R079 **Connect protocol types and auth**. `proto/connect/v1`, `pkg/connect/{wsproto,auth,types,errors}`, prost/tonic build. Accept: encode/decode and JWT tests.
- [ ] R080 **Connect state in Redis**. `pkg/connect/state`. Connections, worker groups, request leases, capacity. Accept: ported state tests.
- [ ] R081 **Start/flush REST API and connect app registration**. `connect/rest/v0/{v0,workerapi}.go`, `deployType: connect`, group sync. Accept: ported handler tests.
- [ ] R082 **Gateway handshake, ready, heartbeat, status, pause**. `gateway.go`, `gateway_msg_{ready,heartbeat,status,status_update,pause}.go`, `gateway_phase.go`. Accept: ported websocket tests.
- [ ] R083 **Gateway request forwarding, ACK, reply, lease extension**. `gateway_msg_{request_ack,reply,extend_lease}.go`, `rpc.go`, `grpc/`, `routing/`, plan 003 org. Accept: ported tests.
- [ ] R084 **Connect executor driver**. `driver/connectdriver`, routing, worker concurrency (`concurrency_worker`). Accept: TS `connect()` worker e2e runs a multi-step function.
- [ ] R085 **Gateway drain, maintenance, lifecycles, history**. `maintenance.go`, `service.go`, `lifecycle.go`, `lifecycles/`, `worker_connections` writes. Accept: drain and lifecycle tests.
- [ ] R086 **Connect conns REST and GraphQL**. `rest/v0/conns.go`, `connect_v1.resolver.go`, `cqrs/connect_*`. Accept: query tests with a live worker.
- [ ] R087 **Connect flags**. `--connect-gateway-*`, `--connect-executor-grpc-*`. Accept: ported cmd flag tests; two-process forwarding test.

## M. Debug, CLI extras, observability

- [ ] R088 **Debug API queue/partition/pause**. `pkg/debugapi/{service,queue_item,queue_partition,key_queue,pause,scope}.go`, tonic, DEBUG env, `--debug-api-port`. Accept: ported debugapi tests.
- [ ] R089 **Debug API batch/debounce/singleton/semaphore/constraints**. Remaining `debugapi` files. Accept: ported tests.
- [ ] R090 **CLI `alpha debug`**. `cmd/debug`. Accept: commands against a running server.
- [ ] R091 **CLI `api`**. `cmd/apiv2cli` over the v2 API. Accept: ported `cmd_test.go`.
- [ ] R092 **CLI `login/logout/auth`**. `cmd/auth`, `cmd/internal/auth`; test against a stub server (no real account). Accept: flow and token storage tests.
- [ ] R093 **CLI `alpha doctor` and update notice**. `cmd/doctor`, `pkg/update` (same opt-outs; stubbed version endpoint). Accept: unit tests.
- [ ] R094 **CLI `alpha conformance`**. `cmd/conformance`, `pkg/conformance`. Accept: ported config/report/selection tests; run against the TS app.
- [ ] R095 **Logging**. `pkg/logger`, `pkg/api/logging.go`: tracing-subscriber, LOG_LEVEL/LOG_HANDLER, fields, access logs; replace eprintln. Accept: format tests.
- [ ] R096 **OTel metrics and system traces**. `pkg/telemetry`, `--system-trace-endpoint/url-path`, `tel` queue/executor metric names. Accept: in-memory exporter test for listed names.

## N. Postgres, migrations, safety, throughput

- [ ] R097 **Storage interface over SQLite**. `pkg/db/{adapter,querier,params}.go`, `pkg/cqrs`. Put all service SQL behind one repository trait. Accept: no `sqlx::Sqlite` types outside the adapter; tests pass.
- [ ] R098 **Postgres adapter: config and history writes**. `pkg/db/postgres` (schema, migrations 1-10, querier), `--postgres-*` pool flags. Accept: repository tests against a throwaway Postgres container.
- [ ] R099 **Postgres reads and SQL filter lowering**. Cursors, trace/event filters, JSON operators. Accept: the whole service test suite and TS e2e on Postgres.
- [ ] R100 **Migrations parity and adoption**. `pkg/db/{sqlite,postgres}/migrations*.go`. Open a Go-created database (goose/legacy `migrations` table), retire `native_migrations` tables no longer used, refuse dirty state. Accept: Go-made DB fixtures upgrade and serve reads.
- [ ] R101 **Go persisted state compatibility**. Start Rust on Valkey+DB written by a Go server with in-flight runs, sleeps, pauses, queue items. Accept: script with a Go server container; runs finish.
- [ ] R102 **Dev server persistence snapshot**. `devserver/service.go` export/import of `queue_snapshot_chunks`, `--persist`, `--sqlite-dir`. Import Go snapshots into Valkey. Accept: Go-format snapshot fixture restores runs.
- [ ] R103 **Multi-process safety**. Two `inngest start` processes on one Valkey+Postgres. Fix remaining in-process locks (coordinator mutex, caches). Accept: load test with no duplicate step execution and limits honoured.
- [ ] R104 **Recovery and shutdown**. `executor/service.go`, queue shutdown, retryable enqueue errors. Use structured Tokio task supervision (for example, `CancellationToken` plus tracked task joins): stop intake before workers, bound graceful drain, and leave uncommitted work recoverable when the deadline expires. Inject faults at state/enqueue/save/discovery/finalize boundaries and kill -9/restart the service. Accept: every accepted run eventually terminates; confirmed effects are not repeated; leases are released or expire; no worker task is detached or silently abandoned; shutdown returns within its configured bound.
- [ ] R105 **Valkey cluster support**. `redis_state/cluster.go`, key hash tags, redis cluster-async. Accept: tests against a throwaway cluster.
- [ ] R106 **Throughput parity**. Load script running the same workload on Go and Rust; profile, pool connections, remove serialization. Accept: results recorded; Rust at least matches Go.

## Cross-cutting deterministic validation and performance

These are cross-cutting validation tasks, not prerequisites for continuing the
feature parity slices above. Add the checks to each touched state transition as
it is implemented; do not hold unrelated parity work for a broad test-harness or
storage rewrite.

- [ ] R116 **Deterministic simulation and replay seams**. Introduce injectable clock, storage, network/SDK transport, and randomness interfaces only at execution boundaries that need them. Add a scripted run driver that advances virtual time and records accepted inputs, durable transitions, leases, SDK replies, and outputs. Accept: the same recorded workload replays to the same transition/output transcript after restart; timer and timeout tests need no wall-clock sleeps; generated run/trace IDs are reproducible under a supplied seed; selected Go fixtures or oracle runs compare the externally visible transcript.
- [ ] R117 **Property and concurrency invariant tests**. Use `proptest` for codecs and generated sequences of claim, lease expiry, resume, save, terminal receipt, and replay operations; use `loom` only for isolated in-process synchronization primitives where its model can cover the relevant race. Keep real SQLite/Valkey integration tests for cross-process semantics. Accept: generated sequences preserve single-owner claims, no duplicate committed SDK effect, idempotent terminal replay, lease fencing, and no loss of confirmed steps; failures print a reproducible seed and shrink to a minimal sequence.
- [ ] R118 **Comparable Go/Rust workload benchmarks**. Run the same pinned event/run workload, SDK fixture, worker count, Valkey and SQLite/Postgres versions against both services. Report completed runs and steps per second, p50/p95/p99 end-to-end and SDK-call latency, CPU, peak RSS, and error/retry counts with workload and machine metadata. Accept: repeatable machine-readable results and a checked-in runner; performance thresholds are set only after a stable baseline, and parity correctness remains a prerequisite for interpreting throughput.
  - Partial (2026-12-27, commit `76c879e19`): the test-only runner and sanitized results exist in `references/r118-release-comparison-2026-12-27.{md,json}`. The three matched trials use a 16-run workload and the archived Rust snapshot `2298761a7`, not the current direct-session implementation. Keep the task open until a current, parity-validated Rust release is measured.

## O. Packaging and release files

- [ ] R107 **Release builds**. `.goreleaser.yml` equivalents for the Rust binary (linux/darwin/windows, amd64/arm64), version/hash stamping, tzdata, same archive names. Accept: local snapshot build for host and one cross target. No publishing.
- [ ] R108 **Docker images and install paths**. `Dockerfile`, `Dockerfile.goreleaser`, `npm/postinstall.ts`, `install.sh`, homebrew cask. Accept: image builds and serves; npm installer test against a local archive.
- [ ] R109 **CI workflows**. Rust fmt/clippy/test/e2e jobs and release workflow edits beside the Go ones; plan 004 changelog contract. Accept: actionlint passes; steps run locally.
- [ ] R110 **Parity audit**. Compare route table, CLI flags, env vars, `pkg/*` list with Rust; append missed items here; update plan and roadmap. Remove `rust/scripts/*.go` helpers once fixtures are recorded. Accept: audit table in status.md.

## External (human, production access or owner decision)

- Zero-dependency `inngest dev`/`start`: Go embeds miniredis. Rust needs an owner decision (require Valkey, ship/spawn a valkey-server, or other); no in-house Redis.
- Production cutover, staged rollout, rollback approval and traffic.
- Publishing releases: GitHub releases, Docker Hub, npm, Homebrew tap, CDN, macOS signing/notarization secrets.
- Verifying `login`/`auth` and `api` against real Inngest Cloud accounts.
- Real AI provider keys for live `step.ai.infer` verification.
- Product telemetry (`pkg/api/tel`) sending to Inngest: whether the Rust binary reports, and where.
- Cloud sandboxes proxy (`cmd/internal/cloudsandboxes`) needs a cloud account and a decision to keep it.
- Supported SDK version range and compatibility policy.
- Removing the Go code, vendor tree and Go CI from the repository.
- Cloud-only multi-shard queue operation and shard leases (`queue/shard_*`, `migrate.go`): decide whether OSS needs it.
