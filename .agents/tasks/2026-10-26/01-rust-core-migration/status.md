# Status

- **CEL evaluator, 2026-12-24 (R001).** `expression.rs` now compiles and evaluates with the `cel` crate (0.16.1, default environment plus regex) instead of the hand-written subset, at every call site. Data numbers bind as doubles (Go decoded JSON), so `value()` returns ints only for CEL ints: a priority `run` that reads a bare event attribute is now no priority, as Go `RunPriorityFactor` (use `int(...)`). Undeclared variables and non-standard functions are refused at compile time. Still different from Go, for R002: missing attributes and null comparisons are errors, no mixed-type `+` or truthy `&&`/`||`, no `date`/`now*`/`lowercase`/`uppercase`/`b64decode`/`json_parse` (refused at registration), no type check at registration (`1 + 'a'` registers) and no restrictive policy for cancel/waitForEvent `if`; `matches` uses Rust regex, and list/map key values are stringified as JSON rather than Go `%v`.

- **State:** direct porting with standard crates; event-to-result slice works against the real TypeScript SDK (see roadmap for per-milestone status)
- **Updated:** 2026-12-18

## Notes
- **R008 test-only nested V2 child worker, 2026-12-31.** The nested V2 lineage integration test now leases its child through the direct queue consumer, retains the versioned source before SDK dispatch, makes one loopback SDK request, and persists the completed terminal receipt and deferred event through the direct finalizer. It verifies the nested grandchild lineage and receipt replay without rematching. The worker path and loopback SDK remain test-only; service startup and production dispatch are unchanged.


- **Terminal child lifecycle migration v3, 2026-12-30.** Added the v3 terminal-store migration while retaining the existing v1/v2 SQL and checksum validation. Linked child rows keep immutable identity and allow only monotonic queued/running/terminal progress, with terminal status tied to its matching finish row. Generated child delivery lookup and replay remain test-only, including deduplicated deliveries; the PostgreSQL terminal adapter is still unwired from service startup, so this does not activate runtime behavior.

- **Test-only authenticated no-match delivery leases, 2026-12-30.** Added a test-only schema and lease module for authenticated no-match generated-event delivery receipts. Claims, retries, and acknowledgments sample the clock after locking the authenticated receipt lease state; replay and acknowledgment are fenced by receipt identity, generation, token, and lease deadline. The dedicated migration ledger checks its checksum and rejects schema drift. This remains test-only; the migration is not registered at startup and generated-event activation remains inactive.
- **Test-only PostgreSQL generated-child delivery leases, 2026-12-30.** Extended the authenticated test lease helpers to select no-match, single-child, or multiple-children receipt evidence before claim, retry, and acknowledgment. Coverage checks the scheduled child lifecycle, skipped generated indexes, and deduplicated multi-child receipts; stale generations are fenced, acknowledgments replay safely, and wrong-family, wrong-tenant, and tampered-seal inputs fail before lease writes. This stays test-only; runtime delivery and startup migration remain inactive.

- **Test-only PostgreSQL generated no-match terminal seal, 2026-12-30.** Added a `#[cfg(test)]` projection path that seals only complete generated-event sets with no matching active registration. New seals inventory the global `apps`/`functions` registry under `SHARE` locks at `READ COMMITTED`, wait for prior registry writers, and hold the locks through commit; selected or unsupported registrations and other isolation levels fail closed. Pending event pauses stay pending. Delivery receipts, terminal projection evidence, and links are written atomically behind a savepoint. Sealed replay verifies retained evidence and receipts without rematching the current registry or repairing partial links. This entry point remains test-only; generated-event runtime activation remains inactive. PG17 coverage includes late matching registration replay, registry writer ordering, partial-link and late-seal failures, unsupported matches, and non-`READ COMMITTED` rejection.

- **Inactive PostgreSQL generated-event delivery receipts, 2026-12-30.** Added a transaction-scoped, fail-closed enqueue path for ordered generated-event receipts, binding the parent run/outbox/event identity and terminal digest to each generated index, event identity, JSON payload, and timestamp. The separate `000009` schema enforces immutable delivery rows, exact-millisecond range checks for `terminal_finished_at_ms` and `event_ts_ms` (0 through 9,007,199,254,740,991), and schema drift checks; `created_at` is database audit time. A savepoint rolls back a failed receipt set as a unit. The migration is test-invoked and not registered in production startup; the module is gated behind `postgres-history`, and generated-event fanout remains inactive. Coverage includes timestamp boundaries, replay, identity conflicts, schema drift, and savepoint rollback.

- **Profiler and UI router parity, 2026-12-30.** The dev and cloud routers now match Go's profiler-root redirects and UI fallback behavior, including the root redirect query-string cases and reserved diagnostic paths. Valid `/debug/pprof/*` and `/debug/vars` (expvar) handlers remain unsupported, as does sandbox-enabled routing.

- **PostgreSQL store lint cleanup, 2026-12-30.** Applied lint fixes in the PostgreSQL event-run, pause, schedule and terminal store modules, with the history call sites updated.

- **Service core lint cleanup, 2026-12-30.** Applied 11 targeted lint fixes across the CLI, gateway, executor, GraphQL, intake/rerun, lifecycle, startup, and Redis URI code. The remaining resolver lint is still open.

- **Inactive V32 skip/dedup and versioned due batches, 2026-12-30.** V32 remains unregistered in the production migration table; its test-only setup skips the V31 terminal evidence insert trigger before applying the V32 checks, and replay coverage includes skipped and deduplicated decisions. Version-aware batch append and due-fire helpers remain test-only, while the service loop continues to use the legacy due-fire path. The production versioned batch writer remains outstanding.


- **Versioned internal-child preflight, 2026-12-29.** Added an opt-in preflight that preserves canonical versioned source bytes and provenance, prepares the stored witness, checks source identity and request-size limits, and uses a version-aware native queue envelope bound. The legacy path remains the default; dispatch is not enabled.

- **Direct worker stale lease regression, 2026-12-29.** Added integration coverage that removes a leased queue item before adapter handling, then asserts the stale lease is skipped without an SDK call, response or history writes, or run and queue recovery blocks.

- **Inactive versioned schedule gap and expiry regressions, 2026-12-29.** Added three service regressions covering V2 generated index 256 and mixed V1/V2/V4 sibling replay across a state-to-queue gap, plus outbox proof expiry that loses its claim and retries with the persisted witness. These tests exercise the inactive versioned path without enabling dispatch.

- **Direct semaphore expiry pruning, 2026-12-29.** Admission now validates key types, bucket counters and every bounded expired-lease page before writing, then prunes at most 256 expired leases per bucket and advances an existing waiter generation. A further-prune result registers a retry; Rust scans waiters for expired-capacity notifications while retaining fallback retry behavior if the scan fails. Tests cover no partial prune when a later bucket is malformed and waking a retry across the 256-member prune bound. **Separate open issue:** the direct-admission priority race remains unresolved; this expiry slice does not change release-wake ordering.

- **Inactive V2 child verification, 2026-12-29.** Terminal replay now verifies a durable internal child source, its witness status, run/outbox associations, and child links; generated index 256 is covered, while deferred index 32 remains pending. The strengthened test exercises a due batch through `fire_due` with no currently registered function, confirms no run is scheduled and the batch and items are consumed, then confirms the terminal receipt still replays. The inactive version-aware reader now also covers a mixed V1/V2 V4 sibling replay and tampered primary binding below; SQL activation and the production writer remain pending.

- **Inactive compact terminal V32 provenance compatibility, 2026-12-29.** Added an opt-in version-aware provenance codec for the existing V2 single and V4 batch source envelopes, plus read-only versioned schedule and prepared-witness adapters. The legacy dispatch parser and writer remain unchanged, and no service path selects the adapter, so V32 rows remain inactive. Projection coverage proves generated index 256 from a real compact projection. The V32 SQL seal and generated-event shape checks are now integrated as an unregistered migration draft; V31 remains the latest registered migration. Remaining work is writer/reader activation and proving replay does not rematch registrations. Validation for the integrated SQL and producer changes is recorded in the final V32 entry below.

- **Read-only compact terminal cursor, 2026-12-29.** `CompactProjectionV2::generated_cursor` streams the validated lifecycle-then-deferred sequence in order, materializing at most one generated event per pull and reusing the reflected input-event array. Terminal binding preserves the exact stored event JSON bytes for single internal V2 receipts; coverage includes compact and mixed-version receipts, mismatched source bindings, and exact V2 output bytes. This changes projection reads only; V32 service/SQL activation and production writes remain disabled.

- **Run summary, 2026-12-18 (cleanup, flow control, cron, signals, timing, REST reads).** Ported in this run (details in the dated notes below): removal of the Go source hash pins and obsolete migration packets; function concurrency limits at queue claim, rate limit, throttle, idempotency key, run priority; cron triggers (`native_cron_schedules`, 500ms scheduler); `onFailure` via event trigger expressions, `step.waitForSignal` and `POST /v1/signals`; function timeouts, singleton, debounce, event batching (plus the queue partition-scan paging fix); the REST read APIs (`/v1/events`, `/v1/events/{id}`, `/v1/events/{id}/runs`, `/v1/runs/{id}`, `/v1/runs/{id}/jobs`, `/v1/functions`). Verified together at the end of the run: `cargo fmt --all --check`, `cargo clippy --workspace --all-targets --offline -- -D warnings`, `cargo test --workspace --offline --no-fail-fast -- --test-threads=4` (27 suites, 0 failed) and the real TS SDK driver `run.py --with-retry`; no Go files changed since `a47e7282f`. **Blocked:** M3 real CEL evaluation (no CEL crate in the offline cargo cache; the limited matcher in `expression.rs` stays, and flow-control keys, trigger expressions, priority and batch keys all use it). **Still pending:** account-level concurrency, function-run concurrency, semaphores, the constraint API/backlog/refill (rate limit, throttle and concurrency state live in SQLite, so they are exact only for one service process); step-level throttle; `DELETE /v1/runs/{id}`, `/v1/cancellations`, run metadata, `/v1/prom`, `/v1/traces/userland`, the checkpoint API; GraphQL, CLI and MCP; Postgres/throughput; Connect, realtime and observability; defers; release/cutover. Known gaps are listed per feature in the notes below (for example rate limit and throttle skip `terminal_match` runs, concurrency keys are evaluated at claim time, batch run identifiers carry only the first event, cron DST edges follow the `cron` crate). `native-step-state` still carries non-hash custom machinery (journals, inspectors, `runtime_accounting` dead code) that is listed as debt in the roadmap.

- **REST read APIs ported, 2026-12-18.** Go `pkg/api/apiv1` (`getEvents`, `getEvent`, `getEventRuns`, `GetFunctionRun`, `GetFunctionRunJobs`, `WriteCachedResponse`), `cqrs/manager` (`GetEvents` query builder, `GetEvent`, `GetEventRuns`, `GetRun`, `toCQRSRun`, `domainEvent`, `domainFunction`), `redis_state.RunJobs`, `publicerr`. `rust/crates/inngest-service/src/rest_api.rs`: `GET /v1/events` (limit 20 default bound 1..51, ULID `cursor`, `received_before`/`received_after` via dateutil, default window one hour, `name`, internal `inngest/` events excluded, newest first), `/v1/events/{id}`, `/v1/events/{id}/runs`, `/v1/runs/{id}`, `/v1/runs/{id}/jobs` (ZSCAN of `{queue}:idx:run:<run>` count 10, HMGET of the queue items, workspace filter, ZRANK in the function's queue set) and `/v1/functions`, with the Go JSON shapes (`cqrs.Event`, `cqrs.FunctionRun`, `queue.JobResponse`, `cqrs.Function`) and the `{data, metadata{fetched_at, cached_until}}` envelope plus `Cache-Control` where Go caches (event 5s, event runs 15s, run 3s, jobs 5s). Same errors as Go (400 `Invalid cursor query parameter`, the `received_after` message reused for `received_before`, `Invalid event ID: ...`, 404 `Event not found`, and 500 `Unable to load function run: ...` for a missing run). Tests: `tests/rest_read_api.rs` (real HTTP against a running service with a stub SDK, a sleeping run for the jobs shape) and the real TS SDK case `rest-api` in `rust/scripts/ts_sdk_e2e/run.py`. **Not done:** `DELETE /v1/runs/{id}` (cancel), `/v1/cancellations`, run metadata, `/v1/prom`, `/v1/traces/userland`, GraphQL, CLI, MCP; run status comes from `function_finishes` (the Go span-derived override in `getEventRuns` has no spans to read); `Raw` of a job is the stored queue item JSON, not a Go re-marshal; Go has no `/v1/functions`, it lists per app at `/v1/apps/{app}/functions` (the existing Rust route keeps its own readback shape).

- **M3 CEL blocked: no CEL crate available offline, 2026-12-18.** Checked the cargo registry cache/index (`~/.cargo/registry`, 2686 cached crates) and resolved `cel-interpreter`, `cel`, `cel-parser`, `cel-core`, `cel-cxx`, `cel-rs`, `cel-expr`, `cel-eval`, `cel-rust`, `google-cel`, `common-expression-language`, `cel-spec`, `antlr4rust` and `antlr-rust` with `cargo generate-lockfile --offline`; none resolve. No vendor directory for the workspace carries one either. Per the standing direction no interpreter was written; the limited matcher in `inngest-service/src/expression.rs` (documented there as not a general CEL engine) is unchanged. Unblock by making `cel-interpreter` (or `cel`) available to the offline cache, then port `pkg/expressions` bindings (`event`, `async`, `output`) and custom functions with the Go tests in `pkg/expressions/*_test.go` as cases.

- **Event batching ported, 2026-12-18.** Go `inngest.EventBatchConfig` (`key`, `maxSize`, `timeout`, `if`), `pkg/execution/batch` (`Append`, `StartExecution`, `RetrieveItems`), `runner.handleEvent`, `executor.AppendAndScheduleBatch` and `RetrieveAndScheduleBatch`. Registration accepts `batchEvents: {key?, maxSize, timeout, if?}` (`batch.rs` `parse`, Go `IsValid`: `maxSize` >= 2, `timeout` a `time.ParseDuration` string (no `d`/`w`) of at least 1s, key and `if` supported expressions) and refuses the combinations Go refuses (cancelOn, debounce, singleton, `priority.run`). State is SQLite (migration 16): `native_batches` (one open batch per function and key, with the timeout job time = first append + `timeout`) and `native_batch_items` (events in append order, one row per event ID: Go `BatchItemExists`). In `intake::accept` (a published event only: not cron, invoke or a fired debounce, as Go) an eligible event (`if` true; an `if` that is false or errors runs the event on its own, as Go) is appended to its key's batch (`default` or the key expression's value; a key that cannot be evaluated runs the event on its own, where Go fails the event); the batch starts when it reaches `maxSize` (Go `BatchFull`), when the next event would take it over 96KiB of event JSON (Go `sizeLimit`; keeps the run's schedule source inside the admission limits), or when `batch::fire_due` (the 500ms cron loop) finds its timeout passed. A started batch becomes one run through `intake::schedule_batch` (`RunOrigin::Batch`: no rate limit and no event-ID idempotency claim, as Go `PreventRateLimit`; the run's idempotency key is `<function>-<batch ID>`), whose first event is the trigger event and `event` of the SDK request; every event is in `events`. This extended the shared schedule source: `ScheduleSourceV1.batch` (`{id, events: [..]}`, validated like the first event, up to 1000 events), the stored `events` list and `ctx.__evtmap` of the run (`schedule.rs`), the admitted-state Lua (`schedule.lua` accepts `1 + batch.events` stored events), the terminal binding key (`terminal.rs`), the SDK initial request (`InitialRequest.later_events_json`, `events` carries all) and the one-event assertion in `owned_sdk.rs`. Tests: `batch.rs` unit tests (registration, full/size/key/if/duplicate-ID behaviour), `native-step-state/tests/schedule.rs` `a_batch_run_stores_every_event_and_is_keyed_by_its_batch`, `sdk-transport` `a_batched_initial_request_carries_every_event_with_the_first_as_event`, `lib.rs` `batch_events_register_as_go_event_batch_config`, `service_dispatch.rs` `a_full_batch_runs_the_function_once_with_all_its_events`, `a_batch_runs_with_the_events_it_has_when_its_timeout_passes`, `batch_key_and_condition_choose_which_events_batch_together`, TS SDK case `batch` (real SDK `batchEvents: {maxSize: 3, timeout: "2s"}`: three events start one run with all three, two more start a run at the timeout). Differences from Go: the run identifier's `eventIDs` holds only the first event's internal ID (the response, terminal and retry validators require exactly one; `ctx.__evtmap` maps all of them); `function.finished` / the run finalization still carry the first event as `event` and `events` (Go lists every event); the run record and `function_runs` name the first event only; the batch size limit is 1000 events and 96KiB of event JSON where Go's are deployment configuration; events a function version change leaves in an open batch run with the function as registered when the timeout passes; the batch manager's debug API (`GetBatchInfo`, `DeleteBatch`, `RunBatch`), the in-memory append buffer and shard migration are not ported. Also fixed: the queue's ready scan read only the first 32 due partitions by score, so partitions with nothing admissible (they keep an old score) hid every partition behind them. Adding the 33rd function of the TS driver app made the `on-failure` handler's partition invisible, so the handler run stayed queued. `queue.rs` `scan_phase` now pages through the due partitions (up to 1024); test `a_ready_scan_pages_past_more_than_one_batch_of_empty_partitions`.
- **Function debounce ported, 2026-12-18.** Go `inngest.Debounce` (`key`, `period`, `timeout`), `debounce.Debounce` / `newDebounce` / `updateDebounce` (`pkg/execution/debounce`, `newDebounce.lua`, `updateDebounce.lua`), the KindDebounce queue item and `executor.handleDebounce`. Registration accepts `debounce: {key?, period, timeout?}` (`debounce.rs` `parse`: `period` is required, a duration between 1s and 7d, as `Function.Validate`; an empty key is none and a non-empty one must be a supported expression; `timeout` is stored as given and one that does not parse is no timeout, as Go's `TimeoutDuration`). State is two SQLite tables (migration 15): `native_debounces` (the debounced event in `Event.Map()` shape, its `ts`, the max `timeout_at` and the `fire_at` of the timeout job) and `native_debounce_pointers (function_id, debounce_key) -> debounce_id` with the pointer's expiry (Go's `SETEX` pointer). In `intake::schedule_runs` an event of a debounced function takes the rate limit first (Go judges every event) and then only creates or updates a debounce and starts no run; the key is the function ID or the key expression's value (`<invalid>` when it cannot be evaluated). A live pointer joins the event to its debounce: an event older than the stored one (`ts`) changes nothing, otherwise the event replaces the debounced one, the pointer ttl is the period and, when `now + ttl` passes the debounce's `timeout_at`, `floor((timeout_at - now) / 1s)` with a minimum of 1s (as `updateDebounce.lua`, so an event stream can still push the run out by about a second per event past the timeout, exactly as in Go). A new debounce caps its first ttl to the timeout (rounded to seconds, minimum 1s). The timeout job fires `ttl + 50ms + 1s` after the last event, one second after the pointer expires (Go `buffer` plus 1s), so an event in that window starts a second debounce for the key as in Go. `debounce::fire_due` runs from the 500ms cron loop in `lifecycle.rs` and, per due row in one `BEGIN IMMEDIATE` transaction, deletes the debounce and its pointer, looks the function up as it is now and schedules a run with the last event through `intake::schedule_debounced` (`RunOrigin::Debounced`: Go `PreventDebounce` + `PreventRateLimit`; the event-ID idempotency key, singleton, cancelOn and timeouts apply at this point). Because the fire is one transaction there is no Go `ErrDebounceInProgress` window. Tests: `debounce.rs` unit tests (registration, key, replace/push out, out-of-order, timeout cap, pointer expiry), `lib.rs` `debounce_registers_as_go_inngest_debounce`, `service_dispatch.rs` `debounce_runs_the_function_once_with_the_last_event`, `debounce_key_debounces_each_key_value_separately`, `debounce_timeout_stops_events_from_postponing_the_run_forever`, TS SDK case `debounce` (real SDK `debounce: {key, period: "1s"}`: u1 x3 then u2 give one run per user with the last event). Registration fixture `option-canonical-debounce` (`debounce: {}`) is still rejected, as Go rejects a missing period. Differences from Go: the `__debounce` flag of the run context (`config.SetDebounceFlag`) is not set; no skipped-run record for events replaced by a later one; the migration between queue shards and the manage API (`GetDebounceInfo`, `DeleteDebounce`) are not ported; sub-second periods are kept in milliseconds where Go's Lua works in whole seconds.
- **Function singleton (skip and cancel) ported, 2026-12-18.** Go `inngest.Singleton` (`key`, `mode`), `singleton.SingletonKey` / `HandleSingleton` (`pkg/execution/singleton`), the lock the queue takes when a run's first item is enqueued (`enqueue.lua`: `SET singleton:<key> <runID>` unless it exists) and drops when its last item is dequeued (`dequeue.lua`: only if the key still names that run), and `executor.schedule`. Registration accepts `singleton: {key?, mode?}` (`singleton.rs` `parse`: mode `skip` default or `cancel`, any other mode refused; a key must be a string and, being an expression, must be supported by `expression.rs`; an empty key is stored and ignored at schedule time as Go ignores an expression it cannot evaluate). The lock is the row `native_singletons (singleton_key, run_id)` (migration 14), taken in the scheduling transaction of `intake::schedule_runs` after the rate limit, so lookup and take are atomic (`BEGIN IMMEDIATE`), and removed in the run's finalization transaction (`pause::remove_run`, by run ID, so a run that was handed over to a cancel-mode successor does not free the successor's key). The key is the function ID or `<function id>-<xxhash36 of the evaluated key>` (as the rate limit key); a key that evaluates to `false` is not a singleton and one that cannot be evaluated is ignored (run normally). `skip`: while a run holds the key the event starts no run (it is still accepted and stored; the event-ID idempotency key is released like a rate-limited event). `cancel`: the holder is cancelled through the `cancelOn` path (a consumed cancel pause `singleton`, then the worker finalizes `Cancelled`, `function.cancelled` + `function.finished`) and the new run takes the lock. Tests: `singleton.rs` unit tests (key, registration, skip/cancel/release against SQLite), `service_dispatch.rs` `singleton_skip_drops_events_while_a_run_holds_the_lock`, `singleton_key_locks_each_key_value_separately`, `singleton_cancel_cancels_the_running_instance_and_starts_the_new_one`, `lib.rs` `singleton_registers_as_go_inngest_singleton`, TS SDK case `singleton` (real SDK `singleton: {key, mode: "skip"}`: u1,u1,u1,u2 start two runs; the full `run.py --with-retry` printed `RESULT: PASS`). Registration fixture `option-canonical-singleton` (`singleton: {}`) is now accepted like Go. Differences from Go: a skipped event creates no run (Go records a run with status Skipped via `handleFunctionSkipped` and the `OnFunctionSkipped` lifecycle); functions started by `inngest/function.finished|failed` events (`terminal_match.rs`) do not take or check the lock (same limit as rate limit there); no `OnSingletonCancelled` lifecycle; the lock follows the run's finalization, not the dequeue of its last queue item (same moment in practice).

- **Function timeouts ported, 2026-12-18.** Go `inngest.Timeouts` (`start`, `finish`), `executor.runValidator.checkStartTimeout` / `checkFinishTimeout` and the eager cancellation system jobs (`createEagerCancellationForTimeout`, `handleEagerCancelStartTimeout` / `handleEagerCancelFinishTimeout`). Registration accepts `timeouts: {start?, finish?}` duration strings (`timeouts.rs` `parse`; as Go, an unparseable string is accepted and is no timeout; a non-string is refused) and stores it in the function config. Scheduling records the run in `native_run_timeouts` (migration 13: start deadline = run ID time + `start`, finish duration, first-execution time = Go `Config.StartedAt`) from both `intake::schedule_runs` and `terminal_match`. Before every SDK call the worker runs the pre-execution validation (`timeouts::expired_before_call`, in `owned_sdk.rs` next to the `cancelOn` check): the first call records the start, a run not started within `start` or running longer than `finish` since its first execution is cancelled. The eager job is `timeouts::cancel_due`, run by the worker's pause settling, which cancels runs no worker is executing (queued behind a concurrency limit, sleeping, waiting). A timed-out run is cancelled through the `cancelOn` path (a consumed cancel pause `timeout:start` / `timeout:finish`, then the worker finalizes `Cancelled`, emitting `inngest/function.cancelled` and `function.finished`, and removes the run's items, pauses and timeouts row). `FlowGate` now admits the items of a cancelled run past concurrency and throttle limits (Go dequeues a cancelled run's items directly), so a start timeout can cancel a run stuck behind its function limit. A request that began before the finish deadline and completes after it still succeeds (the post-call check only reads an already recorded cancellation). Tests: `timeouts.rs` unit tests (start/finish arithmetic, eager vs pre-call, started runs, row removal), `service_dispatch.rs` `finish_timeout_cancels_a_run_that_is_still_sleeping`, `start_timeout_cancels_a_run_queued_behind_a_concurrency_limit`, `finish_timeout_does_not_affect_a_run_that_finishes_in_time`, `lib.rs` `timeouts_register_as_go_inngest_timeouts`, and the TS SDK case `finish-timeout` (real SDK `timeouts: {finish}`; all 17 TS driver cases pass). The driver's `sleeper` timing probe now only counts the sleeper function's own requests, since the every-minute cron function could land inside its 1s sleep and fail it. The registration fixture `option-canonical-timeouts` (`timeouts: {}`) is now accepted like Go. Differences from Go: the run's timeouts are copied at schedule time (Go re-reads the latest function version in the eager job); the eager job runs from the worker's pause-settling pass (about every 200ms) instead of a delayed queue item, so a cancellation lands within a poll interval of the deadline; there is no `batch` carve-out because batching is not ported.

- **step.waitForSignal and the signal API ported, 2026-12-18.** Go `handleGeneratorWaitForSignal`, `state.SignalOpts`/`SignalOpts.Expires`, `savePause.lua` (signal index, `ErrSignalConflict`, `ReplaceSignalOnConflict`), `executor.ResumeSignal`, `state.SignalStepReturn`, `apiv1.receiveSignal` (`POST /v1/signals`), and the `shouldFailEarly` path that fails the run on a conflict. The WaitForSignal opcode (TS SDK: signal as the opcode name, `opts {signal, timeout, conflict}`) is decoded in `sdk-transport/src/wait_for_signal.rs` (empty signal or unparseable timeout fail the request like Go; no timeout = one calendar year, no maximum; `conflict == "replace"` replaces) and admitted singly and in parallel batches. It uses the existing pause model: `pause.rs` `create_signal` writes a `native_pauses` row (opcode `WaitForSignal`, `signal_id`; migration 12 rebuilds the table so `event_name` is nullable and the opcode check admits the new value) while the step is saved as `{"data":null}` and its successor edge is held until the timeout, exactly as waitForEvent, so a timeout resumes with `{"data":null}`. A partial unique index admits one *pending* pause per signal (Go's signal hash; consuming or timing out frees it): a second wait by another run or step is a conflict that fails the run at once with `{"name":"Error","message":"Signal conflict; signal wait already exists for another run"}`, no retry (`lifecycle.rs` `signal_conflicts` before the opcode is handled, `fail_owned_sdk`); the same run/step again is an idempotent retry; `replace` detaches the older pause (it keeps waiting until its own timeout, as Go). `POST /v1/signals` (`signals.rs`, signing-key auth like the other APIs) takes `{signal, data}` and, in one `BEGIN IMMEDIATE` transaction, consumes the pending unexpired pause for the signal with resume data `{"data":{"signal":<id>,"data":<payload or null>}}` (`resume_signal`), answering `{"data":{"run_id":..},"metadata":{"fetched_at":..}}`; no pause (or an expired one) is 404 `No signal found`, bad JSON 400 `Invalid signal data`, a missing key 401, an empty signal 500 as Go. The worker's `Resumer` then writes the payload as the step output and wakes the edge, as for an event match. Pending waits of a run that ended are deleted with its cancel pauses (`remove_run`), so a signal to a finished or cancelled run finds nothing (Go `DeletePausesForRun`). Tests: `service_dispatch.rs` `signal_resumes_the_run_with_the_signal_and_its_data`, `signal_timeout_resumes_the_run_with_null`, `signal_without_data_resumes_with_null_data`, `second_wait_for_a_pending_signal_fails_its_run`, `replacing_wait_takes_over_the_signal`, `parallel_signal_wait_resumes_and_discovers_once`, `signal_to_a_cancelled_run_finds_nothing`; `pause.rs` unit tests for resume data, expiry, conflict/replace/idempotency and cleanup; `wait_for_signal.rs` and `response_contracts.rs` for the opcode. `unsupported_opcode_fails_the_run_without_redelivery` now uses a Gateway opcode (WaitForSignal is supported). TS driver gained `signal` (POST /v1/signals), `signal-sdk` (a second function calls `step.sendSignal`, i.e. the SDK's own `/v1/signals` call; its run output is the waiter's run ID) and `signal-timeout`. Differences from Go: one workspace (the signal index is not scoped); the signal API runs no retry loop; a payload over 64 KB is refused with 400 (Valkey step limit); the timeout is the held edge, not a KindPause item; no history/trace listeners (`OnWaitForSignal*`); `parallelMode: race` is still refused.

- **onFailure handlers and event trigger expressions ported, 2026-12-18.** Go `finalizeEvents` already emitted `inngest/function.failed` (and `function.finished`/`function.cancelled`) on terminal states (see "Failed runs keep the SDK's error" and cancelOn); what was missing was the handler side. The TS SDK registers `onFailure` as a second function `<fn>-failure` with the trigger `{event: "inngest/function.failed", expression: "event.data.function_id == '<fn slug>'"}`, so porting it is porting Go `inngest.EventTrigger.Expression`: `EventTrigger.Validate` (registration compiles the expression; `lib.rs` `parse_event_triggers` now accepts `{event, expression?}`, refuses a non-string or unparseable expression, and, as Go `Trigger.Hash`, allows one event to repeat with different expressions) and `runner.handleEvent` (a matching trigger is skipped unless the expression is true over `{"event": evt.Map()}`; an evaluation error skips the trigger). `intake.rs` `trigger_expression_passes` is used by public event intake (`matching_functions`) and by `terminal_match.rs` `selected` for the lifecycle events a finalizing run generates, so the handler run is scheduled in the finalization transaction like any function.finished/failed-triggered run (the failed run's `function.failed` data: `function_id` slug, `run_id`, `event`, `events`, `error`, `result`, `_inngest.status`). A run triggered by function.finished/failed emits no lifecycle events (Go: "don't recursively trigger internal finish handlers"). The fixture `sdk-trigger-expression` (`event.data.x > 1`) is now accepted (hand-edited; Go accepts it). Expressions use the small evaluator in `expression.rs` (M3 is the CEL port), so a registration with an expression outside it is refused instead of misbehaving at match time. Tests: `service_dispatch.rs` `failed_run_triggers_its_on_failure_function_once`, `completed_run_does_not_trigger_its_on_failure_function`; `lib.rs` `event_trigger_expressions_register_with_go_validation`; the intake "outside the profile" test now uses an unknown trigger field. TS driver gained `on-failure` (real SDK `onFailure`: the failing function ends Failed, the handler runs once with `event.data.function_id/run_id/event` and `error.message`). Differences from Go: wildcard event triggers are still refused; the expression language is the `expression.rs` subset; a trigger expression error is logged and skips the trigger (Go also returns the error from the handler, which only logs).

- **Cron triggers ported, 2026-12-18.** Go `inngest.CronTrigger.Validate` + `MultipleTriggers.Validate` (registration accepts `{cron, jitter?}` triggers: robfig/cron v3 parser without descriptors so `@hourly` is refused, 5 fields, `TZ=`/`CRON_TZ=` prefix, length <= 255, jitter 1s..5m via str2duration, duplicate cron expressions and event+cron on one trigger refused), `cron.Next` (robfig `SpecSchedule.Next`, five-year horizon), `cron.manager.ScheduleNext`/`Sync`/`HealthCheck` and `executor.handleCron` (one `inngest/scheduled.timer` event per tick with ID = RFC 3339 tick time, data `{cron, scheduledAt, fireAt}`, timestamp `fireAt`, `fireAt = scheduledAt + DeterministicJitter(jobID, 1s, jitter)`; the run is scheduled for `fireAt`; function runs record the expression in `function_runs.cron`; the cycle breaks when the function is gone, archived, upgraded or loses the trigger). `inngest-service/src/cron.rs` ports the robfig field grammar (dom/dow OR when both restricted, dow 0-6 from Sunday, `N/step`, names) and uses the `cron` crate (0.16) plus `chrono-tz` for the next-instant search. The Go "cron" queue item is the row of SQLite `native_cron_schedules` (migration 11): registration and a 60s health-check sync create/refresh rows, a 500ms loop (`ServiceSession::start_cron_scheduler`) fires due rows; firing runs in one `BEGIN IMMEDIATE` transaction that compare-and-sets the row, records the event, schedules the run (existing function-scoped event-ID dedupe key, rate limit, cancelOn pauses) and advances the row to the next tick after the one fired, so workers or a restart cannot double-fire and a crash cannot skip a tick; ticks missed during downtime are caught up in order like Go's queue items. The source validator now admits the `inngest/scheduled.timer` name (like the invoke event). Tests: `cron.rs` unit tests with an injected clock (`next`/`fire_due`/`sync_all` take the time: grammar and zones, firing once under four concurrent workers, catch-up, jitter, cycle breaking), registration validation in `lib.rs`, `service_dispatch::due_cron_tick_runs_the_function_once_with_the_timer_event` (real worker and stub SDK) and the TS SDK case `cron` in `rust/scripts/ts_sdk_e2e`. Not ported: `@` descriptors (also refused by Go registration), the <=20ms lead before the tick and the workspace-split cron partition, the cron-health-check queue item (replaced by the periodic sync), DST edge semantics of robfig (the `cron` crate decides: a nonexistent local time is skipped, an ambiguous one fires twice), Go's `time.Time.String()` job-ID seed for jitter matches Go only when it runs in UTC, the default zone is the process local zone (Go `time.Local`) and a pass fires at most 1000 ticks (a long outage catches up over several 500ms passes).

- **Run priority ported, 2026-12-18.** Go `inngest.Priority{Run}` (`Function.IsValid` validates the expression), `Function.RunPriorityFactor` (expression over the trigger event, integer result clamped to +-`consts.PriorityFactorMax` = 12h in seconds; an error or non-int result is 0 because the executor ignores it), executor `Schedule` (`Identifier.PriorityFactor` and `Item.PriorityFactor` = factor, stored in the run metadata `id`), `Item.GetPriorityFactor` (start/edge/edge-error only, seconds -> ms), `QueueItem.Score` (`runID time - factor` for items due within 2s, else AtMS) and `Enqueue` (`AtMS -= factor`). Registration (`flow::parse_priority`) accepts `priority: {run}` (`{}` is accepted and means none, as Go), validates the expression and stores the canonical `{run}`. The factor is computed once at schedule (`intake.rs` `schedule_runs`, `terminal_match.rs` for invoked and function.finished-triggered runs) into `ScheduleFunction.priority_factor` of the schedule source (absent when 0, so source bytes of unprioritised runs are unchanged; both V1 and V2 sources validate the +-43200 range). Native: the start item (`enqueue.rs` `start_with_clock`) gets `at = at - factor*1000`, score `run start - factor*1000` (future items keep AtMS), identifier and item `pf`; every successor item (`continuation.rs` `encode_successor`) carries the run's factor in `pf` and shifts `at`/score by it unless it is held for a wake time (sleep and wait successors stay at their wake time, as Go KindSleep gets no factor); retry copies the item, so it keeps the factor and, as Go `Requeue`, schedules at the retry time. The Lua pins `pf == 0` were widened to the +-43200 range and, at schedule and continuation, to equality with the source's factor (`schedule.lua`, `continuation.lua` incl. the item `at` and partition pointer expectations, `queue_ownership.lua`, `retry.rs`, `terminal.rs` identifier check); `cjson::Value::Integer` is now `i64`. The expression evaluator gained the conditional `c ? a : b` and negative number literals (the forms priority expressions use). Tests: `service_dispatch.rs` `priority_factor_runs_later_events_of_higher_priority_first` (concurrency 1: later `high` event runs before queued `normal` and `low`, a negative factor delays), `priority_factor_carries_through_planned_steps_retries_and_sleeps` (factors 600 and -1 through a planned batch, a retry and a sleep); `flow.rs` unit tests; `expression.rs` `conditionals_evaluate_only_the_chosen_branch`; fixture `option-canonical-priority` (`{}`) now accepted (hand-edited; Go accepts it). TS driver gained `priority` (concurrency 1, `event.data.hi ? 600 : 0`: order first, high, low). Differences from Go: every number in the evaluator is a float, so an integral event field counts as an int where Go's float64 event numbers make `RunPriorityFactor` return 0; a negative factor delays the item by up to 12h as in Go; priority applies to function runs only (no `Priority.Run` with batch because batch is not supported); no priority for system queues or `step` queue items; the factor is not re-evaluated on function version changes (it is computed per run at schedule).

- **Function idempotency key ported, 2026-12-18.** Go `SDKFunction.Idempotency` (a CEL string) -> `SDKFunction.Function` sets `RateLimit{Limit: 1, Period: "24h0m0s", Key: idempotency}` (replacing any `rateLimit`), validated by `RateLimit.IsValid` (`expressions.Validate`). Registration (`lib.rs`, `flow::validate_key`) now accepts any parseable expression instead of only the literal `event.data.id`; an empty or syntactically invalid expression and a non-string value are refused (Go errors: `key is invalid`, JSON type error). The stored function config maps it to the same canonical `rateLimit` object, so enforcement is the rate-limit path above: after the event-ID dedupe claim, an event whose evaluated key already started a run within 24h creates no run. Event-ID idempotency (Go: the runner uses the event ID as the schedule idempotency key, one run per function and event ID for 24h) was already ported as `native_function_event_dedupe`. Fixture `idempotency-unsupported-valid-cel` (`event.data.order_id`) is now accepted (hand-edited; Go accepts it), the invalid/empty/wrong-type fixtures stay refused. Tests: `service_dispatch.rs` `idempotency_key_runs_the_function_once_per_key_value`; TS driver gained `idempotency` (events u1,u1,u1,u2 -> two runs). Differences from Go: as for rate limit (SQLite GCRA state, CEL subset keys); an expression error drops the event.

- **Rate limit and throttle ported, 2026-12-18.** Go `inngest.RateLimit` (limit uint > 0, period <= 24h via `str2duration`, optional CEL key; `RateLimitKey` = function id, or `<fn id>-<xxhash36(key value)>`; a boolean `false` key is not rate limited, an evaluation error drops the run), the GCRA of `pkg/execution/ratelimit/lua/ratelimit.lua` (nanoseconds, burst = limit/10) and `Throttle` (limit, period >= 1s, burst, optional key) with the GCRA of `pkg/constraintapi/lua/helper/gcra.lua` (milliseconds, `burst` parameter = limit + burst - 1, key = `xxhash36(fn id)[-xxhash36(evaluated key)]`). Registration (`flow.rs` `parse_rate_limit`/`parse_throttle`) accepts both fields and stores canonical `rateLimit`/`throttle` objects in the function config; unknown fields and the `{}` forms are still refused (as Go). The GCRA arithmetic is `gcra.rs` `evaluate` (f64, as Lua numbers) and `tests/gcra_parity.rs` runs the real Go `ratelimit.lua` and `gcra.lua` in a real Valkey against it for 300 steps in five parameter sets. Rate limit: `intake.rs` `schedule_runs` calls `flow::rate_limit_admits` after the event-ID dedupe claim, in the schedule transaction; a denied event creates no run (the dedupe row is removed so the event is not remembered as scheduled). Throttle: `FlowGate::throttle_admits` consumes a GCRA token when a `start` item is about to be claimed; a denied item stays queued and is retried by the claim scan, so runs are delayed, not dropped. State is the SQLite table `native_gcra(key, tat, expires_at_ms)` (migration 10; rows pruned when expired; excluded from the runtime snapshot comparison), not Redis. Tests: `service_dispatch.rs` `rate_limit_drops_events_over_the_limit`, `keyed_rate_limit_applies_per_key_value`, `rate_limit_allows_another_run_once_the_period_has_passed`, `throttle_delays_run_starts_instead_of_dropping_them`, `throttle_burst_admits_extra_starts_at_once`; `flow.rs` unit tests for registration and key derivation; TS SDK driver gained `rate-limit` (events u1,u1,u1,u2 -> two runs) and `throttle` (`limit 1, period 3s`: second start >= ~3s after the first). Differences from Go: GCRA state is in SQLite (rate limit is atomic with run creation, throttle is consumed inside the claim gate, so a token can be spent for an item that a later claim check then refuses); no `RateLimit` idempotency-key parameter and no 30 minute duplicate key (duplicate events are already dropped by the event-ID dedupe in the same transaction); keys use the CEL subset of `expression.rs` (`%v` formatting of map/list values differs from Go); no backlog/refill, constraint API or throttle at the `step` level; the throttle is applied per start item attempt at claim, not at enqueue.

- **Function concurrency ported, 2026-12-18.** Go `inngest.ConcurrencyLimits.UnmarshalJSON`/`Validate` (SDK `concurrency` as a number, one `{limit, key?, scope?}` object or an array of at most `consts.MaxConcurrencyLimits` = 2; `env`/`account` scope require a key; limits sorted by increasing limit; key hash `util.XXHash`), `util.ConcurrencyKey` (`f|e|a:<scope id>:<xxhash36(evaluated key)>`, evaluation failure -> `"<nil>"`), and the queue lease constraint: an item whose function (partition) limit or custom key bucket has no capacity stays queued. Registration (`flow.rs` `parse_concurrency`) accepts the field and stores the canonical `concurrency` array in the function config (limit <= 0 is no limit, as in Go); the new `{fn, step}` semaphore format is refused. The claim scan is now gated: `QueueClient::scan_gated` (native `queue.rs`) pages through due items of each function (up to 256 per scan, not just the first 32) and returns the first item the `ClaimGate` admits; `QueueClient::leased_items` lists the in-progress items (members of `{queue}:scavenger:<fn>:sorted`, every item holding a lease counts, as Go counts in-progress queue items, not runs). `FlowGate` (`flow.rs`) reads the function config from SQLite and the run's trigger event from its schedule source (`native_outbox`) at claim time, so keys are evaluated by `expression.rs` (the CEL subset, `Expression::value`), and counts leases per bucket. Tests: `service_dispatch.rs` `function_concurrency_limit_serializes_runs_of_the_function`, `function_concurrency_limit_of_two_runs_two_at_a_time`, `keyed_concurrency_limits_each_key_value_separately`; `flow.rs` unit tests; registration fixtures `sdk-concurrency-lower-int` and `option-canonical-concurrency` (`{}`) are now accepted (hand-edited in `scripts/registration_compat/{cases,fixtures}.json`: the local Go toolchain cannot build go.mod; Go accepts both). TS driver gained `concurrency-limit` (`concurrency: 1`, two runs execute back to back); real TS SDK driver PASS. Differences from Go: keys are evaluated at claim time from the stored event with the latest function config (Go evaluates at schedule and stores them on the run); the check-then-claim is serialized by the coordinator mutex, so it is exact for one service process only; `account`/`env` scopes count only this service's single account and environment; no function-run concurrency (`frc`), account concurrency, semaphores, backlog/refill or constraint API; a limited function stays in the partition pointer, so more than 32 simultaneously saturated functions can delay others; the lease of a finished run is released when its terminal cleanup completes, which can take a few seconds after the SDK call returns.

- **Cleanup of inherited drift, 2026-12-18.** Removed the hash-inventory machinery: `sdk-transport/SOURCE-INVENTORY.json`, the sha256/sha1 pins of Go sources in `native-step-state/build.rs` (the build now only embeds `saveResponse.lua` and expands the `-- $include(...)` directives of `queue/enqueue.lua`, as Go does), the pinned `SAVE_SHA1`/`ENQUEUE_SHA1` constants (EVALSHA digests are now computed from the embedded scripts), 12 `.sha256` fixture files (tests hash the fixture bytes), two unused Go-source provenance JSONs, and the "source SHA-256" header comments. Behavioural Go-generated fixtures are kept. Rewrote `sdk-transport/README.md` and the `inngest-service` README, deleted 26 obsolete files under `references/` (recovery designs, handoffs, validation packets, FFI-era matrices), rewrote `plan.md` and `references/full-rust-backend-roadmap.md` around the direct-port milestones. Not touched: `rust/scripts/m2_sqlite_compatibility.py` (Go/Rust SQLite reopen check that still records file digests in its own receipt).

- **cancelOn ported, 2026-12-08.** Go `executor.createCancellationPauses` (one pause per `Cancel` entry, `Cancel: true`, expiry `consts.CancelTimeout` 365d or `strtimeout.ParseTimeout`, skipped when the trigger alone makes the expression `false`), `consts.MaxCancellations` = 5, `handlePause` cancel path (event ULID must be newer than the run, cancel then `ConsumePause`), `executor.Cancel` -> `Finalize` with `Optional.Cancel` and an empty response, `finalizeEvents` (function.finished `_inngest.status` "Cancelled" with no result/error, plus function.cancelled), `enums.StepStatusCancelled`. Registration accepts `cancel` (`lib.rs` `parse_cancellations`: <=5 entries, event name, optional `if`, timeout parsed at registration). Migration 9 adds `native_pauses.cancel` and an index on `run_id`, and recreates the terminal seal/status triggers to admit `Cancelled`/`cancelled`. `intake.rs` `schedule_runs` and `terminal_match.rs` (invoked children) call `pause::create_cancellations` in the schedule transaction. A matching event marks the cancel pause consumed in the intake transaction (`pause::match_event`). `Resumer.settle_due` (under `exclusive`, before each claim) runs `cancel_wake.lua` for each cancelled run: every unleased item of the run held in the future (sleep, waitForEvent/invoke edges, parked parallel members) gets its ready/run-index/status scores set to now; the worker then claims one, `owned_sdk.rs` checks `cancellation_requested` before the HTTP call and again after it (discarding the response), and `terminal_dispatch::cancel_owned_sdk` finalizes `RunEnd::Cancelled` through the normal terminal pipeline (`TerminalStatus::Cancelled`, `lifecycle_event()`), whose cleanup removes the other queue items. `terminal_store::commit_t2` deletes a run's cancel pauses when it ends, and all its pauses when it is cancelled (settled wait/invoke rows of a completed run are kept, as before; Go `DeletePausesForRun` would drop them too); expired pending cancel pauses are deleted by `settle_due`. Run status reports `cancelled` (no output/error). Native change: the claim admits an item by its ready score alone (`queue_ownership.lua`, `operation_snapshot.lua`, `queue.rs` `possible_claim_time`), as Go `Lease` does; item `at`/`wt` keep the wake time, so cancellation never rewrites item bytes (which would break the receipt sha1 chain). Tests: `service_dispatch.rs` `matching_event_cancels_a_sleeping_run`, `cancellation_discards_the_result_of_an_in_flight_step`, `non_matching_cancellation_lets_the_run_finish_and_its_pause_is_removed`, `cancelled_invoked_run_resumes_the_invoking_step`; `pause.rs` unit tests `cancel_pauses_follow_create_cancellation_pauses`, `matching_event_requests_cancellation_of_older_runs_only`, `expired_cancel_pauses_are_removed`; `expression.rs` `expressions_without_async_reduce_to_a_constant`; native `continuation::sleeping_successor_made_due_by_score_is_claimed_with_its_bytes_unchanged`. Changed for the score-only admission rule: `queue_ownership.rs` `temporal_history_claim_and_renew_refuse_impossible_issuance` (its `before_captured_due_time` probe) and `temporal_rust_endpoints` (claim lower bound) now use the captured ready score instead of max(at, wt, score). Migration tests expect 9 migrations; `runtime_accounting.rs` `storage_true_five_to_six_preserves_nonempty_shared_c_native_wire_and_ledgers` expects exactly the two status-list edits in the recreated triggers. Rewritten refusal cases in `scripts/registration_compat/{cases,fixtures}.json`: `sdk-cancel-empty-array` is now accepted (Go accepts it; hand-edited, the local Go toolchain cannot build go.mod), `option-canonical-cancel` (`cancel: {}`) is still refused, now labelled `cancel must be an array`. TS driver gained `cancel-on` (cancelled during a 20s sleep) and `cancel-on-non-matching`. Differences from Go: cancellation goes through a worker claim of one of the run's items (needed for owner authority), not an immediate dequeue, so it takes effect at the next claim (normally under a second); a result arriving between the post-call check and the continuation commit can still be saved before the cancel is seen at the next claim; the timeout is validated at registration, not at schedule; `if` is evaluated per match by `expression.rs`, not interpolated with `expressions.Interpolate` and stored (only a constant `false` is skipped); cancel rows use the default opcode `WaitForEvent` with `cancel = 1`; generated lifecycle events other than function.finished are not matched against pauses; no history/trace lifecycle listeners; as in Go, an invoking parent of a cancelled child resumes with the function.finished event map as data (`Pause.GetResumeData`), not with an error.

- **Failed runs keep the SDK's error, 2026-12-08.** Go `httpdriver.HandleHttpResponse` (Err via SetError: `invalid status code: N`, then `NonRetriableError` for x-inngest-no-retry, RetryAtError keeps its cause / `retry at`, `ErrNotSDK` for a non-SDK 2xx; Output = `ParseResponse(body)` or `FatalUpstreamError`), `DriverResponse.StandardError()`/`processErrorFields`, `HandleResponse` -> `Finalize` -> `finalizeEvents`/`functionFinishedData.setResponse` (`error` = StandardError, `result` = Output). `terminal_dispatch::fail_owned_sdk_response` (called from `lifecycle.rs` for a final request failure) maps the decode failure to the Go driver data and uses the existing native ports `standard_error_from_driver_data`/`history_result_output_from_driver_data`; run status, function.finished/failed `error` and the invoke parent's step error are now e.g. `{"error":"NonRetriableError","message":"child boom","name":"NonRetriableError","stack":"..."}`, `result`/finish output the parsed body. Generator parse errors and Rust-only refusals (no Go driver response) keep the generic `SDK response not supported or not retriable: ...` message. Differences: stored as untyped `error_json` (string fields only, sorted keys = Go's published map after fatih/structs) because the SQL retention seal admits no `error_encoding`; a non-string `cause` is dropped; an error too large for the untyped profile falls back to the generic message. Driver `invoke-catch` now requires the child's `NonRetriableError: child boom` (the app throws NonRetriableError, not Error); real TS SDK driver PASS.

- **step.invoke ported, 2026-12-08.** Go `handleGeneratorInvokeFunction`, `event.NewInvocationEvent`, `InvokeFunctionOpts.Expires`, runner `FindInvokedFunction`/`InvokeFailHandler`/`CreateInvokeFailedEvent`, `finalizeEvents`/`functionFinishedData` (correlation_id), `HandleInvokeFinish`/`Resume`/`Pause.GetResumeData`, `handlePauseTimeout`/`SetInvokeTimeoutError`. The InvokeFunction opcode (TS SDK: `opts {function_id: "<app>-<fn>", payload {data, v, meta}, timeout}`) is decoded in `sdk-transport/src/invoke.rs` (empty timeout = now + 1 calendar year, no maximum; non-empty `meta.sessions` refused). The worker (`owned_sdk.rs` `create_invoke`) writes an invoke pause (`native_pauses.opcode`, migration 8) on `inngest/function.finished` with `async.data.correlation_id == "<run>.<step>"` and, in the same SQLite transaction (`intake.rs` `publish_invoke`), records an `inngest/function.invoked` event (payload data + `_inngest` {fn_id, correlation_id, expire, gid, name, source_app_id, source_fn_id, source_fn_v}) and schedules the target by function id or slug through normal intake (`record_event`/`schedule_runs`). An unknown/archived/connect/out-of-profile target records a function.finished with `{"name":"Error","message":"could not find function with ID: X"}`, which resumes the pause at once. The step is held like waitForEvent, but its timeout placeholder is the `InngestInvokeTimeoutError` step error (`continuation.rs` `INVOKE_TIMEOUT_OUTPUT`, `prepare_invoke_timeout_continue` for parallel items). Terminal function.finished/failed of a run triggered by an invoke event carry `correlation_id` (`projection.rs`, `terminal.rs` validates it) and are matched against pauses in `terminal_match.rs`; resume data is `{"error":...}`, else `{"data":result}`, else the event map (`pause.rs` `resume_data`), and `pause_resume.lua` takes the placeholder as ARGV[5]. InvokeFunction is admitted in parallel batches. Tests: `service_dispatch.rs` `invoke_resumes_the_step_with_the_invoked_run_result`, `failed_invoked_run_resumes_the_step_with_its_error`, `invoke_timeout_fails_the_step_with_a_timeout_error`, `invoking_an_unknown_function_resumes_the_step_with_an_error`, `parallel_invoke_resumes_and_discovers_once`, `parallel_invoke_timeout_resumes_with_the_timeout_error`; native `invoke_hold_saves_the_timeout_error_and_holds_an_edge_successor`, `invoked_run_finish_events_carry_the_correlation_id`; transport `invoke_function_opcode_is_admitted_with_valid_opts` and `invoke.rs` unit tests. Rewritten refusal tests: `service_dispatch.rs` `unsupported_opcode_fails_the_run_without_redelivery` (now uses WaitForSignal), `response_contracts.rs` `parallel_batches_admit_planned_sleep_and_wait_opcodes_only` -> `..._sleep_wait_and_invoke_opcodes_only`. Migration tests expect 8 migrations. TS driver gained `invoke`, `invoke-catch` (child retries 0) and `invoke-timeout`. Differences from Go: the failed child's error is the Rust generic SDK failure (`SDK response not supported or not retriable: HttpStatus(400)`, name `Error`), not the user's error, because `fail_owned_sdk` does not keep the SDK error body (pre-existing); pause, invoke event and child schedule are one transaction (Go: separate writes); no KindPause timeout item (held edge, as waitForEvent); no trace carrier in `_inngest`; the invoke-failed function.finished does not trigger functions listening on function.finished; the child run is not cancelled when the invoke times out (same as Go); a child returning nothing resumes with the finished event map (Go behaviour).

- **Queue items of one run execute concurrently (per-item leases), 2026-12-08.** Go queue `Lease`/`ExtendLease`/`Requeue`/`Dequeue` address one queue item by ID and the scavenger re-leases each expired item on its own; consistency between the steps of one run comes from the atomic state scripts (`SaveStep`/`SavePending`, `hasPendingSteps`, `shouldEnqueueDiscovery`). Before: the native run record (`{estate:<run>}:native:run:<run>`: `cur/epoch/tok/exp/lease/last_op`) was the run's single lease, so a planned sibling could be claimed only while the record was unleased, and the service reserved one SDK invocation per run. After: the record's own lease belongs to `cur`; every other item of the run (the planned steps of a batch, after which `cur` stays the released planner) keeps its lease in record field `o:<item>` = `{"epoch","tok","exp","lease","last"}` (`operation_snapshot.lua` `item_state`/`slot_json`/`last_id`). Claim creates it (epoch = record epoch + 1, so promotion keeps the record epoch monotonic), renew/mark_started update it, retry/scavenge tombstone it (exp 0), a gated `pending` continue deletes it, and any other continue outcome (the discovery `new`, `planned`, ...) or `terminal_intent` moves it into the record's own fields and deletes it; cleanup deletes the run's remaining `o:` fields with the siblings and re-points the function's concurrency pointer. Receipts keep chaining per item (`ol_record` on the slot's `last`). `queue.rs` scan reads `o:<item>` for items other than `cur` (removed `claimable_sibling`); the scavenger finds expired item leases through the existing partition-scavenger zset. Service: SDK reservations and spent marks are keyed per queue item (`run/item`, `SpentItems`, `ObservedOwner::item_key`); a stuck journaled operation (`Waiting` from claim) is now carried/retired by the claimer via `recover_operation` (was never called). What stays atomic: each Lua op (claim/renew/continue/retry/terminal/cleanup) on one run record; the pending-set check and discovery enqueue in continue. Tests: native `tests/continuation/item_leases.rs` (two batch items lease/renew independently and the last save discovers once; an expired item lease is scavenged and re-leased while its sibling renews; a terminal from one step takes over the record and leaves the sibling's renew/save/HTTP authorization refused without effects); `service_dispatch.rs` `items_of_one_run_never_execute_concurrently` rewritten as `planned_steps_of_one_run_execute_concurrently` (barrier: three calls must be in flight together), new `simultaneous_completion_of_the_last_two_steps_discovers_once`, `failing_sibling_fails_the_run_once_and_late_siblings_do_nothing`; removed `non_retriable_request_failure_of_a_parallel_step_fails_the_run` (asserted the queued sibling never executed, which only held while siblings were serialized; superseded by the failing-sibling test). TS driver gained `parallel-slow` (three 2s steps in ~1x). Differences from Go: item leases live in the run record hash rather than in each queue item; journaled-operation recovery is still global (a pending operation blocks native mutations of every run until its deadline, <=30s, because prestates capture function-wide zset heads), the claimer then recovers it; SQL/Valkey units remain serialized by the coordinator mutex.

- **Queue items of different runs execute concurrently, 2026-12-08.** Go `queueProcessor.Run` (numWorkers workers, `defaultNumWorkers`=100, `WithNumWorkers`), `leaseItem` (`sem.TryAcquire` before leasing), `worker`/`ProcessItem` (lease extension while the item runs; an item error is logged and other workers carry on). `lifecycle.rs`: one claimer task owns scavenging, pause settling and claiming; each claimed item runs `process_item` in a `JoinSet` task holding a `Semaphore` permit (`INGEST_QUEUE_WORKERS`, default 100, `ServiceSession::set_queue_workers`). The coordinator mutex was already released during the SDK HTTP call and between renewals (each renewal is its own unit); it still serializes every SQL/Valkey unit. What made it single-item: `reserve_sdk` allowed one invocation process-wide (now one per run), the native first claim refused when another item of the function held a lease (`queue_ownership.lua` `concurrent` check, removed; claim/continue/retry/cleanup already keep the concurrency pointer at the earliest other lease), and every item-level failure closed the shared coordinator (invocation-guard drop, the HTTP-phase fence, any `Err` from an HTTP unit). Now an abandoned invocation marks only its run spent (no second SDK call under that ownership; a fresh claim clears it); HTTP units close the coordinator on cancellation, `Native`/`Store` errors and armed operations with unknown effect (`unresolved_arm`); terminal `ArmFence` starts at arming. Loops rebuild only a closed coordinator or on connection errors, and `reset` retires the old one (close, then wait for its mutex) so two never overlap. Pause settling runs with the claim under one hold of the mutex (`EffectDispatcher::exclusive`), so it never interleaves with a prepared/in-flight operation of any run. Same-run items stay serialized by the run's single native lease plus the per-run reservation. Shutdown aborts the `JoinSet`; leases expire and are scavenged. Tests: `service_dispatch.rs` `sdk_calls_of_different_runs_run_concurrently` (fails with 1 worker), `items_of_one_run_never_execute_concurrently`; rewritten for per-run abandonment: `owned_sdk.rs` `caller_drop_closes_gate_and_no_detached_renewal_survives` (now `caller_drop_spends_run_…`), `same_run_reservation_excludes_held_http_and_proposal_even_with_renewed_tuple` (last assertion), `terminal_completion::transport_faults::completion_rejects_foreign_dispatcher_and_abandoned_reservation`. TS driver gained `concurrent-runs` (two 2s steps overlap). Differences from Go: SQL/Valkey units are serialized by one mutex (throughput bound; a busy mutex can time a unit out after 6s); a connection-level failure retires the coordinator and aborts every in-flight item (Go would only fail the affected Redis calls); same-run items are not concurrent (step 2); the item's handoff after the SDK call is not covered by lease renewal (as before); pre-existing: no loop calls `recover_operation`, so a journaled operation found unchanged after its deadline blocks claims of every run.

- **Parallel steps ported, 2026-12-05.** `Promise.all` works end to end (real TS SDK `parallel`, `parallel-sleep`, `parallel-error`). Go `HandleGeneratorResponse`, `handleGeneratorStepPlanned`/`Sleep`/`WaitForEvent`, `shouldEnqueueDiscovery`, `maybeResetForceStepPlan`, `Edge.IncomingGeneratorStep`, `savePending.lua`: a batch of StepPlanned/Sleep/WaitForEvent opcodes (or one StepPlanned) sets `die`, replaces the pending set and enqueues one item per step in one native Continue (`prepare_plan_continue`, job IDs `…-plan`/`-sleep`/`-wait`); a planned item carries `edge.gen`, which becomes the SDK `stepId`. A saved step, step error or matched wait with other steps pending ACKs without discovery; the last one enqueues it. Owner model: after a plan or a gated save the record stays unleased and any queued item of the run may be claimed (the claim moves `cur`). A due sleep/wait item of a batch makes no SDK call and completes with null. Pause resumption now runs only in the worker, before each claim. Finalization removes queued siblings. Differences from Go: `race` parallel mode, batches containing StepRun/OpcodeNone/invoke, and parallel on SDK request version < 2 fail the run; at most 100 opcodes per batch (Go step limit 1000); no coalesce key/`pck` job ID (save and gate are one script, so discovery is already enqueued once); planned items of a run execute one at a time (single worker); a parallel sleep that finishes last enqueues a discovery item instead of calling the SDK from the sleep item; planned items do not consult the queue `seen` key; claiming a sibling item cannot compare its bytes with the previous receipt (no per-item receipt).

- **step.waitForEvent ported, 2026-10-30.** Go `handleGeneratorWaitForEvent`/`HandlePauses`/`Resume`/`ResumePauseTimeout`: the WaitForEvent opcode (TS SDK: event as opcode name, `opts {timeout, if}`; `opts.event` for other SDKs) is decoded in `sdk-transport/src/wait_for_event.rs` (timeout via str2duration or RFC 3339, max 366d, empty = immediate). The worker writes a row in SQLite `native_pauses` (migration 7, Rust-only) and saves the step as `{"data":null}` (the timeout result). Event intake matches pending, unexpired pauses by event name and `if` in the intake transaction and marks them consumed (`pause.rs`); the dispatch/worker loops then write the matched event JSON as the step output and make the next edge due now (`pause_resume.lua`). `if` is evaluated by a small evaluator (`expression.rs`: `event`/`async` field paths, string/number/bool/null literals, `== != < <= > >= && || !`, parentheses); anything else (functions, `in`, arithmetic, ternary, lists) is logged and never matches. This is not CEL. Differences from Go: no KindPause timeout item; the successor edge is enqueued at once with its queue score held at the timeout, and the claimed edge decides the timeout (pending -> timed_out) or finds the pause consumed, so a late timeout/event is a no-op; timeout step data is `{"data":null}` not `null` (same to the SDK); Go's expression validation/interpolation errors (InvalidExpression) fail the run, here an unsupported expression just times out. Other opcodes (InvokeFunction, parallel) still fail the run. TS driver gained `waiter` and `waiter-timeout`.

- **Sleep opcode ported, 2026-10-30.** Go `handleGeneratorSleep`/`SleepDuration`: `step.sleep`/`sleepUntil` (TS SDK sends the duration, e.g. `1w2d3h4m5s`, or an ISO date as the opcode name; `opts.duration` for other SDKs) is parsed like str2duration/dateutil in `sdk-transport/src/sleep.rs`, a bad duration is a retryable request failure. The worker saves the step as `{"data":null}` and enqueues the next `edge` item at now+duration (`prepare_sleep_continue`; score and wall time are the wake time, so the queue does not hand it out earlier). Differences from Go: the edge is `edge` not `sleep` kind, and the null result is saved when the sleep is handled instead of when it wakes; both are invisible to the SDK. TS driver gained `sleeper` (asserts >=1s between the Sleep response and the next SDK call). Other opcodes (WaitForEvent, invoke, parallel) still fail the run.

- **Real TypeScript SDK runs end to end, 2026-10-30.** `rust/scripts/ts_sdk_e2e/run.py` (inngest 4.26.2, cloud mode against the Rust service) passes multi-step, caught step error and, with `--with-retry`, retry-then-ok. Only fix needed: decode a lone `RunComplete` opcode as the function result. Gaps: run-status has no output field; mixed RunComplete batches, sleep/waitForEvent/invoke/parallel unported.

- **Step errors replayed to the SDK, 2026-10-30.** Go `handleStepError`/`handleStepFailed`: an exhausted or noRetry StepError, and the StepFailed opcode, save `{"error":{...}}` as the step output and enqueue an `edge-error` item (attempt 0); the SDK is called again with the error in `steps` and may catch it (run completes) or throw (function error, existing failure/retry paths). Service gates that refused edge-error (`ordinary_continue_profile`, `discover_operation`, `arm_continue`, snapshot edge match) now accept it; the five owned_sdk tests that asserted the refusal were removed.

- **Retry and backoff ported from Go, 2026-10-30.** Retryable SDK failures and StepError requeue the same item with attempt+1 via native `prepare_retry`; delay is Go `backoff.TableBackoff` (15s…2h + 0–30s jitter) or `Retry-After`; `ShouldRetry` uses function retries (default 4). Exhausted attempts finalize Failed. Operation gates now accept `Retry`. Remaining: StepError exhaustion should replay the error to the SDK (edge-error) as Go `handleStepError` does.

- **Multi-step runs and terminal failures, 2026-10-30.** Worker now continues StepRun via `continue_owned_sdk` (replay carries saved step state), finalizes StepFailed, non-retriable SDK failures and unsupported opcodes as Failed (`fail_owned_sdk`). Tests: `service_dispatch.rs` (6 pass). **Blocked:** retryable errors/StepError — the service's fenced operation layer refuses Retry and edge-error operations (`safe_to_send`, `discover_operation`, no Retry reconcile), so retryable failures are redelivered by lease expiry with no attempt count or backoff. StepFailed does not replay to the SDK (Go lets user code catch it).

- **M2 worker wired; stepless run completes, 2026-10-30.** The service now runs the outbox dispatch loop and a queue worker (claim, SDK call via `execute_owned_sdk`, lease renew, periodic scavenge, terminal completion) sharing one `EffectDispatcher`. `tests/service_dispatch.rs::stepless_run_completes_through_worker` drives event → stub SDK → `completed`. StepRun/opcode continuation, error/retry and real TS SDK runs are next.

- **Reset to direct porting, 2026-10-30.** Per user direction, removed the `system-resolver`, `resolver-prototype` and `native-observation` crates, the native-DNS path in `sdk-transport`, and the 2026-10-28..30 task packets. Everything is archived on `rust-core/archive-pre-reset-20261030` plus a local tarball. Remaining workspace (native-step-state, inngest-service, sdk-transport) builds clean under strict clippy and passes all tests with `--test-threads=4`. Notes below this entry are historical. See the plan's Reset section for working rules.

- **History before the reset.** Notes from 2026-10-26 to 2026-10-30 described the compatibility baseline, the M1/M2 recovery design reviews, evidence packets, hash inventories and the custom DNS/observation experiments. They are removed from this file and from `references/`; they remain in git history (before the 2026-12-18 cleanup commit) and on branch `rust-core/archive-pre-reset-20261030`.

## 2026-12-24: R002 CEL Go semantics

`it/src/expression/` now evaluates as Go `pkg/expressions`: missing attributes
(cel-go unknowns, including the prefix quirk) and null as values, truthy
`&&`/`||`/`?:`, mixed-type `+`, the custom functions, `liftLiterals` (string
escapes are not processed), and `Validate` with the restrictive policy at the
registration points Go uses (trigger, cancel `if`, debounce, batch, rate limit,
idempotency). The `cel` crate has no decorator hook or type checker, so the AST
walk and the checker are ours; parsing, macros, values and standard operators
stay the crate's (`parser_pratt` feature: the default parser overflowed a 2 MB
stack at about six nesting levels in debug builds).

`testdata/go_expressions.json` holds about 3,500 results recorded from Go
(`Evaluate`, `Validate`, restrictive policy) for Go's own table inputs and
extra edge cases; all match. It was recorded with a `go test -overlay` oracle
kept outside the tree (Go 1.26, vendored modules).

Remaining differences, left out of the fixture: CEL type names used as values
(`string(int)`), the JSON of a list *literal* holding a null, duration or type
(Go serialises its wrappers), and map iteration order (Go's is random).
Compile error *text* is not cel-go's (no Rust caller surfaces it). `waitForEvent`
policy warnings, `InvalidExpression` failures and interpolation are R003.

## 2026-12-24: R003 expression interpolation for pauses

`it/src/expression/interpolate.rs` ports Go `expressions.Interpolate`: cel-go's
residual (`PruneAst` + `Unparse`), then the `github.com/inngest/expr` predicate
walk and printer that turn leftover `event` operands into `null`. The result is
stored in `native_pauses` for waitForEvent (also inside parallel batches) and
`cancelOn` when the pause is written, and matching binds only `async`. A wait
`if` that does not compile fails the run with `InvalidExpression`; a failed
interpolation retries the request. An empty stored expression matches every
event, and a cancel expression that interpolates to `false` creates no pause.
`unicode-general-category` was added for Go's `strconv.Quote`.

The stored text is Go's, including its quirks: a term can be dropped (computed
index, `+` operand), `3 < async.n` becomes `async.n < 3`, and text such as
`x select null` never matches. `testdata/go_interpolate.json` holds about 870
results recorded from Go 1.26 with a `go test -overlay` oracle kept outside the
tree.

Remaining differences: `type()` values are printed as their name; a map literal
operand prints a Go pointer (neither side ever matches it); Go's map key order
in a printed map is random, ours is sorted; after the retries of a failed
interpolation Go leaves the run waiting, here it fails; compile error text is
not cel-go's; the waitForEvent opts in history are not rewritten; matching is
one evaluation per pending pause, not Go's aggregate tree.

## 2026-12-25: R004 remove dead runtime_accounting module

`inngest-service/src/runtime_accounting.rs` had no runtime writer, only its own
tests and a startup check of its (always empty) tables. The module, those tests
and the check are gone. Migration 6 SQL stays, so the schema is unchanged.

## 2026-12-25: R005 run state on Go's Lua scripts

`native-step-state/src/run_state.rs` adds an async `RunStateStore` that runs
Go's `new`, `saveResponse`, `savePending`, `updateMetadata` and `setStatus`
scripts (copied from the Go tree by build.rs) on Go's key layout
(`{estate:<run>}:...`, idempotency key sharded by account). It ports
`Create`, the loads, `SaveStep` with its retry and duplicate rules, and the
delete that leaves the idempotency tombstone.

`tests/fixtures/run-state-go-v1.json` is every key Go 1.26's `redis_state`
store left in Valkey 8.0.11 for one create/save/delete sequence, recorded with a
`go test -overlay` oracle kept outside the tree. Rust's keys match it byte for
byte, except that the cjson-ordered `id` and `ctx` fields compare as JSON.

The service does not use the store yet; that is R008, so there is no SDK e2e
case. Not ported: defers, `Migrate`, `LookupIdempotency`, the finalization
claim (R010), pause deletion on delete, and state metrics.

## 2026-12-25: R006 queue item operations on Go's Lua scripts

`native-step-state/src/queue_store.rs` adds an async `QueueStore` over Go's
`enqueue`, `lease`, `extendLease`, `requeue`, `requeueByID`, `dequeue` and
`removeItem` scripts on Go's `{queue}:...` keys, with the producer's scoring and
priority factor, hashed job IDs, run/status indexes, singleton locks and
idempotency reservations. `queue_item.rs` is Go's `QueueItem`/`Item` encoding.

`tests/fixtures/queue-go-v1.json` is the keys and errors Go 1.26's queue shard
left in Valkey 8.0.11 for one enqueue/lease/extend/requeue/dequeue/remove
sequence on a fake clock, recorded with a `go test -overlay` oracle kept outside
the tree. Lease IDs compare by their time part (the rest is random).

The service does not use the store yet; that is R008, so there is no SDK e2e
case. Not ported: key queues and throttle refresh (R040), partition peek/lease
and scavenging (R007), job promotion and the earliest peek time side key (R039),
the kind-to-queue mapping (empty in the dev server) and queue metrics.

## 2026-12-25: R007 queue consumer and scavenger on Go's Lua scripts

`native-step-state/src/queue_partition.rs` runs Go's `partitionPeek`,
`partitionLease`, `partitionRequeue`, `peek`, `accountPeek`,
`cleanupEmptyAccount`, `dropPartitionPointerIfEmpty` and `configLease` scripts
and ports `Scavenge`. `queue_consumer.rs` is Go's worker: partition and account
scans, partition then item leases, lease extension, retry backoff, requeue or
dequeue, and the sequential and scavenger roles. It is one async function,
`consume(store, options, run, shutdown)`; R008 gives it the service's run
function. No SDK e2e case: the service does not use it yet.

`tests/fixtures/queue-partition-go-v1.json` is what Go 1.26's queue shard
returned and left in Valkey 8.0.11 for one scan/lease/requeue/scavenge/role
sequence on a fake clock, recorded with a `go test -overlay` oracle kept
outside the tree. Consumer tests cover exclusive execution by two consumers,
recovery of a dead worker's lease, renewal, retries, shutdown and fairness
between two partitions.

Differences and omissions: no constraints or capacity leases, so no
concurrency-limit partition requeue (R027-R030); no continuations, item hints
or earliest peek time (R039); no paused or migrating functions (R049), allow or
deny lists, or partition and account priorities (all default, so the weighted
sample is a uniform shuffle); no peek EWMA, shard leases, deleted-account
parking or queue metrics. A scan waits for its partition tasks even when the
workers run out, where Go returns and leaves them running.

## 2026-12-25: R008 (part) executor over Go's state and queue

`inngest-service/src/executor.rs` ports `Execute` up to the SDK request (sleep
completion, trigger edge, request version, stack index, events) and
`HandleGeneratorResponse` for Step, StepRun, StepError, StepFailed, StepPlanned,
Sleep and None, with `maybeEnqueueDiscoveryStep`, the pending set, coalesce key,
`ForceStepPlan` and Go's job IDs, over `RunStateStore` and `QueueStore`.

The running service does not use it, so there is no SDK e2e case; R008 stays
open with the remaining order in the backlog. Tests run a function through
steps, a sleep and two parallel steps on a real Valkey with the R007 consumer.

Not ported there: pause opcodes (refused before any write), finalization (a
failed run is returned to the caller), run validation, cancellation checks,
eager timeouts, spans, lifecycles and metadata-size accounting. A batch is
handled one opcode at a time, where Go runs each priority group concurrently.
The SDK decoder still refuses race mode and StepRun inside a batch (R041, R042).

## 2026-12-25: a sleep over one year fails the run

Review follow-up to the R008 part. As Go (`ErrTimeoutTooLong` in
`shouldFailEarly`), such a sleep now fails the run at once with
`InngestErrTimeoutTooLong`, in the running service and in `executor.rs`; before,
it was retried. TS e2e case `long-sleep`. Still retried, unlike Go: the same
limit on waitForEvent, waitForSignal and invoke timeouts. R008 stays open.

## 2026-12-25: R009 (part) test helper bin removed

Deleted the `native-step-test-helper` binary, its `test-helper` feature and the
code only it reached: the isolated response projection, the blocking
`Runtime` for save and enqueue, `prepare_response`, `SaveRequest` and the
standalone discovery encoder. The service never used them, so there is no SDK
behaviour change. Their tests went with them; the Go output-preparation fixture
and size and scanner cases now run against `prepare_step_run_output`. The rest
of R009 waits for R008 to move the service off the journaled path.

## 2026-12-25: R010 finalization over Go's state and queue

`inngest-service/src/finalize.rs` ports `Finalize`, `finalizeEvents`,
`finalizeRemoveJobs` and `FinalizePermanentlyFailedRun`: one path for
completed, failed and cancelled runs, the finalization claim, state delete,
`RunJobs` removal and the `function.finished/failed/cancelled` events.
`tests/fixtures/finalize-go-v1.json` is the events Go 1.26's `finalizeEvents`
published for 14 cases (batches, correlation IDs, error shapes), recorded with a
`go test -overlay` oracle kept outside the tree; Rust's bytes are identical
apart from fresh event IDs. Valkey tests inject publish, `DEL` and `HGETALL`
failures.

As Go's `context.WithoutCancel`, `Executor::finalize` runs in a spawned task, so
a caller dropped mid-publish (a job whose lease was lost) does not lose the
events or keep the claim.

As Go, state is deleted before publishing: a failed publish releases the claim
and returns the error, but a retried queue item no longer finds the run, so the
events are published only if the caller still holds them.

The service does not use it yet (R008 step 4), so there is no SDK e2e case.
The journaled path still reports a batch as `events` of one event, unlike Go;
the switch fixes that and needs an e2e case for it. Not ported: see R010 in the
backlog.

## 2026-12-25: R011 Redis URI, TLS and remote servers

`INGEST_REDIS_URI` takes what Go's `--redis-uri` takes, read as rueidis
`ParseURL` reads it: `redis`/`valkey`, `rediss`/`valkeys` (TLS, system roots or
`SSL_CERT_FILE`, `skip_verify`) and `unix`; user and password; database from
the path or `db`; `dial_timeout`/`write_timeout` as the connect deadline. A
password is not required. It cannot be combined with `INGEST_VALKEY_HOST`,
`PORT`, `USERNAME` or `PASSWORD`, which keep their authenticated loopback rule;
the connect and command timeout variables apply to both.

Differences from Go: `addr` (cluster) and `master_set` (Sentinel) are refused,
and the journaled store still requires a standalone primary, so a cluster
endpoint fails at startup. `client_name`, `client_cache`, `max_retries` and
`protocol` are ignored (RESP2 always). The journaled path keeps its fixed 1s/2s
command and connect deadlines, which a distant server may need raised (they go
with R009). `tests/redis_uri.rs` completes a run over `rediss://` on database 3.

## 2026-12-25: R012 HTTP server shell and auth modes

`inngest-service/src/server.rs` ports the shell of `pkg/api`: Go's CORS options
(tower-http), `X-Inngest-Server-Kind`, the `/health` body, chi's 404,
`authn.SigningKeyMiddleware` as one router layer and `ReceiveEvent`'s key
checks with their 401/503 bodies, before the body is read.
`INGEST_SERVER_KIND=dev` runs keyless (no auth, unsigned SDK requests, any
event key); the default `cloud` is `inngest start` with `RequireKeys`. It stands
in for the `dev`/`start` subcommands until R022, which also owns their key
validation. A bad signing key on `/v1` routes now answers as Go's middleware
(`Authentication failed`), no longer apiv1's `No auth found`.

Differences: a preflight lists every allowed method (go-chi/cors echoes the
requested one) and any `OPTIONS` is answered as a preflight; no UI, so unknown
paths are Go's `--no-ui` 404. Not ported on purpose: Go's middleware accepts an
empty-normalized token when the configured key is not hex. Other event intake
errors keep their old shape (R013).

## 2026-12-25: R013 Event API parity

`POST /e/{key}` is Go's `ReceiveEvent`: `eventstream.rs` ports `ParseStream`
(object, array to 5000, urlencoded and multipart through `multer`, 3 MiB per
event), `inbound.rs` ports the `Event` decoding (fields in order, any case),
`NormalizeInbound` and session resolution, and `intake::receive` returns one ID
per event with the first failure. Merged sessions reach expressions, pauses,
the SDK payload and the finished event.

Differences: the body is buffered and capped at 64 MiB (Go streams, without a
total cap); an event over 64 KiB, or with a string over 64 KiB, that would
start, debounce or batch a run fails with 501, as does one that satisfies a
wait whose step output (65,000 bytes) cannot hold it, and an SDK request is
still limited to 1 MiB (all belong to the journaled path, R008/R009 and R021),
so R013 stays open; a batch also starts early when Go's encoding of its events
would pass 96 KiB; decoding error texts
approximate Go's; invalid UTF-8 in JSON is rejected where Go replaces it; the
`step.invoke` payload's sessions are not carried (R020/R037); stored events
keep no meta, as in Go. The backlog's "NDJSON" does not exist in Go: a
newline-separated body is one object with trailing data, a 400, here too.

## 2026-12-25: R014 Registration validation parity

`registration/decode.rs` decodes `RegisterRequest` as Go's `encoding/json` and
custom unmarshalers do (any-case fields, repeated objects merge, only the first
JSON value of the body), `registration/mod.rs` is `SDKFunction.Function` plus
`Function.Validate` with every failure reported, `go_url.rs` ports `net/url`
and `NormalizeAppURL`, and unnamed IDs use `slug.Make` (`unidecode` crate).
The M1 refusals are gone. `registration_compat` now stores Go's whole
`inngest.Function` for 330 cases, compared with the stored config.

Behaviour that follows Go and may surprise: a function without triggers, an
unchecked singleton or throttle key, and a throttle period under a second (its
runs never start) all register; a `cancel` timeout Go cannot parse registers
and the function's runs do not start. `batchEvents.maxSize` above the run
limit is capped at 999 events. Step URLs with userinfo or a fragment are now
called (they were refused by the transport).

Differences: the refusal reply is `{code, message, errors}` and messages of
expression and decode errors are shorter than Go's (R015); two functions with
one ID in a request are a 400 (Go: a 500 from its unique index); where Go
panics on an unparseable step URL it is a 400 here; invalid UTF-8 is rejected;
`featureObservations` is only checked to be an object; a few rare Unicode
blocks transliterate differently from Go's slug. Not scheduled yet:
`concurrency.fn` semaphores (refused). Not run yet, though accepted: a function
with an empty slug or step ID, a name over 1024 bytes, a step URL without a
usable HTTP host, a wildcard trigger or a Connect app. It is skipped with a log
line and the event still reaches the other functions and waiting runs; the event
is refused (501) only when nothing else takes it. Go instead creates a run,
which for a bad step URL fails.

## 2026-12-25: R015 Registration sync behaviour

`sync.rs` is Go `devapi.register` and `RemoveApp`: expected server kind,
placeholder removal or adoption, blocked JavaScript SDK versions
(v3.22.0-v3.53.1), the unchanged-checksum short circuit (only feature
observations are rewritten), the app `error` column, Go's reply and error
shapes, `DELETE /fn/remove?url=` and cron sync. Go quirks kept: an invalid
function is recorded on the app (which keeps the new URL and checksum) while
its functions stay as they were, and a sync with no functions and nothing to
archive sets "No functions registered within your app" but replies ok.

Differences: the checksum digests the decoded, normalized request, so it
ignores what Go ignores but its bytes differ from Go's (a database written by
Go is synced once more); stored error texts use this port's shorter validation
messages; two functions with one ID are a 400 (Go: 500); a storage failure
replies "Error saving registration" whatever the step; JSON replies carry
`Content-Type: application/json`; the whole sync is one transaction. Left to
their items: placeholder rows are only created by Go's URL polling (R016),
semaphore capacity (R030), connect apps (R017 and later).


The TS e2e is flaky on the journaled path, also without this change (seen on
f25b361b1): finalizing a run can fail with "owned SDK dispatch", after which
the schedule dispatcher stays closed and every later case times out. R008/R009
replace that path.

## 2026-12-25: R016 App polling and discovery

`discovery.rs` is Go `deploy.Ping`, `devserver.pollSDKs`, `runDiscovery`,
`upsertErroredApp` and `devserver/discovery`: URL-only placeholder apps for the
startup URLs, one first sync even without polling, errored apps pinged again,
the port and path scan until an app exists, signed pings, Go's redirect
handling and its deploy error codes. A `dev` server polls and discovers by
default; a `cloud` server only syncs its URLs and errored apps (Go `start`).
The server only does out-of-band syncs, as Go: nothing in Go's server sends
`x-inngest-sync-kind: in_band`.

Differences: pings ignore proxy environment variables; a 400 with an unreadable
body stores a serde message; placeholder metadata is `{}` (Go: empty string).
Not here: `GET /dev`, and adding an app from the UI (GraphQL items).

## 2026-12-25: R017 Wildcard event triggers

`intake::matching_patterns` is Go
`event_trigger_patterns.GenerateMatchingPatterns`; a trigger matches when its
event is the name or one of its wildcards, for public events and the
`function.finished/failed/cancelled` events. As Go's runner, the cron timer,
`function.invoked` and failed-invoke events now run the functions whose triggers
match them too (`trigger_published`), exact names included. So a function on
`inngest/*` also matches its own lifecycle events and loops, as in Go. A
function still runs once per event ID.

Differences: the functions matched by lifecycle events (`terminal_match`) still
skip rate limit, singleton, debounce and batching, as before.

TS e2e, three runs with this change: `wildcard-slash`, `wildcard-dot` and
`wildcard-neighbour` passed in all three. No run was fully green: the timing
cases `throttle` (step starts 1815 ms and 2101 ms apart, 2500 needed; 4041 ms
in the other run) and `priority` (once) failed intermittently. Every other case
passed. The two were not compared against the base commit.

## 2026-12-25: R018 Outbound SDK request parity (partial)

`sdk_request` is Go `driver.MarshalV1`: every case of
`driver/testdata/sdk-request-v1` matches byte for byte. The limit is Go's 4 MiB
(measured on Go's pre-JCS encoding); above it, or with state over the limit, the
request carries `use_api`. `env` is empty as in `httpdriver`. `sdk_http` sends
`User-Agent: Inngest` and `Accept-Encoding: gzip`, follows redirects as Go's
client plus `exechttp.CheckRedirect` (60 hops, body and headers resent,
original query wins, 301-303 become GET) and checks the address of every hop.
A call may last `MaxFunctionTimeout` (2 h) while its lease is renewed; it was
cut off at 20 s before. The service now calls any SDK address, as Go's dev and
self-hosted servers do (`devserver.New`); `INGEST_SDK_PUBLIC_ONLY=1` refuses
non-public ones.

Differences: `use_api` requests have no API to fetch from until R019; no trace
headers; no httpv2 sync driver, so no `X-Inngest-Force-Step-Plan` header. Go
sends `X-Inngest-Server-Kind` only on its own responses, not on SDK calls.

TS e2e `--with-retry`: every case passed, including the new `slow-step` (25 s
step) and `redirect` (308). In two full `cargo test` runs, at a machine load
above 35, `internal_sources::complete_sql_evidence_utf8_...` answered 503 (the
read has a 500 ms deadline, `run_status::READ_TIMEOUT`, not changed here); it
passed in the other full runs, alone, and in the whole `owned_sdk` target.

## 2026-12-25: R019 SDK large-payload and v0 run routes

`sdk_api` serves Go `coreapi`'s `GET /v0/runs/{id}/batch|actions`,
`DELETE /v0/runs/{id}` and `POST /v0/telemetry` behind the signing key, reading
the run's state in Go's key layout. Missing state is a 410, as Go's. The state
and operation bounds now allow Go's 32 MiB run-state limit; verification covers
4.4 MiB end to end and a 5 MiB cleanup snapshot. Near-limit capacity and
latency remain unverified.

`/actions` preserves Go's legacy wire encoding for input-only steps: the
wrapped input bytes are returned as base64 strings; completed outputs are
returned as decoded JSON values.

Stored JSON for `/batch` and `/actions` now follows Go's 10,000-level nesting
limit and replacement of invalid UTF-8 / unpaired surrogate data. Verification
on 2026-12-26: `cargo +1.94.0 fmt --all -- --check`, strict workspace clippy,
`cargo +1.94.0 test --offline --workspace -- --test-threads=4`, and the full
TypeScript SDK e2e suite all pass. The unrestricted-parallel workspace run
first hit timing failures under load; the four-thread run passed.

As in Go, `DELETE /v0/runs/{id}` answers 204 and the run goes on: Go writes
`status = Cancelled` into the state and its executor never reads it. The status
is not written here, because the journaled dispatcher refuses an unknown status.
Telemetry is accepted and sent nowhere. `bounded_snapshot_capacity_is_checked_before_continue`
now refuses a state over the new limit, and continues one over 1 MiB.

R021 now restores Go's 4 MiB step output and SDK response bounds, the default
1,000 step limit, the absolute 10,000 step limit, 32 MiB state accounting, and
the per-function dev limit controls. Near-32 MiB finalizing capacity and
latency still need a dedicated load check. R046 now exposes both async
checkpoint routes and is validated through the opt-in direct worker; it is not
wired into the default legacy worker.

## 2026-12-26: R020 HTTP function invocation

`POST /invoke/{slug}` is public, uses Go `QueryUnescape` for the path target,
and creates `inngest/function.invoked` with the target function metadata.
Sessions are merged and validated before the event is stored. The target is
scheduled by function ID or slug even when its registered event trigger does
not match. Unknown targets still receive a 200 event ID and emit the same
`inngest/function.finished` error event as Go's runner.

Verification: invocation HTTP integration tests cover the unauthenticated
positive path, exactly one run without a matching trigger, unknown targets,
invalid timestamps and the stored invocation metadata. The 2026-12-26 strict
workspace clippy and four-thread full workspace test run both pass.

## 2026-12-26: R021 step, state and payload limits

The Rust worker now uses Go's 4 MiB step output, 4 MiB SDK request and 8 MiB
SDK response limits. Run step limits default to 1,000 and can be overridden
per function; the worker's absolute saved-step bound is 10,000. State defaults
to 32 MiB. The dev-only signed `/fn/step-limit` and `/fn/state-size-limit`
routes retain the Go set/delete behavior and error bodies. A limit breach
becomes the same standard step/state overflow error before the next SDK call is
sent.

Terminal projection and storage now admit those Go-sized outputs, including
Go's HTML-escaped JSON expansion. Inbound event admission keeps its existing
separate bound. The terminal record is capped at 80 MiB and its final events at
32 MiB. A step-limit override above 10,000 still differs from Go's pre-run
absolute-limit error path.

Near-32 MiB state capacity and latency remain unverified. Native migration 17
raises the stored operation payload ceiling; older binaries reject a database
at version 17 and need to be upgraded with the Rust-compatible build.

Verification on 2026-12-26: strict workspace clippy and
`cargo +1.94.0 test --offline --workspace -- --test-threads=4` passed. The
`sdk-transport` contract target passed 22/22 after updating its response-limit
fixtures to 8 MiB.

## 2026-12-27: R025 Go e2e harness and baseline

`rust/scripts/go_e2e/run.py` runs `tests/golang` against the Rust `inngest dev`
binary. It builds the binary on the host (`cargo +1.94.0 build --offline --bin
inngest`), compiles the test package once in `golang:1.26`, and gives every
top-level test its own Valkey, SQLite directory and server. The environment is
the `golang` job of `.github/workflows/e2e.yml` (SQLite, key queues off); the
server gets `TEST_MODE=true` and no signing or event key. Results are
`results.tsv` (per test), `files.tsv` (per file) and per-test server and Go
logs under `rust/target/go_e2e/`. `--only REGEX`, `--strict`, `--binary`,
`--out`, `--timeout`. The containers have loopback only, so no test can reach an
outside service. A shell that predates its `docker` group membership needs
`sg docker -c '...'`. A killed harness (SIGKILL) leaves containers, labelled
`inngest.go_e2e`.

**Historical stand-in baseline:** this first run was not against R022's binary,
which did not exist yet. It ran
`inngest-service` (built from main at R021) through a throwaway `--binary`
stand-in, outside the repository, that maps the `dev` flags to `INGEST_*`
variables. The harness passes `dev --no-discovery --no-poll --redis-uri
redis://127.0.0.1:6379 --sqlite-dir /data` (`SERVER_ARGS` in the script) and
expects the default listener to answer on `127.0.0.1:8288`. This historical
run is superseded by the real CLI baseline below.

Historical stand-in result, 2026-12-27: 25/85 tests pass, 60 fail, none
skipped or timed out; 7/42 files pass. About 17 minutes of test time.

- Files passing: `app_url_change`, `debounce`, `failure_handling`,
  `multi_trigger_expression`, `priority`, `rate_limit`, `step_error`.
- Files failing (passed/total): `basic_step` 0/1, `cancel_pause` 0/1, `cancel`
  0/1, `checkpoint` 0/2, `concurrency_acct_scope` 0/1,
  `concurrency_fn_concurrency` 0/2, `concurrency_fn_scope` 3/4,
  `concurrency_worker` 0/1, `connect` 0/1, `cron` 3/6, `event_idempotency` 0/1,
  `event_list` 0/1, `event` 1/2, `failure` 0/4, `fn_output` 0/1,
  `function_runs` 0/3, `infer` 0/1, `invoke` 0/5, `non_json_output` 0/1,
  `not_sdk_response` 0/1, `parallel` 0/6, `realtime` 0/1, `redirect` 0/1,
  `retry` 0/2, `send_idempotent_retry` 0/1, `singleton` 3/4, `sleep` 1/2,
  `state_size_limit` 0/1, `step_limit` 0/1, `step_pause_deadlock` 0/1,
  `step_retry` 0/1, `streaming` 0/1, `throttle` 0/1, `timeouts` 2/4, `wait` 0/6.

First blocker of the 60 failures; later gaps can hide behind it:

- 46: GraphQL (`/v0/gql` 404). Three of them also log `UnsupportedParallel`
  (R042).
- 6: `/test/reset` 404 in the stand-in run (R024), in the concurrency tests and
  `TestWaitForEvent_Timeout`.
- Connect (`TestEndToEnd`), realtime (`TestRealtime`, R076–R078) and AIGateway
  (`TestStepInfer`, R044): one each.
- Five runtime gaps, one each, which failed again in a second run: R111–R115 in
  the backlog.

Harness checks: `py_compile`; a focused run (debounce passes, singleton cancel
fails without stopping the run, `--strict` exits 1); `--timeout 5` gives
`TIMEOUT`; SIGINT during compile and SIGTERM during a test exit 130; no
harness container was left after any of these or the full run.

Coordinator review: a fresh `--only TestDebounceWithSingleKey` run passed in
24.65 s. The file report correctly says `PARTIAL` (1 of 4 top-level tests ran),
so focused runs do not overstate a partial file as fully passing.

**Real CLI baseline, 2026-12-27.** Ran the full suite with
`sg docker -c 'python3 rust/scripts/go_e2e/run.py --binary rust/target/debug/inngest'`.
Go compilation succeeded. The result was 25/85 top-level tests passed, 60
failed, 0 skipped or timed out; 7/42 files passed fully and none were partial.
The seven passing files match the stand-in run. There were 46 top-level
GraphQL `/v0/gql` 404 blockers, six `/test/reset` callers now receiving the
documented 501, and the Connect, realtime and AIGateway gaps. R111–R115 all
reproduced; `TestManyWaitInvalidExpressions` reached 22/51 handlers in 20s.
Results and logs are in `rust/target/go_e2e/20261227-071159-2909822/`. The
harness removed its labelled containers; a post-run Docker label query was
empty.

## 2026-12-27: R022–R025 integration update

- **R022 CLI — done.** The `inngest` binary exposes `dev`, `start` and
  `version`; parsing and startup have six unit and six startup tests, and five
  CLI integration tests pass. The TypeScript SDK e2e suite passes with retries
  enabled against the real binary.
- **R023 config — done.** `settings.rs` covers nearest-parent/home discovery,
  precedence, Go-compatible conversions, typed list handling and the legacy
  `INGEST_*` fallback. Six settings tests and the five CLI integration tests
  pass. Event keys and SDK URLs retain list element whitespace through server
  preparation.
- **R024 test API and timing — partial.** `/test` routes, pause-aware queue
  claims, queue size, run cancellation, `--tick` and `--retry-interval` are
  wired. `TEST_MODE=true` exposes these routes for both `dev` and `start`,
  outside signed middleware, matching Go's shared mount. `/test/reset` returns
  Go's external-store no-op 200 and leaves SQLite and Valkey intact; sentinel
  tests cover both stores. Queue size/cancel use the selected keyspace in
  direct mode. Full pause/cancel behavior remains open.
- **R025 real CLI baseline — done.** The actual `inngest` binary ran all 85
  tests: 25 passed, 60 failed, 0 skipped or timed out, across 7/42 fully
  passing files. The run reproduces 46 GraphQL 404 blockers, six explicit
  `/test/reset` 501s and R111–R115. The harness recorded every result and
  cleaned up its containers; product failures remain assigned to R024, R042,
  R044, R051–R053, R065, R067–R069, R076–R086, R088 and R111–R115. See the
  baseline details above.

Verification for the R022–R024 regression work: `cargo +1.94.0 fmt --all
-- --check`, strict full-workspace clippy with all targets/features and
`-D warnings`, and the four-thread full-workspace Rust test run all pass. The
run includes `service_dispatch` 78/78, `test_api` 1/1, `pause_store` 4/4,
settings 6/6, CLI unit 6/6, CLI integration 5/5, startup 6/6 and `redis_uri`
2/2. `rust/scripts/ts_sdk_e2e/run.py --with-retry` also passes against the
built `inngest` binary.

## 2026-12-27: R037 Redis pause-store substrate

`native-step-state::pause_store` now wraps Go's `savePause.lua` and
`deletePause.lua` and uses Go's `{estate}` pause keys. It provides pause
save/load/delete, event and correlation lookup, event-time indexes, and run
pause cleanup. Pause JSON keeps Go's field names, Unix-millisecond expiry,
RFC3339 creation time, optional-field behavior, and signal replacement input.
It writes Go's capitalized `Metadata` field while accepting the older lower-case
alias, and missing `ca` values default to Go's zero-time sentinel for index-score
fallback.
Real-Valkey pause-store coverage passes 4/4 tests as part of the four-thread
full-workspace run. The same run passed fmt and strict full-workspace clippy.

R037 remains partial. The service still uses `native_pauses`; this change does
not switch worker matching or resume transactions. Pause timeout queue items
remain R036, and pause block storage remains R038.

## 2026-12-27: R065 GraphQL apps/functions and R111 seeded retries

**R065 GraphQL apps/functions — accepted slice.** `graphql.rs` serves signed
GET/POST requests at `/v0/gql` and the public playground at `/v0`. The schema
implements Go's `Query`, `App`, `Function`, `AppMethod`, `AppsFilterV1`, and
`FunctionQuery` fields for app/function reads. Its SDL test compares those
implemented fields with the Go schema. Queries use SQLite and preserve Go's
app ID ordering, archived-app lookup by ID, active-function lookup by slug
(including an archived parent app), and `App.functions` behavior (active
children remain visible for an archived parent). The HTTP boundary limits POST
bodies to 1 MiB and GraphQL query depth/complexity to 8/256.

Verification: GraphQL integration tests pass 2/2, including auth, query shape,
filters, archived app/function behavior, GET and playground routes, plus body
limits. The schema SDL test and `cargo +1.94.0 fmt --all -- --check` pass; an
offline binary build completed. This is the app/function query slice;
mutations and invoke are R066, and run and trace queries remain R068–R069.
R067 event queries are covered below.

**R111 seeded retries — done.** Go's `TestSendIdempotentRetry` forwards the
same seeded request twice. The SQLite events table allows duplicate rows for
the same BLOB16 internal ID, so requiring exactly one associated event row
rejected a valid replay before the queued function could reach the SDK. The
source check now streams candidates constrained by the pinned event identity
and timestamp, then requires at least one row whose JSON data and user match
the retained schedule source. A conflicting retry row can coexist, but cannot
replace the pinned source; missing associations and all-mismatched candidates
still fail closed. Candidate rows are streamed so replay count does not grow
memory use.

Verification: `cargo +1.94.0 fmt --all -- --check` passes. Focused Rust
integrity tests pass for exact replay, mismatched and missing rows, malformed
source rejection, and more than 32 replay candidates with the matching row
both before and after conflicting rows. The real-binary Go e2e
`TestSendIdempotentRetry` passes 1/1 in 5.08 seconds; results are in
`rust/target/go_e2e/r111-stream-final/`. The Go test itself replays identical
event bodies; the additional Rust regression changes data under a seeded ID to
verify that row order cannot substitute a conflicting payload for the event
already pinned to the run.

**Updated full-suite observation after the R065 and R111 slices.** A real
binary rerun recorded 37/85 top-level tests passing, 48 failing, 0 skipped or
timed out; 14/42 files passed fully and none were partial. The run includes
`TestSendIdempotentRetry` passing. Results are in
`rust/target/go_e2e/r069-full/results.tsv` and `files.tsv`. This is a later
progress snapshot; the original R025 25/85 baseline above remains the starting
point for the migration.

## 2026-12-27: R026 isolated direct schedule delivery

`DirectScheduleConsumer` now claims persisted `schedule_run` intents, validates
the schedule source and prepared-witness binding, then creates native run state
and a start queue item through the real `RunStateStore` and `QueueStore`. It
reuses the persisted witness on retry, so a crash after state creation can
repair the state-to-queue gap without changing generated run metadata. A
foreign queue-item collision records a queryable skipped run; same-run witness
or item mismatches halt for repair.

The focused real SQLite+Valkey integration target passes 4/4 tests for normal
creation, replay after state creation, a foreign queue-item collision, and a
same-run state mismatch that durably halts under the active claim. Known
invariant halts now honor the claim CAS; transient internal-source SQL errors
and deadline failures stay retryable. This consumer is isolated and not
service-wired. SQLite remains the admission owner for function-event dedupe,
rate limits, singleton, and cancellation pauses. Move singleton/cancel pause
admission to Valkey and ensure only one admission path is active before a
worker cutover. R026's full scheduling parity, skip reasons, and admission
migration remain open.

## 2026-12-27: R112 evidence and direct-worker prerequisites

**R112 remains blocked on R008.** The Rust service still routes accepted runs
through the journaled `EffectDispatcher` worker. A bounded service stress
fixture matching Go's `TestSingletonCancelMode` parks the first singleton run
at a ten-second sleep, then sends 49 same-key events concurrently. It checks
the 50 run rows, 49 cancelled holders and cancellation events, plus one
completed survivor within the Go 15-second window. On the journaled path, the
first baseline settled only 19 of 49 cancelled terminals by 15.92 seconds; a
later run after removing one repeated authorization/facts scan settled 20 of
49 by 15.9 seconds. In both runs the latest run was still queued. Temporary
timing showed wake scripts at 6–14 ms, while per-cancel terminal lock wait
grew from about 159 ms to 1.15 seconds; T2 commit and cleanup took about
52–129 ms and 67–223 ms respectively. This points to serialized terminal
processing, not wake batching. A materialized-CTE validation prototype only
reached 22/49 by 15.96 seconds and was discarded with its probes.

The focused failing Rust stress test is preserved as
`references/r112-singleton-cancel-stress.patch` for the direct worker cutover;
the Go `TestSingletonCancelMode` gate is unchanged. The preferred resolution
is R008's direct worker migration because R009 removes the journal machinery.
That path is not service-wired yet: R026's isolated schedule consumer is not
integrated, R036 delayed sleep/cancel/timeout jobs are open, R037's Redis
pause-store substrate is not cut over, and the service consumer/readback still
calls the journaled path.
The separate direct invoke publisher work does not replace the general worker.

**R037 event and signal status.** `native-step-state::pause_store` has four
real-Valkey tests for Go-layout pause/event/invoke/signal keys and indexes.
The existing service wait/event and signal tests exercise the current
`native_pauses` implementation, not a Redis cutover. The service still needs
R036 timeout queue items and an R008 consumer integration before those
behaviors can use the Go pause store. The real-binary Go
`TestPauseCancelFunction` passed 1/1 against the current service, but that
verifies the test API cancellation flow and does not prove R037 Redis resume
semantics.

**R068 remains open.** No legacy `functionRun` history, `cancelRun`, or rerun
resolver was added or validated here. The R069 work is a `FunctionRunV2` and
run-trace slice; its trace readback and `TestPauseCancelFunction` coverage do
not satisfy R068's seeded legacy resolver acceptance.

## Cross-cutting validation inventory and next steps

Current validation tools cover useful slices but do not yet form a general
deterministic simulator or benchmark suite:

- `rust/scripts/go_e2e/run.py` runs selected or full Go integration tests
  against a real Rust CLI binary and records per-test results. It remains the
  end-to-end parity gate.
- `rust/scripts/ts_sdk_e2e/run.py` exercises the real TypeScript SDK against a
  built Rust service, including retries.
- Rust unit and integration targets use SQLite fixtures, SDK fixture servers,
  and real isolated Valkey tests. `native-step-state/tests/common/mod.rs`
  supplies the Valkey integration setup; service tests cover dispatch,
  scheduling, finalization, queue ownership, pauses, GraphQL and injected
  failures. `terminal_completion`, `direct_terminal`, and queue ownership tests
  already exercise selected crash, lease and replay boundaries.
- `rust/scripts/m2_sqlite_compatibility.py` checks Go/Rust SQLite reopen
  compatibility. Checked Go-generated fixtures cover individual codecs,
  scheduling, continuation, retry and terminal payloads, but do not replay a
  complete run transcript.
- No general virtual-time replay driver or `proptest`/`loom` model suite was
  found. R118 now has a test-only Go/Rust runner and sanitized results, but the
  report compares one fixed workload against archived Rust snapshot `2298761a7`
  and does not characterize the current direct-session implementation.

The next useful implementation is a small deterministic run driver built from
existing boundary seams: start with a scripted clock and SDK transport, record
the schedule/claim/continuation/terminal transcript, and make storage and
random-ID sources injectable where a test needs repeatable crash/replay. Extend
it to storage seams and Go transcript comparison as active lifecycle work
identifies real boundaries. In parallel, each active owner, lease, pause and
terminal change should keep its focused crash/claim/replay tests; the larger
R116–R118 backlog is not a reason to postpone parity fixes. R104 now explicitly
requires structured Tokio task supervision and bounded shutdown in addition to
fault injection and restart recovery.

## 2026-12-27: opt-in session and current parity gates

Recent accepted implementation slices are recorded by commit:

- `13d64ffe7` adds an opt-in direct `ServiceSession` behind `--direct-worker`.
  The service's default worker remains on the journaled path; this commit does
  not cut the default service over. Focused direct Rust integration targets
  passed 43/43 and the service library passed 321/321 in the coordinated run.
- `6a8040d34` adds direct function-concurrency semaphores. The focused Rust
  concurrency target passed 14/14. The Go artifact
  `rust/target/go_e2e/fn-concurrency-worker-20261227/results.tsv` records
  `TestFnConcurrency` and `TestFnConcurrency_Key` passing; the same selected
  run also records `TestWorkerConcurrency` as a failure, so this is not full
  queue-worker concurrency parity.
- `62fe74adf` implements the R067 `eventsV2` GraphQL query slice. Go
  `TestEventList` passes 1/1 in
  `rust/target/go_e2e/current-r067-batch-20261227/results.tsv` against binary
  SHA `e5666c7324a7c0b09e22cbcaecc31176285cb630697cd82b66fab936f2cadbf2`.
- `eb8cff9d6` adds R046 direct async checkpoint routes, request and live-lease
  fencing, idempotent outputs and direct-only decoder admission. Rust
  `checkpoint_api` passed 2/2 and the direct decoder contract passed 1/1 from
  an exported staged index. Go `TestFnCheckpoint` and
  `TestCheckpointMaxDuration` passed 2/2 with `--direct-worker` against release
  SHA `d1d3296a4fb999f4ddb6bb74c2f9ed10003e089fa76546a4785a7e59cdeb00b8`.
- `76c879e19` adds the R118 runner and sanitized comparison report. It compares
  Go with archived Rust snapshot `2298761a7`; it does not measure the current
  opt-in session.
- `bd15bd86c` aligns the persisted GraphQL readback slice with Go for event
  queries, `runs` filtering/order/cursors, run triggers and trace outputs. The
  staged-export GraphQL target passed 5/5 and the focused SDK terminal-error
  tests passed 2/2. The three direct Go `TestFunctionRunList*` selectors passed
  against release SHA
  `f2bf4bd3b19fff32f77d1fa47000f78b9809843da211f290a0946d351f6eaeba`.

The latest ordinary direct-worker full harness is
`rust/target/go_e2e/direct-full-20261228-f2bf4bd3/results.tsv`, run with
`--direct-worker --strict` against release SHA
`f2bf4bd3b19fff32f77d1fa47000f78b9809843da211f290a0946d351f6eaeba`: 61 PASS,
24 FAIL, 1 opt-in benchmark SKIP, 0 TIMEOUT (26/43 complete test files). The
R069 `TestFunctionRunList*` selectors pass in this run. Remaining failures are
clustered around function/step limits and large-response failure projection,
retry/finalization attempt spans, direct parallel/wait handling, non-SDK error
classification, and the strict event-timestamp-before-run-ULID check. The
`TestFunctionSteps` trace fields pass through wait-step output; its remaining
failure is the trigger timestamp comparison, where the stored event timestamp
and run ULID timestamp were both 1798420272533 ms in this fixture. This release
run predates the follow-up no-retry error mapping and Runtime's current attempt
trace changes. Keep the 2026-12-27 43 PASS / 42 FAIL / 1 SKIP artifact as
historical evidence only; it used an unidentified worker mode and predates
R067/R046.

Remaining gates with focused evidence:

- R024's reset route is a tested Go-compatible no-op for externally managed
  SQLite and Valkey, but complete pause/cancel and endpoint parity remains
  open.
- R068 legacy `functionRun` history, cancel and rerun resolvers remain absent.
- R069's GraphQL query slice is committed and its focused selectors pass, but
  trace-attempt readback remains incomplete: full direct tests still fail on
  retry/Finalization groups and `TestFunctionSteps`' trigger timestamp
  comparison. The legacy R068 resolver remains separate and open.
- R112, R113 and R115 remain open; the saved full run still has these failures,
  and R112's 15-second cancellation gate remains sensitive to serial terminal
  work.
- R114 is isolated to the valid empty `SDKStep.ID` described in the backlog.
  The current release `--direct-worker` selector is still 0/1; the SDK stream
  response decoder has not been exercised by that test yet.
- R118's report is useful only for the archived snapshot and fixed 16-run
  workload. A parity-validated current release needs a matched rerun before
  those numbers can describe the direct session.

## 2026-12-28: direct cancellation fences implemented; acceptance test remains

Commit `4fa940c5f` adds direct-only mutation markers for pause, run-state,
idempotency and queue domains. A consumed SQLite cancel pause is the durable
intent. `direct_fence::ensure_consumed_cancel_fenced` validates the retained
schedule owner, source witness, tenant, event and active run status, then
installs pause, run-state/idempotency and queue-wake markers in that order.
Direct-mode Lua variants check their local marker atomically with the mutation;
the Go-shared scripts remain unchanged. Startup and dispatcher recovery replay
partial marker installation, and the direct terminal finalizer requires all
markers before projecting cancellation.

The focused source coverage includes partial-marker and expired-marker replay,
startup recovery before a schedule witness exists, wrong-tenant/witness
rejection, cancellation of a held SDK request, and pre-start terminal
projection/replay. The Go cancellation selectors still need to be rerun on a
release after the current fence and trace changes.

Two acceptance items remain. First, add a deterministic interleaving test that
commits the SQL cancel pause after the worker's last pre-response check but
before its first executor mutation, then verifies post-marker writes, invoke
publication and queue successors are fenced and terminal replay is idempotent.
Second, the direct invoke publisher's `BEGIN IMMEDIATE` transaction must reject
an already-consumed cancellation pause as well as an inactive owner before it
inserts an event or child schedule; a source review found that predicate
missing, and the fix/test are assigned to the Worker slice. These are distinct
from crash recovery of an already-installed marker sequence.

## 2026-12-28: frozen direct full suite

Ran the full strict Go e2e selector against the frozen release binary
`05f95d3681e4e1247878538885868e15ad5bb8d6aaa3fa4521947f99b964e3fc` with
`--direct-worker`. Result: 77 passed, 8 failed, 1 skipped, 0 timed out; 35 of
43 test files passed. Full per-test results and logs are under
`rust/target/go_e2e/frozen-05f95d36-full-20261228/`.

The eight failures were `TestFunctionSteps`, `TestWorkerConcurrency`,
`TestEndToEnd`, `TestStepInfer`, `TestParallelDisabledOptimization`,
`TestRealtime`, `TestSingletonCancelMode`, and
`TestStartTimeoutEagerCancellation`. `TestFunctionSteps` failed only because
the defaulted trigger timestamp equaled its run ULID timestamp; Go stamps the
event at receive time and creates the run ID later in the asynchronous
executor. The Rust intake currently reused one millisecond value for both.
The separate scheduling-clock fix is in progress: read once before SQL, wait
outside the transaction only for a defaulted timestamp tie, and reuse that
time across fan-out. Explicit timestamps remain unchanged.

The two Connect tests and `TestRealtime` received 404s from the not-yet-wired
Connect gateway. `TestSingletonCancelMode` logged cancellation requests but
then repeatedly reported `direct schedule cancellation terminalization
failed`; `TestStartTimeoutEagerCancellation` logged each start cancellation
and a held item due now, but the test still observed zero completed runs.
Those cancellation failures need a focused rerun after the terminalization
diagnostic is narrowed. The remaining `TestStepInfer` and
`TestParallelDisabledOptimization` failures are captured in the same run
directory for separate follow-up.

The timing fix is now implemented and its Rust tests pass: `intake::tests`
17/17 and `inbound::tests` 8/8. A first broad intake run exposed a
future-dated direct-invoke fixture (`receipt_at_ms = 1_800_000_000_123`); the
initial wait loop would have waited for wall time to pass that value. The
final helper waits only when a defaulted event timestamp exactly ties the
separate scheduling-clock read, caps the wait at five 1 ms ticks, and returns
the actual clock reading without future-dating IDs. The previously hung
direct-invoke tests then passed. A focused `TestFunctionSteps` rerun on a
binary built from the changed source is still pending.

## 2026-12-28: dev Realtime HTTP and WebSocket slice

Added dev-only `/v1/realtime/token`, `/v1/realtime/connect`, and
`/v1/realtime/publish`. Token claims use the Go dev issuer, fixed dev identity,
HS256 secret, one-minute expiry, and server-overwritten environment IDs.
Publishing accepts a valid publish JWT or the configured service signing key;
subscription-only JWTs are rejected. Published bodies are capped at Go's
512 KiB prefix and valid JSON remains raw while text is JSON-encoded. The
in-process development hub bounds each subscriber queue to 64 messages and
removes disconnected or slow sockets.

Focused Rust Realtime tests passed 8/8, including token expiry/auth, dynamic
subscribe/unsubscribe, bounded queues, exact 512 KiB body-prefix truncation,
and a real HTTP publish-to-WebSocket delivery followed by disconnect cleanup.
Slow subscribers receive a close signal and idle sockets send Go's 15-second
keepalive ping. Go currently retries a slow write rather than closing it, so
the Rust queue-full close (1013) is a deliberate stronger cleanup behavior.
Go `TestRealtime` passed 1/1 against the latest release SHA
`8fc2d6b4820dcc10862c77df00c5e2991e0d7a6abdf94c9336e08651b358ab0f`; the
artifact is `rust/target/go_e2e/realtime-release-8fc2d6b4-20261228/`. The dev
hub is still process-local: cross-process Redis broadcast, SSE, and
`/realtime/publish/tee` remain outside this slice.

## 2026-12-28: dev Connect worker routing and debug gRPC

The dev service now routes `ws://connect` direct SDK requests through the
Connect worker registry and durable response buffer. Go-compatible response
handling accepts omitted `account_id` and `run_id` on successful `SDKResponse`
messages, rejects nonempty identity mismatches, and sends an empty JSON object
for `system_trace_ctx` when no propagation fields exist. A missing READY worker
returns a no-attempt `Retry::Always` with a bounded 2-second fallback; trace
readback stays queued until a later dispatch starts.

The dev-only gRPC `GetAppSemaphoreLevel` serves Go's debug proto contract on
port 7777 and reads capacity plus active reservations from the synced Connect
worker registry. It starts only when `DEBUG` is set; the e2e harness exposes an
explicit `--debug-api` option that sets this only on the Rust test server.

On release binary
`8fc2d6b4820dcc10862c77df00c5e2991e0d7a6abdf94c9336e08651b358ab0f`, the
strict direct-worker Go selectors passed: `TestEndToEnd` (9.04s),
`TestWorkerConcurrency` (21.31s), and `TestRealtime` (1/1). The semaphore
capacity/usage/remaining assertions passed, the no-worker run stayed queued
until a worker reconnected, and all three concurrency-limited runs completed.
Focused Rust Connect API tests passed 10/10, gateway tests 11/11, and the
queued-to-running trace transition test passed 1/1. The full direct-worker
integration target passed 15/15.

## 2026-12-28: R068 legacy FunctionRun readback

Commit `ef974af64` adds signed legacy `functionRun` event, batch and history
readback. `FunctionRun.eventID` and `cron` are loaded from `function_runs`;
`event`/`events` use received time and omit `externalID`/`raw` as the Go
resolver does; batch lookup preserves Go's unordered `IN` query and skips
malformed stored IDs; `batchCreatedAt` comes from the batch ULID. History rows
are ordered by `created_at ASC`, their typed JSON children are decoded with Go
field names, and history output lookup distinguishes missing/SQL-NULL rows,
JSON null, malformed JSON and a non-string output. The SDL keeps Go's enum list
while the output wrapper preserves Go's emitted `StepInvoking` and
`FunctionSkipped` strings, which the Go SDL itself omits.

Signed `/v0/gql` integration tests passed 6/6 and the SDL comparison passed
1/1. The Go `TestRealtime` gate remains green on release SHA
`8fc2d6b4820dcc10862c77df00c5e2991e0d7a6abdf94c9336e08651b358ab0f` at
`rust/target/go_e2e/realtime-release-8fc2d6b4-20261228/results.tsv`.

**Still open:** the readback fixture seeds history; Rust has no production
`INSERT INTO history` or lifecycle history driver yet. Commit `26b89699a`
adds native schema v24 and a typed transactional store with one stable history
ULID per operation key, exact tenant/fact replay validation, and Go-compatible
timestamp/JSON serialization. Its focused store tests passed 5/5 and migration
tests passed 16/16. Go's dev server registers `history.NewLifecycleListener`
with `base_cqrs.NewHistoryDriver`, whose `Write` inserts typed rows, so returning
empty history for a live Rust run is still not parity. The next slice is wiring
the store to run scheduling, starts, generated child scheduling and terminal
transitions, followed by a real signed service-run-to-GraphQL history gate.
R066 app mutations and invocation, signed `cancelRun`, and source-bound rerun
resolvers are now implemented in later slices. Remaining GraphQL work is the
other application API parity and cutover checks, not these resolver families.

The broader migration remains partial: account/function-run concurrency and
step throttle plus cross-process constraint state; defers and remaining
lifecycle events; CEL semantic gaps; remaining GraphQL/REST API parity;
Postgres/throughput; process-local Realtime, SSE/tee, Durable Endpoints and
complete observability; CLI/release/cutover. The direct-worker path remains
opt-in, so this readback commit does not claim the default service has moved
off the journaled path.

## 2026-12-28: dev Connect worker connection history

The dev Connect registry now writes one `worker_connections` row per synced
app for CONNECTED, READY, DRAINING, DISCONNECTING and DISCONNECTED transitions.
Rows use the existing baseline schema; no migration is required. Each status
write updates all of a socket's app rows in one SQLite transaction. Readback is
scoped by both account and workspace, and signed GraphQL worker connection
queries use the fixed dev account/workspace. Nullable `app_id` values remain
GraphQL null for both `appID` and `app`.

This history is local to the dev service's SQLite database and the single
process-local gateway registry. Connections with no synced apps produce no
per-app rows. History writes are best effort and logged on failure, so an
SQLite error can leave the last persisted status behind the live socket; the
write does not close an otherwise healthy worker connection. Tests passed for
durable readback/account isolation, the real WebSocket lifecycle, signed route
readback, and nullable app IDs; the full GraphQL integration target passed
13/13.

## 2026-12-28: cancellation recovery and full direct-worker suite

Commit `984bb18fa` adds the transactional consumed-cancel guard for direct
invoke publication and the shared scheduling-time value. Commit `6b409e4c3`
adds unstarted cancellation fence installation and receipt replay. The
no-preinstalled-marker `AfterReceiptWrite` replay regression passed 1/1, and
the direct invoke cancellation guard tests passed 5/5.

The release binary at
`rust/target/release/inngest` has SHA-256
`a7d789d9824fa042534b48f2646e25cc175e861ea8c8da98e74af5c27138800c`. The
strict Go harness ran with `--direct-worker --debug-api --strict` against a
copied frozen binary. `TestSingletonCancelMode` passed 1/1 in
`rust/target/go_e2e/worker-singleton-20261228-01/`. The full suite passed 85,
skipped 1, failed 0, and timed out 0 across 43/43 files in
`rust/target/go_e2e/worker-full-20261228-01/`. Both
`TestStartTimeoutEagerCancellation` and `TestFinishTimeoutEagerCancellation`
passed in that full run.

## 2026-12-28: R118 direct-worker comparison

The R118 runner now accepts `--direct-worker` for the Rust service and an
optional `--cpuset-cpus` applied equally to the service, Valkey and SDK-client
containers. The primary matched matrix used the prior workload: 16 measured
runs per trial, three Go/Rust pairs, eight workers, four senders, the same
`inngest-r118-v1` seed, and two validated warmups per trial. Each container
kept the prior 2 CPU / 2 GiB limits; all containers used CPUs
`1,3,4,7,9,13,14,15` for this run.

The comparison artifact is
`rust/target/r118/direct-release-20261228-16x8/comparison.json`. It used the
frozen release SHA
`a7d789d9824fa042534b48f2646e25cc175e861ea8c8da98e74af5c27138800c` from
source revision `4f2eb28e63c94d2d1ca18e4208229a06ba1cb8bd`. All three trials
matched completed runs, step counts, output digests and SDK request counts;
there were no errors, SDK errors or retries.

Median trial wall time was 182.7 ms for Go and 794.4 ms for direct Rust. Median
per-run p50/p95 were 115.7/181.5 ms for Go and 486.1/725.4 ms for Rust. Median
throughput was 87.6 versus 20.1 runs/s. Median peak service RSS was 114.7 MB
for Go and 39.2 MB for Rust. The archived Rust 16-run / three-repeat artifact
`rust/target/r118-post-boundary-release-20261227/comparison.json` measured
3,054.7 ms median trial wall and 5.24 runs/s, but did not pin CPU sets, so that
historical comparison is indicative rather than a strict affinity-matched
delta.

Runtime held project builds/tests during the 10:11–10:12 UTC comparison. At
10:11:12 UTC the host load average was 7.94 on 32 logical CPUs; a five-second
`mpstat` sample shortly before the run showed 83.2% average host idle and
89.4% average idle across the selected CPUs. The matrix is one matched
comparison with container quotas and an 8-core cpuset, not a general
performance claim; external host activity remains outside the runner's
control.

## 2026-12-28: R118 direct schedule wake A/B

A same-source archive A/B compared the 200 ms fallback poll with an isolated
post-commit wake hint. Both matrices used three 16-run/one-step trials, eight
workers, four senders, two validated warmups, matching 2 CPU / 2 GiB limits,
and the same 8-core cpuset. Rust baseline source was `ea42679c7afc`; wake was
that archive plus an uncommitted patch with SHA
`6ff6bfb966e9e438f093369bce1db5a47790679631d06e8a1951dfc1ee524931`.

Median Rust wall time was 522.3 ms baseline vs 486.0 ms wake, and throughput
was 30.6 vs 32.9 runs/s. The three Rust trial walls were 479.6/847.8/522.3 ms
baseline and 443.5/486.0/1638.0 ms wake. Go control medians also moved from
211.9 to 198.9 ms. All trials completed 16 runs/steps and 32 SDK calls with no
errors or retries, but the high variance and unexplained wake outlier do not
isolate a stable throughput effect.

A separate 20-second idle sample measured 0.0080 vs 0.0085 mean service CPU
cores and 31.85 vs 32.38 MiB RSS. The host had 32 logical CPUs; 1-minute load
was 5.45–6.63 during the samples, and selected-core idle varied by window. The
throughput trials themselves had no host load snapshot. Results are directional
only and make no performance claim. Sanitized per-trial metrics and exact
binary hashes are in
`references/r118-direct-wake-ab-2026-12-28.json`, with the summary in the
adjacent Markdown file.

## 2026-12-28: R107/R109 Rust package and CI baseline

Added `rust/scripts/release/package-rust.sh` for the six GoReleaser OS/arch
name combinations, deterministic tar/zip contents (`inngest` and `LICENSE.md`),
SHA-256 manifests, and `VERSION-HASH` CLI stamping. Two local previews were
built from source revision `e7620af`: the amd64 GNU archive
`inngest_0.1.0-snapshot_linux_amd64.tar.gz` (SHA-256
`495ab3c044787bf74a6db84e85afd70bcf69f04a2c987f66c3055b54fbebae11`) and the
ARM64 GNU archive `inngest_0.1.0-snapshot_linux_arm64.tar.gz` (SHA-256
`515188df4c26fbd1ab342fcdbf6ac915356a53ec36e867fac3cda593e811ae87`). Both
checksums verified. The extracted host binary reported
`0.1.0-snapshot-e7620af` via both version commands and passed
`m1_live_smoke.py`: health 200, ready before and after restart, registration
readback after restart, unknown event key 401, and unchanged database counts.
The cross-built ARM artifact is an AArch64 ELF; its required glibc symbol
versions top out at 2.17. Native ARM execution and macOS/Windows package builds
remain to be checked on their corresponding hosted runners/toolchains.

Added `rust/scripts/ci/build-valkey.sh`, pinning Valkey 8.0.11 to commit
`4bf1df6441949d70b38e748ffe39daaca9f6f89c`, plus `.github/workflows/rust.yml`
for fmt, strict all-target/all-feature Clippy, serialized workspace tests,
host package/live health smoke, and both standard and direct-worker TypeScript
SDK e2e runs. `.github/workflows/rust-package-preview.yml` is workflow-dispatch
only; it builds amd64 and ARM64 Linux packages and uploads seven-day workflow
artifacts without creating public releases or publishing images. Rust is pinned
to 1.94.0, GitHub actions use full commit SHAs, and Ubuntu 22.04 protobuf
compiler package versions are pinned by architecture. `actionlint` 1.7.12
passed on both new workflows, and both shell scripts passed `bash -n`.

R107's host and one-cross-target acceptance evidence is complete. R109 has
workflow/static-validation evidence; keep it open until the workflow's full
Rust test and SDK gates have run against this source snapshot. Darwin and
Windows archives are implemented in the packager but not part of this Linux
preview matrix; they require matching link toolchains as noted in the release
README.

The Rust format check passes on the current shared tree. Runtime also reports
that strict all-target/all-feature workspace Clippy passed; the serialized
native-step-state package test is running before the remaining CI test/e2e
checks. Timezone lookup comes from the compiled `chrono-tz` database, so no
runtime tzdata file is required.

## 2026-12-28: embedded dev UI for Rust dev and self-hosted start

Rust now embeds the generated `pkg/devserver/static/client` tree and serves
real assets, the shell, and extensionless SPA routes for both `dev` and
self-hosted `start`. Dotted missing files return 404, traversal paths are
rejected, hashed `assets/` get immutable caching, and the shell is no-store.
`--no-ui` disables the playground, GraphQL route, and static fallback while
leaving signed APIs protected.

`make build-ui` runs before Rust CI checks and package previews. The package
script builds it by default (or accepts the CI prebuilt marker after verifying
`_shell.html`); only client assets are embedded, not the TanStack server
bundle. The actual built-asset router/no-UI tests passed 3/3 and CLI parsing
passed 7/7. The release package script succeeded, its checksum verified, and
the archive contained only `LICENSE.md` and the executable.

## 2026-12-29: direct defer lifecycle and child linkage

Direct SDK responses now persist DeferAdd/DeferAbort state before processing
the response disposition. Replay requests carry the run's persisted defer map;
terminal finalization turns only after-run entries into deterministic
`inngest/deferred.schedule` events and matches/schedules them inside the same
SQLite terminal transaction. The terminal receipt contains the generated event
bytes, and replay reuses the same receipt without duplicate event or child
outbox rows. Parent defer spans retain their Go-compatible `after_run` state
and record the scheduled child run ID.

The child run root derives its `defer.parent_run_ids` and
`defer.parent_fn_slug` attributes from validated InternalSourceV2 event
metadata, sets `spans.is_deferred`, and returns the parent through GraphQL
`run.deferredFrom`. Public V1 event metadata is not accepted as defer ancestry.
InternalSourceV2 currently carries a single generated event, so batched
deferred events with multiple parents are unsupported; supporting them needs a
versioned internal source with per-event validated provenance.

Focused evidence on the current source: terminal matcher + child linkage 1/1,
terminal codec 17/17, migration application/idempotence 1/1, finalizer receipt
replay 1/1, signed SDK-to-child scheduling/replay plus GraphQL deferredFrom
readback 1/1, public-batch metadata rejection 1/1, and defer add/abort/replay
trace projection 1/1.

## 2026-12-29: automatic fresh-store worker mode and compatibility gates

No-flag `dev` and `start` now resolve worker mode under the SQLite immediate
ownership transaction. Empty migrated stores install the durable direct marker
and start direct; marked stores restart direct. Existing unmarked application
or workflow data, including drained Go-only history, remains on legacy until an
operator explicitly requests direct mode. The read-only inspector reports the
marker, leases, active runs, pending legacy assignments, and operator action.
See [Rust worker mode](../../../../docs/RUST_WORKER_MODE.md) for classification
and rollback steps.

The focused runtime queue suite passed 13/13, including the two-second
future-item boundary, bounded cancellation-woken callbacks, and claim-feedback
ordering. The source-bound two-parent deferred batch selector passed 1/1 at its
original 20-second deadline. Full serial `service_dispatch` passed 85/85 on the
preceding frozen snapshot. A clean isolated release binary passed the default
Go suite (86 PASS, 0 FAIL, 1 SKIP, 0 TIMEOUT; 44/44 full test files) and the
TypeScript SDK E2E suite (RESULT PASS). The Go run included the oversized
response base/retry cases and streaming. It also checked automatic direct
selection/restart for empty stores, legacy downgrade refusal, and start auth
before and after restart.

Tested binary SHA-256:
`986053e1cea8267160f77281e8be37cbbd91e07f5c1c8a77e9a2c94398100951`
(isolated release target at
`/tmp/inngest-rust-core-01-clean-release/release/inngest`). The binary was
built before the later `5a17e1679` commit and from a dirty shared source tree.
No archive of that exact source tree was captured at build time, so the binary
fingerprint is verified but the source snapshot is not reproducible from the
current Git tree alone. The older reset archive remains
`rust-core/archive-pre-reset-20261030` and
`~/.cache/rust-core-archive/uncommitted-20261030.tar.zst`; it does not contain
this December implementation.

The retry timing seam is restricted to service test harnesses: the default
backoff divisor is 1, which preserves Go's backoff table and jitter. No CLI or
environment option exposes the divisor; the test harness may use a larger
divisor for bounded retry regressions. A valid Retry-After value is never
scaled by this seam. Production runs in the Go/TypeScript gates used the
default divisor and original deadlines.

## 2026-12-29: offline transition startup safeguard review fixes

Explicit `--direct-worker` startup now applies Auto's application/workflow
data classification in the immediate SQLite ownership transaction. Populated
unmarked stores stay legacy under Auto and refuse direct startup even after
work drains; active legacy lease/run/schedule checks remain in force. The
inspector reports the offline transition blocker, and CLI help and rollout
docs direct operators to `inngest store transition`.

The transition keeps the reviewed apply path: a no-clobber Unix backup created
with mode `0600`, online-backup verification, backup-file sync, parent-directory
sync, then the direct marker. A directory-sync error or unsupported platform
aborts before marker installation and returns the verified backup path. TempDir
coverage verifies permissions, refusal without marker or lease mutation, and
offline transition followed by direct restart; the earlier blocker and
serialization proofs remain.

Validation used an export of `HEAD` plus only the offline transition source,
manifest/lock, docs, lifecycle, plan, and status files, with Rust 1.94.0 and
`flock /tmp/inngest-rust-core-01-cargo.lock`: `store_mode` filter 11/11,
`lifecycle::tests::` 28/28, `cli::tests::` 11/11, and `cargo fmt --all -- --check`
passed. The repository plan checker still reports its unrelated preexisting
invalid status `Implemented — pending staging review` in
`run-ai-debugging.md`.

## 2026-12-29: offline transition ledger and backup preflight review fixes

The transition now reads the Goose ledger in row order and uses the same
effective per-version state as startup migration validation. It rejects
invalid/future entries, missing applied versions, a missing initial version,
and a non-current ledger without applying migrations. Backup preflight now
requires the main path and its `-wal`, `-shm`, and `-journal` siblings to be
absent; dangling symlinks count as existing paths and metadata errors fail
closed. Apply builds and verifies the backup in a private staging directory,
publishes it with no-clobber semantics, and cleans only known staging files;
cleanup errors and unexpected staging entries are reported.

TempDir regressions cover a missing Goose version with intact schema in both
dry-run and apply, each preexisting backup sidecar in both modes, a dangling
sidecar symlink, and unexpected staging-file preservation. Validation used an
isolated alternate Git index rooted at `HEAD` with only the offline transition
files exported (excluding the concurrent `migrations.rs` and
`compact_terminal_evidence.rs` edits): `cargo +1.94.0 fmt --all -- --check`
passed; `store_mode` passed 15/15, `lifecycle` passed 33/33 matching tests, and
`cli` passed 18/18 matching tests. All Cargo test runs used
`flock /tmp/inngest-rust-core-01-cargo.lock` with `--locked --offline`, and the
exported index passed `git diff --cached --check`.

## 2026-12-29: offline transition source/backup path overlap fix

Backup preflight now compares the canonical source database and its `-wal`,
`-shm`, and `-journal` artifact paths against the canonical destination and its
sidecars before opening SQLite. It rejects overlaps even when the source
sidecar is absent, preventing a DELETE-mode marker commit from consuming a
backup published at the source's rollback-journal path. TempDir regressions
cover all three absent source sidecars in both dry-run and apply, verify the
source bytes and absent direct marker remain unchanged, and cover symlinked
source and parent aliases. The successful apply test asserts SQLite is in
DELETE mode and verifies the distinct backup survives marker commit.

Validation used an isolated Git index rooted at `HEAD` with only offline
transition files exported, excluding the concurrent `migrations.rs` and
`compact_terminal_evidence.rs` edits. `cargo +1.94.0 fmt --all -- --check`
passed; `store_mode` passed 17/17, `lifecycle` passed 28/28 matching tests, and
`cli` passed 11/11 matching tests. All Cargo runs used
`flock /tmp/inngest-rust-core-01-cargo.lock` with `--locked --offline`, and the
isolated index passed `git diff --cached --check`.

## 2026-12-29: inactive compact terminal V32 reader

Added the inactive V32 compact receipt reader and regression coverage for
retained match decisions, scheduled children, batch membership, held decisions,
and durable-row tampering. V31's no-match reader behavior is unchanged. Terminal
provenance retains the 22-event bound and `u8` generated index. V32 remains
inactive pending its SQL migration and writer integration.

Validation used the exact combined candidate exported from an alternate Git
index: `cargo +1.94.0 fmt --all -- --check` passed, the `compact_terminal_evidence`
filter passed 16/16, and `migrations::tests` passed 17/17. Both Cargo runs used
`flock /tmp/inngest-rust-core-01-cargo.lock` with `--locked --offline`; the
candidate index passed `git diff --cached --check`.

## 2026-12-29: inactive compact terminal V32 SQL draft

Added the V32 SQL reader/insert seal as an unregistered migration draft and
included its SQL regression module only under `cfg(test)`. The focused
`compact_terminal_evidence` filter covers 24 reader and SQL tests. V32 remains
inactive. Mixed V1/V2 V4 sibling replay and child provenance coverage are now
recorded below; activation still requires the V2 writer and proof that replay
does not rematch registrations.

## 2026-12-29: inactive version-aware V2 member lookup

Added opt-in, read-only `internal_source::load_source_versioned` for V2
internal singles and V4 batch envelopes. It validates canonical bytes, child
outbox and witness binding, V32 parent source and receipt, and the selected
generated-row commitment. Every V2 batch member is rechecked even when its
compact parent is already cached; coverage rejects second-member provenance
tampering after cache population for held and started-and-held batches. Tests
also cover a single V2 child at generated index 256 and a V4 child with a V2
member. Positive replay coverage for a mixed V1/V2 V4 batch remains pending.
The legacy loader, dispatch path, and writer remain unchanged; this does not
activate V32 or select the new loader in production.

## 2026-12-29: direct singleton cancellation fairness

The direct schedule lane finalizes one exact, source-bound consumed
cancellation at a time. Remaining cancellations rank behind ordinary due work
in the single-claim lane. The predicate binds the consumed pause and immutable
schedule source to the same run, function, account, and workspace. Regression
coverage checks the one-item fairness boundary, each identity mismatch, owner
precedence and safe legacy adoption, plus the existing-start `NotCancelled`
handoff in both the finalizer and direct schedule consumer. Its unique-source
integration fixture aligns source timestamps with the generated run ULID so
the schedule remains valid across Valkey/host clock skew.

The strict Go SDK `TestSingletonCancelMode` source and its original 10-second
sleep and 15-second deadline were unchanged (source SHA-256
`c14d21f695db2e4824d16b60a610d2c69cc0a8598576ae00f9488517a07de6e4`). The
default Auto worker mode passed all 10 serial `--strict --debug-api --only
TestSingletonCancelMode` runs with no deadline override. Test-reported elapsed
times were 10.55–10.75 seconds; each run logged 49 cancellation requests, and
the unchanged assertions verified one successful function completion and at
least one cancellation. The captured logs do not include the survivor's worker
start timestamp, so they do not establish that timestamp. See
`/tmp/inngest-singleton-fairness-validation.ohXgaf/VALIDATION.md` for the
per-run evidence.

Focused validation on the isolated index candidate passed:
`cargo +1.94.0 fmt --all -- --check`, `schedule_store` 15/15,
`--test direct_schedule` 11/11, and the finalizer
`not_cancelled_hands_an_existing_start_back_to_schedule_dispatch` test 1/1.
Cargo used Rust 1.94.0, `--locked --offline`, the configured Valkey binary,
and `/tmp/inngest-rust-core-01-cargo.lock`. The service build reports the
existing unused imports `TerminalProvenanceV2` and `VersionedScheduleSource`
in `compact_terminal_evidence.rs`.

## 2026-12-29: cancellation-race regression progress

The approved test-only update to `cancellation_racing_a_released_sdk_response_has_one_terminal_result` records the held run-index item ID and lease, then requires the observed terminal response to coincide with an empty run index before the existing 15-second deadline. Timeout diagnostics retain the last HTTP response and include a bounded queue timing read. The focused Rust 1.94.0 offline run passed 1/1 using the configured Valkey 8.0.11 binary and shared Cargo lock. An isolated alternate-index export then passed `cargo +1.94.0 fmt --all -- --check`, `git diff --cached --check`, and five serial runs of the focused test (1/1 each, `--test-threads=1`), all with `--locked --offline` and the configured Valkey binary. The existing unused imports and dead-code warnings in `compact_terminal_evidence.rs` and `internal_source.rs` remain. The test's 15-second terminal deadline is unchanged.

## 2026-12-29: inactive version-aware batch append and take

`append_with_member_versioned` and its generic append/take helpers can store
and read `InternalBatchMemberVersioned`, including V1/V2 provenance and mixed
public/generated members in append order. Coverage includes generated index
256, provenance decode failure during overflow, and retaining the incoming
item when an older batch starts on size overflow. The legacy V1 entry point
and timeout scheduler still use V1. The versioned helper is opt-in and unused
in production; versioned batch scheduling remains pending.

## 2026-12-29: inactive compact terminal V32 provenance, metadata, and batch proofs

Integrated the approved V32 SQL seal and generated-event shape validation. The
seal binds each generated lifecycle/deferred event to its exact event row and
rejects an unproduced event version. Single and V4 scheduled-child checks bind
the current generated member to its event JSON and V2 provenance. Batch checks
cover the primary schedule event, unique primary and sibling IDs, mixed V1/V2
sibling provenance, and per-member generated indexes. Started-and-held receipts
require a distinct prior scheduled batch and run; held batch metadata must match
the generated event's `id`, `name`, `data`, `ts`, optional resolved
`meta.sessions`, and the producer-added empty `user`, with no fabricated `v`.
Producer regressions confirm lifecycle/deferred event version is not inherited
from input events and only resolved deferred sessions are emitted.

V32 remains inactive: the SQL file is still an unregistered migration draft,
the legacy dispatch parser/writer and production source loader are unchanged,
and V31 remains the latest registered/applied migration. Validation used an
isolated alternate-index export rooted at `HEAD`.
`cargo +1.94.0 fmt --all -- --check` passed. Cargo tests ran from `rust/` with `--locked --offline`,
`NATIVE_SCHEDULE_VALKEY=/home/ashutosh/.cache/valkey-8.0.11/source/src/valkey-server`,
and `flock /tmp/inngest-rust-core-01-cargo.lock`:

- `cargo +1.94.0 test --locked --offline -p inngest-service --lib compact_terminal -- --test-threads=1`: 52/52, including the deferred-event producer check.
- `cargo +1.94.0 test --locked --offline -p inngest-service --lib migrations::tests -- --test-threads=1`: 17/17.
- `cargo +1.94.0 test --locked --offline -p native-step-state --test compact_projection compact_projection_rejects_an_unproduced_deferred_event_version -- --test-threads=1`: 1/1.
- `cargo +1.94.0 test --locked --offline -p native-step-state --test terminal_codec generated_lifecycle_events_omit_the_input_event_version -- --test-threads=1`: 1/1.

The isolated index passed `git diff --cached --check`.

## 2026-12-29: batch rollback and versioned provenance review gaps

Added regression coverage that rejects unknown fields on versioned batch
members and nested provenance. Added a max-size append case where a malformed
existing member fails decode after the incoming row is inserted, then verifies
rollback restores the original batch byte count and item rows. Production
batch behavior is unchanged.

## 2026-12-29: inactive version-aware schedule apply seam

Added a versioned prepared-witness identity accessor and an apply entry point
that sends the exact witness bytes, digest, and key lists through the existing
schedule Lua operation. Tests cover legacy/versioned public witness identity,
versioned source loading, and idempotent Valkey apply. The service has no active
routing to this seam. The V4 schedule Lua `PREFLIGHT` behavior remains; this
change does not make V4 apply active.

## 2026-12-29: test-only direct admission priority handoff

Added an opt-in test protocol and Valkey regression coverage for registered
priority waiter handoff, bounded scan resumption, changed multi-bucket plans,
step capacity, and stale reservations. The protocol is enabled only by test
helpers; production admission does not select it. The direct-admission priority
race remains unresolved, and a mixed-worker rollout fence is required before
any production activation.

## 2026-12-29: inactive versioned outbox preparation

Added an opt-in version-aware outbox preparer that persists and revalidates the
stored witness, checks canonical source and tenant bindings, validates V2
internal-source evidence, and returns no witness after a lost claim. The active
legacy dispatcher and writer remain unchanged. Unit coverage includes generated
index 256 retrying the exact stored witness bytes, claim loss, source and tenant
mismatch, and mixed V1/V2 V4 sibling replay. Versioned end-to-end replay remains
pending.

Validation uses the exact staged candidate exported from an alternate Git index
rooted at `HEAD`; `git diff --cached --check` and
`cargo +1.94.0 fmt --all -- --check` pass. From that export's `rust/` directory,
`cargo +1.94.0 test --locked --offline -p inngest-service --lib
inactive_versioned_outbox_preparation -- --test-threads=1` passes 3/3, and
`cargo +1.94.0 test --locked --offline -p inngest-service --lib
inactive_versioned_lookup_replays -- --test-threads=1` passes 3/3. These tests
exercise `schedule_dispatch::prepare_claim_versioned`. Both commands use
`NATIVE_SCHEDULE_VALKEY=/home/ashutosh/.cache/valkey-8.0.11/source/src/valkey-server`
and `flock /tmp/inngest-rust-core-01-cargo.lock`.

## 2026-12-29: inactive versioned direct schedule inputs

Added a dormant direct-input builder for canonical versioned schedule sources
and prepared witnesses. It checks the source and witness digests and their run
binding, then builds state and the initial start item with the full ordered
internal event IDs. Coverage includes V2 generated index 256, mixed V1/V2 V4
ordering and batch identity, tampering, and equivalence with the legacy V1
builder. The active direct consumer remains on its legacy builder; versioned
end-to-end replay remains pending.

Validation uses the exact staged candidate exported from an alternate Git index
rooted at `HEAD`; `git diff --cached --check` and
`cargo +1.94.0 fmt --all -- --check` pass. From that export's `rust/` directory,
`cargo +1.94.0 test --locked --offline -p inngest-service --lib
direct_schedule -- --test-threads=1` passes 4/4, and
`cargo +1.94.0 test --locked --offline -p inngest-service --test direct_schedule
-- --test-threads=1` passes 11/11. Both commands use
`NATIVE_SCHEDULE_VALKEY=/home/ashutosh/.cache/valkey-8.0.11/source/src/valkey-server`
and `flock /tmp/inngest-rust-core-01-cargo.lock`.

## 2026-12-29: inactive single-pass compact terminal matcher

Added an event-major V2 matcher seam that pulls one validated terminal event,
persists its row and links, then records its ordered function decisions before
pulling the next event. The matching registry inventory and generated-event ×
registration matrix are bounded up front. The V2 path remains inactive and
does not replace the V1 matcher. It records skip and existing-reservation
dedup decisions; a selected outcome requiring an unsupported child or batch
schedule returns an error and rolls the entire savepoint back. V2 evidence
sealing and persistence remain pending.

## 2026-12-29: inactive compact terminal V2 constructor

Added an opt-in constructor for canonical V2 terminal receipts from an
authenticated schedule binding, lifecycle IDs, and compact deferred rows. It
derives lifecycle positions from the bound input batch, validates shared
external-ID uniqueness and generated-event limits, and checks the full nested
operation wire budget. The constructor and version-aware reader remain
unselected by service routing; V31 remains the latest registered migration.

## 2026-12-30: compact terminal intent and service regression fixtures

Native queue handling now prepares compact V2 terminal intents under the
current owner, preserves the exact nested receipt bytes, and validates V2
projection bindings during catalog recovery. The service regression fixtures
now assert Go-compatible integer JSON bytes, model the topology checks before a
stalled startup probe, and include `is_deferred` in the pause test schema. These
fixture updates do not change service routing or register a schema migration.

## 2026-12-30: native step-state clippy cleanup

Grouped compact projection constructor inputs in `CompactProjectionV2Input`
and defer save inputs in `SaveDeferPayload`, and boxed the V3 rerun source
variant. Updated service and test call sites, including the compact terminal
matcher test helper. These changes do not activate V32 routing or register a
migration.

Validation used an alternate-index export rooted at `8c24b0a9b3d5804636cdc178bbaa3b00d95eb50f`,
including the compact SQL fixture indentation correction. `git diff --cached
--check` and `cargo +1.94.0 fmt --all -- --check` passed. The full workspace
check with all targets and features passed with two existing `inngest-service`
warnings: unused `TerminalProvenanceV2` / `VersionedScheduleSource` imports and
dead `valid_batch_started_and_held`. Strict Clippy passed for
`native-step-state` with all targets/features and `-D warnings`. The full
`native-step-state` test run passed all 224 tests with one test thread.

## 2026-12-30: direct admission priority handoff candidate

Integrated the approved direct-admission and function-concurrency priority
handoff changes, including bounded waiter scan resumption and queue wake support.
The production default remains on the legacy admission path; the new protocol is
opted into by test helpers only. Any production cutover requires isolation from
workers running the legacy scripts and draining legacy waiters and outstanding
leases before activating the new protocol. The TypeScript priority inversion
remains unresolved, so this candidate does not establish cross-language parity.

## 2026-12-30: GraphQL invoke resolver lint

Added a scoped `#[expect(clippy::too_many_arguments)]` to the `invokeFunction`
resolver. async-graphql injects `Context` into the `#[Object]` method, so the
receiver, context, and six SDL-defined arguments are intentional. The resolver
SDL and invocation behavior are unchanged.


## 2026-12-30: inactive journal and direct terminal V2 replay

Added the versioned direct terminal receipt and direct worker recovery paths,
with focused coverage for direct terminal, direct worker restart, terminal
match replay, and server routing. The journal and direct V2 implementation
remain inactive; V1 routing and behavior are unchanged. No production V2
activation or V32 migration registration is enabled.

## 2026-12-30: inactive V32 batch dispositions and rollback/replay

The batch-only candidate seals all six compact matcher dispositions: skipped,
deduplicated, scheduled, batch-held, batch-scheduled, and started-and-held.
Regression coverage checks rollback of the original batch byte count and item
rows after a rejected overflow append, and replay after a batch is taken and
registrations are removed. Rust validates canonical source, event, and batch
ULIDs and the Go-compatible xxhash/base36 queue ID before sealing. Versioned
append and due-fire helpers remain test-only, production dispatch stays on the
legacy path, and V32 remains unregistered; no production activation is enabled.

## 2026-12-30: incremental lint reconciliation and event delivery alias

Integrated approved patch `d6fcc1df37f0ba721f1e0cf13f0dc3548e96ef23864d3d9b02ff471427af10ef`
for incremental Rust lint fixes and approved patch
`ddfe38515a4f6c15a29dbf774a4da9f15cc6ec611bc7e9a3a8a5a6dc10262087`
for the `StoredEventRow` alias in PostgreSQL generated-event delivery tests.
The alias only names the stored row tuple; it does not change runtime behavior.
The candidate Rust tree matches reference tree
`4d24ecacd45b40f2d565ba48fb8d4a0b069a3e93`, and every listed source hash matches
the fresh serial test export. Formatting and strict workspace Clippy passed
with all targets and features. Fresh serial `service_dispatch` passed 86/86;
the previously verified PostgreSQL 17 integration run passed 22/22 and applies
to this identical Rust tree. Two older candidate runs had unexplained SDK
overlap failures; the overlap did not reproduce in this serial run and remains
unresolved.

## 2026-12-30: test-only PostgreSQL generated single-child terminal seal

Added a PostgreSQL test path for sealing a generated terminal event with one
supported child. Coverage checks sealing and replay after registration and
dedup-row changes, live-dedup rejection without writes, ambiguous or unsupported
matches before delivery, rollback after late failures, registry-update locking,
and replay rejection for a tampered witness or missing links. Production
terminal routing remains inactive for generated-event fanout; this adds no
migration or production activation.

The b790d123607f468cd6bf96e3c3497c0b614b279b release validation record at
/tmp/inngest-validation-b790d123.KlF0OJuA/VALIDATION-b790d123.md reports five
first-run gates passing on that pinned commit: Rust service_dispatch (86/86),
stamped x86_64 release build, strict Go SDK Auto (86 passed, one benchmark
skip), TypeScript SDK Auto with retry, and TypeScript SDK direct-worker. The
older intermittent SDK overlap failures remain unresolved; the later serial
passes did not close that issue.

The incremental candidate was exported from an alternate Git index rooted at
05140cbae5c4e899e17e8c8eadc9ccf56e744130. Its PostgreSQL 17 validation uses
rust/scripts/test-postgres-history.sh unchanged, which runs the PostgreSQL
Rust tests serially with one test thread. Candidate logs and tree evidence are
saved alongside the private export.

## 2026-12-30: test-only PostgreSQL generated no-match delivery lookup

Added a test-only lookup that reconstructs parent schedule facts from retained
PostgreSQL state, authenticates the parent and sealed terminal payload, verifies
the no-match projection and delivery evidence, then returns only the requested
generated-event receipt. Terminal bytes and registration evidence come from the
sealed receipt. Missing, partial, unsealed, legacy-unknown, mismatched, or
non-replayed state fails closed. Production terminal rejection and inactive
generated-event fanout remain unchanged.

## 2026-12-30: test-only nested compact V2 ancestry

Added a bounded test-only ancestry verifier for nested compact V2 schedule
receipts. Each edge is checked against the exact child and parent run/outbox,
source and prepared-witness bindings, owner proof, sealed terminal receipt, and
V32 selected-match evidence. Direct-owned parents must have no legacy terminal
intent; legacy-owned parents must retain the exact original T1 intent. V2
generated-event indices keep their full `u16` width, including index 256.

The ancestry walk detects cycles and is limited to eight edges. It accepts the
supported compact V1/V2 parent source versions and scheduled child disposition;
V4 or other unsupported ancestry fails closed. Nested V2 receipt loading and
projection remain `#[cfg(test)]`; production dispatch continues to reject
nested V2 parents. V32 remains an unregistered migration draft, with V31 still
the latest registered migration. No production routing or migration activation
changed.

Validation used the exact Rust tree exported from an alternate Git index rooted
at `20b173bd8f97b65a1edb5e6e238119e3fe56ea12`. Rust 1.94.0 offline serial
filters passed: `nested` 2/2, `terminal_match` 6/6, `internal_source` 5/5,
`compact_terminal` 71/71, and `direct_worker` 17/17. `cargo fmt --all -- --check`,
`git diff --cached --check`, and strict default-feature plus all-feature
workspace/all-target Clippy with `-D warnings` passed. The private export and
per-command logs are recorded in `/tmp/inngest-r008-candidate.txvvpP/VALIDATION.md`.

## 2026-12-30: test-only PostgreSQL generated multi-child terminal seal

Integrated approved patch `4d52f572ee0e6a13d2e7aa69ad46868cba82120a076f34d35b90d86236e28260` in `generated_no_match.rs`. It adds a PostgreSQL test-only path that selects the generated-event/registration decision matrix, reserves function-event deduplication keys in sorted order before child creation, seals the decisions and child receipts, and verifies replay from retained evidence.

Coverage includes selected and all-deduplicated sets, expired-key replacement and pruning, repeated reservation keys and duplicate terminal IDs rejected before writes, overlapping reservations in sorted order, evidence bounds, rollback after late seal failures, and replay checks for missing or tampered child rows. The path remains under `#[cfg(test)]`; production generated-event fanout remains inactive, and no migration or runtime activation is added.

## 2026-12-30: test-only V2 direct-schedule recovery through dispatch_next

Integrated approved patch be23521ac43b3ee6ff577a04421786ef159c92675363ec0d274791ad975a02a0.
The shared direct-schedule effect pipeline now has a test-only V2 source mode
that exercises dispatch_next through source, witness, and bounded ancestry
validation, native state creation, queue insertion, and outbox settlement.
Coverage recovers the generated child at V2 index 256 after an injected
state-to-queue crash, checks that one start item is enqueued, and rejects
tampered source, tenant, provenance, witness, and parent evidence before native
writes. A synthetic compact terminal receipt completes the child to exercise a
nested grandchild; this does not execute an SDK child completion. The ancestry
walk stays bounded to eight edges, with coverage for a two-edge chain and
rejection when only one edge is allowed.

The versioned consumer mode and crash injection are cfg(test). Production
dispatch_next keeps the legacy source mode. V32 remains unregistered; this
patch adds no runtime activation or migration.

The separate five-gate base validation in
/tmp/inngest-validation-5c7c409-7YieoFV3/VALIDATION-5c7c409.md is pinned to
5c7c409, so it is context rather than evidence for this candidate. Its
completed Rust service-dispatch run passed 86/86 after an earlier invocation
ended during compilation without a result. The stamped x86_64 release passed.
The first strict Go SDK harness attempt stopped in its private Docker wrapper
before tests; the corrected run passed 86 tests with one benchmark-only skip.
Both TypeScript SDK Auto-with-retry and direct-worker gates passed, including
the recorded concurrent-step overlap windows of 2003 ms and 2001 ms. The record
reports no test failures or timeouts; npm emitted peer-dependency, deprecation,
and install-script notices.

- **Test-only PostgreSQL generated no-match WaitForEvent replay, 2026-12-30.** Added test coverage that delivers a sealed no-match generated event to a real Valkey WaitForEvent pause, replays the same resume after a PostgreSQL acknowledgment is lost, rejects the stale acknowledgment, and confirms the replay is idempotent before acknowledging it. The delivery module is included only under `#[cfg(test)]`; runtime delivery and startup migration activation remain inactive.

## 2026-12-30: REST read and standalone startup shutdown regressions

Updated the REST read fixture to wait for the persisted sleep queue job, derive
sharded run-state keys from the stored native direct store, and assert that a
pending sleep result is absent from SDK actions. Added startup/shutdown fixture
coverage for the standalone primary handshake: authenticated PING, INFO,
ROLE, and the health-check PING. These changes are test-only; service routing
and runtime behavior are unchanged.

Validation commands on the isolated alternate-index candidate:
`cargo +1.94.0 fmt --all -- --check`, `git diff --cached --check`, the full
serial service suite (`NATIVE_SCHEDULE_VALKEY=/home/ashutosh/.cache/valkey-8.0.11/source/src/valkey-server flock --close /tmp/inngest-rust-core-01-cargo.lock cargo +1.94.0 test --locked --offline -p inngest-service -- --test-threads=1`), and strict serialized service Clippy with all features and targets (`NATIVE_SCHEDULE_VALKEY=/home/ashutosh/.cache/valkey-8.0.11/source/src/valkey-server flock --close /tmp/inngest-rust-core-01-cargo.lock cargo +1.94.0 clippy --locked --offline -p inngest-service --all-features --all-targets -- -D warnings`). Per-command logs are saved in this candidate directory.

## 2026-12-31: test-only PostgreSQL generated invoke caller proof

Added a test-only proof for routing a sealed generated `inngest/function.finished`
receipt to its separately retained direct-owned invoke caller. It authenticates
the caller schedule, tenant, completion correlation, canonical trace root, and
pending invoke span before projecting the completion. Coverage checks exact
completion replay, conflicting output, legacy ownership, wrong tenant or
correlation, missing or expired waiter evidence, and rollback after an injected
late trace update failure. The typed waiter is test evidence only: Valkey
remains the live invoke/WaitForEvent pause authority, PostgreSQL does not
acknowledge the delivery receipt, and no runtime routing was added.

## 2026-12-31: finish-timeout cancellation and detached SDK work

Added `finish_timeout_cancels_ten_in_flight_runs_without_late_overwrite` to
`service_dispatch.rs`. Ten distinct SDK requests wait behind a test release
gate while the 3s finish timeout cancels each run. The test verifies one
`Cancelled` finish and a `CANCELLED` trace for every run, then releases the
SDK-side tasks after the service's HTTP futures have been dropped and verifies
that late SDK completion does not overwrite cancellation. This covers the
cancellation boundary while leaving production dispatch code unchanged.

The earlier strict Go SDK run against `ec82ee767` failed
`TestFinishTimeoutEagerCancellation` on its trace-data condition. Three focused
follow-ups passed; the unchanged full strict run passed 86 active tests and
skipped one benchmark-only test across 44 files. The artifacts are recorded in
`/tmp/inngest-go-sdk-auto-ec82ee7.obMsMN/go-sdk-auto/results.tsv` and
`files.tsv`; the earlier validation record is
`/tmp/inngest-validation-ec82ee7-8klbpyjV/VALIDATION-ec82ee7.md`.

Validation on the isolated export of the exact approved test patch passed:
`service_dispatch` 87/87, `cargo +1.94.0 fmt --all -- --check`,
`git diff --cached --check`, and strict service Clippy with all features and
targets plus `-D warnings`. Logs are in
`/tmp/inngest-service-dispatch-candidate-W6c8jd/logs/`.

## 2026-12-31: test-only PostgreSQL generated invoke completion recovery

Added a test-only recovery path for sealed generated `inngest/function.finished`
receipts routed to a direct-owned invoke caller. It authenticates the persisted
completion receipt and canonical caller evidence, applies the completion to the
live Valkey invoke pause, then projects the waiting trace and acknowledges only
after PostgreSQL commits. Persisted receipt time is retained across retries, so
an older completion cannot satisfy a newer live pause. Valkey remains the pause
authority; no production routing or runtime activation is added.

Coverage exercises the successful Valkey recovery and exact retry after a late
trace failure, rejection of old receipt time, caller/producer mismatches,
expiry, missing pauses, and conflicting Valkey output.

- **Registered V32 SQLite schema upgrade, 2026-12-31 (R008).** Registered `000032_terminal_compact_v2_matches.sql` as the next native SQLite migration and moved compact evidence tests onto the registered migrator. The upgrade remains schema-only: it does not select direct worker mode, write a direct marker, start workers, or modify Valkey. Populated V31 upgrade coverage verifies transaction rollback on an injected ledger failure, preservation of existing receipts, idempotency, refusal by a V31 schema validator, and restoration of a stopped-service pre-upgrade SQLite backup. Rollback guidance requires stopping SQLite writers, keeping the original SQLite backup, and restoring it with the matching Valkey snapshot from the same quiescent point. Full `inngest-service` tests passed, including 674 unit tests and all 87 service-dispatch tests.

## 2026-12-31: test-only PostgreSQL generated-event delivery lease migration 012

Integrated only approved patch `1d3ee8ab94745d5e5d12881a43f892438f6a2aa7bc84051ebc56458be9d41cbc`. It adds the version-2 generated-event delivery lease schema and source-first claim, retry, and acknowledgment fencing for generation, token, and lease deadline. Bounded tenant-scoped discovery returns non-authorizing candidate hints and intentionally takes no row locks; authenticated claim remains responsible for source verification and lease writes. The migration is test-invoked and not registered in service startup; PostgreSQL runtime selection and generated-event delivery remain inactive.

The Rust and migration files in this candidate are identical to approved candidate tree `c00208aa54ba63908d3802233014bfd527616f0f`; this status entry records the follow-up findings. The earlier private candidate passed the PostgreSQL 17 suite (91/91), formatting, and strict all-feature/all-target Clippy. A separate default-feature suite reported two distinct failures, first a batch-overflow failure and later an overlap failure. Independent investigation confirmed the PostgreSQL history feature and tests are excluded from both default-suite paths, and default dispatch paths are identical to clean base `d8f242c33e1febcf6be27284c9dafb7e90c55e9a`, whose full release suite passed. These findings remain a separate investigation; the default suite is not retried for this integration.

## 2026-12-31: PostgreSQL generated-event delivery authentication and lease renewal

Moved generated-event seal verification and lease operations into the
`postgres-history`-gated `postgres_history::generated_delivery` module. Claim,
retry, renewal, and acknowledgment share the same sealed-terminal and delivery
receipt authentication. Renewal samples the clock after locking lease state,
fences stale, expired, and acknowledged leases, and extends the deadline
without shortening it. The terminal-store lease module remains a test-only
facade over this shared API.

The delivery schema migrations are embedded in the feature-gated repository
and are applied only by an explicit migration call. They are not registered in
service startup or invoked by a consumer. Enabling `postgres-history` makes the
implementation available to compile; it does not apply migrations, select
PostgreSQL at startup, or activate generated-event delivery.

## 2026-12-31: test-only PostgreSQL generated-child delivery lease renewal coverage

Added PostgreSQL integration regressions for single-child and multiple-children
delivery lease renewal. Both verify renewal preserves receipt identity, token,
and generation while extending the lease deadline. Cross-family and
stale-generation renewal attempts return conflicts and leave the lease row
unchanged. The migration and lease operations remain test-invoked; generated-
event delivery remains inactive at startup.

## 2026-12-31: service dispatch overlap deadline and scanner capacity regressions

Reworked `sdk_calls_of_different_runs_run_concurrently` to cover two default
registrations matched by one event. The service uses its five-worker scanner
minimum when the harness configures four workers. Both distinct runs must enter
the SDK handler and rendezvous within one shared five-second window measured
from the first handler entry.

Added `sdk_calls_of_staggered_runs_overlap_with_minimum_scanner_capacity`
with one default registration and six workers. A second event is sent after the
first SDK entry; the scanner can admit it while the first request remains open.
The same first-entry five-second deadline applies. Both tests verify distinct
scheduled run IDs, concurrent SDK entry, and completion. This changes test
coverage only; production dispatch is unchanged.

- **PostgreSQL generated-delivery payload reads, 2026-12-31.** Added authenticated reads of exact stored generated-event payloads for no-match, single-child, and multiple-child receipt leases. Reads remain fenced by receipt identity, active lease token, generation, and deadline, and verify the stored payload digest and projection event identity before returning original bytes. The readers compile outside #[cfg(test)] when postgres-history is enabled; at base commit 36abf1c0e2f111e54e9d5f714bb30e794d13b8e7, their only callers were tests. Added PostgreSQL coverage for each receipt family, stale and expired lease fencing, tampered or mismatched identities, missing rows, and rollback. Service startup and migration registration remain unchanged, and generated-event delivery remains inactive.

## 2026-12-31: PostgreSQL generated-delivery payload read contention regressions

Added three PostgreSQL 17 contention regressions. postgres_generated_delivery_payload_read_holds_lease_lock_until_caller_transaction_ends verifies that the lease-row writer waits for the payload reader transaction. postgres_generated_delivery_payload_read_samples_expiry_after_waiting_for_lease_lock verifies that the reader samples time after acquiring the blocked lease lock and rejects the exact deadline and a time one millisecond past it. postgres_generated_delivery_payload_read_holds_authenticated_payload_row_lock_until_caller_transaction_ends verifies that the authenticated payload-row writer waits until the read transaction commits, then reaches the immutable-row trigger. The five-second lock-observation deadlines are unchanged. Migration registration and service startup remain unchanged; generated-event delivery remains inactive at startup.

## 2026-12-31: test-only no-match delivery payload helper refactor

Refactored the no-match delivery test helpers to use the authenticated claimed-payload reader and lease receipt already exercised by the service module. Added coverage that a tampered stored payload is rejected before Valkey effects and that an invalid claimed payload rolls back its lease claim. This changes test helpers and coverage only; there are no runtime, migration, startup, or delivery-activation changes. Generated-event delivery remains inactive at startup.

Rollback: revert this commit. No database or Valkey rollback is needed because the change is test-only.

Validation used the exact approved patch `5fa0e631d1a1d007bc59836fdd32d05fe8a11003dadaf34fae2599952990260e` on base `56017f6c1075c2a3d9378cf38f00ce7d3c6299b7`. Formatting passed with `cargo +1.94.0 fmt --all -- --check`; the unchanged PostgreSQL 17 harness passed 105/105 with the three delivery contention checks, lost-ack replay, and invoke recovery; strict `inngest-service` Clippy passed for all features and targets with `-D warnings`. Cargo commands were serialized with `/tmp/inngest-rust-core-01-cargo.lock`.
- **SQLite terminal batch overflow and V1 rollback evidence, 2026-12-31.** Terminal matching reuses the active FunctionSchedule selected in its BEGIN IMMEDIATE transaction when it fires a public overflow batch, preserving the existing public V1 schedule bytes. A test-only entry point calls the production legacy V1 match-evidence writer and injects a SQLite seal failure after generated events, direct deliveries, and overflow scheduling have been written in the caller's transaction. The test checks those effects before rollback and their removal after the caller rolls back. The writer propagates the seal error and leaves rollback to the caller. This adds correctness and compatibility evidence; it makes no speed claim. The batch timeout issue remains unresolved.

## 2026-12-31: transaction-owning PostgreSQL no-match delivery claim and retry

Added postgres_history::no_match_delivery, compiled when postgres-history is enabled. Claim and retry preparation each own one PostgreSQL transaction spanning lease changes and exact stored-payload authentication, and return a delivery only after commit; failed validation rolls back. AuthenticatedNoMatchDelivery fields stay private and are exposed through accessors only after sealed receipt, digest, event identity, and payload binding validation. These APIs compile outside cfg(test), but the only callers are tests. This is validation and test-helper work; migration and service startup registration are unchanged, and generated-event delivery remains inactive.

## 2026-12-31: transaction-owning PostgreSQL generated-child delivery preparation

Added family-specific authenticated delivery helpers for single-child and
multiple-child receipts. Each claim and retry owns one PostgreSQL transaction
across lease mutation and authenticated exact-payload reading, returns only
after commit, and rolls back invalid payload claims or retries. Acknowledgment
owns a separate fenced transaction after external Valkey effects and is bound
to the receipt, token, generation, and live lease deadline. The authenticated
delivery exposes payload fields only after seal, digest, event identity, and
stored-payload binding checks.

PostgreSQL 17 coverage exercises single-child and multiple-children delivery to
Valkey WaitForEvent, then reclaims at lease expiry after the acknowledgment was
lost. Both tests verify byte-identical payload replay, generation fencing,
rejection of the stale acknowledgment, idempotent Valkey effects (one pause and
one queue item), and successful replay acknowledgment. Multiple-child coverage
also claims and acknowledges every generated index when all child decisions
were deduplicated. Cross-family claims and tampered payload claim/retry cases
verify fail-closed behavior and rollback.

The modules are available under `postgres-history`, but their callers are
tests only. Generated-event delivery remains inactive; no startup migration
registration, production routing, or runtime activation is added.

## 2026-12-31: inactive V2/V4 compact ancestry recovery verification

Integrated only approved patch `a7632f5ec77ba722e9af2c02ee0c6a5adb43419315879277481736308b45f140`, followed by approved patch `83037ce5f3eb8f2da16de5dce8591e872a8cfa4b5efd56cc25ae1bca7a9870f9`, on base `409e3d37284f8d3f06d15381a73f7fd60ae1f3eb`.

The nested V2/V4 full-ancestry verifier and its boxing are confined to `#[cfg(test)]`. Production V2/V4 full ancestry recovery remains inactive and pending. The verifier follows persisted selected-match evidence and does not rematch the current registration set.

Parent receipts are cached by parent run only after the source node has been fully expanded. A cached generated proof must match the run ID, terminal digest, compact evidence, generated-row snapshot, generated-link snapshot, and generated-event count. Each incoming member edge is still checked independently against terminal provenance, the selected persisted decision, the generated index and function, delivery bytes, generated event row and internal/external IDs, child or batch identity, and the child source/outbox binding. A shared parent therefore does not skip sibling proof checks.

The ancestry guard counts at most eight global parent edges, including sibling member edges; nine is rejected. This is separate from the V4 codec limit of 1,000 ordered batch members. Coverage exercises an eight-edge chain, rejection at nine edges, eight sibling proofs in a 1,000-member V4 batch, rejection of a ninth sibling proof, and a tampered in-budget proof.

Rollback: revert the integration commit. No schema, database, or Valkey rollback is needed because this change does not register a migration or activate runtime recovery.

The exact candidate tree, validation commands, and per-command logs are recorded in `/tmp/inngest-r008-candidate.2DRqqK/manifest.txt` and the adjacent `logs/` directory. This entry is part of the tree that is validated.

## 2026-12-31: PostgreSQL WaitForEvent resolver and apply boundary

Added a `postgres-history`-gated WaitForEvent resolver and apply path with
private target types and a separate processing clock. The resolver and apply
compile with the feature enabled, but only tests call them. Exact-step
filtering, the finish race, cleanup, and tracing remain open. No activation or
service startup wiring was added.

## 2026-12-31: PostgreSQL consumed WaitForEvent terminal arbitration

Terminal projection checks for consumed, unapplied (`applied=0`) WaitForEvent
pauses after receipt replay while holding the run-status lock. It returns a
conflict without writes so durable event intent remains available for event
resolution and terminal recovery can retry. Tests verify the conflict, the
resolved `applied=1` path, replay before the guard, tenant-binding conflicts,
and lock ordering. No startup migration registration or runtime activation was
added; event delivery and recovery remain pending activation.

Rollback: revert this commit. No schema or runtime rollback is needed.

## 2026-12-31: inactive PostgreSQL exact WaitForEvent delivery targets

The `postgres-history` gated generated-event consumer resolves an authenticated generated event to exact direct-owned `WaitForEvent` steps. Each target carries its run account/function/workspace identity and pause expiry; in Valkey, the target step is the pause's exact `data_key`/`outgoing` ID. The executor re-reads each exact pause before mutation and retries if an eligible pause changed or disappeared. Expired and already-settled steps are ignored.

The resolver validates the generated event against its persisted `events` row and reads durable `received_at`. Pause-creation grace is evaluated against that receipt time; payload `event_ts` remains the event timestamp. Pause expiry is evaluated using a separately sampled processing clock after PostgreSQL target resolution commits.

Lock order: discover candidate run/step IDs without row locks, sort/deduplicate them, then for each target take `FOR SHARE` on direct owner/outbox, run status/function-run/function, and the exact pause, in that order. This avoids holding pause locks during candidate discovery while a terminal writer waits on run status. The read-only PostgreSQL transaction commits before Valkey writes, and the apply helper does not acknowledge the PostgreSQL receipt.

The finish/Valkey race remains: the status lock is released before Valkey apply, so a terminal finish can race the Valkey pause re-read/resume. This path has no cross-store finish fence and does not add trace projection or cleanup recovery. It remains `postgres-history` gated and test-called; no startup migration or production routing is added.

Integration manifest: `/tmp/inngest-luna-reconciliation-report.KT7vLw/integration-manifest.txt`; per-command logs are under `integration-logs/`.
