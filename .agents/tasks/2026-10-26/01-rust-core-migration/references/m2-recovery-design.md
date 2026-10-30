# M2 recovery implementation contract — r4

**Date:** 2026-10-28. **State:** Package A schedule/schema design independently
approved; remaining M2 design and all implementation acceptance remain open.
The [full Rust backend roadmap](full-rust-backend-roadmap.md) controls completion.
M2 remains open until the complete event-to-result path, fault witnesses,
ordinary StepRun retry parity, native observations, and **resumption of a
compatible Go-written store** pass. The first code package below covers only
fresh native stores; completing it does not complete M2. Deployment, production
traffic, cutover, cloud qualification and performance claims are outside this
contract. No exactly-once external-effects guarantee is made.

[Historical r3](m2-recovery-design-r3-historical.md) preserves the previous text
and reviews' context; none of its conflicting rules governs r4. The parent owns
plan/status links, SQLite proof scripts and independent acceptance. This revision
changes only this reference and its historical copy.

## Decisions and source baseline

The parent has resolved r3's D1–D7 for implementation planning:

- **D1:** authenticated standalone, noncluster Valkey only for the first M2
  profile. Scripts may span existing `{estate:<run>}` and `{queue}` hash tags.
  Cluster is refused before effects; cluster/platform parity remains mandatory
  later. No key-format change to disguise a cross-slot transaction.
- **D2:** fresh native stores first; mandatory offline Go-store adoption and
  actual resumed execution before M2 closes. Readback alone never satisfies it.
- **D3:** intake persists a versioned source intent. The worker prepares the
  complete versioned effect witness once and persists it under the current
  SQLite claim-token CAS **before any Valkey mutation**. Prepared bytes never
  change. Outbox work is due immediately; future event time affects queue `at`.
- **D4:** append native migration 3 for recovery columns. Preserve both ledgers.
  Fresh native migration 1 currently has **no `native_event_receipts` table**.
  Obsolete experimental layouts require explicit refusal or offline adoption.
- **D5:** external dedupe expiry equality remains live: replace/prune with `<`,
  not `<=` (the intake agent's current edit already does this).
- **D6:** Go-accepted SaveStep/enqueue duplicates never become an invented user
  failure. Keep existing output and accounting, hand off to verified viable
  same-run work, or preserve Go durable effects and expose infrastructure
  `BLOCKED` when no viable successor exists.
- **D7:** no run-record, operation-receipt or terminal-receipt GC in M2. Native
  tombstones persist indefinitely. Storage growth and safe retention become an
  explicit M5 operational qualification gate. Bounded defaults are fixed below.

Read against the shared checkout on this date:

- [`intake.rs`](../../../../../rust/crates/inngest-service/src/intake.rs) persists
  event/dedupe/run/status/outbox in `BEGIN IMMEDIATE`. The r4 source adaptation
  now constructs the native kernel's typed `ScheduleSourceV1`, pins app/function
  configuration and event facts, omits effect-shaped queue/group IDs, and makes
  future-event outboxes available at receipt time. Queue `at` remains future.
  This source update awaits package qualification; the prior unversioned rows
  are preserved and must be blocked rather than guessed into effects.
- [`lib.rs`](../../../../../rust/crates/inngest-service/src/lib.rs) owns current
  registration and event routes. There is currently no native run-status route,
  schedule worker, scanner, SDK executor or terminal writer.
- [`valkey.rs`](../../../../../rust/crates/inngest-service/src/valkey.rs) is an
  authenticated bounded PING probe, not an execution client. Config currently
  defaults connect/command timeouts to 2s/1s, with a 60s general maximum; the
  recovery client must enforce the tighter relationships below.
- [`migrations.rs`](../../../../../rust/crates/inngest-service/src/migrations.rs)
  uses an exclusive migration transaction, shared Goose versions 1–5 and native
  versions 1–2. Native migration 1 creates status/finalizations/outbox; version 2
  creates function-event dedupe. Neither has an outbox outcome/prepared column.
- Go contracts: [`executor.go`](../../../../../pkg/execution/executor/executor.go)
  (`idempotencyKey`, `maybeEnqueueDiscoveryStep`, `handleGeneratorStep`,
  `handleStepError`, `handleStepFailed`),
  [`finalize.go`](../../../../../pkg/execution/executor/finalize.go)
  (`finalizeEvents`), and
  [`redis_state.go`](../../../../../pkg/execution/state/redis_state/redis_state.go).
  Storage primitives are `lua/{new,saveResponse,updateMetadata}.lua` and
  `lua/queue/{enqueue,lease,extendLease,requeue,dequeue}.lua` under
  `pkg/execution/state/redis_state/`; queue identity/score/attempt contracts are
  `pkg/execution/queue/{item,queue,process}.go`.
- SDK wire contracts remain `pkg/execution/driver/{request.go,httpdriver/}` and
  the checked-in request/parser/opcode fixtures. Reusing Go Lua behavior means
  porting its admitted semantics with preflight, not invoking a Go helper.

**Implementation-reuse audit complete for planning.** The independent
assessment and parent integration decision are recorded in
[runtime reuse assessment](runtime-reuse-assessment.md). The inactive advanced
worktree `/home/ashutosh/.worktrees/inngest/t3-rust-m1-foundation` at `5a451ff93`
(based on PR22) has preserved uncommitted M2/M3 code and shared Go migrations
6–9. Its historical test receipts do not qualify its current dirty source.
Reuse the audited protocol/helpers and adapt its effect ownership and schemas;
do not import its unfenced worker or shared Goose advancement. The proposed
file layout describes responsibilities, not an instruction to rebuild those
components. Package A's schedule/schema design was independently approved by
`m2-recovery-contract-r4-review-20261028-01`; implementation still requires review
and its own current-source evidence. Full M2 remains open.

Concurrent registration/event-alias edits belong to other agents. This document
specifies their required integration boundary without editing those files or
claiming their latest tests passed.

## Admitted product path and compatibility limits

One ordinary single-step HTTP function, one event per request, exact event-name
triggers, local SQLite + authenticated loopback standalone Valkey, one Rust
service and no Go mutating owner. The path is register → authenticated intake →
durable immediate schedule intent → state/start enqueue → scanner/lease → signed
SDK HTTP with initial `rv=-1` negotiation → StepRun checkpoint and atomic
successor handoff → discovered replay carrying saved bytes → completion and
observable status. Scanner and continuation are automatic; acceptance must not
inject a continuation job manually.

Public `/e/{key}` (and aliases implemented by the intake owner) uses configured
event keys, separate from control signing-key authentication. Reject batches,
sessions, wildcard/expression/cron execution, custom idempotency, rate limits,
debounce, singleton, throttle, concurrency/cancellation, Connect/WebSocket and
unsupported runtime/URI settings before public-event mutation. Accept only
absolute HTTP(S) step URIs. An unsupported SDK opcode after admission produces a
durable explicit unsupported-profile error through terminal handling; it is
never silently ignored. StepError/StepFailed retry semantics below are required
M2 error handling, not an excuse to reject all configured retries.

Public normalization keeps Go's number round trip, timestamp range, default
`user`, missing/empty `id` fill from internal ULID, and removal of top-level
`data._inngest`; reject case-insensitive reserved `inngest/` names. A valid
`x-inngest-event-id-seed` sets only the internal ULID (`millis,base64-entropy`,
including Go-accepted CR/LF and trailing padding bits). It is not a receipt or
payload conflict. Every accepted request stores an event row and matches the
current registrations. Same-seed changed content is accepted; caller event ID
controls function-scoped dedupe. Duplicate internal IDs remain legal. Go's
`GetEvent` has no ordered duplicate-selection guarantee; inspect the actual
fixture result rather than turn observed rowid order into a new API promise.

Local account/environment IDs remain
`00000000-0000-4000-a000-000000000000` /
`00000000-0000-4000-b000-000000000000`. Keep legacy event tenant columns NULL,
function-run workspace set, and run/event lookup IDs as 16-byte ULID BLOBs.
SQLite uses WAL and `synchronous=FULL`; public 2xx follows transaction commit.
An event with no match is still stored. Function-event reservations last
86,400,000ms from the post-lock intake clock read, never extended at finish;
prune at most 256 expired rows per intake, and use strict `< now` in both prune
and replacement. The SQLite raw-ID reservation is the fresh-store authority.

Remaining Go differences are explicit: Go measures expiry on Valkey at state
creation and hashes IDs; native fresh intake measures on the host at intake and
uses raw IDs, without reproducing accidental hash-collision suppression. Go can
re-enqueue a duplicate live run's start after queue-seen expiry; native intake
suppresses it. These are reduced-profile qualifications, not full compatibility
claims or waivers of later parity. Adopted Go keys have an additional import
check described below.

Limits: public body and individual stored step output ≤64KiB, generated event
≤256KiB (one embedded 64KiB event plus 64KiB output and escaping overhead must
fit), and full SDK request ≤1MiB before network access. Reject oversized internal
construction before T1; report infrastructure `BLOCKED` if an already-admitted
result cannot be represented, rather than dropping the terminal event. No
`use_api` batch/actions path in this first profile. Sizes are profile limits,
not claims about full Go limits.

## Durable records and schema handoff

Go-owned `events`, `function_runs`, `function_finishes` remain compatibility read
models. No incompatible shared-table change or new shared Goose version is
introduced for recovery. Typed Go `GetEvent` and `GetFunctionRun` must read the
actual BLOB keys, status/output/time fields and associations, not substitute
queries with hex/string casts. The parent owns the
[bidirectional migration/open proof](m2-sqlite-compatibility.md); a completed
Go-written SQL row alone is not the resumption fixture.

Append `native_migrations/000003_recovery_contract.sql` and register version 3
in the existing native migrator. These additions are under implementation and
are not accepted code yet:

- `native_outbox.outcome TEXT NULL CHECK` in `applied,skipped,blocked`;
  `prepared_payload TEXT NULL`, `prepared_sha256 TEXT NULL`,
  `claim_until_ms INTEGER NULL`. Existing `payload` stays immutable source
  intent, `available_at` remains SQLite UTC timestamp text, and `attempts`
  counts successful claims. Deprecate old `claim_until` for v3 worker use;
  never mix timestamp text with millisecond deadline comparisons.
- Outbox `had_unknown INTEGER` records within-claim uncertainty;
  `recovery_halt TEXT` preserves an offline-repair stop with pending outcome.
  These implementation refinements prevent a new claim from erasing a possibly
  partial script error. Ordinary transport uncertainty can be reclaimed after
  expiry, without turning a negative result into proof of absence.
- `native_recovery_blocks` holds permanent affected run/queue keys and reasons.
  A possibly partial shared-queue mutation blocks all later schedule claims.
  This evidence write is not conditional on the old claim remaining live: a
  late error still has to stop that queue. Persistence failure remains fatal;
  activation must establish a durable fail-closed restart mechanism before
  relying on this contract under arbitrary storage failure.
- `native_run_status.blocked_reason TEXT NULL`; status stays
  `queued,running,completed,failed,skipped`. `blocked_reason` is an orthogonal
  infrastructure condition, not a user terminal status.
- Add `native_finalizations.match_evidence TEXT NULL`. T2 writes this once in
  the receipt-insert transaction: version, generated-event rowids and exact
  identity/hash, matching function UUID/version, admitted child run/outbox IDs
  or skipped reason. Existing nonnull evidence cannot change. `payload` remains
  the immutable complete T1 terminal receipt; `run_id` is its primary key.
  `reconciled_at` records confirmed Valkey cleanup/ack. Receipts, generated-event
  rows and finishes are not GC'd in M2.

Claim/preparation/outcome SQL uses current token and null outcome conditions;
prepared bytes are insert-once. Add SQLite triggers or equivalent guarded SQL
that refuses replacement of a nonnull prepared payload/hash pair. Reject
partial/mismatched pairs on startup. Existing outbox rows survive migration
byte-for-byte; unsupported unversioned source intents are explicitly blocked,
never translated into effects by guessing. Source `v` and witness `v` are
separate schemas. Do not delete/recreate a user's database to change them.

Validate actual table/index/column shapes as well as ledger versions before
opening workers. Older local experimental migration-1 layouts may contain
obsolete `native_event_receipts` or changed same-version tables: refuse with a
diagnostic and explicit offline-adoption instructions, or handle them through a
separately reviewed native adoption migration. Never rewrite shared Goose or
silently normalize that experimental store. Fresh migration 1 has no receipt
table to drop. Unknown future versions and ledger gaps remain fatal.

## Immutable source intent and prepared schedule witness

`ScheduleSourceV1` is constructed by Rust intake, not supplied by callers. Store
all facts needed without a mutable registry reread: run/event/account/env/app
IDs, function UUID/version/name/slug and admitted HTTP step config/retries,
normalized tracked event, source receipt time and scheduled `at`. Keep `rv=-1`.
No caller-supplied queue ID, hash, metadata fields or effect answer is trusted.
Intake no longer generates the old effect-shaped queue ID. Its outbox
`available_at` is the receipt/commit availability, including future events.

After a successful claim the worker constructs `PreparedScheduleV1`, serializes
it once and CAS-persists it; future owners load it verbatim. It contains:

- source version/hash, run/tenant/app/function identities and effective event
  ID; explicit allowed key names/types and effect-format version;
- exact Go-format one-tracked-event array bytes for bulk events;
- exact metadata field/value strings: `id,status,debugger,runType,version,rv,
  ctx,die,sid,sat,schat,hasAI,state_size,event_size,step_count,metadata_size`;
  `rv=-1`, `sat=0`, initial counters per Go. Rust owns the encoder, including
  `new.lua`'s cjson representation of `id`/`ctx` and scalar conversion;
- With `H(s) = base36(xxhash64(s))`, Go's function-event idempotency key is
  `H(functionUUIDString) + "-" + H(effectiveEventID)`; each input is hashed
  independently. Start job ID is `functionUUIDString + ":" + key`, and item
  ID is `H(jobID)` (`queue.HashID`). Exact item JSON is
  `id,at,wt,eat,wfID,wsID,genID=1,data`;
  data includes group UUID, tenant, `kind=start`, Go identifier, `atts=0`,
  initial `maxAtts=21` (`consts.MaxRetries+1`), source edge and trace metadata;
- Go queue score, partition ID/exact partition JSON and index identity; default
  function partition only, no backlog/promotion/singleton. Go score uses the
  run ULID timestamp for eligible near-due items and `at` otherwise
  (`QueueItem.Score`); queue `at` honors future event time;
- all generated group/span/trace IDs and a single preparation clock sample for
  queue receipt fields. Keep original scheduling time and Go wall-time
  normalization distinct; `eat` is preparation/enqueue time. Neither future
  `at` nor retries may regenerate any of these bytes.

`sched=SHA256(prepared_payload bytes)`. Script pointer minima may depend on
current Valkey TIME and existing queue heads; logical witness bytes/scores do
not. Go-oracle structural comparisons may exclude only explicitly generated
IDs/clock samples; Rust applied bytes must equal its stored witness exactly.
Persist complete metadata strings before effects; a partial state template is
not a witness. Preparation must prove the encoder against Go fixtures, including
Go/cjson numeric/escape representations, before worker acceptance.

Claim protocol, with no Valkey mutation until step 4:

1. Read Valkey TIME, then `BEGIN IMMEDIATE`; select one due null-outcome intent
   whose `claim_until_ms IS NULL OR claim_until_ms <= sampled_vnow`.
   CAS a fresh random token, `claim_until_ms=sampled_vnow+30_000`, increment
   `attempts`; commit. A stale sample can shorten or forfeit a claim, never
   authorize earlier takeover. Never hold a SQL transaction over network I/O.
2. Validate source version/schema. Unsupported input gets `outcome=blocked`
   with reason under token CAS; no Valkey effects. Do not rebuild old payloads.
3. If prepared bytes absent, build all bytes and persist pair under
   `id,claim_token,outcome IS NULL,prepared_payload IS NULL` CAS. If CAS loses,
   discard local bytes. If pair already exists, validate and use those bytes.
4. Send `schedule(witness, sched, token, claim_deadline)` once. An envelope may
   use a new token/deadline after takeover; the witness remains identical.
   Retry in the same attempt uses identical envelope/ARGV. No client auto retry.
5. `APPLIED` or matching `ALREADY` records `outcome=applied,completed_at` under
   current-token CAS. `SKIPPED_DUPLICATE`/matching skipped record records
   `skipped`, status `skipped`, and deletes only its own `function_runs` row
   where no finish exists (Go never inserted this skipped new run). Keep dedupe.
   `FOREIGN/CONFLICT/PREFLIGHT` records `blocked` only on a definite no-effect
   result with no unknown call in that claim. No outbox path writes `failed`.
6. Timeout/transport loss is `Unknown`, not absence. Record diagnostics only;
   allow the window to expire, then reclaim and inspect/apply the same witness.
   An attempt with any unknown may conclude only proven matching `applied` or
   skipped receipt, never infer a negative from a subsequent mutable-state read.

New claims cannot issue before previous deadline, and every schedule execution
checks TIME against its envelope deadline. Outcome CAS prevents stale SQL
writers. A pending outbox is not a consumer barrier: applied record+state+item
appear together, and a consumer may finish before outbox reconciliation.

## Execution model, preflight and bounds

On every recovery-client connection/reconnection verify authentication,
`INFO cluster` `cluster_enabled:0` and expected standalone deployment before
admitting writes. Initial topology validation precedes even SQLite migration
and event admission; reconnect validation precedes any recovery mutation. Failure/unknown topology stops readiness/workers. Cluster,
Sentinel/failover, multiple Valkey primaries and replica promotion are outside
this first profile. There is one SQLite migration owner and no live Go state or
queue writer. Existing hash tags remain unchanged. Pin a store identity/config
so reconnect cannot silently select an empty alternate database.

**Atomic Lua does not roll back.** Script execution excludes interleaving, but
a runtime error can leave earlier writes applied. Every script has an explicit
read/validate/plan phase before its first write. Preflight every accessed key's
TYPE and shape, stored JSON decode, identity, hash-field integer and result
range, finite queue score, pointer/partition JSON, lease ULID, token, deadline,
operation/witness digest and byte/count limit. Decode and re-encode all derived
item/partition JSON before writing. Compute counter deltas (including overflow)
and every potentially failing argument first. All keys, including index and
optional keys, are explicit `KEYS`; do not call arbitrary unvalidated Go helper
Lua after writing. One admitted item/step, fixed metadata fields, and bounded
head lookups (`LIMIT 0 1`); no keyspace scans, unbounded `HGETALL`/loops or
whole-queue traversal inside a mutation script. Record reads use bounded named
fields; operation receipts are individual fields.

`PREFLIGHT/LOST/STALE/FOREIGN/CONFLICT` explicitly returned before writes means
no effects from that call. A raw script error, OOM, disconnection or timeout
means **unknown/possibly partial effects**. Halt that run and stop mutation of
an affected shared queue on invariant mismatch, persist a blocked diagnostic,
and inspect exact witness/receipt/key effects. Do not blindly replay a script
whose receipt is absent after an error: a partial write can precede the receipt.
A matching receipt is proof only after verifying its bounded effect invariants.
Native script wrappers must distinguish these results. Repair of partial writes
is an explicit operator/offline recovery gate, never synthetic user failure or
silent deletion. AOF process restart without loss of acknowledged writes is the
bounded durability assumption; power loss and Valkey data-loss recovery remain
M5. `redis.pcall` does not create rollback.

Defaults for this single-host experiment (not throughput targets):

- Outbox claim: **30s**, max 3 sends within one claim, sequential, each ≤1s.
  Do not send with <2s remaining. There is no infinite in-claim retry loop.
- Item and owner lease: **30s**, renew every **8s**, cancel HTTP and stop new
  owner writes if renewal is not confirmed with **5s** remaining. Owner expiry
  and queue lease expiry are the same server-time value.
- Valkey connect **2s**, command **1s**. Lua checks TIME when it executes;
  a command that waited past its fence cannot gain authority.
- SQLite busy/acquire/transaction deadline **2s**; never await SDK/Valkey while
  holding a transaction. HTTP connect **2s**, whole exchange **20s**, body bounds
  above. Cancellation does not prove the SDK stopped external effects.
- Scan/scavenge/reconcile interval **1s**, batch **32**, one active item for the
  first profile. Infra retry uses jittered 1–30s backoff; SQL claim attempts,
  infra retries, scavenges and actual HTTP sends have separate counters.
- Shutdown: stop admission/claims, cancel HTTP, bounded **10s** drain; no forced
  ack on exit. Lost ownership is recovered by lease expiry.

Test-only timing overrides must preserve: command ≤lease/10; connect ≤lease/5;
claim ≥10×command; renew interval ≤lease/3; margin ≥3×command and
renew+margin < lease; no send at/past deadline. Lease/claim range 1–60s,
command 10–1000ms, scan 10–1000ms; production experiment config keeps the defaults
or larger values up to 60s satisfying the same checks (HTTP ≤60s). Use server
clock controls or explicit expired fixtures for long TTL tests; never disable a
fence. The 30s ownership window covers a 20s HTTP exchange plus the 5s safety margin
and bounded command/SQL headroom; 8s renewal leaves multiple confirmation
opportunities before that margin. These are conservative experiment defaults,
not a measured capacity choice. These bounds allow local recovery within
lease+scan+retry/I/O budgets once dependencies remain available and no invariant
halt requires offline repair. They do not bound outage duration or all
future-retry/future-event completion times.

## Run record, scripts and ownership

Rust adds `{estate:<run>}:native:run:<run>` alongside Go-format metadata,
bulk-events/actions/inputs/pending/stack and defer keys. Fields: `v=1`, immutable
`sched` (or adoption digest), `phase=scheduled|finalizing|finished|skipped|blocked`,
`cur`, monotone `epoch`, random `tok`, `exp`, queue `lease`, `last_op`, immutable
`op:<operation UUID>` receipts, `term`, `term_sha`, `fin_at`, and blocked reason.
Keep all tombstones/operation receipts; never expire/delete the record in M2.
`op` UUID and digest cover the full planned mutation, predecessor and successor;
it is not keyed only by user step ID. A later legitimate duplicate-step response
is a different operation. `ALREADY` requires both op identity and digest match
and returns the recorded result, not permission to mutate again.

Closed writer set: `schedule`, `claim`, `renew`, `scavenge`, `mark_started`,
`continue`, `retry`, `terminal_intent`, `finalize_cleanup` (plus later reviewed
`adopt`). Queue pointer/partition maintenance is restricted to admitted native
partitions and cannot alter item/state/run identity. Port admitted Go queue
index effects including ready/scavenger/account/global/optional run indexes and
seen TTL=3600s. Exact key lists and ms-versus-seconds scores are interfaces
reviewed against the cited Go scripts; enqueue-only code is not a scanner.

`schedule` guard/mutation order:

1. Validate envelope/witness/preflight; `now >= deadline` → `STALE`.
2. Existing native record: same sched → `ALREADY(phase)`; different → `CONFLICT`.
   This check precedes state/item/seen checks, including after finish.
3. Any state key already exists without this record → `FOREIGN` (no writes).
4. Item or live seen marker collides → write **only** this new run's permanent
   `phase=skipped,sched` receipt and return `SKIPPED_DUPLICATE`; preserve foreign
   queue/state. This native-only receipt prevents a delayed same-witness call
   from succeeding after a collision marker expires.
5. Write exact events/metadata, item and Go queue/index effects; write
   `phase=scheduled,cur=item,epoch=0,sched` and the effect receipt. `APPLIED`.

After finish or dedupe/seen expiry, same-witness schedule finds its permanent
receipt; expired envelopes cannot write at all. New event windows get new run
IDs. The previous run's tombstone cannot block their identity or be recycled.

`claim`: preflight/decode the discovered item's run identity, native record,
phase and `cur`; require item due, queue lease expired and no unexpired owner.
Atomically create a lease ULID with bounded expiry, increment epoch, set random
token/expiry and Go ready/scavenger lease effects. A lost claim reply is unknown:
caller cannot execute HTTP without a confirmed exact owner tuple; await expiry
or confirm the same claim op. `NO_RECORD`, foreign identity, noncurrent item or
unknown phase is read-only evidence. **Never dequeue foreign/no-record work or
repair unknown runs merely because the scanner found them.** Residual work for
a finished native run is removable only after proving item run/tenant/function
and original native ownership; a colliding foreign item is never removed.

`renew`: require current epoch/token/lease and `exp > TIME`; extend both owner
and item lease together; rotate token with an op receipt so a lost reply can be
resolved using the original ARGV. Old token cannot write after rotation.
`scavenge`: preflight native identity, `cur`, exact expired item lease and matching
record lease/owner; require both owner/item expired, not just a pointer score.
Clear owner and requeue using Go effects without increasing user attempt.
`renew` and `scavenge` serialize: renewal wins and scavenger refuses, or
scavenger wins and old renewal refuses. No-record/unknown work is untouched.
Takeover increments epoch; every owner mutation requires epoch/token/lease,
`cur`, correct phase and `TIME < exp`. A previously committed same-op receipt
may be returned read-only even to an expired owner.

Before HTTP, verify SQL status is queued/running, blocked_reason absent,
no finalization receipt, and an admitted matching schedule witness (outbox may
still be pending) or confirmed adoption. Only then conditionally move queued to
running. `mark_started` uses Go metadata semantics on start attempt 0. Its unknown
reply requires reconciliation before dispatch; do not introduce an untracked
write. Finalizing claims skip HTTP and go directly to finalization recovery.

## SDK request, continuation and duplicate semantics

Rust loads actual Go-format state, includes event(s), saved actions and stack,
uses Go request canonicalization/signature, stepId query and identity headers,
and initially sends metadata `rv=-1`. Parse the actual SDK response version
(header missing/invalid follows Go's zero default), persist negotiated `rv` on
the first generator mutation, and use it on replay. Do not configure a known
version to avoid negotiation. Request/response fixtures establish signature,
raw JSON/number/escape behavior and SDK detection; a non-SDK successful HTTP
response is not function completion. A replay with saved bytes must not call the
memoized user step, although a precommit crash/lease loss can repeat HTTP and
external side effects.

`continue` is one Lua commit covering SaveStep, negotiated metadata, successor
enqueue (or duplicate acceptance), predecessor ack and owner release. Prepare
all bytes in memory before sending, reuse them for same-operation retries.
Death before commit leaves the leased predecessor; death after commit leaves
saved state plus successor/receipt. There is no separate externally visible
save/enqueue/ack gap. Crash injection “after checkpoint before discovery” is
placed before the atomic commit or after it/before its reply: a half-written
successful commit is not an invented fault boundary. Raw script failure follows
the partial-effect halt policy above.

Output bytes use Go `GeneratorOpcode.Output`: StepRun is `{"data":...}` with Go
compact/escape behavior (including `<>&`, U+2028/U+2029); absent data is null.
Go SaveResponse subtracts prior input byte length, increments state_size and
step_count (and positive metadata delta), appends stack and removes pending
**only on first save**. Duplicate-identical or duplicate-different data keeps
first output, input, stack, pending and counters unchanged. Same-byte duplicate
reports current pending as Go does; different-byte duplicate returns the Go
SaveStep duplicate result's pending behavior (false), without mutating the set.
The native single-step profile admits no unrelated pending work; preserve
unexpected state and block instead of inventing parallel completion.

Successor uses Go metadata idempotency key, which includes function UUID:
`<fn UUID>:<key>-<step ID>`; error discovery appends `-failure`. Apply Go HashID,
kind `edge` (or `edge-error` for failure discovery), next edge outgoing=opcode ID,
incoming=the resolved HTTP step ID, attempt=0, effective step max attempts, genID=1, new
pinned group/span IDs and exact queue bytes/score. Read one server-time sample
for successor times before preparing the operation. Preserve negotiated rv,
started time and force-plan/AI metadata semantics.

`continue` read/plan phase, before all writes:

1. If `op:<id>` exists, require same digest and return stored `ALREADY(result)`.
   Otherwise require owner tuple, scheduled phase and predecessor=`cur`.
2. Determine save disposition from actions and exact output bytes. Validate all
   arithmetic/pending and metadata changes. An existing action is **not** a
   continuation conflict and must not be overwritten.
3. Inspect successor and seen marker. An existing distinct successor is viable
   only if run/account/env/function, edge/kind, hashed job identity, generation,
   retry settings and partition/index membership match this continuation;
   generated group/time/trace bytes need not match a previous accepted enqueue.
   It must be unleased (single-owner profile); otherwise invariant-block without
   stealing or acking it. Preserve its actual bytes, schedule and counters.
4. Plan one of: enqueue new distinct successor; preserve verified viable
   same-run successor; or Go-accepted duplicate with no viable next work
   (successor==predecessor, seen-only, foreign identity).

Mutation order for normal and accepted-duplicate paths: first-save effects if
needed; rv/config update; enqueue new successor or keep existing bytes; Go
predecessor dequeue/seen/index cleanup; native cur=successor, release owner,
write op receipt. Because all types/JSON/ranges were preflighted, no expected
runtime failure remains after the first write. Save disposition is stored in
receipt; a lost reply returns ALREADY even when output already existed before
this operation. Different bytes on a new operation are allowed Go duplicates,
not evidence that a user step ID is globally unique.

For successor==predecessor, seen-only, or foreign collision Go accepts enqueue
duplicate but has no viable next work. Preserve Go's durable effects: perform
first-save (or leave original bytes/accounting), metadata update, accept duplicate
without touching foreign item/seen, then ack **only our predecessor**, release
owner, set native `phase=blocked,cur=''` with `duplicate_no_viable_successor`
and immutable op receipt. Mirror reason to SQLite on reconciliation; retain
state/output and report BLOCKED. No finish row, generated failure event,
resurrecting enqueue retry or terminal Failed status. For malformed/corrupt
successor or unsupported pending topology preflight blocks with no Go effects;
keep predecessor and mark native blocked under the fence. This edge branch
requires independent review and Go effect fixtures before its code package is
accepted. Ordinary success/idempotence kernel design/review may proceed
independently; code reuse/new implementation awaits the parent's integration
audit.

## Retry and error disposition (mandatory before M2 closure)

Queue attempt is zero-based; Go retries when `attempt+1 < maxAtts`. Initial
start-item bytes use Go's scheduling maxAtts=21. At trigger dispatch,
resolve the source edge to the sole HTTP step and set effective maxAtts=R+1
(default configured retries R=4); use that effective limit in requests, retry
items and successors, as Go does. Advance once per committed retry, not
once per transport resend or ambiguous reply. Scavenging/claim renewal/SQL or
Valkey failures increment infrastructure counters, not user attempt. Track
actual HTTP sends separately because worker death can repeat an attempt.

- HTTP transport/whole-request timeout and SDK protocol/parse failures follow
  Go retryable request-error behavior: requeue same current item with attempt+1
  and Go backoff while budget permits; exhausted/nonretryable request error
  enters terminal Failed. Backoff is `pkg/backoff.TableBackoff`: attempts
  0–9 use 15s, 30s, 1m, 2m, 5m, 10m, 20m, 40m, 1h, 2h; cap at 2h
  plus uniform integer 0–29,999ms jitter. Pin the chosen retry time in the
  operation so lost replies do not redraw it. A lost lease cancels the request
  and does no retry or
  terminal mutation from the old owner. Non-2xx/non-SDK errors preserve Go's
  parsed output/error representation. Reject malformed opcodes per Go parser.
- Respect `x-inngest-no-retry` precedence and SDK-version-sensitive 4xx logic
  in `httpdriver.ShouldRetry`; do not blanket classify every 4xx as permanent.
  Preserve `RetryAt`: Go `ParseRetry` supports seconds/date and clamps to
  1s–24h. Valid RetryAt replaces backoff, not NoRetry. Invalid header falls back
  as Go does. Generator retry handling must retain the driver RetryAt through
  the disposition; it must not disappear when converting to a queue error.
- A retryable `StepError` with a required error object does **not** checkpoint
  failure bytes or finalize the run. Apply negotiated metadata and fenced retry
  of the same item, increment user attempt once. Parser transfers response
  NoRetry to opcode error as Go does. On NoRetry/exhaustion convert to
  StepFailed: save `{"error":...}` using Go output semantics, enqueue
  `KindEdgeError` failure discovery with `-failure` job suffix, ack predecessor
  and reset successor attempt to zero through the continuation commit. The SDK
  may catch this memoized error and complete successfully; exhaustion of a step
  is **not automatically a failed function**. Explicit StepFailed uses the same
  path. Different-output duplicate error-save handling must match Go's
  `handleStepFailed` (only idempotent response is accepted there), rather than
  copy success-StepRun duplicate policy indiscriminately.
- Nonduplicate discovery enqueue failure is infrastructure always-retryable
  (`retryableEnqueueError`): no user retry-budget consumption and no invented
  terminal failure. With a definite preflight/no-write failure keep predecessor;
  with unknown reply reconcile op before acting. A known applied continuation
  cannot be redone as a failed attempt. Infrastructure retries are bounded per
  poll (three sends/window, jittered backoff), persist visibly across polls and
  never busy-spin. Missing work or corrupt state yields observable BLOCKED.
- Successful ordinary completion, explicit supported function completion,
  nonretryable/exhausted **function/request** error and unsupported opcode use
  terminal handling. Duplicate checkpoint/enqueue and infra exhaustion do not.

`retry` preflights the exact current item, owner tuple, negotiated metadata
changes, next attempt and complete requeue bytes/time before writes. In one
script apply metadata, Go requeue/index/lease-removal effects, clear native
owner and persist the op result; same op returns ALREADY before fence checks.
Infrastructure-only requeue preserves user attempt, while request/StepError
retry commits exactly the next attempt. Lost reply never increments it again.

Full Go StepRun error/retry fixtures, backoff source and `handleStepFailed`
duplicate asymmetry are implementation acceptance gates. The first code package
must not claim them from ordinary-success tests.

## Terminal intent, sole SQL writer, cleanup and reconciliation

Build immutable terminal payload before T1: run/tenant/function/source identities,
Go `Completed`/`Failed`, history-driver-compatible finish output (`{}` when no
result), completed_step_count=0, Go-parseable finish timestamp, native status,
all generated events with pinned internal/external IDs, and initial child
scheduling source facts. `term_sha` covers payload bytes. Never regenerate IDs,
finish time or output after T1.

Generated events are **trusted internal events**, not public intake requests.
Preserve `_inngest.status` and lifecycle data; do not remove internal metadata or
run public reserved-name rejection.
The initial Package A `ScheduleSourceV1` validator currently admits public-event
source only and rejects reserved names/metadata. Package C must explicitly add
an internal source admission contract before creating child schedule intents;
T2 must not emit sources that the publisher will later reject, nor weaken public
HTTP admission. Preserve old prepared source/witness bytes and hashes. Pin the
internal event kind, parent/source identities and terminal status, and validate
that only T2's supported generated-event shape uses that path. Oversized or
unsupported child configurations receive durable per-function skip evidence;
they cannot poison the parent's terminal transaction. This is an implementation
requirement, not an accepted expansion of Package A's current validator. Use Go `finalizeEvents` data shape and status
encoding. `inngest/function.finished` external ID is one pinned fresh ULID;
`inngest/function.failed` external ID is parent run ID, with separately pinned
tracked/internal identity. If the source event is `inngest/function.finished`
or `inngest/function.failed`, emit neither, matching Go's recursion guard.

T1 `terminal_intent`: preflight + owner fence, scheduled→finalizing with term,
term_sha, fin_at; retain cur and lease. Same op/digest → ALREADY; different
terminal choice → conflict/invariant alert, no overwrite. From T1 forward no
SDK request for the run, even before SQL knows it is terminal.

T2, sole `function_finishes` writer, `BEGIN IMMEDIATE`:

1. Input is confirmed T1 or finalizing-claim payload. Insert-or-verify
   `native_finalizations(run_id,payload)`. If already present, verify exact
   digest, exactly one finish and its complete values, generated rows and source
   intent identities; do not rerun mutable registration matching.
2. On first insert, require no pre-existing finish, insert exactly one
   `function_finishes`, transition queued/running to terminal, insert pinned
   internal events, and persist matched child runs/dedupe/source outbox intents
   with immediate availability in the same transaction.
3. Internal matching uses the registrations at this first successful T2 commit;
   supported matches use the source-intent path above. Unsupported/malformed
   registered functions cannot poison parent finalization: store event and
   per-function skip reason in `native_finalizations.match_evidence`. Preserve
   the T1 payload; persist the complete immutable T2 event/match decisions in
   that evidence column in the same SQL transaction. This is a visible
   reduced-profile skip, never a
   silent success for an unsupported handler. On replay verify stored decisions,
   not changed registry. DB/storage failures roll back all T2 effects.
4. Commit before any cleanup. A unique native receipt plus the transaction is
   the sole row-uniqueness owner; `function_finishes` has no independent unique
   key. Any foreign finish/mismatch halts as BLOCKED, never inserts another.

T3 `finalize_cleanup`: require confirmed matching SQL receipt, finalizing phase
and current owner tuple; preflight entire Go state/index set first. In one script
delete metadata/events/actions/inputs/stack/pending and Go defer keys; ack cur
with Go dequeue/seen effects; set finished, clear cur/owner, retain term_sha and
fin_at (term may be dropped because SQL holds it). Matching finished→ALREADY
read-only; never release record. Fresh runs use SQLite dedupe only; adopted Go
runs additionally preserve the Go idempotency tombstone TTL per adoption below.

T4: after confirmed DONE/ALREADY, mark `reconciled_at` under matching payload
hash. No GC follows. Only the finalization owner writes finish/status; outbox,
scanner, SDK transport callback and cleanup never independently insert finishes.
An expired former owner may run T2 with immutable T1 input: it only inserts the
same receipt or verifies it; T3 still requires the current owner fence.

Periodic/startup reconciler scans both SQL unreconciled receipts and native
finalizing records. A finalizing record retains cur so lease/scavenge/claim can
finish T2/T3; missing cur is BLOCKED, not reason to call SDK. Finished+SQL receipt
gets T4 without recreating state. SQLite terminal with missing/mismatched native
record is invariant failure, not an inferred permission to recreate. Persist
blocked-run evidence from native records to SQL even where no live item remains.

## Mandatory offline Go-store adoption package

Fresh-store worker readiness must refuse activation over an inventoried nonempty
Go execution store without an accepted adoption manifest. Merely discovering a
foreign item never adopts it. A SQL-only Go completed fixture may be opened for
typed readback; that does not authorize queue mutation. Keep this package as a
required M2 gate independent of the fresh-store kernel.

First admitted resumption fixture: **one Go-written ordinary HTTP run**, same
local tenant/admitted config, either ready start (`rv=-1`, empty actions/stack)
or ready discovery with one saved StepRun output and its exact edge/stack;
exactly one viable Go queue item and live function-event key with known
absolute expiry (tombstoned keys are inventoried as suppressions, not adopted as
live runs). For acceptance prefer checkpointed discovery so Rust
proves replay without re-running the saved user step, and separately test the
ready-start negotiation path. No pauses, defers, pending parallel work,
concurrency/singleton keys, backlog/Connect items or unaccounted save/enqueue gap.
A gap fixture needs a later explicit repair design, not guessed continuation.

Offline preconditions and transaction sequence:

1. Stop Go API/scheduler/queue/cron/scavenger/migrator and native admission/workers.
   Record owner shutdown evidence, source version/config, SQLite Goose ledger,
   schema and byte snapshot, Valkey DB identity/key inventory and AOF snapshot.
   No live Go owner may remain. Wait/drain all source leases; verify item lease
   ULID expiry and scavenger entries against Valkey TIME. Abort if any live
   lease, unknown writer, unsupported key or missing association is found.
2. Resolve exact SQL BLOB run/event/function/app associations and serialized
   config; inventory **all** run state keys, item bytes, ready/scavenger/partition/
   account/global indexes, Go `{estate:<account>}:key:<hashed key>` value and
   absolute expiry (`PEXPIRETIME`), any seen key/expiry, metadata rv/ctx and
   counters/stack/pending/actions/input bytes. Key sharding must match actual
   source configuration, never assume run-sharding for every Go deployment.
   Verify Go dedupe key hash from effective event/function IDs and value run or
   `-run` tombstone; preserve exact bytes and expiry. A live run's inconsistent
   tombstone, expired required key or foreign successor is refused for this
   admitted fixture. Do not extend TTLs to make it adoptable.
3. Persist immutable versioned adoption manifest in SQLite under a separate
   native migration (proposed v4): source inventory/hash, exact expected bytes,
   absolute expiries, selected cur, source lease expiries, supported profile,
   expected finish absence, importer op and `prepared` state. No product effects
   yet. Record the import of Go hashed suppression entries in a native table,
   keyed account/env/function + exact hashed key, run, value and absolute expiry.
   This is bounded to this fixture; refuse additional live Go keys unless every
   one is inventoried/imported. Never try to reverse xxhash into caller IDs.
4. An explicit `adopt` script rechecks exact expected state/item/index/dedupe
   values and absolute expiries and all leases expired, plus absent/same native
   record. Atomically create native record with immutable adoption digest,
   scheduled phase, cur, epoch=0 and no owner. **Do not rewrite Go state/item
   bytes, IDs, score, lease or TTL.** Same manifest→ALREADY. Any mismatch returns
   no writes. After that reply, one SQLite `BEGIN IMMEDIATE` confirmation
   transaction insert-or-verifies `native_run_status` for the original BLOB
   run/event association and function UUID, verifies the existing Go run and
   absence of a finish, then marks the manifest confirmed. A ready start with
   unstarted metadata is queued; a checkpointed/previously started ready item is
   running, as pinned by the validated manifest. An existing different status,
   identity or association blocks adoption; never overwrite it or create a new
   scheduling outbox/replacement run. A genuinely Go-only store has no native
   lifecycle row, so this bootstrap is mandatory. Consumer dispatch is refused
   before both projection and manifest commit. Crash after the script or during
   confirmation is recovered by exact manifest/record and insert-or-verify
   projection reconciliation; no native scheduling effects are substituted.
5. The first adopted fixture must already be requeued and visible in its ready
   index, with no item lease, before the Go owner stops. An expired leased item
   is not eligible for this first adoption path: Go leasing removes it from the
   ready index, and a new ownerless native record cannot satisfy native
   scavenging's lease/owner tuple. Refuse that inventory until an explicit
   imported-expired-lease transition is independently designed and proved.
   Enable native workers only after manifest verification. A normal native
   claim handles the requeued item; retry/continuation
   and finalization complete it. New intake checks both native raw-ID dedupe
   and imported Go-hashed suppression under its SQLite transaction. Imported
   expiry uses a fresh Valkey TIME sample and strict `<` comparison; uncertainty
   refuses intake rather than prematurely suppress/replace. Revalidate source
   keys during offline admission, then native ownership is exclusive. An
   imported key expiring does not delete the permanent adoption record.
6. For adopted runs only, final cleanup sets existing Go key to `-run` with
   `XX KEEPTTL` (if still present), alongside cleanup/ack, matching Go; no new
   TTL or replacement key. Manifest and native receipt persist. Verify original
   IDs, saved bytes and remaining absolute expiries after import and actual
   terminal completion, including Go typed SQL reads with all workers stopped.

**Unresolved adoption acceptance gate:** the importer/schema/script and exact
source-key/queue-index manifest for the admitted fixture still need independent
review and implementation. The sequence above is an interface contract, not
proof that arbitrary Go stores are adoptable. A full-store importer, save/enqueue
gap repair, expired dedupe or ambiguous source ownership must fail explicitly;
none is silently included in this one-run admission. The roadmap's compatible
Go-written resumption requirement remains mandatory and cannot be replaced by
read-only completion or by a native-recreated fixture.

## Status and native observation contract

Add authenticated `GET /native/v1/runs/{run_id}` using existing signing-key auth;
this is a native development API, not Go `/v1` or trace-backed v2 compatibility.
Canonical ULID path; malformed→400, absent→404, auth failure→401. Success 200:
`run_id,function_id,event_internal_id,status,schedule_outcome,blocked_reason,
updated_at,finalization_reconciled`. Status is queued/running/completed/failed/
skipped; `schedule_outcome` nullable; infrastructure BLOCKED appears as
`blocked_reason` alongside the last honest status. `finalization_reconciled` is
true only after T4. No success placeholder if dependent status reconciliation is
unavailable; report 503. This route must show outbox blocked and native blocked
without requiring an SDK request. Event alias and registration route work stays
with their current owners.

M2 includes Rust-owned structured request/run/step logs, counters for user attempt,
actual HTTP sends, infra retries/unknowns, blocked, scavenge and reconciliation,
and real request/run/step spans with propagated pinned trace IDs, errors and
shutdown flush. Add these at the ownership boundaries above; use configured
native exporters rather than discard observation to admit the experiment. Avoid
logging auth/payload secrets. Observation delivery is not a transactional proof
or an exactly-once stream. Crash-safe durable truth is the receipts/status.
There are **no Go `history`, `traces`, `trace_runs` or `spans` compatibility writes
in this first package**. The Go history reader and trace-backed v2 providers
remain M4 owners; native spans/logs/metrics do not imply those read models exist.

## Crash witnesses and acceptance gates

All are required before their owning package is accepted; all M2 gates before
M2 closure. Tests are future work, not executed for this design revision.

- Intake: same seed unchanged/changed payload, omitted ID, accepted base64
  variants, newly registered function, distinct caller IDs sharing seed;
  exact expiry equality/after-expiry and bounded prune; two SQLite pools racing;
  Go float64/reserved-name/aliases/auth/unsupported cases before mutation.
- Schema: both real Go→Rust→Go and Rust→Go→Rust reopen/migration sequences;
  unchanged shared ledger/records, additive native ledger, BLOB typed event/run
  lookups, actual finish fields. Obsolete/future/gapped schema refusal; old
  unversioned intents blocked without user-store deletion.
- Preparation: stop before CAS, after CAS/before script, after script/before
  outcome. One persistent immutable witness, exact apply bytes, immediate
  scheduling for future ts with future queue at. Concurrent prepare/expired
  claim CAS loses safely. Unsupported source/witness produces no effects.
- Scheduling: lost reply, consumer finishes before outbox reconciliation,
  delayed old writer inside/outside claim window, seen and dedupe expiry after
  finish; permanent tombstone prevents resurrection. Foreign-state preflight,
  start collision skip receipt, stale SQL outcome CAS, no outbox Failed status.
- Lua: seed wrong key types, malformed partition/item JSON, noninteger/overflow
  counters, invalid scores/tokens/keys at each read path: rejected before first
  write. Inject unexpected postwrite script error: observed partial state is
  unknown/blocked with truthful evidence, never asserted rolled back or repaired
  by blind rerun. Stop/restart AOF qualification uses acknowledged-write
  assumption explicitly.
- Scanner/lease: automatic partition discovery and due checks; no-record or
  foreign items byte-for-byte untouched, including scavenging; paused owner
  expiry/takeover advances epoch; stale renew/continue/retry/T1/T3 cannot write.
  Renew/scavenge race has one winner; lost claim/renew reply does no unauthenticated
  HTTP. Capture all native writes as catalog-script operations.
- HTTP: real local SDK server, initial rv=-1 then negotiated version, canonical
  signature/body/query/identity, exact saved bytes including Go escaping/numbers;
  fresh process replay carrying memoized output. Count SDK HTTP separately from
  user-step execution; precommit death may repeat external effects.
- Continuation: stop before send, after atomic commit, before reply and before
  successor dispatch; new process discovers successor with no old token. One
  save/stack append, correct pending/input accounting, one handoff. Same op
  ALREADY; new-op identical/different SaveStep duplicate preserves first output;
  viable existing same-run successor preserves bytes/indexes. Self/seen-only/
  foreign duplicate preserves Go durable effects and yields BLOCKED with no
  invented finish or resurrecting retries. Independent review of these edge
  fixtures is mandatory before implementing the collision branch.
- Retry: default/zero/configured retries, actual Go backoff and attempts,
  transport/parse/non-SDK errors, NoRetry/SDK 4xx matrix, valid/invalid RetryAt,
  retryable StepError then success, StepError exhaustion/NoRetry followed by
  error discovery and SDK catch or unhandled failure; enqueue failure consumes
  infra count only, no user attempt. Error-output duplicate asymmetry covered.
- Terminal boundaries: before T1 (HTTP may repeat); T1 lost reply or death before
  T2 (claimant finalizes without HTTP); T2 lost reply (verify one receipt/finish
  and generated rows); death before T3 (state retained); T3 lost reply (finished
  record, no queue/state); before T4 (SQL reconciler completes). Expired T2
  writer only inserts/verifies same receipt; stale T3 cannot mutate. Finish rows
  never multiply, and permanent tombstones survive seen/dedupe expiry.
- Internal events: preserved `_inngest.status`, pinned IDs, no duplicate rows on
  T2 retry, supported handler source intents, unsupported-handler skip evidence,
  recursion guard on finished/failed-triggered runs. Parent terminal result
  survives publish/outbox outage; child scheduling resumes from committed intents.
- Adoption: true Go-written live/checkpointed fixture, stopped Go owner,
  verified expired source lease, exact byte/TTL manifest, refused unsupported
  source, adoption lost reply/restart, actual Rust SDK replay and eventual
  terminal completion; separate SQL-only fixture does not substitute.
- Native status, logs/metrics/spans, bounded shutdown/dependency cancellation,
  authenticated topology failure and cluster refusal before effects; no false
  history/v2 compatibility assertion and no Go runtime in the executing path.

## Smallest next code package and review boundary

**Package A: fresh-store schedule recovery kernel.** The parent's reuse audit
and independent approval of r4's schedule/schema subset are recorded above.
Reuse/adapt audited code first. It intentionally stops before scanner/SDK effects,
with the full M2 gates above still open. Proposed files/interfaces:

- `rust/crates/inngest-service/native_migrations/000003_recovery_contract.sql`
  and `src/migrations.rs`: additive recovery columns including `match_evidence`,
  shape validation, version-3 registration and preserved prior rows.
- New `src/recovery/{mod.rs,intent.rs,outbox.rs,scripts.rs}` and
  `src/recovery/lua/schedule.lua`: `ScheduleSourceV1`, `PreparedScheduleV1`,
  `prepare(source, clock, ids) -> witness`, `claim_due`, `persist_prepared_cas`,
  `apply_schedule -> Applied|Already|Skipped|Stale|Blocked|Unknown`, and token-CAS
  outcome reconciliation. Rust owns all key/byte/hash construction.
- `src/valkey.rs` (or dedicated recovery connection module): authenticated
  topology verification, bounded no-auto-retry execution and typed uncertainty.
  Keep health PING independently usable.
- `src/intake.rs` integration **coordinated with its owner**: store source v1
  with app/config facts and immediate availability, remove old effect-shaped
  ID/timing behavior. No registration/alias rework is part of this package.
- `src/config.rs`, `src/lib.rs`, `src/main.rs`: validated deadlines, explicit
  fresh-store worker activation/readiness, lifecycle and native status route;
  new `src/recovery/status.rs` as needed. Worker never activates against foreign
  Go execution state. No scanner or SDK-success placeholder.

Package A acceptance is the schema/preparation/schedule/topology/unknown/status
subset of the matrix, including real authenticated Valkey lost-reply and stale
writer tests, stored witness/Go byte comparison and real SQLite ledger/readers.
The parent owns the SQLite proof scripts; coordinate their receipts rather than
edit or replace them here. Code/test authors must use the repository's test
review workflow; this document executes static checks only.

**Following packages:** B scanner/lease/scavenge and ordinary StepRun success +
atomic handoff; C terminal/internal events and reconciliation; D retry/error
parity plus independently reviewed duplicate-collision branches; E offline
Go-store adoption/resumption. B–E can be staged more finely, but their integrated
fault/observation proofs and all acceptance above are prerequisites to M2 closure.
The roadmap's “continuation intent” invariant is fulfilled by the atomic durable
handoff/receipt instead of a separate SQL continuation intent; parent must align
its terminology when accepting r4, without deleting its recovery witnesses.

**Genuinely open gates:** independent implementation acceptance beyond the
approved Package A design; exact generated metadata/
queue encoder conformance; duplicate-collision/error-save edge proof; reviewed
one-run adoption inventory/import and actual resumption; integrated recovery,
SQLite and observer evidence. These do not require another user decision to
prepare and implement the approved fresh-store kernel. The audit's selective
reuse decision controls that implementation. M3–M7, Postgres/full API/history/trace parity,
cluster/platform recovery, retention bounds, deployment inventory and literal
zero-Go product/required-tooling completion remain controlling work. Temporary
Go oracle tooling must leave at the final zero-Go gate.

## B–E implementation-design review, 2026-10-28

Independent review `m2-runtime-ownership-design-review-20261028-02` approves
bounded B–D implementation design. Parent acceptance covers proceeding with
inactive queue ownership/continuation, terminal and retry packages, subject to
their stated real-store/fault/Go-byte code acceptance gates. Package A's four
native kernel code findings remain under repair and no worker is activated.

The review found Package E lacked native SQL lifecycle bootstrap for a Go-only
store. Adoption step 4 now requires that projection and manifest confirmation
in one insert-or-verify transaction, preserving original BLOB associations and
rejecting conflicts. E acceptance must start with actual Go SQL/state/queue and
no native lifecycle rows, kill/restart around confirmation, automatically claim
the original ready item, replay its saved output and complete T1–T4. This design
clarification does not count as executed adoption or E code acceptance.

### Preparation integration boundary under implementation

`inngest_service::schedule_dispatch::prepare_next` is an inactive library
boundary: sample Valkey TIME, claim SQL with a two-second SQL deadline, validate
canonical source/tenant binding, persist or reload the complete witness, and
verify its source digest before exposing it. It performs no EVAL and starts no
worker. Invalid old source is retained as a blocked outbox; a mismatched valid
witness halts the run/shared queue through durable SQL blocks. Interrupted SQL
may have committed and must be reloaded rather than treated as absence.

The effect dispatcher, actual native BlockingPolicy adapter, receipt/status
association reconciliation and fail-closed restart behavior after unconfirmed
block persistence remain separate integration gates. This preparation API is
not full Package A or a queue execution claim.

### Effect dispatch restart mechanism under design review

The prepared payload/hash is a durable before-effect marker. The publisher must
not lose the requirement to inspect that marker after an unconfirmed effect or
blocking-policy write. The proposed integration adds bounded read-only native
receipt inspection: a matching permanent immutable receipt proves prior apply
regardless of consumer progress; absent receipt plus residual per-run effects is
uncertain and halts the shared queue; completely absent run effects are retryable
only after the previous server-time claim deadline, so a delayed old command
cannot acquire authority. Before the deadline the recovery state waits.

This proposal is under independent design review
`m2-effect-dispatch-recovery-design-review-20261028-01`, not accepted activation
code. All mutation clients must respect unresolved markers and persistent blocks.
A live, newly prepared private handle may authorize one owned send; existing
prepared rows require recovery inspection. Confirmed apply must continue to
allow legitimate consumer progress before SQL outbox reconciliation, so this
must not become a hidden blanket pending-outbox barrier. An unconfirmed block
write remains fatal, and neither process restart nor a fresh claim may erase
its durable pre-effect marker. Exact APIs and proof obligations are the next
integration decision.
