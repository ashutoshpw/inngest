> **HISTORICAL r3 — superseded in full by [current r4](m2-recovery-design.md).**
> This is review history, not an implementation contract. Its open D1–D7, GC,
> collision-as-failure, schema and read-only Go-fixture rules no longer apply.

# M2 bounded event-to-result recovery design

**State:** revision 3 (2026-10-28), answering the fresh independent review's
four P1 findings. P1-A (seed identity and run deduplication) is in the intake
code: function-scoped event-ID dedupe, removal of seeded receipts, and the
omitted-ID fill. P1-B, P1-C and P1-D are answered here **as design only**. Their
open choices are listed under
[Open decisions and blocked work](#open-decisions-and-blocked-work). No outbox
worker, queue consumer or SDK execution exists. Queue and SDK implementation
stays blocked until a fresh independent review accepts this revision; the
integrated fault tests below must then pass. This document does not by itself
prove correctness.  
**Date:** 2026-10-28.  
**Scope:** one registered ordinary single-step HTTP function, one event per
request, one local SQLite + authenticated standalone Valkey deployment, one Rust
service binary, and no concurrent Go owner. This is not production activation,
cutover, or an exactly-once claim.

## Revision history

- **r1 (2026-10-28).** Single-event intake and outbox, Redis ownership fencing,
  checkpoint/discovery recovery, terminal-intent reconciliation.
- **r2 (2026-10-28), after the first independent review (five P1, one P2).**
  Separate native schema ledger; immutable outbox witness; continuation intent
  before SaveStep; fenced predecessor handoff and scavenging; SQL terminal
  receipt as the post-cleanup recovery entry; sole finish-row owner; Go
  `float64` normalization of the seeded-receipt digest.
- **r3 (this revision), after the fresh review (P1-A to P1-D).**
  - *P1-A:* the seed now only sets the internal ID. r2's seeded receipt, its
    payload digest and the changed-payload `409` are removed; Go returns none of
    them. Every accepted request stores an event and is matched against the
    functions registered at that moment. Function-scoped event-ID
    deduplication with Go's fixed 24-hour window is implemented. An interim
    change that left an omitted `id` empty was withdrawn after source review
    confirmed that Go fills it.
  - *P1-B:* replaces r2's two-commit create/enqueue, read-back verification
    and SQLite-gated consumer check. The replacement is one atomic schedule
    script over a complete v2 witness, plus a Valkey run record (receipt, phase,
    tombstone), deadline-fenced attempts and token-conditional SQLite
    outcomes. Schedule effects apply immediately; a future `ts` changes only
    the queue score (r2 delayed the whole intent).
  - *P1-C:* replaces r2's continuation intent with one atomic continuation
    commit (SaveStep, successor enqueue, predecessor ack, owner release).
  - *P1-D:* specifies terminal phases, insert-or-verify SQL, sole writers,
    retention and GC, and a crash-boundary matrix.
  - Superseded r2 rules are quoted in
    [Appendix: superseded r2 rules](#appendix-superseded-r2-rules).
  - Accepted scope is unchanged. M2's Go readback is native status plus
    low-level Go `GetEvent`/`GetFunctionRun`, and Go trace/history APIs stay
    in M4. M2 keeps a separate native migration ledger, one Rust owner with no
    concurrent Go service, and no exactly-once claim for external effects.

## Admission boundary

The service accepts only a request to `/e/{key}` whose key exactly matches a
configured event key. The body is one JSON event object with a nonempty `name`
and an object `data` field; `id` is optional, as in Go. The service accepts one
event per request and exact event-name triggers, and returns Go's envelope
`{"ids":["<internal ULID>"],"status":200}`. Public event-key authentication is
separate from the registration/control signing key; event keys are explicit
runtime configuration.

**Seed and event identity.** The `x-inngest-event-id-seed` header follows Go's
`millis,base64-entropy` contract, including Go's tolerance of CR/LF and of
noncanonical unused padding bits. A valid seed determines the 16-byte internal
ULID; otherwise each request gets a fresh one. The seed carries no receipt,
fingerprint or conflict. Every accepted request inserts its own `events` row,
including a same-seed retry with identical or changed content. Duplicate
`internal_id` values are allowed, as noted in Go's `NewBaseTrackedEvent`
(`pkg/event/legacy_types.go:17-25`). Each request is matched against the
registrations current at that time, and the same seed always returns the same
response.

If `id` is absent or empty, intake sets it to the internal ULID string before
persistence and scheduling, as Go does (`pkg/event/legacy_types.go:28-30`). Both
Go `/e/{key}` handlers call that code: `pkg/api/service.go:138` and
`pkg/devserver/service.go:416`. That value is stored in `events.event_id`
(`cqrs.ConvertFromEvent`, `pkg/cqrs/events.go:19`). It is sent as `event.id` in
the tracked event and SDK payload, and it is the run-deduplication key.

Go's `GetEvent` runs `SELECT * FROM events WHERE internal_id = ?` as `:one`.
The query has no index or `ORDER BY`, so for a duplicated seeded ID it returns
the earliest-inserted row (rowid order). Rust does not alter this.

**Normalization.** The normalizer:

- removes top-level `data._inngest`;
- defaults `user` to an empty object;
- fills an absent `ts` from receipt time;
- rejects reserved `inngest/` names case-insensitively;
- validates the 1980–2100 timestamp range;
- converts `data` and `user` numbers through Go's `float64` decoding, so
  stored and scheduled bytes match Go's `map[string]any` round trip.

**Rejection before mutation.** M2 rejects the following before any durable
mutation and never returns a successful placeholder:

- sessions and event batches;
- wildcard or expression triggers, and cron;
- custom idempotency or rate limits, debounce, concurrency, singleton and
  throttle;
- cancellation;
- retries outside the admitted HTTP step profile;
- unsupported URI or protocol settings.

It accepts only absolute `http`/`https` step URIs. WebSocket and Connect are
refused before event mutation. An omitted retry count resolves to Go's default
of four retries.

This admission is narrower than the Go API in
[`pkg/api/api.go`](../../../../../pkg/api/api.go) and the runner in
[`pkg/execution/runner/runner.go`](../../../../../pkg/execution/runner/runner.go).
Go remains the compatibility oracle, but no Go runtime or helper participates in
the Rust event-to-result path.

**Tenant.** The local self-host profile uses Go's fixed tenant IDs during the
transition: account `00000000-0000-4000-a000-000000000000` and environment
`00000000-0000-4000-b000-000000000000`. The environment goes into
`function_runs.workspace_id`, and both IDs are recorded on Rust-owned dedupe and
outbox rows. Go's `InsertEvent` omits the legacy `events.account_id` and
`events.workspace_id` columns, so Rust leaves them `NULL`. Tenant selection is
not yet a general multi-tenant admission contract.

## Run deduplication (P1-A)

**Go contract.** For an event-triggered run, Go's key is
`XXHash(function UUID) + "-" + XXHash(Event.ID)`, using base-36 xxhash64
(`pkg/execution/executor/executor.go:715-738`). `Event.ID` comes from the
already-filled event (`pkg/execution/runner/runner.go:698`), so the
internal-ULID fallback inside `idempotencyKey` is never reached on the
`/e/{key}` path.

State creation runs `SET {estate:<account>}:key:<key> <run> NX GET EX 86400`
(`pkg/execution/state/redis_state/redis_state.go:403-442`). Either of these
suppresses the new run:

- a live run ID;
- a `-<run>` tombstone, written at deletion with `XX KEEPTTL`
  (`redis_state.go:1186-1189`).

The event row is still stored (`runner.go:322`). The window is 24 hours from the
first `SET` and is not extended by completion
(`consts.FunctionIdempotencyPeriod`).

**Rust (implemented; native migration 2).** The table is
`native_function_event_dedupe(account_id, workspace_id, function_id, event_id,
run_id BLOB(16), created_at_ms, expires_at_ms)`, with primary key
`(account_id, workspace_id, function_id, event_id)` and an `expires_at_ms`
index. Intake does the following inside its `BEGIN IMMEDIATE` transaction,
after the write lock is held:

1. Read the host clock once (`now`).
2. Delete at most 256 rows with `expires_at_ms <= now`.
3. For each matching function, run
   `INSERT … ON CONFLICT … DO UPDATE … WHERE existing.expires_at_ms <= now`
   with `expires_at_ms = now + 86 400 000`.
4. Zero affected rows means a live key: that function gets no run, status or
   intent, and the event row is kept. Otherwise the run row, status row and
   schedule intent are inserted in the same transaction.

`BEGIN IMMEDIATE` serializes intake across pools and processes that share the
file. A key is retained for exactly its 24-hour window, whether or not its run
has completed. An expired row is inert and may be pruned at any time; no other
record depends on it. Rust does not write Go's `{estate:<account>}:key:*`
entries. SQLite is the sole M2 authority, and no Go scheduler may run against a
Rust-written store.

**Evidence status.** After the dedupe change the parent reported 43 passing
Rust service tests, covering:

- duplicate caller IDs with no seed, with different seeds, and with changed
  content;
- a later-registered function;
- exact window length, expiry replacement and pruning;
- two independent SQLite pools racing on one caller ID;
- native migration 1→2 preserving outbox rows.

The current code also removes seeded receipts and restores the omitted-ID fill.
Revised results for those changes have not been reported yet: same-seed replay,
changed payload, new function after a prior event, expiry, and different caller
IDs with one seed.

**Remaining differences from Go.** All are explicit, and none widens M2.

1. **Boundary instant.** Valkey expires a key only once its clock is past the
   expiry, so Go still suppresses at exactly `created + 24h`. Rust's `<=`
   treats that millisecond as expired. Using `<` in both the replace and prune
   predicates would give instant parity (D5).
2. **Clock and origin.** Go measures from its `SET`, on the Valkey clock, at
   scheduling time. Rust measures from the post-lock read of the host clock at
   intake. The M2 profile runs on one host. A backward clock step lengthens
   suppression; a forward step shortens it.
3. **Key form.** Go hashes both parts with 64-bit xxhash; Rust stores raw IDs.
   A suppression caused only by an xxhash collision therefore does not happen
   in Rust.
4. **Duplicate while the first run is live.** Go reuses the existing run ID and
   retries its start enqueue (`executor.go:1596-1632`, `1763`). If that start
   item was dequeued more than an hour earlier, Go enqueues a second start item
   for the live run; the queue `seen` TTL is one hour in the self-host
   composition (`pkg/devserver/devserver.go:364`). Rust suppresses the
   duplicate entirely.
5. **Go-written stores.** Go's live keys are hashed and cannot be mapped into
   the Rust table (D2).

## Durable records and owners

SQLite remains the durable API/read-model store; standalone Valkey remains the
run-state and queue store. M2 adds Rust-owned tables through a separate
`native_schema_version` ledger and does **not** advance the shared
`goose_db_version` beyond what the still-running Go binary understands. The M1
Rust migrator rejects unknown Goose versions, and an older Go Goose binary may
reject a newer shared version. Native migrations must not alter Go-owned tables
in ways older Go readers cannot tolerate.

| Table | Role in r3 |
|---|---|
| `native_function_event_dedupe` | Function-scoped event-ID run dedupe (above). |
| `native_event_receipts` | Created by native migration 1. It is no longer read or written and has no semantics; a later append-only native migration may drop it. |
| `native_run_status` | Maps a run ULID to `queued`, `running`, `completed`, `failed` or `skipped`. Only forward, conditional transitions are allowed. |
| `native_outbox` | Schedule intents (v2 witness payload), claims and outcomes. Claim and outcome writes are conditional on the claim token, and `claim_until` holds Valkey time. D4 adds `outcome`. |
| `native_finalizations` | Primary key is the run ULID. `payload` holds the immutable terminal payload; `reconciled_at` marks confirmed Redis cleanup and ack. Rows are never deleted in M2. |

`events`, `function_runs` and `function_finishes` remain Go compatibility read
models. They use 16-byte BLOB ULIDs, and the legacy event tenant columns stay
`NULL`. The T2 transaction is the only M2 writer of `function_finishes`.

SQLite runs with WAL and `synchronous=FULL`. A 2xx intake response follows the
commit of the event row, the dedupe reservations, the matching run and status
rows, and the schedule intents. An event fans out to every active function with
an exact matching trigger; an event that matches nothing is still stored, as in
Go.

**Valkey keys.** Rust uses Go's key formats. The self-host composition shards
run state per run (`AlwaysShardOnRun`, `pkg/devserver/devserver.go:303`):

- `{estate:<run>}:metadata:<run>`
- `{estate:<run>}:bulk-events:<fn>:<run>`
- `{estate:<run>}:actions:<fn>:<run>`
- `{estate:<run>}:stack:<run>`
- `{estate:<run>}:inputs:<fn>:<run>`
- `{estate:<run>}:pending:<fn>:<run>`

Queue keys use the `{queue}:` prefix.

**Run record.** Rust adds one hash per Rust-scheduled run,
`{estate:<run>}:native:run:<run>`. Go readers ignore it.

| Field | Meaning |
|---|---|
| `v` | Record format version (1). |
| `sched` | SHA-256 of the schedule witness, written once. |
| `phase` | `scheduled`, `finalizing` or `finished`. |
| `cur` | ID of the run's single live queue item; empty after finish. |
| `epoch` | Owner epoch. |
| `tok` | Owner token. |
| `exp` | Owner expiry, in Valkey milliseconds. |
| `lease` | Item lease ULID the owner holds. |
| `max_exp` | Latest owner expiry ever granted; used by GC. |
| `commit:<step>` | Digest of the single continuation commit for that step. |
| `last_op` | Digest of the most recent successful owner operation; detects lost replies. |
| `term` | Terminal payload; dropped at cleanup. |
| `term_sha` | Digest of the terminal payload; kept after cleanup. |
| `fin_at` | Finish instant. |

**Size limits (unchanged).** Event bodies and step outputs are limited to
64 KiB, and any SDK request over 1 MiB is rejected before network access. The Go
`/v0/runs/{runID}/batch` and `/actions` `use_api` paths are not part of M2. M2
accepts only StepRun continuation and ordinary completion. Any other opcode
fails the run durably through the terminal path; it is never ignored or retried
as a transport failure.

**Readback (unchanged).** Run status is served by the native Rust API from
`native_run_status`. The compatibility oracle reads the Go `GetEvent` and
`GetFunctionRun` SQL owners plus Redis state and queue. M2 does not claim the Go
devserver's trace-backed v2 run provider or the `history` reader; both stay M4
parity work.

## Redis execution model

**Topology (D1).** Every M2 run mutation is a Rust-owned Lua script. One atomic
script may touch the run's `{estate:<run>}` keys, its run record and `{queue}`
keys. This is valid only on a non-cluster keyspace. The outbox worker and
consumer refuse to start unless `INFO cluster` reports `cluster_enabled:0`, and
every key is still passed in `KEYS`. Cluster and Sentinel remain later platform
gates.

**Durability assumption.** The invariants assume Valkey does not lose
acknowledged writes. AOF stays enabled for process-restart tests; recovery from
a Valkey crash or data loss remains a later gate.

**Clocks.** Every lease, claim deadline, expiry and GC decision is evaluated
inside a script against Valkey `TIME`. Deadlines stored in SQLite are copied
from a `TIME` read taken immediately before. Only the dedupe window uses the
host clock, for both write and comparison.

**Fencing rules.**

1. **Closed writer set.** Only the scripts in the catalog below change M2 run
   state, queue items or run records. Scanner index maintenance (partition
   peek, partition lease, pointer repair) may move pointers but never writes
   items, state or records.
2. **No hidden retries.** The Redis client never retries a script on its own. A
   lost or timed-out reply is `Unknown`; it is never taken to mean committed or
   absent.
3. **Byte-identical re-sends.** A re-sent call uses identical `ARGV`. Success
   of an earlier send is detected by stored digests (`sched`, `commit:<step>`,
   `term_sha`, `last_op`), never by re-reading mutable state.
4. **Bounded validity.** Every schedule call carries its outbox claim deadline;
   every owner call carries epoch, token and lease. A script makes no write
   once `TIME` reaches the deadline, or when the owner fields differ or have
   expired.
5. **No overlap.** A new outbox claim, or a new owner, is granted only after the
   previous deadline or expiry has passed in Valkey time. Once a successor
   exists, no earlier attempt's script can still succeed.
6. **`Unknown` blocks negative outcomes.** An attempt with any `Unknown` reply
   may record only an outcome proven by a digest match (`applied`). It never
   records `skipped`, `blocked` or a failure. Instead it stops, lets its window
   expire, and the next attempt decides.

**Script catalog.**

| Script | Caller | Fence | Atomic effect | Lost-reply detection | Results |
|---|---|---|---|---|---|
| `schedule` | Outbox worker | Claim deadline; record absent or same `sched` | Create Go state and the start item; create the run record | `sched` | `APPLIED`, `ALREADY(phase)`, `STALE`, `CONFLICT`, `FOREIGN`, `DUPLICATE_ITEM` |
| `claim` | Scanner | Item lease expired; record present; item is `cur`; no live owner | Lease the item; increment `epoch`; set owner fields | — | `CLAIMED(phase, epoch, term?)`, `NO_RECORD`, `RESIDUAL_REMOVED`, `NOT_CURRENT`, `BUSY`, `LEASED`, `NOT_FOUND` |
| `renew` | Owner | Epoch, token, `exp > TIME` | Rotate token; extend lease and expiry | `last_op` | `RENEWED`, `ALREADY`, `LOST` |
| `scavenge` | Scanner | Lease expired | Clear owner fields; requeue the item as Go's `Requeue` does | — | `REQUEUED`, `NOT_EXPIRED`, `NOT_FOUND` |
| `mark_started` | Owner | Epoch, token, lease | Go `updateMetadata.lua` start write | `last_op` | `OK`, `ALREADY`, `LOST` |
| `continue` | Owner | Epoch, token, predecessor lease | SaveStep, request version, successor enqueue, predecessor ack, owner release | `commit:<step>` | `APPLIED`, `ALREADY`, `LOST`, `CONFLICT` |
| `retry` | Owner | Epoch, token, lease | Requeue `cur` with the next attempt and backoff; release owner | `last_op` | `REQUEUED`, `ALREADY`, `LOST` |
| `terminal_intent` | Owner | Epoch, token, lease | Set `phase=finalizing`, `term`, `term_sha`, `fin_at` | `term_sha` | `OK`, `ALREADY`, `LOST`, `CONFLICT` |
| `finalize_cleanup` | Owner | Epoch, token, lease; matching `term_sha` | Delete Go state; ack `cur`; set `phase=finished`; drop `term` | `phase` + `term_sha` | `DONE`, `ALREADY`, `LOST`, `CONFLICT` |
| `gc` | Reconciler | SQLite preconditions; `TIME` past the GC horizon | Delete the run record | — | `DELETED`, `NOT_ELIGIBLE` |

`LOST` and `STALE` results never write. Conditional SQLite writes complete the
fencing:

- Outbox claims and outcomes require the current `claim_token`.
- `native_run_status` only moves forward: `queued`→`running`→terminal, or
  `queued`→`skipped`.
- Only T2 writes a terminal status.
- No outbox path ever writes `failed`.

## Schedule effect (P1-B)

### Witness (outbox payload v2)

The witness is fixed once (D3) and never regenerated. It contains:

- `v: 2`, kind, run ID, account, workspace, **app ID**, function ID, version and
  slug, the effective event ID, and the dedupe reservation (informational).
- `state.events`: the exact value of `{estate:<run>}:bulk-events:<fn>:<run>`,
  that is, Go's `json.Marshal` of the one-event array.
- `state.metadata`: the exact field/value strings that Go's `new.lua` stores.
  `new.lua` re-encodes `id` and `ctx` with `cjson` and applies `tostring` to
  scalars. The fields are:
  - `id`;
  - `status` (0, scheduled);
  - `debugger`, `runType`, `version`;
  - `rv` (−1);
  - `ctx` (function slug, event-ID mapping, debounce flag, trace carrier);
  - `die`;
  - `sid` (span ID);
  - `sat` (0);
  - `schat`;
  - `hasAI`;
  - `state_size`, `event_size`;
  - `step_count` (0), `metadata_size` (0).
- `queue.job_id` = `<fn UUID>:<XXHash(fn UUID)>-<XXHash(event ID)>`
  (`executor.go:1763`), and `queue.item_id` = `queue.HashID(job_id)`.
- `queue.item`: the exact `QueueItem` JSON that Go's producer passes to
  `enqueue.lua`:
  - `id`;
  - `at` (scheduled milliseconds; priority factor 0);
  - `wt` and `eat`;
  - `wfID`, `wsID`;
  - `genID` 1;
  - `data`: `groupID` (UUIDv4), `wsID`, `kind` `start`, `identifier`, `atts`
    0, `maxAtts`, the source-edge `payload`, and `metadata` with trace
    carriers.
- `queue.score`: Go's `QueueItem.Score`. That is the run ULID's millisecond time
  for items due within two seconds, and `at` otherwise
  (`pkg/execution/queue/item.go:186-234`). Job promotion is off in the
  self-host composition, so there is no promote item.
- `queue.partition`: the function partition ID and the exact partition JSON,
  stored with `HSETNX`.
- The single receipt instant used for `wt` and `eat`.

Pointer scores derived at apply time (`max(score, TIME)`) are not witness
fields. `sched` is the SHA-256 of the stored payload bytes. Run, group and span
IDs, trace carriers and timestamps are generated once. Redis results must equal
the witness byte for byte. Comparison with a Go-written fixture for the same
inputs is structural, ignoring those generated fields.

The current intake still writes unversioned payloads. Those payloads use a
non-Go queue ID (`<fn>:<run>:start`) and delay future-`ts` intents through
`available_at`. Go creates state at once and enqueues it with a future `at`
(`executor.go:1323-1330`, `1858`), so r2's delayed intent is withdrawn (D3). The
worker never applies a payload without `v: 2`; it records `blocked`
(`unsupported_payload_version`). No worker has ever run against an M2 store,
so development stores that hold older intents must be recreated.

### `schedule` script

```text
now := TIME
if now >= deadline                                  -> STALE           (no writes)
rec := HGETALL run_record
if rec.sched == sched_sha                           -> ALREADY(rec.phase)
if rec.sched present                                -> CONFLICT        (no writes)
if any Go state key for this run exists             -> FOREIGN         (no writes)
if HEXISTS item_hash item_id or EXISTS seen:item_id -> DUPLICATE_ITEM  (no writes)
SET events; HSET metadata fields verbatim
HSET item_hash item_id item_json; ZADD fn_ready score item_id
HSETNX partition_map; update global and account pointers as Go's
    enqueue_to_partition does, with partition time max(score, now)
HSET run_record v=1 sched=sched_sha phase=scheduled cur=item_id epoch=0 max_exp=0
-> APPLIED
```

The record is checked before `seen:`, so the run's own dequeue marker never
looks like a collision. The record stays after completion as a tombstone until
GC.

### Outbox claim and outcome

**Claim.** Inside `BEGIN IMMEDIATE`, with `vnow` read from Valkey `TIME`
immediately before:

```sql
UPDATE native_outbox
   SET claim_token = :t, claim_until = :vnow + TTL, attempts = attempts + 1
 WHERE id = :id AND outcome IS NULL AND available_at <= :now
   AND (claim_until IS NULL OR claim_until <= :vnow);
```

**Outcome.** Each outcome is one `BEGIN IMMEDIATE` transaction. Every statement
also requires `claim_token = :t AND outcome IS NULL`.

| Script result | SQLite transaction |
|---|---|
| `APPLIED`, `ALREADY` (any phase) | Set `outcome='applied'` and `completed_at`. |
| `DUPLICATE_ITEM`, with no `Unknown` reply in this attempt | Set `outcome='skipped'`. Move `native_run_status` to `skipped` where it is `queued`. Delete the run's own `function_runs` row where no `function_finishes` row exists (D6). Keep the dedupe row. This mirrors Go, which deletes the new state and tombstones its key when the start job already exists for another run (`executor.go:1864-1901`). |
| `CONFLICT`, `FOREIGN` or an unsupported version, with no `Unknown` reply | Set `outcome='blocked'` and `last_error`. Status and Redis do not change. The native status API reports the blocked outcome alongside `queued`, and the consumer refuses the run. |
| `STALE`, transport error, `Unknown` | Write `last_error` only. The row is retried with the same payload after the claim expires. |

After an outcome is recorded no further claim is possible. Together with rules
5 and 6, this means no older script can change Redis afterwards.

### Race and crash outcomes

| Case | Result |
|---|---|
| Worker dies before the script runs | Nothing in Redis; a later claim applies. |
| Script applied, reply lost | A later attempt gets `ALREADY` and records `applied`. |
| Consumer finishes the run, even through cleanup, before reconciliation | `ALREADY(finished)`; recorded as `applied`; nothing is recreated. |
| Retry before the start item's one-hour `seen` marker expires | `ALREADY` from the record; `seen` is not consulted for the run's own item. |
| Retry after the `seen` marker expires | `ALREADY` from the record; no second start item. |
| Stale delayed writer | Past its deadline: `STALE`. Within it: `ALREADY`. No writes either way. |
| Stale writer after record GC | GC waits until every claim deadline has passed, so the writer gets `STALE`. |
| Item visibility (the gate) | Item, Go state and record appear in one script. `claim` also refuses items without a record or that are not `cur`. |
| Start job ID still owned by another run (same function and event ID, after the 24-hour window) | `DUPLICATE_ITEM`, no writes, outcome `skipped`. |
| Conflicting record or foreign state | `blocked`; Redis untouched; no SDK call. |

## Worker ownership and fencing

The Redis item lease controls visibility and retry, and `claim` writes the owner
fields atomically with the lease. A lease ULID embeds an expiry computed from a
Valkey `TIME` read; the script checks `TIME < expiry <= TIME + max`. `claim`
refuses an item in three cases:

- another owner is still unexpired;
- the item is not `cur`;
- the item has no run record. Such an item is Go-written or foreign and is never
  executed (D2).

An item of a `finished` run is removed with Go dequeue semantics and no SDK
call, because the run's state is gone.

**Renewal.** Renewal rotates the token. A renewal whose reply is lost is re-sent
byte for byte, and `ALREADY` means the new token took effect. If renewal is not
confirmed before the current expiry minus a safety margin, the worker cancels
HTTP and sends no further owner script.

**Scavenging.** Scavenging requires only a lease that has expired in Valkey
time. It clears the owner fields and requeues the item as Go's `Requeue` does,
without needing the expired worker's token. Renewal and scavenging race on the
same record and item; the loser makes no change. A run has at most one live
item (`cur`), so adjacent items cannot pass ownership back and forth.

**Before the first SDK request** for a claimed item, the worker checks SQLite:

- there is no `native_finalizations` row;
- the status is `queued` or `running`;
- the schedule outcome is neither `blocked` nor `skipped`.

If any check fails, it makes no SDK call and no Redis write, and it reports the
run. Otherwise it moves status from `queued` to `running` conditionally. On
attempt 0 of the start item it sends `mark_started`, Go's start-time
`UpdateMetadata` (`executor.go:2306`). As in Go, an `Unknown` result does not
block the request, and the write is idempotent.

SDK requests are at-least-once: user step code can run again if a worker loses
its lease or dies before its `continue` commit. M2 makes no exactly-once claim
for external effects.

## Step continuation (P1-C)

This path applies when the SDK response contains exactly one `StepRun` opcode.
All inputs are fixed once per SDK response and held in memory, so a re-send is
byte for byte identical. They are never persisted separately or regenerated.

- **Step output.** Go's `GeneratorOpcode.Output` for `StepRun`,
  `json.Marshal(map[string]any{"data": gen.Data})`
  (`pkg/execution/state/opcode.go:140-143`). The bytes are `{"data":`, then
  Go-compacted `Data` with `<`, `>`, `&`, U+2028 and U+2029 escaped, then `}`.
  Absent data gives `{"data":null}`. The output must fit the 64 KiB limit and
  Go's state-size check.
- **Request version.** If the stored `rv` is −1, the negotiated version is
  written with Go's `updateMetadata.lua` semantics and the values Go passes
  (`executor.go:3958-4001`).
- **Successor.**
  - Job ID is `<fn UUID>:<idempotency key>-<step ID>` (`executor.go:4255`);
    item ID is `HashID(job ID)`.
  - Item JSON is exact: kind `edge`; a new UUIDv4 `groupID`; edge outgoing =
    step ID, incoming = the current incoming; attempt 0; Go's `maxAtts`;
    `genID` 1.
  - `at`, `wt` and `eat` all come from one `TIME` read, and the score follows
    Go's rule.
- **Predecessor.** `cur` and this owner's lease ULID.
- **`commit_sha`.** SHA-256 over all of the above.

```text
now := TIME; rec := HGETALL run_record
if rec["commit:"..step] == commit_sha                         -> ALREADY
if owner (epoch, tok, exp > now) or predecessor lease differs -> LOST     (no writes)
if rec.phase ~= scheduled or pred ~= rec.cur                  -> LOST     (no writes)
if rec["commit:"..step] present or HEXISTS actions step       -> CONFLICT (no writes)
if succ == pred or HEXISTS item_hash succ or EXISTS seen:succ -> CONFLICT (no writes)
saveResponse.lua effects: HINCRBY state_size and step_count; HSET actions step output;
    RPUSH stack step; SREM pending step
if rv_update present and metadata rv == -1: updateMetadata.lua effects
enqueue successor (Go enqueue semantics); dequeue predecessor (Go dequeue semantics,
    SETEX seen:pred 3600)
HSET run_record cur=succ tok="" exp=0 lease="" "commit:"..step=commit_sha last_op=commit_sha
-> APPLIED
```

SaveStep, successor activation, predecessor ack and owner release are one
commit. There is therefore no intermediate state, such as after the save but
before the enqueue, or after the enqueue but before the handoff. The successor
holds the memoized bytes, so its replay request does not call the user step
again.

r2's separate continuation intent is no longer needed:

- A crash before the commit leaves nothing to recover.
- A crash after it leaves only Go-format state and the successor item, which
  any process can claim without the old token.

A step is committed at most once per run, so the step is pushed to the stack
exactly once by construction. Two cases deliberately fail closed where Go would
continue (D6):

- a second commit for an already committed step;
- a successor job ID that is already present or `seen`.

In both cases Go keeps the first output and treats the enqueue as a duplicate,
which can stall the run (`executor.go:4471-4475`, `maybeEnqueueDiscoveryStep`).
In Rust, on `CONFLICT` the owner fails the run with a system error through the
terminal path.

| Crash or race edge | Durable state | Next action |
|---|---|---|
| Before the commit is sent | Predecessor leased; no step saved | The lease expires and the item is scavenged; a new owner runs the step again. The repeat is counted and allowed. |
| Commit applied, reply lost | Step saved; successor visible; predecessor acked; `commit:<step>` set | Re-send gets `ALREADY`. If the worker died, any process claims the successor. |
| Lease lost before the commit | Nothing written | The script returns `LOST`, and a new owner runs the step again. |
| After the commit | Successor holds the memoized step | The successor's SDK request replays the saved bytes; the user step is not called again. |

## Terminal finalization (P1-D)

A run becomes terminal in M2 on any of these:

- a function-completion response;
- an unsupported opcode;
- a non-retriable error;
- retry exhaustion;
- a `continue` conflict.

The owner builds one immutable terminal payload:

- **`function_finishes` values.**
  - `status`: Go status text, `Completed` or `Failed`.
  - `output`: exactly what Go's history driver writes, which is `{}` when there
    is no result and otherwise its marshalled `Result.Output`
    (`pkg/cqrs/base_cqrs/history_driver.go:111-139`).
  - `completed_step_count`: 0, as Go writes.
  - `created_at`: the finish instant, stored as Go-parseable SQLite timestamp
    text.
- **Native terminal status.**
- **Generated events, with pinned IDs.**
  - `inngest/function.finished` uses a ULID generated once; Go draws a fresh
    one (`finalize.go:701`).
  - On failure, `inngest/function.failed` uses the run ID string as its `id`
    (`finalize.go:720`).
  - Both carry Go's `data` (function slug, run ID, triggering event, result or
    error, `_inngest.status`) and timestamps from the same instant.
- **`term_sha`**, the SHA-256 of the payload.

### T1 `terminal_intent` (owner-fenced)

T1 sets `phase=finalizing`, `term`, `term_sha` and `fin_at`, and keeps the owner.
The first decision stands: a different `term_sha` returns `CONFLICT` with the
stored digest. From T1 on, no owner calls the SDK for this run. `claim` returns
`FINALIZING` with `term`, and the claimant goes straight to T2.

### T2 SQLite (`BEGIN IMMEDIATE`)

T2's input must come from a successful T1 reply or from a `FINALIZING` claim
reply.

```text
row := SELECT payload FROM native_finalizations WHERE run_id = :run
if row present:
    require sha256(row.payload) == term_sha and exactly one function_finishes row,
    else fail closed (no writes, invariant alert); COMMIT (verify only)
else:
    INSERT INTO native_finalizations (run_id, payload) VALUES (:run, :payload)
    INSERT INTO function_finishes (run_id, status, output, completed_step_count, created_at)
        VALUES (:run, :status, :output, 0, :created_at)
    UPDATE native_run_status SET status = :terminal, updated_at = :t
        WHERE run_id = :run AND status IN ('queued', 'running')
    INSERT generated events into events (pinned internal_id and event_id)
    for each generated event: intake's matching, dedupe and v2 witness logic
    COMMIT
```

`function_finishes` has no key of its own, and Go's `GetFunctionRun` left-joins
it, so a second row would be visible. The `native_finalizations` primary key is
what guarantees there is only one. M2 writes no `history`, `traces`, `trace_runs`
or `spans` rows, so Go's history reader and trace-backed run APIs do not show
these runs (M4). If a generated event matches a function outside the M2 subset,
the event is stored but not scheduled, and the skip is reported.

### T3 `finalize_cleanup` (owner-fenced)

T3 checks for `ALREADY` first. It then requires `phase=finalizing` and the
`term_sha` from SQLite, and does the following in one script:

1. Deletes Go's state key set: events, metadata, actions, inputs, stack,
   pending and the three defer keys (`redis_state.go:1193-1203`).
2. Acks `cur` with Go dequeue semantics, which sets the one-hour `seen` marker.
3. Sets `phase=finished` and drops `term`, keeping `term_sha` and `fin_at`.
4. Clears the owner fields and `cur`.

At this point Go would also write its idempotency tombstone. Rust does not,
because SQLite dedupe is authoritative.

### T4 SQLite

```sql
UPDATE native_finalizations SET reconciled_at = :t
 WHERE run_id = :run AND reconciled_at IS NULL;
```

### T5 GC

The run record is deleted only when all of these hold:

- `phase=finished`;
- `reconciled_at` is set;
- the schedule outbox row has an outcome;
- Valkey `TIME` exceeds `max(fin_at, max_exp, outbox claim_until) + GC_MARGIN`.

`gc` re-checks the phase and times atomically. `native_finalizations` rows are
never deleted in M2, and `function_finishes` rows keep Go's lifetime.

### Ordering and the reconciler

- T1 comes before T2 so the decision is owner-fenced; SQLite cannot check
  leases.
- T2 comes before T3 so Redis state is never destroyed before the SQL record
  exists.
- T3 is one script, so state deletion and the ack cannot diverge.
- The record outlives T3, so no stale writer can resurrect the run.

A reconciler scans `native_finalizations WHERE reconciled_at IS NULL` at
startup and periodically. A `finished` record gets T4. A `finalizing` record
still has its `cur` item, so the normal claim path completes it.

### Crash-boundary matrix

| Boundary | Durable witness | Recovery | SDK call | `function_finishes` rows | Queue/state left |
|---|---|---|---|---|---|
| Before T1 | `scheduled`; item leased | Expiry, scavenge, claim, run again | Allowed (repeat) | 0 | Item, state |
| T1 applied, reply lost | `finalizing`, `term` | Re-send gets `ALREADY`, or `claim` returns `FINALIZING` | No | 0 | Item, state |
| After T1, before T2 | Same | Owner or claimant runs T2 | No | 0 → 1 | Item, state |
| T2 committed, reply lost | SQL rows | T2 runs again and only verifies | No | 1 | Item, state |
| After T2, before T3 | Same | Owner, or a claimant after expiry, runs T3 | No | 1 | Item, state |
| T3 applied, reply lost | `finished`; no item or state | Re-send gets `ALREADY`, or the reconciler runs T4 | No | 1 | None |
| After T3, before T4 | Same | Reconciler runs T4 | No | 1 | None |
| Expired takeover after T1 | Old owner paused | Claimant runs T2 and T3. The old owner's later T2 only verifies, and its T3 gets `ALREADY` | No | 1 | None |
| Stale owner after finish or GC | Tombstone, or no record | Scripts return `ALREADY` or `LOST`; SQL only verifies | No | 1 | None |

## Fault reconciliation summary

| Failure point | Durable witness and next action |
|---|---|
| Intake response lost after commit | Event, dedupe, run and intent rows. A same-seed retry gets the same internal ULID and response and stores another event row. Per-function dedupe suppresses duplicate runs, and newly matching functions are scheduled (Go parity). Without a valid seed the retry is a new internal event, and only the caller `id` deduplicates runs. |
| Intake transaction fails before commit | Nothing visible; retry normally. |
| Schedule application fails or its reply is lost | Payload v2 and, if applied, the run record. See [Schedule effect](#schedule-effect-p1-b). |
| Process dies with an active lease | Item lease and owner fields. The lease expires, the item is scavenged, and `claim` increments `epoch`. |
| Lease expires during an SDK request | The old owner's scripts return `LOST`; the new owner may repeat HTTP. |
| StepRun handled | See [Step continuation](#step-continuation-p1-c). |
| Terminal result | See [Terminal finalization](#terminal-finalization-p1-d). |
| Generated-event scheduling fails | T2 rows commit with pinned IDs; their outbox rows resume like intake intents. Generated events never use public `/e/{key}`, and no completion is reported while required rows are absent. |

For each SQLite fixture, M2 also runs the Go migration owner offline before and
after the Rust native migrations, and checks preserved rows and shared Goose
versions. The native ledger never advances the Go-visible Goose version. Outbox
retries use bounded backoff and always reuse the same payload.

## M2 acceptance tests required before closure

1. **Intake identity and run dedupe (P1-A).**
   - A valid seed yields the same internal ULID and an identical response for
     identical and changed payloads, never `409`. This includes the Go-accepted
     CR/LF and noncanonical trailing-bit variants.
   - Every accepted request stores its own `events` row, and Go's `GetEvent`
     returns the earliest row for a duplicated internal ID.
   - An omitted `id` is stored and scheduled as the internal ULID string, and
     two omitted-`id` events produce distinct keys and runs.
   - A function registered after an earlier event gets its own run for a later
     event with the same ID, while the original function stays suppressed.
   - Different caller IDs with one seed schedule distinct runs that share
     `function_runs.event_id`.
   - The window has the exact length, suppresses before expiry, is replaced
     after expiry, and prunes at most 256 rows.
   - Two pools racing on one caller ID create one run.
   - Native migration 1→2 preserves outbox rows.
   - Go-`float64` normalization of stored data and mixed-case reserved names
     stay covered.
2. **Schedule witness and atomic application (P1-B)**, against authenticated AOF
   Valkey.
   - v2 witness bytes produce byte-identical Redis state, item and score. They
     match a Go-written fixture for the same inputs structurally, ignoring the
     listed generated fields.
   - A stop before the script and a lost reply after it each leave one record,
     one state, one start item and outcome `applied`.
   - When the consumer completes and cleans up the run before the outbox
     reconciles, the outcome is `applied` and nothing is recreated.
   - Retries before and after the start item's `seen` expiry create no second
     item. The test shortens or deletes the one-hour marker.
   - A paused stale writer resumed after completion (inside and outside its
     deadline) and after GC changes nothing in Redis or SQLite.
   - Random process kills never expose a start item without its state and
     record.
   - A pre-existing start job for another run gives `skipped`: no Redis writes,
     the run's `function_runs` row removed, the dedupe row kept.
   - A conflicting record, foreign state, or an unversioned payload gives
     `blocked`, with no Redis writes and no SDK call.
   - No outbox path writes `failed`.
3. **Real leased execution** against a local HTTP SDK fixture using the existing
   SDK request and response protocol fixtures. Assert actual version
   negotiation, request identity and signature, response parsing, and the saved
   literal step bytes.
4. **Continuation commit (P1-C).**
   - Commit inputs are complete before the send. A stop before the send changes
     nothing, and lease expiry leads to a second, counted SDK execution.
   - A stop after the commit leaves the successor visible, the predecessor gone
     and the step saved once. A fresh process with no old token completes the
     run.
   - A lost commit reply gets `ALREADY`, with one successor.
   - An audit after every injected stop finds no state with both successor and
     predecessor present.
   - The stack contains the step once across lost-reply re-sends and new-owner
     paths.
   - `actions` bytes equal Go-encoder fixtures, covering whitespace, `<>&`,
     U+2028/2029, large numbers and `null`.
   - Successor item bytes equal the witness and structurally match a Go fixture.
   - Both no-fault and post-commit-stop runs show exactly one user-step
     execution plus one replay request carrying the memoized bytes.
   - A second commit for a committed step, and a successor collision, each end
     the run as failed with a system error, with no stall.
5. **Lease expiry or loss.**
   - With an intentionally delayed first worker and a second claim, `epoch`
     advances.
   - The first worker's `continue`, `retry`, `terminal_intent`,
     `finalize_cleanup` and `renew` all return `LOST` without writes.
   - Renewal racing scavenging has exactly one winner.
   - SDK attempts are counted separately, and duplicate external effects are
     permitted in this case.
6. **Terminal finalization (P1-D).** Inject a stop at every row of the
   crash-boundary matrix, then assert:
   - no SDK request after T1;
   - exactly one `function_finishes` row with Go's fields (`status`, `output`,
     `completed_step_count = 0`, `created_at`);
   - exactly one `native_finalizations` row whose digest matches;
   - stable generated event IDs and rows;
   - a terminal native status;
   - no queue items or index entries for the run, and no Go state keys, after
     T3;
   - the record tombstone remains until GC, with no resurrection after GC;
   - no `history` or trace rows.
7. **Restart and Go readers.**
   - Restart a fresh Rust process on the same SQLite file and Valkey AOF.
     Independent Go readers check the app, function, run, finish and Redis
     state/queue formats while Go workers are stopped.
   - Include a Go-written compatible fixture as a read input, and run Go
     migrations offline before and after the Rust native migrations.
   - The consumer refuses Go-written items that have no native record: no SDK
     call and no writes.
   - Never run Go workers or mutating queue owners alongside Rust.
   - The parent is adding cross-direction Go/Rust SQLite reopen scripts; their
     results are not yet recorded here.
8. **Shutdown** during HTTP and Redis operations: cancellation deadlines, no
   successful response for unsupported configuration, and leak-free cleanup of
   child processes and stores.
9. **Topology and writer closure.**
   - The outbox worker and consumer refuse to start unless `cluster_enabled:0`.
   - A captured Valkey command stream shows that every write to M2 run keys
     comes from a catalog script.

These checks establish the bounded feature profile only. They do not establish
Postgres parity, all SDK versions, all queue modes, Valkey failover or
power-loss durability, complete Go backend parity, crash safety for all queue
kinds, production eligibility, or exactly-once behavior. M3–M7, cloud
inventory, licensing, security review, platform releases and separately
authorized cutover remain open.

## Open decisions and blocked work

Each decision blocks the queue/SDK packages until it is accepted or changed by
independent review.

- **D1 Topology.** Accept single-keyspace atomic scripts that span
  `{estate:<run>}` and `{queue}` keys, valid only with `cluster_enabled:0`.
  - *Alternative:* per-slot scripts with a two-phase gate. This reintroduces
    the crash edges reported in P1-B and P1-C, and would need its own review.
  - *Alternative:* co-locate hash tags. This breaks Go key compatibility.
- **D2 Go-written stores.** The roadmap asks M2 to "resume a compatible
  Go-written fixture/store after its Go owner has stopped". This design does not
  meet that yet. Until D2 is decided:
  - Go-written fixtures are read inputs only (test 7);
  - the consumer never executes an item without a native record;
  - intake must not open on a store that holds live Go
    `{estate:<account>}:key:*` entries.
  - *Alternative (a):* an offline adoption step that creates run records,
    reconciles Go's own save/enqueue gaps, and imports live Go keys into a
    hashed-key table checked inside the intake transaction.
  - *Alternative (b):* keep Go-written stores read-only for M2, which needs a
    parent change to the roadmap criterion.
- **D3 Witness timing.** *Proposed:* the intake transaction builds the v2
  witness. That means Go job and item IDs, app ID, span and carrier, and an
  immediate due time, replacing the current unversioned payload and future
  `available_at`.
  - *Alternative:* the worker builds the witness on its first attempt and
    persists it with a compare-and-set before its first Redis call; an
    unpersisted witness is never applied.
  - Either way, unversioned intents are never applied.
- **D4 Native migration 3.** Add `native_outbox.outcome` (`NULL`, `applied`,
  `skipped`, `blocked`), optionally drop `native_event_receipts`, and document
  `claim_until` as Valkey time.
  - *Alternative:* encode the outcome in `completed_at` and `last_error`. Not
    recommended, because it is ambiguous.
- **D5 Dedupe boundary.** Keep `<=`, which treats the exact expiry millisecond
  as expired, or switch to `<`, which matches Valkey's instant.
- **D6 Fail-closed divergences.**
  - On a start-job collision with another run, the outcome is `skipped` and the
    run's own `function_runs` row is deleted. Go never inserts that row. This is
    the only M2 deletion of a Go-model row. The alternative is to keep the row
    with no finish.
  - A second commit for a committed step, or a successor job-ID collision,
    fails the run instead of matching Go's possible stall.
- **D7 Numbers.** The outbox claim TTL, item lease length, renewal margin and
  `GC_MARGIN` (10 minutes proposed) are to be fixed in the worker package.
- **Remaining P2 findings** from the fresh review are tracked by the parent and
  are not addressed by this revision.
- **Blocked.** The queue consumer and SDK execution stay unimplemented until a
  fresh independent review accepts r3 and D1–D4 and D6 are settled. The
  schedule worker implements the P1-B contract and should wait for the same
  acceptance. The integrated tests above must pass before M2 closes.

## Appendix: superseded r2 rules

These r2 rules are quoted so that the history survives the rewrite.

- *Seeded receipt:* "Rust adds a receipt only for stable internal IDs (seeded
  requests); … a seeded ID reused with a different normalized payload
  conflicts." Also: "a matching receipt returns its stored response without
  consulting a changed registration set." Replaced by seed-as-identity and
  per-function dedupe.
- *Future timestamps:* "A future event timestamp delays its schedule intent
  until that time." Replaced by immediate application with a future score (D3).
- *Create/enqueue:* "Create-state and queue-enqueue remain separate commits, so
  the intent remains pending until a Redis read confirms the exact state and
  queue item. Rust queue consumers must check the corresponding outbox row and
  must not lease a start/discovery item until that row is durably marked
  complete." Replaced by the atomic `schedule` script and the run-record gate.
- *Mismatch handling:* "Permanent mismatches fail closed and surface an
  observable run error." Replaced by the `blocked` outcome, which writes no run
  status.
- *Continuation intent:* "Before SaveStep, the worker persists a continuation
  intent … It then applies SaveStep and enqueue from that immutable intent. …
  The intent is removed only after the queue effect is durably reconciled and
  predecessor handoff is complete." Replaced by the atomic `continue` commit.
- *Handoff:* "The fenced handoff script acknowledges the predecessor item and
  releases the run owner in one Redis operation." Folded into `continue`,
  `retry` and `finalize_cleanup`.
- *Receipt table:* "`native_event_receipts`, keyed by account, workspace, and
  seeded internal ULID, containing the normalized payload digest and stable
  accepted response." Now unused (D4).
- *r2 test 1:* "the same seed with a different payload conflicts without writes
  … retry after registration changes returns the first receipt without creating
  new runs." Replaced by the new test 1.
