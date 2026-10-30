# Ownership operation recovery review

**Date:** 2026-10-28.
**Review:** `m2-ownership-operation-recovery-design-review-20261028-01`.
**Scope:** implementation design; no code or activation acceptance.

The complete independent result follows unchanged. Parent implementation decisions are recorded separately in the central status and plan.

**Refine, then approve the contract below for inactive B dispatcher and ordinary continuation implementation.** Existing code acceptance, worker activation, and M2 completion remain open.

The proposed SQL intent table is the smallest coherent mechanism across ownership **and continuation**. Bounded SQL-status reconciliation could replace it only with a complete inventory of every potentially affected run, durable committed-state baselines covering every mutation, and restart fencing for outstanding commands. That is a larger change than retaining each operation before sending it.

The current scanner cannot supply that inventory: [claim’s write sequence](/home/ashutosh/.t3/worktrees/inngest/rust-core-01-compatibility-baseline/rust/crates/native-step-state/src/lua/queue_ownership.lua:301) can remove ready membership before adding scavenger membership. The latest item hash/generation/started-time repair detects corruption **when the run is inspected**; it does not discover an unindexed partial operation.

1. **Retain one durable obligation per native operation.**

   Append native migration **4**; move proposed adoption to **5**. Preserve applied migrations 1–3 and the shared Goose ledger.

   The minimal table contract is:

   ```text
   native_operation_intents
     operation_id          TEXT PRIMARY KEY
     kind                  TEXT, closed writer enum
     run_id                BLOB, exactly 16 bytes
     source_outbox_id       INTEGER, references retained schedule outbox
     schedule_sha256       TEXT, canonical 64hex
     operation_payload     BLOB, bounded versioned canonical bytes
     operation_sha256      TEXT, canonical 64hex
     send_deadline_ms       INTEGER
     revision              INTEGER, monotone CAS version
     state                 pending | proven | no_effects | superseded | halted
     evidence              BLOB NULL
     supersedes            TEXT NULL UNIQUE
     recovery_halt         TEXT NULL
   ```

   Payload contains the full source association, expected owner, predecessor lineage, exact mutation inputs, explicit keys, and mutation-relevant prestate. Duplicated SQL columns must equal their payload counterparts.

   Enforce immutable identity/payload/hash/deadline/source columns, legal terminal-field combinations, insert-once evidence, and no deletion. A partial unique index permits only one unresolved B operation for this shared queue in the admitted single-active-item profile. Permanent proven rows accumulate without occupying the pending scan.

   SQL methods remain closed to ordinary callers:

   ```rust
   pending_operations(limit: 33) -> Vec<OperationSnapshot>
   arm(operation, admission) -> InsertedPermit | Existing | Lost
   reconcile_proven(snapshot, OperationProof) -> CasResult
   resolve_fresh_no_effects(snapshot, FreshNoEffectsProof) -> CasResult
   replace_expired(snapshot, UnchangedProof, replacement) -> InsertedPermit | Lost
   halt_operation(snapshot, reason) -> CasResult
   ```

   Every CAS matches the original revision, state, bytes/hash, association and deadline. `Existing`, an interrupted commit, or equal bytes never creates a send permit. Confirmed insertion and commit create a private, non-cloneable permit consumed before the send future.

   No SQL transaction spans native I/O. Ordinary code cannot clear a halt, replace bytes, or manufacture evidence.

2. **Separate immutable send deadlines from reconciliation authority.**

   Add the private scan-time Valkey observation to `QueueCandidate`. Claim/scavenge deadline is that observation plus **30 seconds**; an old candidate cannot refresh it implicitly. Owner operations use a deadline no later than the exact expected owner expiry.

   The deadline belongs to canonical operation bytes and their hash. Lua checks Valkey `TIME` before fresh writes, rejecting `now >= deadline`. Matching same-operation receipt inspection precedes this fence and remains read-only historical proof.

   **Required refinement:** an operation whose immutable bytes contain an expired deadline cannot be resent with renewed authority.

   After expiry plus exact unchanged-prestate proof, recovery must atomically supersede the old row and insert a linked replacement. Give the replacement a new operation ID/deadline; preserve the source, semantic mutation inputs, saved output and prepared successor facts. This is an explicit replacement, never an in-place deadline redraw.

   For renew/mark-started/continue, expiry also ends owner authority. Recovery cannot transplant their result onto a new owner. With unchanged prestate, retire through a linked eligible scavenge operation, then normal takeover/replay. Preserve the abandoned intent for diagnosis.

   B does not need another mutable SQL send lease: single-publisher ownership, revision CAS, and confirmed insertion suffice. Any later reconciliation lease must remain separate from `send_deadline_ms`. A’s existing `claim_next`/`reclaim_prepared` retains its exact predecessor token/deadline/witness CAS.

3. **Add an independent read-only operation inspector.**

   ```rust
   inspect_operation(&StoredOperation) -> OperationInspection

   enum OperationInspection {
       Proven(OperationProof),
       Wait { until_ms: i64 },
       UnchangedExpired(UnchangedProof),
       Uncertain(HaltReason),
   }
   ```

   Use a separate `EVAL_RO` script. Its order is:

   - Validate bounded identities, operation bytes/hash and permanent record.
   - Inspect the matching `op:<id>` receipt first. Validate kind, digest, result and admitted lineage.
   - Without that receipt, compare the complete mutation-relevant prestate.
   - A difference or unsupported observation is `Uncertain`.
   - Exact equality before expiry is `Wait`; at/after expiry it is `UnchangedExpired`.

   `UnchangedExpired` authorizes only the controlled recovery transition above. It is neither a successful operation nor permission for HTTP, outcome projection, or arbitrary unrelated mutation.

   Capture prestate atomically through a bounded read-only native observation before SQL arming. Separate scanner reads are insufficient. Include exact item/owner/last-operation state, relevant metadata fields and counters, targeted action/input/pending/stack observations, and every affected index member or bounded head used by the mutation. Preserve absence distinctly from empty values. Volatile-key observations need explicit expiry semantics; uncertain expiration fails closed.

   Initial claim needs a defined bootstrap: validated SQL schedule witness; matching permanent schedule receipt; original start item/hash/generation/attempt; epoch zero; absent-or-admitted-empty owner fields; normalized initial started time; and valid original state/index relationships. A scanner candidate alone cannot establish this.

4. **Make the coordinator own the complete writer set.**

   Before **every** native mutation, inspect A obligations and B pending intents, including intents whose item is absent from every queue index. Persistent blocks and halts win first. Read 33 to enforce a 32-obligation bound; malformed rows, overflow, SQL failure or inspection failure close admission. An earlier waiting row must not hide a later partial operation.

   The service’s execution writer set is:

   ```text
   schedule
   claim, renew, scavenge, mark_started
   continue
   retry, terminal_intent, finalize_cleanup — later packages
   adopt — separately reviewed later
   ```

   Pointer/index maintenance belongs inside these operations. The older unfenced runtime must not become another service writer.

   The existing [A admission guard](/home/ashutosh/.t3/worktrees/inngest/rust-core-01-compatibility-baseline/rust/crates/inngest-service/src/effect_dispatch.rs:158) is only the starting coordination boundary. The coordinator must own mutation clients and permit creation, rather than merely expose a policy that callers can use around arbitrary writes.

   Close memory before attempting durable run/shared-queue blocks. If post-EVAL SQL writes all fail, restart still discovers the precommitted operation row—even after A’s outbox is applied.

   For minimal B implementation, require positive receipt reconciliation before arming the next B operation. A’s proven-but-pending outbox remains admissible under its accepted contract.

5. **Define `auth_owner` from trusted SQL facts and current native authority.**

   Introduce an opaque `TrustedRunFacts`, constructed only by service validation of the pinned source and prepared schedule witness. It binds:

   - Canonical full source digest and schedule digest.
   - Run/account/environment/app/function identities and function version.
   - Internal event association and pinned event/configuration facts.
   - HTTP step ID/URI/retries and exact metadata identifier, including its key.

   Validate against the retained outbox, `function_runs`, and `native_run_status` BLOB associations. Do not choose an arbitrary duplicate event row or reread mutable registration configuration to replace pinned facts.

   The native boundary should accept those facts:

   ```rust
   auth_owner(&TrustedRunFacts, &OwnerLease) -> AuthorizedOwner
   prepare_continue(&TrustedRunFacts, &AuthorizedOwner, &SdkStepRun)
       -> PreparedOperation
   ```

   Construction remains private; raw deserialization grants no authority. Before HTTP, require queued/running SQL status, absent blocked reason, absent finalization/finish, valid schedule association, current native owner/lineage and the five-second margin. Conditionally move queued to running without resetting later progress.

   The [current metadata comparison](/home/ashutosh/.t3/worktrees/inngest/rust-core-01-compatibility-baseline/rust/crates/native-step-state/src/lua/queue_ownership.lua:148) checks `key` only when the queue identifier contains it. Close that gap by binding immutable `metadata.id` to the prepared witness’s exact identifier. Validate queue identifiers against the explicitly supported encoder projection, allowing its documented omission. Always derive successor identity from the trusted metadata key.

   These are source facts, not caller-provided `save_completed`, `has_pending`, or enqueue-result answers.

6. **Keep renewal possible during HTTP.**

   Hold the shared native gate through validation, intent insertion, one native send and classification. Release it before awaiting the SDK’s twenty-second exchange.

   One per-item controller owns the current tuple, HTTP cancellation and renewal scheduling. Renew every **eight seconds** through the same operation dispatcher; successful rotation updates the controller’s tuple. Continuation uses its latest confirmed tuple, never a clone captured before HTTP.

   Authorize immediately before launching HTTP. Delayed launch must reauthorize. An unresolved renewal pauses further owner mutations; inspect its receipt within the remaining budget. Stop owner writes and cancel HTTP when renewal is unconfirmed with **five seconds** remaining. A fatal gate closure also signals cancellation.

   Cold reconciliation cannot monopolize the mutex beyond ownership margins. Apply an admission budget, yield between completed units, and cancel when recovery cannot finish safely. No renewal may bypass an unresolved partial-operation obligation.

7. **Implement ordinary continuation as one catalog operation.**

   Preserve r4’s single Lua commit: SaveStep disposition, negotiated metadata, successor enqueue/duplicate acceptance, predecessor acknowledgement, owner release, new `cur`, and permanent receipt.

   Preflight all keys/types, JSON, arithmetic, accounting, queue effects and encoded results before the first write. Enforce the admitted 64KiB output limit. Port [Go SaveStep behavior](/home/ashutosh/.t3/worktrees/inngest/rust-core-01-compatibility-baseline/pkg/execution/state/redis_state/lua/saveResponse.lua:20):

   - First save applies input-length subtraction, output accounting, one step-count increment, positive metadata delta, stack append and pending removal.
   - Same-byte new-operation duplicate preserves bytes/accounting and reports actual pending.
   - Different-byte duplicate preserves bytes/accounting and reports false pending.
   - Same-operation replay returns its recorded disposition without writing.

   Unexpected pending topology is preserved and blocked. It must not silently become unrelated parallel work.

   Cross those dispositions with new successor, verified viable distinct same-run successor, and accepted duplicate without viable work. Preserve an existing viable successor’s actual bytes/time/group/trace. Self/seen-only/foreign collisions retain Go save/metadata effects, acknowledge only our predecessor, release into explicit infrastructure blocking, and produce no invented finish or retry resurrection. Malformed topology rejects before Go effects.

   Coordinate lineage before landing this writer. Both [A replay](/home/ashutosh/.t3/worktrees/inngest/rust-core-01-compatibility-baseline/rust/crates/native-step-state/src/lua/schedule.lua:214) and its inspector currently require the original `cur` and ownership-only receipt kinds. Extend an explicit `OwnerLineage` contract for continuation, successor current-item proof, released ownership, and the admitted blocked disposition. Keep original scheduling hashes immutable. Later retry and terminal operations require corresponding reviewed extensions.

   SQL operation intents cover continuation’s partial-error obligation; they do not split save/enqueue/ack into separate commits. C’s terminal SQL store remains a later package, with the same before-EVAL obligation for its native operations.

The work package can now be concrete: additive migration/store and coordinator changes; native snapshot/deadline/inspection support; trusted source authorization; then ordinary continuation and coordinated lineage updates. Parent acceptance should require this matrix:

- **Hidden partial ownership:** fault after item HSET, ready removal, scavenger changes and started-time write; fail every block/diagnostic SQL write; kill/restart after A completion. Discover the intent and refuse same-run and unrelated mutations.
- **SQL/cancellation boundaries:** interrupt insertion commit acknowledgement, cancel before/during send, lose native reply and lose reconciliation commit acknowledgement. Reload never creates fresh authority.
- **Deadline fencing:** delayed claim/scavenge, equality at deadline, owner expiry, stale replacement and old command after replacement. The old operation cannot write.
- **Recovery CAS:** competing pools race insertion, reconciliation and supersession. One wins; stale snapshots cannot replace bytes, extend deadlines or erase uncertainty.
- **Receipt precedence:** completed operation survives restart before expiry and later legitimate progress. Historical receipts never authorize HTTP. Corrupt/mismatched receipts halt.
- **Gate/concurrency:** all writers share the coordinator; later partial rows remain discoverable; SQL failure/overflow closes admission; twenty-second HTTP permits eight-second renewal; uncertain rotation cannot feed continuation.
- **Source authority:** mutate metadata key, version, event association, tenant/app/function, SQL association, witness hash and pinned HTTP facts independently. Refuse before HTTP and continuation, including the key-omitting start item.
- **Continuation matrix:** first/same-byte/different-byte save crossed with new/viable/self/seen-only/foreign successor; independent Go byte/accounting/index fixtures; malformed and unexpected-pending cases preserve state.
- **Continuation crash/replay:** before send, partial writes, commit-before-reply and successor-before-dispatch, including failed SQL blocking. Automatic discovery resumes without manually injecting work or duplicating accounting.
- **Schema:** native 3→4 preserves existing bytes and Goose history; malformed/future/gapped layouts refuse; proposed adoption becomes 5.

The **service operation dispatcher** owns the primary file-backed SQLite/authenticated Valkey/RESP-fault/process-restart evidence. The native continuation owner supplies independent Go-effect fixtures; the parent owns schema compatibility and acceptance of the exact integrated artifact.

Approval retains the stated limits: one publisher, one active item, authenticated pinned standalone fresh store, no Go writer, no GC, acknowledged-write durability and a deadline clock that does not move backward across the fence. A matching receipt proves completed effects; it cannot reconstruct a fatal classification whose SQL persistence failed. No activation, adoption, performance or exactly-once external-effect acceptance follows from this review.

Read-only review completed. No edits, builds, tests, services, stores, delegation, commits or PRs.

