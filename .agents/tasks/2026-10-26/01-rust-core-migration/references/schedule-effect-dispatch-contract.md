# Schedule effect dispatch recovery contract

**Date:** 2026-10-28.
**State:** independent design refinement approved for inactive implementation; no code or activation acceptance.
**Review:** `m2-effect-dispatch-recovery-design-review-20261028-01`.

Parent accepts the refinements and assumptions in this review. Its complete result follows unchanged. Implementation must preserve the distinction between completed effect proof and an unrecorded fatal error classification, and must not treat A's durable marker as coverage for partial B writes.

**Refine, then approve for implementing Package A’s dispatcher.** The existing prepared witness plus pending outbox can preserve the *partial-schedule safety obligation* across restart without new schema. It does not preserve an unrecorded error classification, and it does not yet cover partial B operations.

The key evidence is the [current schedule write order](/home/ashutosh/.t3/worktrees/inngest/rust-core-01-compatibility-baseline/rust/crates/native-step-state/src/lua/schedule.lua:265): metadata is written before events or queue effects, and the permanent schedule receipt is written last. Under exclusive native ownership, no GC, and refusal by consumers to mutate no-record runs, an incomplete schedule cannot erase its state evidence.

I approve the following concrete contract.

1. **Scan before claiming or admitting mutations.**

   Add a read-only store API:

   ```rust
   pending_prepared(pool, limit: 33)
       -> Result<Vec<PendingPreparedSnapshot>, StoreError>
   ```

   Each snapshot includes row ID, source/tenant binding, exact prepared bytes/hash, existing token/deadline, `had_unknown`, and `recovery_halt`.

   Include pending prepared rows regardless of availability, live claim, or recovery halt. Detect partial payload/hash pairs and inconsistent terminal fields; do not silently filter them out. Read 33 rows to detect exceeding the 32-row cap, then fail closed.

   Persisted global blocks or recovery halts win before any receipt-based admission. SQL errors close the execution gate.

   This must precede [the current `claim_next`](/home/ashutosh/.t3/worktrees/inngest/rust-core-01-compatibility-baseline/rust/crates/inngest-service/src/schedule_store.rs:125), which otherwise overwrites the old deadline and resets claim-local uncertainty.

2. **Introduce a separate, strictly read-only native inspection API.**

   ```rust
   inspect_prepared(witness, old_deadline_ms)
       -> Result<Inspection, InspectError>

   enum Inspection {
       Proven(ScheduleProof),
       Wait { until_ms: i64 },
       SafeAbsent(AbsenceProof),
       Uncertain { reason: HaltReason },
   }
   ```

   Its serialized Lua execution must:

   - Validate witness/key identities and bounded receipt fields.
   - Check for a permanent native record first.
   - Return `Proven` only after validating matching immutable schedule/effect bindings and admitted lineage.
   - Treat mismatching, malformed, incomplete, or unsupported receipt lineage as `Uncertain`.
   - Without a record, return `Uncertain` if **any of the ten per-run state keys exists**, regardless of its type.
   - Without a record or state keys, return `Wait` before the old deadline and `SafeAbsent` at or after it.
   - Treat invalid/missing deadline information as unresolved, never substitute the new claim’s deadline.

   Receipt inspection must work **before claim expiry**. Do not inherit the mutation script’s initial stale-envelope rejection.

   Use a separate read-only script, preferably enforced through `EVAL_RO` or equivalent read-only script flags. It must have no branch that reaches schedule writes.

3. **Make send authority distinct from a stored witness.**

   The [current `PreparedDispatch`](/home/ashutosh/.t3/worktrees/inngest/rust-core-01-compatibility-baseline/rust/crates/inngest-service/src/schedule_dispatch.rs:41) conflates fresh preparation and recovered preparation. Split those cases.

   A private, non-cloneable permit authorizes exactly one send:

   ```rust
   dispatch_once(permit: SendPermit) -> DispatchResult
   ```

   Grant it only after either:

   - This process **confirmed insertion of the previously absent prepared pair**, before any effect attempt; or
   - Inspection proved `SafeAbsent`, followed by a successful claim CAS against the inspected predecessor token/deadline and witness hash.

   `persist_prepared` therefore needs to distinguish insertion from returning existing bytes. Equal bytes or a `COALESCE` result alone cannot establish freshness.

   Consume the permit before entering the send future. Cancellation, SQL timeout, or losing the result never recreates permission. Existing prepared rows always require inspection first.

4. **Serialize admission across every service execution client.**

   One coordinator must own the publisher and execution gate. Serialize gate validation, permit issuance, EVAL, and result classification against other native mutations. Holding an application mutex across I/O is acceptable; holding a SQL transaction is not.

   The current fresh permit may exempt its own ARMED row **only for its single send**. That exemption cannot authorize a consumer while the send is unresolved.

   `BlockingPolicy::block` must close the process execution gate immediately, then attempt [the atomic two-resource SQL block](/home/ashutosh/.t3/worktrees/inngest/rust-core-01-compatibility-baseline/rust/crates/inngest-service/src/schedule_store.rs:324). Failure leaves execution closed. Do not subsequently reconcile or clear the incident through another ordinary dispatcher path.

   On restart, the retained prepared row forces inspection before either resource can mutate. Partial state reconstructs the halt even if every post-EVAL SQL write failed.

5. **Keep positive effect proof separate from SQL reconciliation.**

   A validated `APPLIED` result may populate a process-local proof map keyed by outbox ID and prepared hash. After restart, read-only inspection can reconstruct that proof immediately, including while the original SQL claim remains live.

   Proven rows remain pending for SQL reconciliation but cease to obstruct consumer admission. Consumers still require current ownership, admitted SQL status/associations, absent blocks/finalization, and the existing HTTP authorization checks.

   Later reconciliation obtains the appropriate current claim and records the matching receipt outcome. It must not recreate state, enqueue again, or reset status after legitimate consumer progress. Skipped-receipt projection changes remain one SQL transaction with their outcome.

   `SafeAbsent` authorizes identical-witness retry; it is **not** `KnownNoEffects` outcome evidence and does not clear uncertainty within the existing claim.

The absence proof has three essential assumptions: the pinned store retains acknowledged writes; no admitted writer removes state from a no-record run; and the deadline clock does not move backward across the fence. Serialization means an old script already executing finishes before inspection. An old command executing afterward must reject its expired envelope. Inspecting absence before expiry cannot establish that guarantee.

Do not use missing queue items, indexes, seen markers, or initial metadata values as negative evidence after progress. A valid permanent receipt wins over those mutable observations. Conversely, foreign per-run state without a receipt is unresolved recovery evidence and stops the shared queue.

**Two limits must remain explicit.**

- If the script completed and left a valid receipt, but the client received `InvalidReply` and SQL failed to record the block, restart cannot distinguish that history from a lost successful acknowledgement. Receipt-based restart admission therefore proves completed effects; it does **not** prove that the failed block write survived. A requirement to preserve every fatal classification unconditionally is incompatible with receipt-only restart admission.
- An A receipt cannot detect a later partial B mutation that leaves the old schedule receipt intact. This contract unblocks A implementation. Activating B requires an equivalent durable unresolved-operation obligation for B’s own writes; checking A’s pending rows alone is insufficient, especially after A’s outbox completes.

The acceptance matrix should have one primary owner at the real dispatcher boundary: file-backed SQLite, authenticated Valkey, actual service policy, RESP faulting, and process restart. Existing native tests exercise disk-policy success; preparation tests never EVAL. Neither proves failed SQL block persistence.

- **Effect write → SQL failure → restart:** inject errors after the first metadata write and after representative queue writes; fail block and diagnostic SQL writes; terminate the process. Restart must find the prepared row, inspect partial state, and refuse both same-run and unrelated shared-queue mutations even after claim expiry. No effect replay.
- **No-effect timeout → expiry:** delay the original command without executing it. Restart before deadline must wait. After expiry, inspection may issue `SafeAbsent`; the delayed old command must return stale, and a new permit must apply exactly the original witness.
- **Applied progress → reconciliation:** confirm APPLIED, retain pending SQL outcome, then perform real admitted B ownership progress. Consumer admission must succeed. Subsequent schedule reconciliation must preserve progressed state and ownership.
- **Applied acknowledgement lost → restart before expiry:** inspection must return positive proof and admit eligible consumer progress without waiting for SQL takeover. Reconciliation waits for its own valid claim.
- **No-record foreign state:** seed each of the ten state keys independently, including wrong types, alongside an existing prepared row. Inspection must halt without modifying foreign bytes or replaying schedule.
- **Receipt precedence and corruption:** mutable cleanup with a valid permanent receipt remains proven; corrupt immutable binding or lineage halts. A persisted global block remains blocking even with a valid receipt.
- **Interrupted preparation and cancellation:** commit preparation but lose its SQL reply, or cancel during send. Reload cannot produce fresh-send authority. Recovery must inspect.
- **Gate integrity:** SQL read failure, 33 pending prepared rows, malformed witnesses, or an invalid inspection response permits no mutation. An unresolved earliest row cannot hide a later partial-effect row.
- **Permit and stale-owner fencing:** duplicate permit use is impossible; stale claims cannot send or reconcile; unrelated clients cannot bypass the gate.

This adds a bounded SQL read before execution admission and read-only Valkey inspection for unproven prepared rows. A proof map avoids repeated inspection of already proven effects. A cold batch can still cost up to 32 command deadlines plus SQL time; admission must stop or cancel work before that threatens ownership margins. No throughput or latency improvement is claimed.

Read-only review completed; no files changed, commands built, tests run, services started, or delegation performed.

