//! Private service ownership adapter. Native data validation and historical
//! proofs are paired here with the exact original SQL snapshot; neither grants
//! another send. This module shares its parent's State and execution mutex.
use super::*;
use crate::operation_store::{self as store, OperationKind, OperationSnapshot};
use native_step_state::{
    operation_inspect::{OperationInspection, OperationProof, UnchangedProof},
    queue::{
        OwnerLease, OwnerState, PreparationRejection, PrepareError, PreparedQueueOperation,
        QueueOutcome, ScanMode, ValidatedSource,
    },
};
use serde_json::json;

/// A historical confirmed tuple, never HTTP or mutation permission. Every later
/// operation revalidates SQL, native source, current tuple and owner margin.
#[derive(Clone)]
pub struct ObservedOwner {
    pub(super) native: Box<OwnerLease>,
}
impl std::fmt::Debug for ObservedOwner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObservedOwner")
            .field("run_id", &self.run_id())
            .field("state", self.state())
            .finish()
    }
}
impl ObservedOwner {
    pub fn run_id(&self) -> &str {
        self.native.run_id()
    }
    /// The leased queue item; SDK invocations are reserved per item (Go: each
    /// queue item is leased and processed on its own).
    pub(super) fn item_key(&self) -> String {
        format!("{}/{}", self.native.run_id(), self.native.item_id())
    }
    pub fn state(&self) -> &OwnerState {
        self.native.state()
    }
}
#[derive(Debug)]
pub enum OperationDispatchResult {
    Idle,
    Waiting,
    Refused,
    Unresolved,
    NoEffects {
        operation_id: String,
    },
    Confirmed {
        operation_id: String,
        owner: Option<ObservedOwner>,
    },
}

// Constructors are private. The retained, canonical witness binds the full
// identifier (including key), tenant/app/version and pinned HTTP step/URI/retries.
pub(super) struct TrustedRunFacts {
    pub(super) retained: store::RetainedSource,
    pub(super) native: ValidatedSource,
    _internal: Option<crate::internal_source::TrustedInternalSource>,
}
impl TrustedRunFacts {
    pub(super) fn from_retained(
        retained: store::RetainedSource,
        internal: Option<crate::internal_source::TrustedInternalSource>,
    ) -> Result<Self, DispatchError> {
        #[cfg(test)]
        let witness = retained.witness.legacy().ok_or(DispatchError::Invariant)?;
        #[cfg(not(test))]
        let witness = &retained.witness;
        let native = ValidatedSource::new(retained.facts.clone(), witness)
            .map_err(|_| DispatchError::Invariant)?;
        let identifier = witness
            .metadata()
            .get("id")
            .ok_or(DispatchError::Invariant)?;
        let identifier: serde_json::Value =
            serde_json::from_str(identifier).map_err(|_| DispatchError::Invariant)?;
        if identifier
            .get("key")
            .and_then(serde_json::Value::as_str)
            .is_none()
        {
            return Err(DispatchError::Invariant);
        }
        if retained.internal.is_some() != internal.is_some() {
            return Err(DispatchError::Invariant);
        }
        Ok(Self {
            retained,
            native,
            _internal: internal,
        })
    }
}
// An interrupted SQL insertion acknowledgement may still be executing on the
// SQLite worker after its future is dropped. Close before releasing State's
// mutex; a later inventory cannot race that unconfirmed COMMIT into a new send.
struct UnconfirmedArm {
    closed: Arc<AtomicBool>,
    confirmed: bool,
}
impl UnconfirmedArm {
    fn new(policy: &ServicePolicy) -> Self {
        Self {
            closed: policy.closed.clone(),
            confirmed: false,
        }
    }
    fn confirm(&mut self) {
        self.confirmed = true;
    }
}
impl Drop for UnconfirmedArm {
    fn drop(&mut self) {
        if !self.confirmed {
            self.closed.store(true, Ordering::SeqCst);
        }
    }
}

pub(super) struct Recovery {
    snapshot: OperationSnapshot,
    proof: UnchangedProof,
}
// Constructed only after native inspection and the matching SQL projection CAS.
pub(super) struct ReconciledContinue(());
pub(super) struct OperationScan {
    pub(super) waiting: bool,
    pub(super) recovery: Option<Recovery>,
    pub(super) recovered: Option<OperationDispatchResult>,
}

impl EffectDispatcher {
    pub async fn claim_next(&self) -> Result<OperationDispatchResult, DispatchError> {
        self.bounded(|state| Box::pin(state.discover_operation(ScanMode::Ready)))
            .await
    }
    pub async fn scavenge_next(&self) -> Result<OperationDispatchResult, DispatchError> {
        self.bounded(|state| Box::pin(state.discover_operation(ScanMode::Expired)))
            .await
    }
    pub async fn renew(
        &self,
        owner: &ObservedOwner,
    ) -> Result<OperationDispatchResult, DispatchError> {
        let owner = owner.clone();
        self.bounded(move |state| {
            Box::pin(async move { state.owned_operation(&owner, false).await })
        })
        .await
    }
    pub async fn mark_started(
        &self,
        owner: &ObservedOwner,
    ) -> Result<OperationDispatchResult, DispatchError> {
        let owner = owner.clone();
        self.bounded(move |state| {
            Box::pin(async move { state.owned_operation(&owner, true).await })
        })
        .await
    }
    /// Explicit controlled recovery. Inspection/reconciliation never replays an
    /// old command. Only an atomic supersede+insert acknowledgement grants send.
    pub async fn recover_operation(&self) -> Result<OperationDispatchResult, DispatchError> {
        self.bounded(|state| Box::pin(state.recover_operation()))
            .await
    }

    /// Bookkeeping only: inspect retained blocked Continue receipts under a
    /// closed fence. This never clears the fence or grants a native send.
    pub async fn reconcile_blocked_continue(
        &self,
    ) -> Result<OperationDispatchResult, DispatchError> {
        self.bounded(|state| Box::pin(state.reconcile_blocked_continue()))
            .await
    }
}

impl ExclusiveGuard<'_> {
    /// `EffectDispatcher::claim_next` under the mutex this guard already holds.
    pub async fn claim_next(mut self) -> Result<OperationDispatchResult, DispatchError> {
        let end = Instant::now() + TOTAL_BUDGET;
        run_bounded(&mut self.0, end, |state| {
            Box::pin(state.discover_operation(ScanMode::Ready))
        })
        .await
    }
}

impl State {
    pub(super) async fn trusted(&mut self, run: &str) -> Result<TrustedRunFacts, DispatchError> {
        let bytes = run_bytes(run).ok_or_else(|| {
            self.policy.close();
            DispatchError::Invariant
        })?;
        let retained = self
            .policy
            .sql(store::retained_source(&self.pool, bytes))
            .await?;
        self.trusted_from_retained(retained).await
    }
    pub(super) async fn trusted_from_retained(
        &mut self,
        retained: store::RetainedSource,
    ) -> Result<TrustedRunFacts, DispatchError> {
        let internal = if let Some(snapshot) = &retained.internal {
            Some(
                snapshot
                    .authenticate(&mut self.operation_inspector)
                    .await
                    .map_err(|_| {
                        self.policy.close();
                        DispatchError::Invariant
                    })?,
            )
        } else {
            None
        };
        TrustedRunFacts::from_retained(retained, internal).inspect_err(|_| self.policy.close())
    }
    pub(super) fn schedule_admission(
        &self,
        facts: &TrustedRunFacts,
        now: i64,
    ) -> Result<store::AdmissionInput, DispatchError> {
        let f = &facts.retained.facts;
        let outbox_id = match f.authority {
            store::SourceAuthority::Schedule { outbox_id } => outbox_id,
            _ => return Err(DispatchError::Invariant),
        };
        if facts
            .retained
            .outcome
            .as_deref()
            .is_some_and(|outcome| outcome != "applied")
        {
            self.policy.close();
            return Err(DispatchError::Invariant);
        }
        let schedule = if facts.retained.outcome.as_deref() == Some("applied") {
            store::ScheduleAdmission::Applied
        } else if self
            .proofs
            .contains_key(&(outbox_id, f.schedule_sha256.clone()))
        {
            store::ScheduleAdmission::VerifiedPending {
                source_sha256: f.source_sha256.clone(),
                schedule_sha256: f.schedule_sha256.clone(),
                evidence: facts.retained.witness.as_bytes().to_vec(),
            }
        } else {
            self.policy.close();
            return Err(DispatchError::Invariant);
        };
        Ok(store::AdmissionInput {
            observed_at_ms: now,
            schedule,
        })
    }
    async fn stop_operation(&mut self, snapshot: &OperationSnapshot) -> DispatchError {
        // Close FIRST, even when every diagnostic transaction will time out.
        self.policy.close();
        let _ = self
            .policy
            .sql(store::halt_operation(
                &self.pool,
                snapshot,
                "ownership_operation_invariant",
            ))
            .await;
        let source = &snapshot.operation().envelope().source;
        let run = crate::intake::ulid_string(&source.run_id);
        let _ = self
            .policy
            .block(
                &format!("{{estate:{run}}}:native:run:{run}"),
                "{queue}:queue:item",
                UnknownReason::InvariantMismatch,
            )
            .await;
        DispatchError::Invariant
    }
    pub(super) async fn scan_operations(
        &mut self,
        pending: Vec<OperationSnapshot>,
    ) -> Result<OperationScan, DispatchError> {
        let mut result = OperationScan {
            waiting: false,
            recovery: None,
            recovered: None,
        };
        for snapshot in pending {
            if super::terminal_dispatch::is_c_operation(snapshot.operation()) {
                let completed = self.recover_c_snapshot(&snapshot).await?;
                result.waiting |= !completed
                    || snapshot.operation().envelope().kind != OperationKind::FinalizeCleanup;
                if completed {
                    result.recovered = Some(OperationDispatchResult::Confirmed {
                        operation_id: snapshot.operation().envelope().operation_id.clone(),
                        owner: None,
                    });
                }
                continue;
            }
            // New native catalogs require their own service SQL projection.
            if !matches!(
                snapshot.operation().envelope().kind,
                OperationKind::Claim
                    | OperationKind::Renew
                    | OperationKind::Scavenge
                    | OperationKind::MarkStarted
                    | OperationKind::Continue
                    | OperationKind::Retry
            ) {
                return Err(self.stop_operation(&snapshot).await);
            }
            if !store::ordinary_continue_profile(snapshot.operation()) {
                return Err(self.stop_operation(&snapshot).await);
            }
            if snapshot.state() != store::OperationState::Pending || self.policy.closed() {
                self.policy.close();
                return Err(DispatchError::Closed);
            }
            let run = crate::intake::ulid_string(&snapshot.operation().envelope().source.run_id);
            let facts = self.trusted(&run).await?;
            if facts.retained.facts != snapshot.operation().envelope().source {
                return Err(self.stop_operation(&snapshot).await);
            }
            let inspection = match self
                .operation_inspector
                .inspect_operation(snapshot.operation())
                .await
            {
                Ok(value) => value,
                Err(_) => return Err(self.stop_operation(&snapshot).await),
            };
            // SQL-only A preparation may be concurrent with retained B. Inspect
            // every B even when an earlier A waits; A waiting still blocks all
            // native mutations, but cannot invalidate independent B proof/CAS.
            match inspection {
                OperationInspection::Proven(proof) => {
                    let owner = self.confirm_operation(&snapshot, &proof).await?;
                    result.recovered = Some(OperationDispatchResult::Confirmed {
                        operation_id: snapshot.operation().envelope().operation_id.clone(),
                        owner,
                    });
                }
                OperationInspection::Wait { .. } => result.waiting = true,
                OperationInspection::UnchangedExpired(proof) => {
                    result.recovery = Some(Recovery { snapshot, proof })
                }
                OperationInspection::Uncertain => return Err(self.stop_operation(&snapshot).await),
            }
        }
        Ok(result)
    }
    async fn confirm_operation(
        &mut self,
        snapshot: &OperationSnapshot,
        proof: &OperationProof,
    ) -> Result<Option<ObservedOwner>, DispatchError> {
        let blocked_continue = proof.operation().envelope().kind == OperationKind::Continue
            && proof
                .result()
                .continuation
                .as_ref()
                .is_some_and(|c| c.blocked_reason.is_some());
        if !store::ordinary_continue_profile(snapshot.operation())
            || !store::ordinary_continue_profile(proof.operation())
            || (self.policy.closed() && !blocked_continue)
            || snapshot.operation() != proof.operation()
            || snapshot.revision() != 0
        {
            return Err(self.stop_operation(snapshot).await);
        }
        let prepared = PreparedQueueOperation::from_bytes(
            snapshot.operation().as_bytes(),
            snapshot.operation().sha256(),
        )
        .map_err(|_| {
            self.policy.close();
            DispatchError::Invariant
        })?;
        let evidence = store::OperationProof(sql_evidence(snapshot, proof.observed_at_ms(), serde_json::to_vec(&json!({
            "v": 1, "inspection": "proven", "result": proof.result(), "observed_at_ms": proof.observed_at_ms(),
            "operation_sha256": proof.operation().sha256()
        })).map_err(|_| DispatchError::Invariant)?));
        let cas = if proof.operation().envelope().kind == OperationKind::Continue {
            self.policy
                .sql(store::reconcile_continue(
                    &self.pool, snapshot, proof, &evidence,
                ))
                .await?
        } else if proof.operation().envelope().kind == OperationKind::MarkStarted {
            self.policy
                .sql(store::reconcile_started(
                    &self.pool, snapshot, proof, &evidence,
                ))
                .await?
        } else {
            self.policy
                .sql(store::reconcile_proven(&self.pool, snapshot, &evidence))
                .await?
        };
        if cas != store::CasResult::Written {
            self.policy.close();
            return Err(DispatchError::Invariant);
        }
        // The result is independently inspected native history, not the public
        // apply enum alone. It remains historical after confirmed SQL CAS.
        Ok(prepared
            .owner(&QueueOutcome::Already(proof.result().clone()))
            .map(|native| ObservedOwner {
                native: Box::new(native),
            }))
    }
    async fn discover_operation(
        &mut self,
        mode: ScanMode,
    ) -> Result<OperationDispatchResult, DispatchError> {
        let scan = self.scan().await?;
        if scan.waiting || scan.recovery.is_some() || scan.rows.iter().any(|r| r.absent) {
            return Ok(OperationDispatchResult::Waiting);
        }
        self.reserve_send()?;
        // Go leases an item only when its function's constraints have capacity;
        // a claim scan asks the gate, an expired-lease scan takes everything.
        let candidate = match mode {
            ScanMode::Ready => {
                let mut gate =
                    crate::flow::FlowGate::new(self.pool.clone(), self.function_pauses.clone());
                self.queue.scan_gated(mode, &mut gate).await
            }
            ScanMode::Expired => self
                .queue
                .scan(mode)
                .await
                .map(|found| found.into_iter().next()),
        }
        .map_err(|_| {
            self.policy.close();
            DispatchError::Native
        })?;
        let Some(candidate) = candidate else {
            return Ok(OperationDispatchResult::Idle);
        };
        // Go queue kinds the executor consumes: start, edge, and edge-error
        // (the item enqueued after a step's final error is saved).
        let kind = serde_json::from_str::<serde_json::Value>(candidate.raw_item())
            .ok()
            .and_then(|item| {
                item.pointer("/data/kind")
                    .and_then(|v| v.as_str())
                    .map(str::to_owned)
            });
        if !matches!(kind.as_deref(), Some("start" | "edge" | "edge-error")) {
            self.policy.close();
            return Err(DispatchError::Invariant);
        }
        let facts = self.trusted(candidate.run_id()).await?;
        self.reserve_send()?;
        let prepared = match mode {
            ScanMode::Ready => self.queue.prepare_claim(&facts.native, candidate).await,
            ScanMode::Expired => self.queue.prepare_scavenge(&facts.native, candidate).await,
        };
        let prepared = match self.preparation(prepared)? {
            Some(p) => p,
            None => return Ok(OperationDispatchResult::Refused),
        };
        let result = self.arm_operation(prepared, &facts).await?;
        if let OperationDispatchResult::Confirmed {
            owner: Some(owner), ..
        } = &result
        {
            // A fresh lease: the item may invoke its SDK again.
            self.sdk_spent.release(&owner.item_key());
        }
        Ok(result)
    }
    pub(super) async fn owned_operation(
        &mut self,
        owner: &ObservedOwner,
        started: bool,
    ) -> Result<OperationDispatchResult, DispatchError> {
        let scan = self.scan().await?;
        if scan.waiting || scan.recovery.is_some() || scan.rows.iter().any(|r| r.absent) {
            return Ok(OperationDispatchResult::Waiting);
        }
        self.reserve_send()?;
        let facts = self.trusted(owner.run_id()).await?;
        // Anchor before TIME's round trip so network latency cannot extend the
        // local owner's cutoff beyond the five-second server authority margin.
        let sampled = Instant::now();
        let now = self.queue.server_time_ms().await.map_err(|_| {
            self.policy.close();
            DispatchError::Native
        })?;
        let remaining = owner.state().exp.saturating_sub(now);
        if remaining < 7000 {
            return Ok(OperationDispatchResult::Refused);
        }
        self.budget_end = self
            .budget_end
            .min(sampled + Duration::from_millis((remaining - 5000) as u64));
        let end = self.budget_end;
        let action = async {
            let prepared = if started {
                self.queue.prepare_mark_started(&owner.native).await
            } else {
                self.queue.prepare_renew(&owner.native).await
            };
            let prepared = match self.preparation(prepared)? {
                Some(p) => p,
                None => return Ok(OperationDispatchResult::Refused),
            };
            self.arm_operation(prepared, &facts).await
        };
        match tokio::time::timeout_at(end, action).await {
            Ok(result) => result,
            Err(_) => {
                self.policy.close();
                Err(DispatchError::Closed)
            }
        }
    }
    pub(super) fn preparation(
        &self,
        prepared: Result<PreparedQueueOperation, PrepareError>,
    ) -> Result<Option<PreparedQueueOperation>, DispatchError> {
        match prepared {
            Ok(value) => Ok(Some(value)),
            Err(PrepareError::Rejected(
                PreparationRejection::InvariantHalt | PreparationRejection::Foreign,
            ))
            | Err(PrepareError::Codec(_) | PrepareError::Invalid) => {
                self.policy.close();
                Err(DispatchError::Invariant)
            }
            Err(PrepareError::Transport) => {
                self.policy.close();
                Err(DispatchError::Native)
            }
            Err(PrepareError::Rejected(_)) => Ok(None),
        }
    }
    async fn arm_operation(
        &mut self,
        prepared: PreparedQueueOperation,
        facts: &TrustedRunFacts,
    ) -> Result<OperationDispatchResult, DispatchError> {
        self.arm_operation_inner(prepared, facts, None).await
    }
    pub(super) async fn arm_continue(
        &mut self,
        prepared: PreparedQueueOperation,
        facts: &TrustedRunFacts,
        invocation: &mut super::owned_sdk::SdkInvocationGuard,
    ) -> Result<OperationDispatchResult, DispatchError> {
        if prepared.stored().envelope().kind != OperationKind::Continue
            || prepared.continuation_kind().is_none()
        {
            return Err(DispatchError::Invariant);
        }
        self.arm_operation_inner(prepared, facts, Some(invocation))
            .await
    }
    /// Go: queue Requeue after a retryable execution error. Journals and sends
    /// the same-item Retry, then releases the invocation like a Continue.
    pub(super) async fn arm_retry(
        &mut self,
        prepared: PreparedQueueOperation,
        facts: &TrustedRunFacts,
        invocation: &mut super::owned_sdk::SdkInvocationGuard,
    ) -> Result<OperationDispatchResult, DispatchError> {
        if prepared.stored().envelope().kind != OperationKind::Retry {
            return Err(DispatchError::Invariant);
        }
        self.arm_operation_inner(prepared, facts, Some(invocation))
            .await
    }
    async fn arm_operation_inner(
        &mut self,
        prepared: PreparedQueueOperation,
        facts: &TrustedRunFacts,
        invocation: Option<&mut super::owned_sdk::SdkInvocationGuard>,
    ) -> Result<OperationDispatchResult, DispatchError> {
        if !store::ordinary_continue_profile(prepared.stored()) {
            self.policy.close();
            return Err(DispatchError::Invariant);
        }
        self.reserve_send()?;
        if prepared.stored().envelope().source != facts.retained.facts {
            self.policy.close();
            return Err(DispatchError::Invariant);
        }
        let now = self.queue.server_time_ms().await.map_err(|_| {
            self.policy.close();
            DispatchError::Native
        })?;
        if !safe_to_send(prepared.stored(), now) {
            return Ok(OperationDispatchResult::Refused);
        }
        let admission = self.schedule_admission(facts, now)?;
        let mut acknowledgement = UnconfirmedArm::new(&self.policy);
        let result = self
            .policy
            .sql(store::arm_trusted(
                &self.pool,
                prepared.stored(),
                &admission,
            ))
            .await?;
        acknowledgement.confirm();
        let result = match result {
            store::ArmResult::Inserted(permit) => {
                self.send_operation_inner(prepared, permit, invocation)
                    .await
            }
            // Existing/equal, lost insertion and unconfirmed COMMIT never send.
            _ => Ok(OperationDispatchResult::Unresolved),
        };
        if matches!(result, Ok(OperationDispatchResult::Unresolved)) {
            self.unresolved_arm = true;
        }
        result
    }
    async fn send_operation(
        &mut self,
        prepared: PreparedQueueOperation,
        permit: store::InsertedPermit,
    ) -> Result<OperationDispatchResult, DispatchError> {
        self.send_operation_inner(prepared, permit, None).await
    }
    async fn send_operation_inner(
        &mut self,
        prepared: PreparedQueueOperation,
        permit: store::InsertedPermit,
        invocation: Option<&mut super::owned_sdk::SdkInvocationGuard>,
    ) -> Result<OperationDispatchResult, DispatchError> {
        // Consume before constructing apply's future. Keep ORIGINAL snapshot,
        // including revision zero and supersedes, through every classification.
        let armed = permit.consume();
        let snapshot = armed.snapshot();
        if snapshot.operation() != prepared.stored()
            || snapshot.revision() != 0
            || snapshot.state() != store::OperationState::Pending
        {
            return Err(self.stop_operation(snapshot).await);
        }
        self.reserve_send()?;
        let now = self
            .queue
            .server_time_ms()
            .await
            .map_err(|_| DispatchError::Native)?;
        if !safe_to_send(snapshot.operation(), now) {
            return Ok(OperationDispatchResult::Unresolved);
        }
        let outcome = self.queue.apply(&prepared, &mut self.policy).await;
        if self.policy.closed()
            && !matches!(&outcome, QueueOutcome::Applied(result) | QueueOutcome::Already(result) if result.continuation.as_ref().is_some_and(|c| c.successor == "not_applied" && !c.go_effects && c.blocked_reason.is_some()))
        {
            return Err(self.stop_operation(snapshot).await);
        }
        let operation_id = snapshot.operation().envelope().operation_id.clone();
        match outcome {
            QueueOutcome::Applied(_) | QueueOutcome::Already(_) => {
                let proof = match self
                    .operation_inspector
                    .inspect_operation(snapshot.operation())
                    .await
                {
                    Ok(OperationInspection::Proven(proof)) => proof,
                    _ => return Err(self.stop_operation(snapshot).await),
                };
                let owner = self.confirm_operation(snapshot, &proof).await?;
                if matches!(
                    proof.operation().envelope().kind,
                    OperationKind::Continue | OperationKind::Retry
                ) && let Some(invocation) = invocation
                {
                    invocation.consume_reconciled(ReconciledContinue(()));
                }
                Ok(OperationDispatchResult::Confirmed {
                    operation_id,
                    owner,
                })
            }
            // PRIVATE fresh-negative bridge. Only this exact apply control flow
            // plus successful SAME-client TIME strictly before immutable deadline
            // can resolve the original row. No outcome->proof API exists.
            negative @ (QueueOutcome::Stale
            | QueueOutcome::Busy
            | QueueOutcome::NoRecord
            | QueueOutcome::Foreign
            | QueueOutcome::NotDue
            | QueueOutcome::Conflict
            | QueueOutcome::Preflight) => {
                let Ok(at) = self.queue.server_time_ms().await else {
                    return Ok(OperationDispatchResult::Unresolved);
                };
                if at >= snapshot.operation().envelope().send_deadline_ms {
                    return Ok(OperationDispatchResult::Unresolved);
                }
                let evidence = store::FreshNoEffectsProof(sql_evidence(
                    snapshot,
                    at,
                    format!("fresh prewrite {negative:?}; same-client TIME {at}").into_bytes(),
                ));
                if self
                    .policy
                    .sql(store::resolve_fresh_no_effects(
                        &self.pool, snapshot, &evidence,
                    ))
                    .await?
                    != store::CasResult::Written
                {
                    self.policy.close();
                    return Err(DispatchError::Invariant);
                }
                Ok(OperationDispatchResult::NoEffects { operation_id })
            }
            QueueOutcome::Deadline
            | QueueOutcome::NotSent
            | QueueOutcome::Unknown {
                reason: UnknownReason::Transport,
            } => Ok(OperationDispatchResult::Unresolved),
            _ => Err(self.stop_operation(snapshot).await),
        }
    }
    async fn recover_operation(&mut self) -> Result<OperationDispatchResult, DispatchError> {
        let scan = self.scan().await?;
        if let Some(recovered) = scan.recovered {
            return Ok(recovered);
        }
        if scan.waiting || scan.rows.iter().any(|r| r.absent) {
            return Ok(OperationDispatchResult::Waiting);
        }
        let Some(Recovery { snapshot, proof }) = scan.recovery else {
            return Ok(OperationDispatchResult::Idle);
        };
        self.reserve_send()?;
        if proof.operation() != snapshot.operation() {
            return Err(self.stop_operation(&snapshot).await);
        }
        let old = PreparedQueueOperation::from_bytes(
            snapshot.operation().as_bytes(),
            snapshot.operation().sha256(),
        )
        .map_err(|_| {
            self.policy.close();
            DispatchError::Invariant
        })?;
        let kind = snapshot.operation().envelope().kind;
        if matches!(
            kind,
            OperationKind::Renew
                | OperationKind::MarkStarted
                | OperationKind::Continue
                | OperationKind::Retry
        ) {
            // from_bytes validated the native catalog's exact expected owner,
            // expiry and deadline. Expiring a shorter send window does not make
            // that live owner scavengable. Only this independently observed,
            // exact native pairing qualifies for WAIT; arbitrary Invalid does not.
            let expiry = old
                .stored()
                .envelope()
                .semantic
                .owner_expiry_ms
                .ok_or_else(|| {
                    self.policy.close();
                    DispatchError::Invariant
                })?;
            if proof.observed_at_ms() < expiry {
                return Ok(OperationDispatchResult::Waiting);
            }
        }
        let replacement = match kind {
            OperationKind::Claim | OperationKind::Scavenge => {
                self.queue.prepare_carry(&old, proof).await
            }
            OperationKind::Renew
            | OperationKind::MarkStarted
            | OperationKind::Continue
            | OperationKind::Retry => self.queue.prepare_retirement(&old, proof).await,
            _ => return Err(self.stop_operation(&snapshot).await),
        };
        let replacement = match replacement {
            Ok(value) => value,
            Err(_) => return Err(self.stop_operation(&snapshot).await),
        };
        if replacement.predecessor() != snapshot.operation() {
            return Err(self.stop_operation(&snapshot).await);
        }
        let evidence = store::UnchangedProof(sql_evidence(
            &snapshot,
            replacement.observed_at_ms(),
            format!("native unchanged-expired {}", replacement.observed_at_ms()).into_bytes(),
        ));
        let input = match kind {
            OperationKind::Claim | OperationKind::Scavenge => {
                store::ReplacementInput::CarryEquivalent {
                    proof: evidence,
                    replacement: replacement.operation().stored().clone(),
                }
            }
            _ => store::ReplacementInput::RetireThroughScavenge {
                proof: evidence,
                replacement: replacement.operation().stored().clone(),
            },
        };
        let facts = self
            .trusted(&crate::intake::ulid_string(
                &snapshot.operation().envelope().source.run_id,
            ))
            .await?;
        let now = self.queue.server_time_ms().await.map_err(|_| {
            self.policy.close();
            DispatchError::Native
        })?;
        self.reserve_send()?;
        if !safe_to_send(replacement.operation().stored(), now) {
            return Ok(OperationDispatchResult::Unresolved);
        }
        let admission = self.schedule_admission(&facts, now)?;
        let mut acknowledgement = UnconfirmedArm::new(&self.policy);
        let permit = self
            .policy
            .sql(store::replace_expired_trusted(
                &self.pool, &snapshot, &input, &admission,
            ))
            .await?;
        acknowledgement.confirm();
        match permit {
            store::ArmResult::Inserted(permit) => {
                let prepared = PreparedQueueOperation::from_bytes(
                    replacement.operation().as_bytes(),
                    replacement.operation().digest(),
                )
                .map_err(|_| {
                    self.policy.close();
                    DispatchError::Invariant
                })?;
                self.send_operation(prepared, permit).await
            }
            _ => Ok(OperationDispatchResult::Unresolved),
        }
    }

    async fn reconcile_blocked_continue(
        &mut self,
    ) -> Result<OperationDispatchResult, DispatchError> {
        // An explicit bookkeeping call must remain closed even if no durable
        // fence was observed yet, including on cancellation or invalid proof.
        self.policy.close();
        let pending = self
            .policy
            .sql(store::pending_operations(&self.pool))
            .await?;
        for snapshot in pending {
            if !store::ordinary_continue_profile(snapshot.operation()) {
                return Err(self.stop_operation(&snapshot).await);
            }
            if snapshot.operation().envelope().kind != OperationKind::Continue
                || snapshot.state() != store::OperationState::Pending
                || snapshot.revision() != 0
            {
                continue;
            }
            let run = crate::intake::ulid_string(&snapshot.operation().envelope().source.run_id);
            let facts = self.trusted(&run).await?;
            if facts.retained.facts != snapshot.operation().envelope().source {
                return Err(DispatchError::Invariant);
            }
            let proof = match self
                .operation_inspector
                .inspect_operation(snapshot.operation())
                .await
            {
                Ok(OperationInspection::Proven(proof))
                    if proof
                        .result()
                        .continuation
                        .as_ref()
                        .is_some_and(|c| c.blocked_reason.is_some()) =>
                {
                    proof
                }
                _ => return Ok(OperationDispatchResult::Unresolved),
            };
            self.confirm_operation(&snapshot, &proof).await?;
            return Ok(OperationDispatchResult::Confirmed {
                operation_id: snapshot.operation().envelope().operation_id.clone(),
                owner: None,
            });
        }
        Ok(OperationDispatchResult::Idle)
    }
}
fn sql_evidence(
    snapshot: &OperationSnapshot,
    at: i64,
    evidence: Vec<u8>,
) -> store::NativeEvidenceInput {
    store::NativeEvidenceInput {
        operation_id: snapshot.operation().envelope().operation_id.clone(),
        operation_sha256: snapshot.operation().sha256().to_owned(),
        revision: snapshot.revision(),
        send_deadline_ms: snapshot.operation().envelope().send_deadline_ms,
        observed_at_ms: at,
        evidence,
    }
}
fn safe_to_send(operation: &store::StoredOperation, now: i64) -> bool {
    if !store::ordinary_continue_profile(operation) {
        return false;
    }
    if !matches!(
        operation.envelope().kind,
        OperationKind::Claim
            | OperationKind::Renew
            | OperationKind::Scavenge
            | OperationKind::MarkStarted
            | OperationKind::Continue
            | OperationKind::Retry
    ) {
        return false;
    }
    let minimum = if matches!(
        operation.envelope().kind,
        OperationKind::Renew
            | OperationKind::MarkStarted
            | OperationKind::Continue
            | OperationKind::Retry
    ) {
        7000
    } else {
        2000
    };
    operation.envelope().send_deadline_ms.saturating_sub(now) >= minimum
}
pub(super) fn run_bytes(run: &str) -> Option<[u8; 16]> {
    if run.len() != 26 {
        return None;
    }
    let alphabet = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    let value = run.bytes().try_fold(0u128, |n, c| {
        n.checked_mul(32)?
            .checked_add(alphabet.iter().position(|b| *b == c)? as u128)
    })?;
    let bytes = value.to_be_bytes();
    (crate::intake::ulid_string(&bytes) == run).then_some(bytes)
}
