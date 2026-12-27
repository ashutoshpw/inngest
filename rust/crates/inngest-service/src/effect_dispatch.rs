//! Inactive shared A/B coordinator. Construction starts no worker. All service
//! schedule and ownership mutations use this State, journal and execution mutex.
//! No SQL transaction spans native I/O. HTTP is explicit and inactive; no worker starts.
use super::{PrepareResult, prepare_fresh_next};
use crate::schedule_store::{self, Claim, PendingPreparedSnapshot};
use native_step_state::{
    schedule::{
        BlockingPolicy, ClaimEnvelope, PreparedScheduleV1, ScheduleClient, ScheduleError,
        ScheduleOutcome, ScheduleSource, ScheduleStoreConfig, UnknownReason,
    },
    schedule_inspect::{Inspection, ScheduleInspector, ScheduleProof},
};
use sha2::{Digest, Sha256};
use sqlx::SqlitePool;
use std::pin::Pin;
use std::{
    collections::HashMap,
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::Mutex;
use tokio::time::Instant;

#[path = "operation_dispatch.rs"]
mod operation;
pub use operation::{ObservedOwner, OperationDispatchResult};
#[path = "owned_sdk.rs"]
mod owned_sdk;
pub use owned_sdk::{
    OwnedHeldStep, OwnedSdkAuthority, OwnedSdkError, OwnedSdkFailure, OwnedSdkOutcome,
    OwnedSdkProposal, SdkExecutionConfig, WaitExpressionError,
};

#[path = "terminal_dispatch.rs"]
mod terminal_dispatch;
pub use terminal_dispatch::TerminalDispatchResult;
#[path = "direct_terminal.rs"]
pub mod direct_terminal;

const SQL_TIMEOUT: Duration = Duration::from_secs(2);
// Includes mutex wait, inventories, preparation, send and classification. A cold
// scan that cannot fit cancels; renewal never bypasses a retained obligation.
const TOTAL_BUDGET: Duration = Duration::from_secs(6);
const SEND_HEADROOM: Duration = Duration::from_secs(2);

#[derive(Debug)]
pub enum DispatchError {
    Store,
    Native,
    /// Run trace storage failed before a queue/pause side effect was applied.
    /// This blocks the current item without closing shared dispatch state.
    Trace,
    Invariant,
    Closed,
}
impl std::fmt::Display for DispatchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "schedule dispatch {self:?}")
    }
}
impl std::error::Error for DispatchError {}
#[derive(Debug, PartialEq, Eq)]
pub enum DispatchResult {
    Idle,
    Waiting,
    LostClaim,
    UnsupportedSource,
    Blocked { outbox_id: i64 },
    Proven { outbox_id: i64 },
    Unresolved,
}

// Deliberately private, non-Clone, and moved out before constructing apply's
// future. Neither an equal witness nor a recovered prepared row is a permit.
struct SendPermit {
    claim: Claim,
    witness: PreparedScheduleV1,
    may_record_no_effects: bool,
}
enum Proof {
    Applied,
    Inspected(ScheduleProof),
}
impl Proof {
    fn skipped(&self) -> bool {
        matches!(self, Self::Inspected(p) if p.skipped())
    }
}
struct CheckedRow {
    row: PendingPreparedSnapshot,
    witness: PreparedScheduleV1,
    absent: bool,
}
struct Scan {
    ordinary_waiting: bool,
    rows: Vec<CheckedRow>,
    waiting: bool,
    recovery: Option<operation::Recovery>,
    recovered: Option<OperationDispatchResult>,
}

/// One application execution mutex, shared by all handles. Do not construct
/// independent coordinators over the same live SQL/Valkey resources. The mutex
/// covers SQL and Valkey phases only; SDK HTTP runs outside it, so queue items
/// of different runs execute concurrently.
#[derive(Clone)]
pub struct EffectDispatcher {
    state: Arc<Mutex<State>>,
    pub(super) run_limits: crate::run_limits::SharedRunLimitOverrides,
    /// The same flag as `ServicePolicy::closed`, readable without the mutex.
    closed: Arc<AtomicBool>,
}
struct State {
    pool: SqlitePool,
    function_pauses: crate::flow::FunctionPauses,
    publisher: ScheduleClient,
    inspector: ScheduleInspector,
    policy: ServicePolicy,
    proofs: HashMap<(i64, String), Proof>,
    queue: native_step_state::queue::QueueClient,
    operation_inspector: native_step_state::operation_inspect::OperationInspector,
    budget_end: Instant,
    sdk_state: Option<redis::aio::MultiplexedConnection>,
    sdk_invocations: HashMap<String, std::sync::Weak<owned_sdk::SdkInvocation>>,
    /// Queue items whose SDK invocation was abandoned under their current lease.
    sdk_spent: owned_sdk::SpentItems,
    /// Set when this unit armed an operation whose native effect is unknown.
    unresolved_arm: bool,
}
/// The production BlockingPolicy: close memory first, then atomically persist
/// both resource blocks. A failed write never reopens this process.
struct ServicePolicy {
    pool: SqlitePool,
    closed: Arc<AtomicBool>,
}
impl ServicePolicy {
    fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
    }
    fn closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }
    async fn sql<T, E>(&self, op: impl Future<Output = Result<T, E>>) -> Result<T, DispatchError> {
        match tokio::time::timeout(SQL_TIMEOUT, op).await {
            Ok(Ok(v)) => Ok(v),
            _ => {
                self.close();
                Err(DispatchError::Store)
            }
        }
    }
}
impl BlockingPolicy for ServicePolicy {
    async fn is_blocked(
        &mut self,
        _run_key: &str,
        _queue_key: &str,
    ) -> Result<bool, ScheduleError> {
        if self.closed() {
            return Ok(true);
        }
        let blocked = self
            .sql(schedule_store::has_recovery_fence(&self.pool))
            .await
            .map_err(|_| ScheduleError::Blocked)?;
        if blocked {
            self.close();
        }
        Ok(blocked)
    }
    async fn block(
        &mut self,
        run_key: &str,
        queue_key: &str,
        reason: UnknownReason,
    ) -> Result<(), ScheduleError> {
        self.close();
        let diagnostic = match reason {
            UnknownReason::Transport => "schedule_transport_uncertainty",
            UnknownReason::ScriptError => "schedule_script_partial_effects",
            UnknownReason::InvalidReply => "schedule_invalid_reply",
            UnknownReason::InvariantMismatch => "schedule_recovery_invariant",
            UnknownReason::BlockingPolicy => "schedule_block_policy_failure",
        };
        self.sql(schedule_store::block_resources(
            &self.pool, run_key, queue_key, diagnostic,
        ))
        .await
        .map_err(|_| ScheduleError::Blocked)
    }
}

/// Historical admission observation only. It exposes no clients, policies,
/// proof constructors or mutation permission. Every writer scans again itself.
pub struct AdmissionGuard {
    _private: (),
}
impl EffectDispatcher {
    pub async fn connect(
        pool: SqlitePool,
        config: &ScheduleStoreConfig,
    ) -> Result<Self, DispatchError> {
        Self::connect_with_limits(
            pool,
            config,
            Arc::new(crate::run_limits::RunLimitOverrides::default()),
        )
        .await
    }

    pub(crate) async fn connect_with_limits(
        pool: SqlitePool,
        config: &ScheduleStoreConfig,
        run_limits: crate::run_limits::SharedRunLimitOverrides,
    ) -> Result<Self, DispatchError> {
        Self::connect_with_function_pauses(
            pool,
            config,
            run_limits,
            crate::flow::FunctionPauses::default(),
        )
        .await
    }

    pub(crate) async fn connect_with_function_pauses(
        pool: SqlitePool,
        config: &ScheduleStoreConfig,
        run_limits: crate::run_limits::SharedRunLimitOverrides,
        function_pauses: crate::flow::FunctionPauses,
    ) -> Result<Self, DispatchError> {
        let publisher = ScheduleClient::connect(config)
            .await
            .map_err(|_| DispatchError::Native)?;
        let inspector = ScheduleInspector::connect(config)
            .await
            .map_err(|_| DispatchError::Native)?;
        let queue = native_step_state::queue::QueueClient::connect(config)
            .await
            .map_err(|_| DispatchError::Native)?;
        let operation_inspector =
            native_step_state::operation_inspect::OperationInspector::connect(config)
                .await
                .map_err(|_| DispatchError::Native)?;
        let sdk_state = owned_sdk::connect_state_reader(config).await?;
        let closed = Arc::new(AtomicBool::new(false));
        let policy = ServicePolicy {
            pool: pool.clone(),
            closed: closed.clone(),
        };
        Ok(Self {
            closed,
            run_limits,
            state: Arc::new(Mutex::new(State {
                pool,
                function_pauses,
                publisher,
                inspector,
                policy,
                proofs: HashMap::new(),
                queue,
                operation_inspector,
                budget_end: Instant::now(),
                sdk_state: Some(sdk_state),
                sdk_invocations: HashMap::new(),
                sdk_spent: Default::default(),
                unresolved_arm: false,
            })),
        })
    }
    /// True once any unit closed this coordinator; it must then be rebuilt.
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }
    /// Closes this coordinator and waits until no unit holds its mutex, so a
    /// replacement never runs concurrently with an operation of this one.
    /// Holders of other handles then fail their next unit with `Closed`.
    pub async fn retire(&self) {
        self.closed.store(true, Ordering::SeqCst);
        drop(self.state.lock().await);
    }
    /// Holds the execution mutex until the guard is dropped or consumed. Work
    /// awaited while holding it never interleaves with any queue operation.
    pub async fn exclusive(&self) -> Result<ExclusiveGuard<'_>, DispatchError> {
        let end = Instant::now() + TOTAL_BUDGET;
        tokio::time::timeout_at(end, self.state.lock())
            .await
            .map(ExclusiveGuard)
            .map_err(|_| DispatchError::Closed)
    }
    async fn bounded<T>(
        &self,
        action: impl for<'a> FnOnce(
            &'a mut State,
        ) -> Pin<
            Box<dyn Future<Output = Result<T, DispatchError>> + Send + 'a>,
        >,
    ) -> Result<T, DispatchError> {
        let end = Instant::now() + TOTAL_BUDGET;
        let mut state = tokio::time::timeout_at(end, self.state.lock())
            .await
            .map_err(|_| DispatchError::Closed)?;
        run_bounded(&mut state, end, action).await
    }
    pub async fn admit_execution(&self) -> Result<Option<AdmissionGuard>, DispatchError> {
        self.bounded(|state| {
            Box::pin(async move {
                let scan = state.scan().await?;
                if scan.waiting || scan.recovery.is_some() || scan.rows.iter().any(|r| r.absent) {
                    return Ok(None);
                }
                Ok(Some(AdmissionGuard { _private: () }))
            })
        })
        .await
    }
    pub async fn dispatch_next(&self) -> Result<DispatchResult, DispatchError> {
        self.bounded(|state| Box::pin(state.dispatch_next())).await
    }
    /// Explicit positive-only SQL reconciliation. No state/queue recreation and
    /// no resetting status after consumer progress. Called by the service dispatch loop after each drain.
    pub async fn reconcile(&self) -> Result<usize, DispatchError> {
        self.bounded(|state| Box::pin(state.reconcile())).await
    }
}
async fn run_bounded<T>(
    state: &mut State,
    end: Instant,
    action: impl for<'a> FnOnce(
        &'a mut State,
    )
        -> Pin<Box<dyn Future<Output = Result<T, DispatchError>> + Send + 'a>>,
) -> Result<T, DispatchError> {
    state.budget_end = end;
    state.unresolved_arm = false;
    match tokio::time::timeout_at(end, action(state)).await {
        Ok(result) => result,
        Err(_) => {
            state.policy.close();
            Err(DispatchError::Closed)
        }
    }
}
/// The held execution mutex; see `EffectDispatcher::exclusive`.
pub struct ExclusiveGuard<'a>(tokio::sync::MutexGuard<'a, State>);
impl State {
    fn reserve_send(&self) -> Result<(), DispatchError> {
        if self.budget_end.saturating_duration_since(Instant::now()) < SEND_HEADROOM {
            return Err(DispatchError::Closed);
        }
        Ok(())
    }
    async fn dispatch_next(&mut self) -> Result<DispatchResult, DispatchError> {
        let state = self;
        let scan = state.scan().await?;
        if scan.waiting || scan.recovery.is_some() {
            return Ok(DispatchResult::Waiting);
        }
        if let Some(row) = scan.rows.into_iter().find(|r| r.absent) {
            let now = state.time().await?;
            let claim = state
                .policy
                .sql(schedule_store::reclaim_prepared(&state.pool, &row.row, now))
                .await?;
            let Some(claim) = claim else {
                return Ok(DispatchResult::LostClaim);
            };
            return state
                .send_once(SendPermit {
                    claim,
                    witness: row.witness,
                    may_record_no_effects: false,
                })
                .await;
        }
        // All retained prepared rows now have positive proofs. Only an absent
        // pair can enter fresh preparation; pending proven rows never re-EVAL.
        state.reserve_send()?;
        let pool = state.pool.clone();
        let prepared = match prepare_fresh_next(&pool, &mut state.publisher).await {
            Ok(v) => v,
            Err(_) => {
                state.policy.close();
                return Err(DispatchError::Store);
            }
        };
        match prepared {
            PrepareResult::Idle => Ok(DispatchResult::Idle),
            PrepareResult::LostClaim => Ok(DispatchResult::LostClaim),
            PrepareResult::UnsupportedSource => Ok(DispatchResult::UnsupportedSource),
            PrepareResult::Ready(ready) => {
                let (claim, witness, inserted) = ready.into_parts();
                if !inserted {
                    return Ok(DispatchResult::Unresolved);
                }
                state
                    .send_once(SendPermit {
                        claim,
                        witness,
                        may_record_no_effects: true,
                    })
                    .await
            }
        }
    }
    async fn reconcile(&mut self) -> Result<usize, DispatchError> {
        let state = self;
        let scan = state.scan().await?;
        let mut count = 0;
        for checked in scan.rows {
            let key = (checked.row.id, checked.row.prepared.sha256().to_owned());
            let Some(proof) = state.proofs.get(&key) else {
                continue;
            };
            let skipped = proof.skipped();
            let now = state.time().await?;
            let claim = if checked.row.deadline_ms.is_some_and(|d| d > now) {
                checked.row.claim().map_err(|_| {
                    state.policy.close();
                    DispatchError::Invariant
                })?
            } else {
                let Some(claim) = state
                    .policy
                    .sql(schedule_store::reclaim_prepared(
                        &state.pool,
                        &checked.row,
                        now,
                    ))
                    .await?
                else {
                    continue;
                };
                claim
            };
            let source = ScheduleSource::from_bytes(checked.row.source_payload.as_bytes())
                .map_err(|_| DispatchError::Invariant)?;
            let result = state
                .policy
                .sql(schedule_store::reconcile_receipt(
                    &state.pool,
                    &claim,
                    now,
                    checked.witness.digest(),
                    &source,
                    skipped,
                ))
                .await?;
            if result == schedule_store::CasResult::Written {
                count += 1;
            }
        }
        Ok(count)
    }
}
impl State {
    async fn time(&mut self) -> Result<i64, DispatchError> {
        self.publisher.server_time_ms().await.map_err(|_| {
            self.policy.close();
            DispatchError::Native
        })
    }
    async fn stop(&mut self, witness: &PreparedScheduleV1) -> DispatchError {
        // Blocks and halts are authoritative even if a receipt could prove the
        // original schedule effects. Never reconcile through this incident.
        let _ = self
            .policy
            .block(
                &witness.keys()[0],
                &witness.queue_keys()[0],
                UnknownReason::InvariantMismatch,
            )
            .await;
        DispatchError::Invariant
    }
    async fn scan(&mut self) -> Result<Scan, DispatchError> {
        if self.policy.closed() {
            return Err(DispatchError::Closed);
        }
        // All checks precede claims. A halt anywhere wins over the proof map.
        if self
            .policy
            .sql(schedule_store::has_recovery_fence(&self.pool))
            .await?
        {
            self.policy.close();
            return Err(DispatchError::Closed);
        }
        // Native-5 validation runs on EVERY mutation admission. Consistent
        // opaque legacy history still blocks execution globally.
        let terminal_receipts = self
            .policy
            .sql(crate::operation_store::terminal_store::execution_inventory(
                &self.pool,
            ))
            .await?;
        let rows = self
            .policy
            .sql(schedule_store::pending_prepared(&self.pool, 33))
            .await?;
        let operations = self
            .policy
            .sql(crate::operation_store::pending_operations(&self.pool))
            .await?;
        if rows.len() + operations.len() + terminal_receipts.len() > 32 {
            self.policy.close();
            return Err(DispatchError::Store);
        }
        if operations
            .iter()
            .any(|op| op.state() != crate::operation_store::OperationState::Pending)
        {
            self.policy.close();
            return Err(DispatchError::Closed);
        }
        // SQL receipt presence is an obligation, not proof of its source or
        // native finalizing/finished history. Inspect all of them before any A/B
        // mutation, including when a different operation is waiting.
        self.inspect_terminal_receipts(&terminal_receipts).await?;
        let mut checked = Vec::with_capacity(rows.len());
        let mut waiting = false;
        for row in rows {
            let witness = match validate(&row) {
                Ok(w) => w,
                Err(_) => {
                    self.policy.close();
                    return Err(DispatchError::Invariant);
                }
            };
            let key = (row.id, row.prepared.sha256().to_owned());
            let mut absent = false;
            if !self.proofs.contains_key(&key) {
                let inspection = match self
                    .inspector
                    .inspect_prepared(&witness, row.deadline_ms)
                    .await
                {
                    Ok(v) => v,
                    Err(_) => {
                        self.policy.close();
                        return Err(DispatchError::Native);
                    }
                };
                match inspection {
                    Inspection::Proven(proof) => {
                        self.proofs.insert(key, Proof::Inspected(proof));
                    }
                    Inspection::SafeAbsent(_) => {
                        // A missing/invalid token cannot become a successor claim.
                        if row.token.as_ref().is_none_or(|t| {
                            ClaimEnvelope::new(t.clone(), row.deadline_ms.unwrap_or(0)).is_err()
                        }) {
                            return Err(self.stop(&witness).await);
                        }
                        absent = true;
                    }
                    Inspection::Wait { .. } => {
                        waiting = true;
                    }
                    Inspection::Uncertain { .. } => {
                        return Err(self.stop(&witness).await);
                    }
                }
            }
            checked.push(CheckedRow {
                row,
                witness,
                absent,
            });
        }
        // Do not stop at an earlier WAIT: later partial state must be inspected.
        let operations = self.scan_operations(operations).await?;
        Ok(Scan {
            ordinary_waiting: waiting || operations.waiting,
            rows: checked,
            waiting: waiting || operations.waiting || !terminal_receipts.is_empty(),
            recovery: operations.recovery,
            recovered: operations.recovered,
        })
    }
    async fn send_once(&mut self, permit: SendPermit) -> Result<DispatchResult, DispatchError> {
        let source = ScheduleSource::from_bytes(permit.claim.source_payload.as_bytes())
            .map_err(|_| DispatchError::Invariant)?;
        if source.internal().is_some() {
            let facts = self.trusted(permit.witness.run_id()).await?;
            if facts.retained.witness.digest() != permit.witness.digest() {
                return Err(self.stop(&permit.witness).await);
            }
        }

        let SendPermit {
            claim,
            witness,
            may_record_no_effects,
        } = permit; // consumed before send future
        let envelope =
            ClaimEnvelope::new(claim.token.clone(), claim.deadline_ms).map_err(|_| {
                self.policy.close();
                DispatchError::Invariant
            })?;
        self.reserve_send()?;
        let attempted_at = self.time().await?;
        if claim.deadline_ms.saturating_sub(attempted_at) < 2000 {
            return Ok(DispatchResult::Unresolved);
        }
        let outcome = self
            .publisher
            .apply(&witness, &envelope, &mut self.policy)
            .await;
        if self.policy.closed() {
            // Best-effort claim-local diagnostic never substitutes for the
            // already-closed gate or the unconditional two-resource block.
            let _ = self
                .policy
                .sql(schedule_store::halt_recovery(
                    &self.pool,
                    &claim,
                    attempted_at,
                    "schedule_fatal_effect_incident",
                ))
                .await;
            return Err(DispatchError::Closed);
        }
        let key = (claim.id, witness.digest().to_owned());
        match outcome {
            ScheduleOutcome::Applied => {
                self.proofs.insert(key, Proof::Applied);
                Ok(DispatchResult::Proven {
                    outbox_id: claim.id,
                })
            }
            ScheduleOutcome::Already { .. } | ScheduleOutcome::DuplicateItem => {
                match self
                    .inspector
                    .inspect_prepared(&witness, Some(claim.deadline_ms))
                    .await
                {
                    Ok(Inspection::Proven(proof)) => {
                        self.proofs.insert(key, Proof::Inspected(proof));
                        Ok(DispatchResult::Proven {
                            outbox_id: claim.id,
                        })
                    }
                    _ => Err(self.stop(&witness).await),
                }
            }
            outcome @ (ScheduleOutcome::Preflight
            | ScheduleOutcome::Foreign
            | ScheduleOutcome::Conflict) => {
                if !may_record_no_effects {
                    // An absence fence grants one retry, never authority to
                    // erase the predecessor's unresolved effect history.
                    return Err(self.stop(&witness).await);
                }
                let reason = match outcome {
                    ScheduleOutcome::Preflight => "schedule_preflight",
                    ScheduleOutcome::Foreign => "schedule_foreign_state",
                    _ => "schedule_receipt_conflict",
                };
                let now = self.time().await?;
                let result = self
                    .policy
                    .sql(schedule_store::record_outcome(
                        &self.pool,
                        &claim,
                        now,
                        schedule_store::OutcomeEvidence::KnownNoEffects { reason },
                    ))
                    .await?;
                Ok(if result == schedule_store::CasResult::Written {
                    DispatchResult::Blocked {
                        outbox_id: claim.id,
                    }
                } else {
                    DispatchResult::LostClaim
                })
            }
            ScheduleOutcome::Unknown {
                reason: UnknownReason::Transport,
            }
            | ScheduleOutcome::NotSent
            | ScheduleOutcome::Stale => {
                let _ = self
                    .policy
                    .sql(schedule_store::record_unknown(
                        &self.pool,
                        &claim,
                        attempted_at,
                        "schedule_send_unresolved",
                    ))
                    .await?;
                Ok(DispatchResult::Unresolved)
            }
            _ => Err(self.stop(&witness).await),
        }
    }
}
fn validate(row: &PendingPreparedSnapshot) -> Result<PreparedScheduleV1, DispatchError> {
    let source = ScheduleSource::from_bytes(row.source_payload.as_bytes())
        .map_err(|_| DispatchError::Invariant)?;
    let canonical = source.to_bytes().map_err(|_| DispatchError::Invariant)?;
    if canonical != row.source_payload.as_bytes()
        || source.identity().account_id != row.account_id
        || source.identity().env_id != row.workspace_id
    {
        return Err(DispatchError::Invariant);
    }
    let witness =
        PreparedScheduleV1::from_bytes(row.prepared.payload().as_bytes(), row.prepared.sha256())
            .map_err(|_| DispatchError::Invariant)?;
    if witness.source_digest() != format!("{:x}", Sha256::digest(canonical)) {
        return Err(DispatchError::Invariant);
    }
    Ok(witness)
}

// A structured operation may have SQL work still completing after cancellation.
// Close synchronously, before releasing any shared execution gate.
struct CancellationFence {
    closed: Arc<AtomicBool>,
    confirmed: bool,
}
impl CancellationFence {
    fn new(closed: &Arc<AtomicBool>) -> Self {
        Self {
            closed: closed.clone(),
            confirmed: false,
        }
    }
    fn confirm(&mut self) {
        self.confirmed = true;
    }
}
impl Drop for CancellationFence {
    fn drop(&mut self) {
        if !self.confirmed {
            self.closed.store(true, Ordering::SeqCst);
        }
    }
}
