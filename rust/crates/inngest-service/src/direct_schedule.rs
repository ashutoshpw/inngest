//! Isolated direct-native delivery of persisted `schedule_run` intents.
//!
//! This owner writes run state and a start queue item through the native
//! stores. It does not evaluate scheduling policy: SQLite intake remains the
//! sole owner of singleton admission and cancellation pauses until a later
//! cutover moves those admissions to Valkey. Do not run this beside the legacy
//! schedule effect dispatcher for the same outbox rows.

use crate::schedule_store::{self, Claim, OutcomeEvidence, PreparedWitness};
use crate::{
    direct_backend::DirectScheduleAuthority, schedule_authority::ScheduleAuthorityRepository,
};
use native_step_state::{
    RunIdentity,
    pause_store::PauseKeys,
    queue_item::{Item, PayloadEdge, QueueItem, hash_id},
    queue_store::{QueueError, QueueKeys, QueueStore},
    run_state::{
        CreateState, Created, Identifier, MemoizedStep, RUN_STATUS_SCHEDULED, RunState,
        RunStateError, RunStateKeys, RunStateStore,
    },
    schedule::{
        PreparedScheduleV1, RerunFromStepV1, ScheduleSource, VersionedPreparedScheduleV1,
        VersionedScheduleSource,
    },
};
use redis::aio::ConnectionLike;
use serde_json::{Value, value::RawValue};
use sha2::{Digest, Sha256};
use sqlx::{Connection, SqlitePool};
use std::{future::Future, time::Duration};
use tokio::task::JoinSet;
use ulid::Ulid;

const SQL_DEADLINE: Duration = Duration::from_secs(2);

#[derive(Debug)]
pub enum DirectScheduleError {
    Sql(schedule_store::StoreError),
    Redis(redis::RedisError),
    RunState(RunStateError),
    Queue(QueueError),
    Terminal(crate::schedule_dispatch::effect_dispatch::direct_terminal::DirectTerminalError),
    History(String),
    SqlDeadline,
    InvalidSource,
    InvalidWitness,
    Invariant,
    #[cfg(test)]
    InjectedCrashAfterState,
}
impl std::fmt::Display for DirectScheduleError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Sql(_) => formatter.write_str("direct schedule SQL operation failed"),
            Self::Redis(_) => formatter.write_str("direct schedule Valkey time is unavailable"),
            Self::RunState(_) => formatter.write_str("direct schedule run-state operation failed"),
            Self::Queue(_) => formatter.write_str("direct schedule queue operation failed"),
            Self::Terminal(error) => write!(
                formatter,
                "direct schedule cancellation terminalization failed: {}",
                terminal_error_summary(error)
            ),
            Self::History(error) => {
                write!(formatter, "direct schedule history write failed: {error}")
            }
            Self::SqlDeadline => formatter.write_str("direct schedule SQL deadline exceeded"),
            Self::InvalidSource => formatter.write_str("direct schedule source is invalid"),
            Self::InvalidWitness => formatter.write_str("direct schedule witness is invalid"),
            Self::Invariant => formatter.write_str("direct schedule invariant failed"),
            #[cfg(test)]
            Self::InjectedCrashAfterState => {
                formatter.write_str("injected direct schedule crash after run-state creation")
            }
        }
    }
}
impl std::error::Error for DirectScheduleError {}

/// Keep cancellation diagnostics actionable without logging provider payloads,
/// SQL arguments, or raw Redis errors. `Invalid` carries only static reasons.
fn terminal_error_summary(
    error: &crate::schedule_dispatch::effect_dispatch::direct_terminal::DirectTerminalError,
) -> &str {
    use crate::schedule_dispatch::effect_dispatch::direct_terminal::DirectTerminalError;

    match error {
        DirectTerminalError::Invalid(reason) => reason,
        DirectTerminalError::LeaseLost => "direct terminal queue lease was lost",
        DirectTerminalError::Injected(_) => "injected terminalization failure",
        DirectTerminalError::Redis(_) => "terminal receipt store failed",
        DirectTerminalError::Sql(_) => "terminal SQL projection failed",
        DirectTerminalError::Fence(_) => "direct cancellation fence installation failed",
        DirectTerminalError::RedisDeadline => "terminal receipt store deadline exceeded",
        DirectTerminalError::SqlDeadline => "terminal SQL projection deadline exceeded",
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum DirectScheduleOutcome {
    Idle,
    LostClaim,
    NeedsClaim { outbox_id: i64 },
    UnsupportedSource,
    Blocked { outbox_id: i64 },
    Applied { outbox_id: i64 },
    Skipped { outbox_id: i64 },
    Unresolved { outbox_id: i64 },
}

/// Direct delivery uses the same durable schedule witness and outbox claim as
/// the inactive effect dispatcher, then owns only run-state creation and queue
/// enqueue. Constructing the value starts no worker.
#[derive(Clone)]
pub struct DirectScheduleConsumer<C> {
    pool: SqlitePool,
    authority: DirectScheduleAuthority,
    clock: C,
    state: RunStateStore<C>,
    queue: QueueStore<C>,
    state_keys: RunStateKeys,
    pause_keys: PauseKeys,
    #[cfg(test)]
    versioned_test_source_mode: bool,
    #[cfg(test)]
    crash_after_state_test: bool,
}

#[derive(Clone, Copy)]
enum DirectScheduleSourceMode {
    Legacy,
    #[cfg(test)]
    VersionedTest {
        crash_after_state: bool,
    },
}

enum NativeScheduleDispatch {
    Settle { skipped: bool },
    Finished(DirectScheduleOutcome),
}

struct NativeSchedulePlan<'a> {
    identity: &'a RunIdentity,
    scheduled_at_ms: i64,
    create: CreateState,
    expected_item: Item,
    job_id: String,
    witness_item_id: &'a str,
}

impl<C> DirectScheduleConsumer<C>
where
    C: ConnectionLike + Clone + Send + Sync + 'static,
{
    pub fn new(pool: SqlitePool, connection: C) -> Self {
        Self::new_with_keys(
            pool,
            connection,
            RunStateKeys::default(),
            QueueKeys::default(),
        )
    }

    /// Constructs a direct scheduler in an explicitly isolated native keyspace.
    /// The SQL owner claim remains the same; only its Valkey state and queue
    /// keys change, so the default legacy queue cannot claim direct work.
    pub fn new_with_keys(
        pool: SqlitePool,
        connection: C,
        state_keys: RunStateKeys,
        queue_keys: QueueKeys,
    ) -> Self {
        Self::new_with_all_keys(
            pool,
            connection,
            state_keys,
            PauseKeys::default(),
            queue_keys,
        )
    }

    /// Constructs a direct scheduler in all explicitly isolated keyspaces.
    pub fn new_with_all_keys(
        pool: SqlitePool,
        connection: C,
        state_keys: RunStateKeys,
        pause_keys: PauseKeys,
        queue_keys: QueueKeys,
    ) -> Self {
        Self {
            authority: DirectScheduleAuthority::sqlite(pool.clone()),
            pool,
            clock: connection.clone(),
            state: RunStateStore::new_direct(connection.clone(), state_keys.clone()),
            queue: QueueStore::new_direct(connection, queue_keys),
            state_keys,
            pause_keys,
            #[cfg(test)]
            versioned_test_source_mode: false,
            #[cfg(test)]
            crash_after_state_test: false,
        }
    }

    /// Claims one due intent and repairs the state-to-queue gap by replaying
    /// the exact source identity through idempotent native stores.
    pub async fn dispatch_next(&self) -> Result<DirectScheduleOutcome, DirectScheduleError> {
        #[cfg(test)]
        let source_mode = if self.versioned_test_source_mode {
            DirectScheduleSourceMode::VersionedTest {
                crash_after_state: self.crash_after_state_test,
            }
        } else {
            DirectScheduleSourceMode::Legacy
        };
        #[cfg(not(test))]
        let source_mode = DirectScheduleSourceMode::Legacy;
        #[cfg(test)]
        {
            Box::pin(self.dispatch_next_with_source_mode(source_mode)).await
        }
        #[cfg(not(test))]
        {
            self.dispatch_next_with_source_mode(source_mode).await
        }
    }

    async fn dispatch_next_with_source_mode(
        &self,
        source_mode: DirectScheduleSourceMode,
    ) -> Result<DirectScheduleOutcome, DirectScheduleError> {
        let now = self.server_time_ms().await?;
        let Some(claim) = sql(self.authority.claim_next_direct(now)).await? else {
            return Ok(DirectScheduleOutcome::Idle);
        };
        #[cfg(test)]
        {
            Box::pin(self.dispatch_claim_with_source_mode(claim, false, source_mode)).await
        }
        #[cfg(not(test))]
        {
            self.dispatch_claim_with_source_mode(claim, false, source_mode)
                .await
        }
    }

    /// Opt in to V2 source validation for this test consumer. Calling
    /// `dispatch_next` on it still uses the normal claim and effect pipeline.
    #[cfg(test)]
    pub(crate) fn with_versioned_test_source_mode(&self, crash_after_state: bool) -> Self {
        let mut consumer = self.clone();
        consumer.versioned_test_source_mode = true;
        consumer.crash_after_state_test = crash_after_state;
        consumer
    }

    #[cfg(test)]
    pub(crate) async fn dispatch_claim_versioned_for_test(
        &self,
        claim: Claim,
        crash_after_state: bool,
    ) -> Result<DirectScheduleOutcome, DirectScheduleError> {
        self.dispatch_claim_with_source_mode(
            claim,
            false,
            DirectScheduleSourceMode::VersionedTest { crash_after_state },
        )
        .await
    }

    async fn dispatch_claim_with_source_mode(
        &self,
        claim: Claim,
        cancel_only: bool,
        source_mode: DirectScheduleSourceMode,
    ) -> Result<DirectScheduleOutcome, DirectScheduleError> {
        match source_mode {
            DirectScheduleSourceMode::Legacy => {
                #[cfg(test)]
                {
                    Box::pin(self.dispatch_claim_legacy(claim, cancel_only)).await
                }
                #[cfg(not(test))]
                {
                    self.dispatch_claim_legacy(claim, cancel_only).await
                }
            }
            #[cfg(test)]
            DirectScheduleSourceMode::VersionedTest { crash_after_state } => {
                Box::pin(self.dispatch_claim_versioned_inner(claim, crash_after_state)).await
            }
        }
    }

    #[cfg(test)]
    async fn dispatch_claim_versioned_inner(
        &self,
        mut claim: Claim,
        crash_after_state: bool,
    ) -> Result<DirectScheduleOutcome, DirectScheduleError> {
        use crate::schedule_authority::ScheduleClaimOwner;
        use native_step_state::operation::{SourceAuthority, SourceFacts};

        let invalid_source = || DirectScheduleError::InvalidSource;
        if claim.owner != ScheduleClaimOwner::Direct {
            return Err(invalid_source());
        }
        let source_bytes = claim.source_payload.as_bytes();
        let version = serde_json::from_slice::<Value>(source_bytes)
            .ok()
            .and_then(|value| value.get("v").and_then(Value::as_u64));
        if version != Some(2) {
            return Err(invalid_source());
        }
        let source = VersionedScheduleSource::from_bytes(source_bytes)
            .map_err(|_| DirectScheduleError::InvalidSource)?;
        if source
            .to_bytes()
            .map_err(|_| DirectScheduleError::InvalidSource)?
            .as_slice()
            != source_bytes
            || source.identity().run_id != claim.run_id
            || source.identity().account_id != claim.account_id
            || source.identity().env_id != claim.workspace_id
        {
            return Err(invalid_source());
        }
        let stored_binding: Option<(String, String, String)> = sql(async {
            sqlx::query_as(
                "SELECT account_id,workspace_id,payload FROM native_outbox
                 WHERE id=? AND claim_token=? AND claim_until_ms=?
                   AND outcome IS NULL AND completed_at IS NULL AND recovery_halt IS NULL",
            )
            .bind(claim.id)
            .bind(&claim.token)
            .bind(claim.deadline_ms)
            .fetch_optional(&self.pool)
            .await
            .map_err(schedule_store::StoreError::from)
        })
        .await?;
        let Some((account_id, workspace_id, stored_payload)) = stored_binding else {
            return Ok(DirectScheduleOutcome::LostClaim);
        };
        if account_id != claim.account_id
            || workspace_id != claim.workspace_id
            || stored_payload != claim.source_payload
        {
            return Err(invalid_source());
        }

        let stored = if let Some(stored) = claim.prepared.clone() {
            stored
        } else {
            let prepared_at = self.server_time_ms().await?;
            let candidate =
                native_step_state::schedule::prepare_source_versioned(&source, prepared_at)
                    .map_err(|_| DirectScheduleError::InvalidWitness)?;
            let candidate = PreparedWitness::new(
                String::from_utf8(candidate.as_bytes().to_vec())
                    .map_err(|_| DirectScheduleError::InvalidWitness)?,
            );
            let now = self.server_time_ms().await?;
            let Some(stored) =
                sql(self.authority.persist_prepared(&claim, now, &candidate)).await?
            else {
                return Ok(DirectScheduleOutcome::LostClaim);
            };
            match stored {
                crate::schedule_authority::PersistedScheduleWitness::Inserted(stored)
                | crate::schedule_authority::PersistedScheduleWitness::Existing(stored) => stored,
            }
        };
        claim.prepared = Some(stored.clone());
        let retained_witness_binding: Option<(Option<String>, Option<String>)> = sql(async {
            sqlx::query_as(
                "SELECT prepared_payload,prepared_sha256 FROM native_outbox
                 WHERE id=? AND claim_token=? AND claim_until_ms=?
                   AND outcome IS NULL AND completed_at IS NULL AND recovery_halt IS NULL",
            )
            .bind(claim.id)
            .bind(&claim.token)
            .bind(claim.deadline_ms)
            .fetch_optional(&self.pool)
            .await
            .map_err(schedule_store::StoreError::from)
        })
        .await?;
        let Some((retained_payload, retained_sha256)) = retained_witness_binding else {
            return Ok(DirectScheduleOutcome::LostClaim);
        };
        if retained_payload.as_deref() != Some(stored.payload())
            || retained_sha256.as_deref() != Some(stored.sha256())
        {
            return Err(DirectScheduleError::InvalidWitness);
        }
        let source_sha256 = format!("{:x}", Sha256::digest(source_bytes));
        let witness =
            PreparedScheduleV1::from_bytes_versioned(stored.payload().as_bytes(), stored.sha256())
                .map_err(|_| DirectScheduleError::InvalidWitness)?;
        if witness.source_digest() != source_sha256 || witness.run_id() != source.identity().run_id
        {
            return Err(DirectScheduleError::InvalidWitness);
        }

        let facts = SourceFacts {
            authority: SourceAuthority::Schedule {
                outbox_id: claim.id,
            },
            run_id: crate::run_status::ulid_bytes(&claim.run_id).ok_or(invalid_source())?,
            source_payload: claim.source_payload.clone(),
            source_sha256,
            schedule_sha256: stored.sha256().to_owned(),
        };
        let retained = {
            let mut connection = self
                .pool
                .acquire()
                .await
                .map_err(|error| DirectScheduleError::Sql(error.into()))?;
            Box::pin(
                crate::operation_store::retained_source_versioned_v2_for_test_in(
                    &mut connection,
                    &facts,
                ),
            )
            .await
            .map_err(|_| DirectScheduleError::InvalidSource)?
        };
        if retained.facts != facts
            || retained.witness.as_bytes() != stored.payload().as_bytes()
            || retained.witness.digest() != stored.sha256()
            || retained
                .versioned
                .as_ref()
                .is_none_or(|retained| retained.to_bytes().ok().as_deref() != Some(source_bytes))
        {
            return Err(DirectScheduleError::InvalidWitness);
        }
        {
            let mut connection = self
                .pool
                .acquire()
                .await
                .map_err(|error| DirectScheduleError::Sql(error.into()))?;
            Box::pin(
                crate::internal_source::verify_compact_parent_ancestry_v2_for_test(
                    &mut connection,
                    &claim.source_payload,
                    claim.id,
                    8,
                ),
            )
            .await
            .map_err(|_| DirectScheduleError::InvalidSource)?;
        }

        let (create, expected_item, job_id) = build_direct_inputs_versioned(
            source_bytes,
            stored.payload().as_bytes(),
            stored.sha256(),
        )?;
        match Box::pin(self.dispatch_native_schedule(
            &claim,
            NativeSchedulePlan {
                identity: source.identity(),
                scheduled_at_ms: source.scheduled_at_ms(),
                create,
                expected_item,
                job_id,
                witness_item_id: witness.item_id(),
            },
            crash_after_state,
        ))
        .await?
        {
            NativeScheduleDispatch::Settle { skipped } => {
                self.settle_versioned_for_test(&claim, &retained.source, &source, &witness, skipped)
                    .await
            }
            NativeScheduleDispatch::Finished(outcome) => Ok(outcome),
        }
    }

    /// Claims and terminalizes a small ordered batch of exact consumed direct
    /// cancellations. A JoinSet owns every finalizer task; the service shutdown
    /// path waits for the dispatcher work to drain or drops the set at its
    /// existing bounded deadline, which cancels remaining children.
    pub async fn dispatch_cancelled_batch(
        &self,
    ) -> Result<Vec<DirectScheduleOutcome>, DirectScheduleError> {
        let now = self.server_time_ms().await?;
        let claims = sql(schedule_store::claim_direct_cancelled_batch(
            &self.pool,
            now,
            schedule_store::DIRECT_CANCEL_CLAIM_BATCH,
        ))
        .await?;
        if claims.is_empty() {
            return Ok(Vec::new());
        }
        let mut tasks = JoinSet::new();
        for claim in claims {
            let consumer = self.clone();
            tasks.spawn(async move { consumer.dispatch_claim(claim, true).await });
        }
        join_cancel_dispatches(tasks).await
    }

    async fn dispatch_claim(
        &self,
        claim: Claim,
        cancel_only: bool,
    ) -> Result<DirectScheduleOutcome, DirectScheduleError> {
        self.dispatch_claim_with_source_mode(claim, cancel_only, DirectScheduleSourceMode::Legacy)
            .await
    }

    async fn dispatch_claim_legacy(
        &self,
        claim: Claim,
        cancel_only: bool,
    ) -> Result<DirectScheduleOutcome, DirectScheduleError> {
        let source = match ScheduleSource::from_bytes(claim.source_payload.as_bytes()) {
            Ok(source) => source,
            Err(_) if claim.prepared.is_none() => {
                return self
                    .known_blocked(&claim, "unsupported_schedule_source")
                    .await;
            }
            Err(_) => {
                return self
                    .halt_invariant(&claim, "unsupported_prepared_schedule_source")
                    .await;
            }
        };
        let canonical = source
            .to_bytes()
            .map_err(|_| DirectScheduleError::InvalidSource)?;
        if canonical != claim.source_payload.as_bytes()
            || source.identity().run_id != claim.run_id
            || source.identity().account_id != claim.account_id
            || source.identity().env_id != claim.workspace_id
        {
            if claim.prepared.is_none() {
                return self
                    .known_blocked(&claim, "schedule_owner_source_binding_mismatch")
                    .await;
            }
            return self
                .halt_invariant(&claim, "schedule_owner_source_binding_mismatch")
                .await;
        }
        if source.is_internal() && !self.verify_internal_source(&source, &claim).await? {
            return self
                .halt_invariant(&claim, "invalid_internal_schedule_source")
                .await;
        }

        let source_sha256 = format!("{:x}", Sha256::digest(&canonical));
        let stored = if let Some(stored) = claim.prepared.clone() {
            stored
        } else {
            let prepared_at = self.server_time_ms().await?;
            let candidate = match native_step_state::schedule::prepare_source(&source, prepared_at)
            {
                Ok(candidate) => candidate,
                Err(_) => {
                    return self
                        .known_blocked(&claim, "unsupported_schedule_source")
                        .await;
                }
            };
            let candidate = PreparedWitness::new(
                String::from_utf8(candidate.as_bytes().to_vec())
                    .map_err(|_| DirectScheduleError::InvalidWitness)?,
            );
            let now = self.server_time_ms().await?;
            let Some(stored) =
                sql(self.authority.persist_prepared(&claim, now, &candidate)).await?
            else {
                return Ok(DirectScheduleOutcome::LostClaim);
            };
            match stored {
                crate::schedule_authority::PersistedScheduleWitness::Inserted(stored)
                | crate::schedule_authority::PersistedScheduleWitness::Existing(stored) => stored,
            }
        };
        let witness =
            match PreparedScheduleV1::from_bytes(stored.payload().as_bytes(), stored.sha256()) {
                Ok(witness) if witness.source_digest() == source_sha256 => witness,
                _ => {
                    return self
                        .halt_invariant(&claim, "schedule_witness_binding_mismatch")
                        .await;
                }
            };

        let (create, expected_item, job_id) = match build_direct_inputs(&source, &witness) {
            Ok(inputs) => inputs,
            Err(_) => {
                return self
                    .halt_invariant(&claim, "direct_schedule_prepared_witness_mismatch")
                    .await;
            }
        };
        if source.rerun().is_some()
            && !sql(async {
                crate::rerun::validate_dispatch_parent(&self.pool, &source)
                    .await
                    .map_err(schedule_store::StoreError::from)
            })
            .await?
        {
            return self
                .halt_invariant(&claim, "rerun_parent_binding_mismatch")
                .await;
        }
        // The cancel-only batch claim already selected this exact consumed
        // pause while holding the SQLite write transaction. Re-running the
        // same SQL probe here only serializes another read per cancellation;
        // finish_unstarted revalidates the pause, owner, source, and terminal
        // receipt before it can write any Valkey state. Ordinary claims still
        // need the probe before creating run state.
        let cancel_pending = if cancel_only {
            true
        } else {
            self.has_pending_direct_cancellation(&source).await?
        };
        if cancel_pending {
            let finalizer = crate::schedule_dispatch::effect_dispatch::direct_terminal::DirectTerminalFinalizer::new_with_keyspaces(
                self.pool.clone(),
                self.clock.clone(),
                self.queue.keys().clone(),
                self.state_keys.clone(),
                self.pause_keys.clone(),
            );
            let mut witnessed_claim = claim.clone();
            witnessed_claim.prepared = Some(stored.clone());
            match finalizer
                .finish_unstarted(&witnessed_claim, &source, &witness)
                .await
                .map_err(DirectScheduleError::Terminal)?
            {
                crate::schedule_dispatch::effect_dispatch::direct_terminal::DirectTerminalUnstarted::NotCancelled => {
                    if cancel_only {
                        return Ok(DirectScheduleOutcome::LostClaim);
                    }
                }
                crate::schedule_dispatch::effect_dispatch::direct_terminal::DirectTerminalUnstarted::NeedsClaim => {
                    return Ok(DirectScheduleOutcome::NeedsClaim {
                        outbox_id: claim.id,
                    });
                }
                crate::schedule_dispatch::effect_dispatch::direct_terminal::DirectTerminalUnstarted::Finished(_) => {
                    return self.settle(&claim, &source, &witness, false).await;
                }
            }
        }
        match self
            .dispatch_native_schedule(
                &claim,
                NativeSchedulePlan {
                    identity: source.identity(),
                    scheduled_at_ms: source.scheduled_at_ms(),
                    create,
                    expected_item,
                    job_id,
                    witness_item_id: witness.item_id(),
                },
                false,
            )
            .await?
        {
            NativeScheduleDispatch::Settle { skipped } => {
                self.settle(&claim, &source, &witness, skipped).await
            }
            NativeScheduleDispatch::Finished(outcome) => Ok(outcome),
        }
    }

    async fn dispatch_native_schedule(
        &self,
        claim: &Claim,
        plan: NativeSchedulePlan<'_>,
        crash_after_state: bool,
    ) -> Result<NativeScheduleDispatch, DirectScheduleError> {
        let NativeSchedulePlan {
            identity,
            scheduled_at_ms,
            create,
            expected_item,
            job_id,
            witness_item_id,
        } = plan;
        #[cfg(not(test))]
        let _ = crash_after_state;

        let created = self
            .state
            .create(create.clone())
            .await
            .map_err(DirectScheduleError::RunState)?;
        let (state_created, state_progressed) = match created {
            Created::New(state) => {
                if verify_run_state(&state, &create).is_err() {
                    return self
                        .halt_invariant(claim, "direct_schedule_new_state_mismatch")
                        .await
                        .map(NativeScheduleDispatch::Finished);
                }
                (true, false)
            }
            Created::Exists { run_id, state: _ } if run_id.as_str() != identity.run_id.as_str() => {
                return Ok(NativeScheduleDispatch::Settle { skipped: true });
            }
            Created::Exists { state: None, .. } => {
                return self
                    .unresolved(claim, "run-state idempotency owner has no readable state")
                    .await
                    .map(NativeScheduleDispatch::Finished);
            }
            Created::Exists {
                state: Some(state), ..
            } => {
                let inputs = self
                    .state
                    .load_step_inputs(&identity.function_id, &identity.run_id)
                    .await
                    .map_err(DirectScheduleError::RunState)?;
                if verify_run_state(&state, &create).is_err()
                    || !run_state_step_inputs_match(&inputs, &create)?
                {
                    return self
                        .halt_invariant(claim, "direct_schedule_existing_state_mismatch")
                        .await
                        .map(NativeScheduleDispatch::Finished);
                }
                (false, progressed(&state, &create))
            }
            Created::Tombstone { run_id } if run_id == identity.run_id => {
                return Ok(NativeScheduleDispatch::Settle { skipped: false });
            }
            Created::Tombstone { .. } => {
                return Ok(NativeScheduleDispatch::Settle { skipped: true });
            }
        };

        #[cfg(test)]
        if crash_after_state {
            return Err(DirectScheduleError::InjectedCrashAfterState);
        }

        let now = self.server_time_ms().await?;
        match self
            .queue
            .enqueue(expected_item.clone(), scheduled_at_ms, now, None)
            .await
        {
            Ok(item) => {
                if !queue_item_matches(&item, &expected_item, &job_id, witness_item_id)? {
                    return self
                        .halt_invariant(claim, "direct_schedule_queue_receipt_mismatch")
                        .await
                        .map(NativeScheduleDispatch::Finished);
                }
                Ok(NativeScheduleDispatch::Settle { skipped: false })
            }
            Err(QueueError::ItemExists { run_id, .. }) => {
                let existing = match self.queue.load(witness_item_id).await {
                    Ok(item) => Some(item),
                    Err(QueueError::ItemNotFound) => None,
                    Err(error) => return Err(DirectScheduleError::Queue(error)),
                };
                if let Some(item) = existing {
                    if queue_item_matches(&item, &expected_item, &job_id, witness_item_id)? {
                        return Ok(NativeScheduleDispatch::Settle { skipped: false });
                    }
                    if item.data.identifier.run_id == identity.run_id {
                        return self
                            .halt_invariant(claim, "direct_schedule_same_run_queue_mismatch")
                            .await
                            .map(NativeScheduleDispatch::Finished);
                    }
                    if state_progressed || !state_created {
                        return Ok(NativeScheduleDispatch::Settle { skipped: false });
                    }
                    self.state
                        .delete(&create.identifier)
                        .await
                        .map_err(DirectScheduleError::RunState)?;
                    return Ok(NativeScheduleDispatch::Settle { skipped: true });
                }
                if run_id.as_deref() == Some(identity.run_id.as_str()) || state_progressed {
                    return Ok(NativeScheduleDispatch::Settle { skipped: false });
                }
                if run_id.is_some() {
                    if state_created {
                        self.state
                            .delete(&create.identifier)
                            .await
                            .map_err(DirectScheduleError::RunState)?;
                    }
                    return Ok(NativeScheduleDispatch::Settle { skipped: true });
                }
                self.unresolved(
                    claim,
                    "queue idempotency reservation has no verifiable owner",
                )
                .await
                .map(NativeScheduleDispatch::Finished)
            }
            Err(QueueError::SingletonExists) => self
                .halt_invariant(claim, "unexpected_direct_schedule_singleton_conflict")
                .await
                .map(NativeScheduleDispatch::Finished),
            Err(error) => Err(DirectScheduleError::Queue(error)),
        }
    }

    #[cfg(test)]
    async fn settle_versioned_for_test(
        &self,
        claim: &Claim,
        source: &ScheduleSource,
        versioned_source: &VersionedScheduleSource,
        witness: &VersionedPreparedScheduleV1,
        skipped: bool,
    ) -> Result<DirectScheduleOutcome, DirectScheduleError> {
        let now = self.server_time_ms().await?;
        let fact = if skipped {
            None
        } else {
            Some(scheduled_history_fact_versioned(versioned_source, witness)?)
        };
        let result = sql(self.authority.settle_receipt(
            claim,
            now,
            witness.digest(),
            source,
            skipped,
            fact.as_ref(),
        ))
        .await?;
        match result {
            schedule_store::CasResult::Written if skipped => Ok(DirectScheduleOutcome::Skipped {
                outbox_id: claim.id,
            }),
            schedule_store::CasResult::Written => Ok(DirectScheduleOutcome::Applied {
                outbox_id: claim.id,
            }),
            schedule_store::CasResult::NotWritten => Ok(DirectScheduleOutcome::LostClaim),
        }
    }

    async fn settle(
        &self,
        claim: &Claim,
        source: &ScheduleSource,
        witness: &PreparedScheduleV1,
        skipped: bool,
    ) -> Result<DirectScheduleOutcome, DirectScheduleError> {
        let now = self.server_time_ms().await?;
        let fact = if skipped {
            None
        } else {
            Some(scheduled_history_fact(source, witness)?)
        };
        let result = sql(self.authority.settle_receipt(
            claim,
            now,
            witness.digest(),
            source,
            skipped,
            fact.as_ref(),
        ))
        .await?;
        match result {
            schedule_store::CasResult::Written if skipped => Ok(DirectScheduleOutcome::Skipped {
                outbox_id: claim.id,
            }),
            schedule_store::CasResult::Written => Ok(DirectScheduleOutcome::Applied {
                outbox_id: claim.id,
            }),
            schedule_store::CasResult::NotWritten => Ok(DirectScheduleOutcome::LostClaim),
        }
    }

    async fn known_blocked(
        &self,
        claim: &Claim,
        reason: &'static str,
    ) -> Result<DirectScheduleOutcome, DirectScheduleError> {
        let now = self.server_time_ms().await?;
        match sql(self.authority.record_outcome(
            claim,
            now,
            OutcomeEvidence::KnownNoEffects { reason },
        ))
        .await?
        {
            schedule_store::CasResult::Written => Ok(DirectScheduleOutcome::Blocked {
                outbox_id: claim.id,
            }),
            schedule_store::CasResult::NotWritten => Ok(DirectScheduleOutcome::LostClaim),
        }
    }

    async fn unresolved(
        &self,
        claim: &Claim,
        diagnostic: &'static str,
    ) -> Result<DirectScheduleOutcome, DirectScheduleError> {
        let now = self.server_time_ms().await?;
        match sql(self.authority.record_unknown(claim, now, diagnostic)).await? {
            schedule_store::CasResult::Written => Ok(DirectScheduleOutcome::Unresolved {
                outbox_id: claim.id,
            }),
            schedule_store::CasResult::NotWritten => Ok(DirectScheduleOutcome::LostClaim),
        }
    }

    async fn halt_invariant(
        &self,
        claim: &Claim,
        diagnostic: &'static str,
    ) -> Result<DirectScheduleOutcome, DirectScheduleError> {
        let now = self.server_time_ms().await?;
        match sql(self.authority.halt_recovery(claim, now, diagnostic)).await? {
            schedule_store::CasResult::Written => Err(DirectScheduleError::Invariant),
            schedule_store::CasResult::NotWritten => Ok(DirectScheduleOutcome::LostClaim),
        }
    }

    async fn server_time_ms(&self) -> Result<i64, DirectScheduleError> {
        let mut connection = self.clock.clone();
        let (seconds, micros): (i64, i64) = redis::cmd("TIME")
            .query_async(&mut connection)
            .await
            .map_err(DirectScheduleError::Redis)?;
        if !(0..1_000_000).contains(&micros) {
            return Err(DirectScheduleError::Invariant);
        }
        seconds
            .checked_mul(1000)
            .and_then(|millis| millis.checked_add(micros / 1000))
            .ok_or(DirectScheduleError::Invariant)
    }

    async fn has_pending_direct_cancellation(
        &self,
        source: &ScheduleSource,
    ) -> Result<bool, DirectScheduleError> {
        let run = Ulid::from_string(&source.identity().run_id)
            .map_err(|_| DirectScheduleError::InvalidSource)?
            .to_bytes();
        let present: i64 = sql(async {
            sqlx::query_scalar(
                "SELECT EXISTS(
                    SELECT 1 FROM native_pauses p
                    JOIN native_run_owners ro
                      ON ro.run_id = p.run_id AND ro.owner = 'direct'
                    JOIN native_outbox o ON o.id = ro.outbox_id
                    WHERE p.run_id = ? AND p.function_id = ? AND p.account_id = ?
                      AND p.cancel = 1 AND p.state = 'consumed'
                      AND o.kind = 'schedule_run'
                      AND o.dedupe_key = 'schedule:' || ro.run_id
                      AND o.account_id = ? AND o.workspace_id = ?
                    UNION ALL
                    SELECT 1 FROM native_run_status n
                    JOIN native_run_owners ro ON ro.run_id = ? AND ro.owner = 'direct'
                    JOIN native_outbox o ON o.id = ro.outbox_id
                    JOIN function_runs fr
                      ON fr.run_id = n.run_id AND fr.function_id = n.function_id
                    WHERE n.run_id = ? AND n.function_id = ? AND n.status = 'cancelled'
                      AND fr.workspace_id = ?
                      AND o.kind = 'schedule_run'
                      AND o.dedupe_key = 'schedule:' || ro.run_id
                      AND o.account_id = ? AND o.workspace_id = ?
                )",
            )
            .bind(&source.identity().run_id)
            .bind(&source.identity().function_id)
            .bind(&source.identity().account_id)
            .bind(&source.identity().account_id)
            .bind(&source.identity().env_id)
            .bind(&source.identity().run_id)
            .bind(run.as_slice())
            .bind(&source.identity().function_id)
            .bind(&source.identity().env_id)
            .bind(&source.identity().account_id)
            .bind(&source.identity().env_id)
            .fetch_one(&self.pool)
            .await
            .map_err(schedule_store::StoreError::from)
        })
        .await?;
        Ok(present != 0)
    }

    async fn verify_internal_source(
        &self,
        source: &native_step_state::schedule::ScheduleSource,
        claim: &Claim,
    ) -> Result<bool, DirectScheduleError> {
        let operation = async {
            let mut connection = self.pool.acquire().await.map_err(|error| {
                DirectScheduleError::Sql(schedule_store::StoreError::Sqlite(error))
            })?;
            let mut transaction = connection.begin().await.map_err(|error| {
                DirectScheduleError::Sql(schedule_store::StoreError::Sqlite(error))
            })?;
            let loaded = crate::internal_source::load_source(
                &mut transaction,
                source,
                &claim.source_payload,
                claim.id,
            )
            .await;
            let valid = match loaded {
                Ok(_) => true,
                Err(crate::operation_store::StoreError::Sqlite(error)) => {
                    return Err(DirectScheduleError::Sql(
                        schedule_store::StoreError::Sqlite(error),
                    ));
                }
                Err(_) => false,
            };
            transaction.rollback().await.map_err(|error| {
                DirectScheduleError::Sql(schedule_store::StoreError::Sqlite(error))
            })?;
            Ok(valid)
        };
        tokio::time::timeout(SQL_DEADLINE, operation)
            .await
            .map_err(|_| DirectScheduleError::SqlDeadline)?
    }
}

async fn join_cancel_dispatches(
    mut tasks: JoinSet<Result<DirectScheduleOutcome, DirectScheduleError>>,
) -> Result<Vec<DirectScheduleOutcome>, DirectScheduleError> {
    let mut outcomes = Vec::with_capacity(tasks.len());
    let mut first_error = None;
    while let Some(result) = tasks.join_next().await {
        match result {
            Ok(Ok(outcome)) => outcomes.push(outcome),
            Ok(Err(error)) => {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
            Err(_) => {
                if first_error.is_none() {
                    first_error = Some(DirectScheduleError::Invariant);
                }
            }
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(outcomes),
    }
}

async fn sql<T>(
    operation: impl Future<Output = Result<T, schedule_store::StoreError>>,
) -> Result<T, DirectScheduleError> {
    tokio::time::timeout(SQL_DEADLINE, operation)
        .await
        .map_err(|_| DirectScheduleError::SqlDeadline)?
        .map_err(DirectScheduleError::Sql)
}

fn scheduled_history_fact(
    source: &ScheduleSource,
    witness: &PreparedScheduleV1,
) -> Result<crate::history_store::HistoryFact, DirectScheduleError> {
    let queue_item: QueueItem = serde_json::from_str(witness.queue_item())
        .map_err(|_| DirectScheduleError::InvalidWitness)?;
    if queue_item.data.kind != native_step_state::queue_item::KIND_START {
        return Err(DirectScheduleError::InvalidWitness);
    }
    let metadata_identifier: native_step_state::run_state::Identifier = serde_json::from_str(
        witness
            .metadata()
            .get("id")
            .ok_or(DirectScheduleError::InvalidWitness)?,
    )
    .map_err(|_| DirectScheduleError::InvalidWitness)?;
    crate::history_store::fact_from_source_item(
        source,
        &metadata_identifier,
        queue_item.data.attempt,
        Some(&queue_item.data.group_id),
        crate::history_store::HistoryType::FunctionScheduled,
    )
    .map_err(|_| DirectScheduleError::InvalidWitness)
}

#[cfg(test)]
fn scheduled_history_fact_versioned(
    source: &VersionedScheduleSource,
    witness: &VersionedPreparedScheduleV1,
) -> Result<crate::history_store::HistoryFact, DirectScheduleError> {
    let queue_item: QueueItem = serde_json::from_str(witness.queue_item())
        .map_err(|_| DirectScheduleError::InvalidWitness)?;
    if queue_item.data.kind != native_step_state::queue_item::KIND_START {
        return Err(DirectScheduleError::InvalidWitness);
    }
    let identifier: Identifier = serde_json::from_str(
        witness
            .metadata()
            .get("id")
            .ok_or(DirectScheduleError::InvalidWitness)?,
    )
    .map_err(|_| DirectScheduleError::InvalidWitness)?;
    crate::history_store::fact_from_versioned_source_item(
        source,
        &identifier,
        queue_item.data.attempt,
        Some(&queue_item.data.group_id),
        crate::history_store::HistoryType::FunctionScheduled,
    )
    .map_err(|_| DirectScheduleError::InvalidWitness)
}

fn build_direct_inputs(
    source: &ScheduleSource,
    witness: &PreparedScheduleV1,
) -> Result<(CreateState, Item, String), DirectScheduleError> {
    let effective_event_id = source
        .effective_event_id()
        .map_err(|_| DirectScheduleError::InvalidSource)?;
    build_direct_inputs_from_facts(
        DirectScheduleFacts {
            identity: source.identity(),
            function_version: source.function().version,
            internal_event_id: source.internal_event_id(),
            // Preserve the active legacy identifier shape from existing witnesses.
            batch_id: None,
            apply_batch_id: false,
            original_run_id: source.original_run_id(),
            rerun_from_step: source.rerun_from_step(),
            scheduled_at_ms: source.scheduled_at_ms(),
            effective_event_id,
            internal_event_ids: None,
        },
        witness,
    )
}

/// Private opt-in path for callers that already chose the versioned codecs.
/// It validates both stored digests and their canonical source-to-witness
/// binding, but is deliberately not called by the active direct consumer.
#[allow(dead_code)]
fn build_direct_inputs_versioned(
    source_payload: &[u8],
    witness_payload: &[u8],
    witness_sha256: &str,
) -> Result<(CreateState, Item, String), DirectScheduleError> {
    let source = VersionedScheduleSource::from_bytes(source_payload)
        .map_err(|_| DirectScheduleError::InvalidSource)?;
    let canonical_source = source
        .to_bytes()
        .map_err(|_| DirectScheduleError::InvalidSource)?;
    if canonical_source.as_slice() != source_payload {
        return Err(DirectScheduleError::InvalidSource);
    }
    let source_sha256 = format!("{:x}", Sha256::digest(&canonical_source));
    let calculated_witness_sha256 = format!("{:x}", Sha256::digest(witness_payload));
    if calculated_witness_sha256 != witness_sha256 {
        return Err(DirectScheduleError::InvalidWitness);
    }
    let witness = PreparedScheduleV1::from_bytes_versioned(witness_payload, witness_sha256)
        .map_err(|_| DirectScheduleError::InvalidWitness)?;
    if witness.source_digest() != source_sha256 || witness.run_id() != source.run_id() {
        return Err(DirectScheduleError::InvalidWitness);
    }
    let effective_event_id = source
        .effective_event_id()
        .map_err(|_| DirectScheduleError::InvalidSource)?;
    build_direct_inputs_from_facts(
        DirectScheduleFacts {
            identity: source.identity(),
            function_version: source.function().version,
            internal_event_id: source.internal_event_id(),
            batch_id: source.batch_id(),
            apply_batch_id: true,
            original_run_id: source.original_run_id(),
            rerun_from_step: source.rerun_from_step(),
            scheduled_at_ms: source.scheduled_at_ms(),
            effective_event_id,
            internal_event_ids: Some(source.internal_event_ids()),
        },
        &witness,
    )
}

#[cfg(test)]
pub(crate) fn build_direct_inputs_versioned_for_test(
    source_payload: &[u8],
    witness_payload: &[u8],
    witness_sha256: &str,
) -> Result<(CreateState, Item, String), DirectScheduleError> {
    build_direct_inputs_versioned(source_payload, witness_payload, witness_sha256)
}

struct DirectScheduleFacts<'a> {
    identity: &'a RunIdentity,
    function_version: u32,
    internal_event_id: &'a str,
    batch_id: Option<&'a str>,
    apply_batch_id: bool,
    original_run_id: Option<&'a str>,
    rerun_from_step: Option<&'a RerunFromStepV1>,
    scheduled_at_ms: i64,
    effective_event_id: String,
    /// Versioned witnesses always include the complete ordered event ID list.
    /// Legacy witnesses keep their existing compatibility rules.
    internal_event_ids: Option<Vec<String>>,
}

trait DirectScheduleWitness {
    fn metadata(&self) -> &std::collections::BTreeMap<String, String>;
    fn events(&self) -> &str;
    fn queue_item(&self) -> &str;
    fn item_id(&self) -> &str;
}

impl DirectScheduleWitness for PreparedScheduleV1 {
    fn metadata(&self) -> &std::collections::BTreeMap<String, String> {
        PreparedScheduleV1::metadata(self)
    }
    fn events(&self) -> &str {
        PreparedScheduleV1::events(self)
    }
    fn queue_item(&self) -> &str {
        PreparedScheduleV1::queue_item(self)
    }
    fn item_id(&self) -> &str {
        PreparedScheduleV1::item_id(self)
    }
}

impl DirectScheduleWitness for VersionedPreparedScheduleV1 {
    fn metadata(&self) -> &std::collections::BTreeMap<String, String> {
        VersionedPreparedScheduleV1::metadata(self)
    }
    fn events(&self) -> &str {
        VersionedPreparedScheduleV1::events(self)
    }
    fn queue_item(&self) -> &str {
        VersionedPreparedScheduleV1::queue_item(self)
    }
    fn item_id(&self) -> &str {
        VersionedPreparedScheduleV1::item_id(self)
    }
}

fn build_direct_inputs_from_facts(
    source: DirectScheduleFacts<'_>,
    witness: &impl DirectScheduleWitness,
) -> Result<(CreateState, Item, String), DirectScheduleError> {
    let metadata = witness.metadata();
    let identifier: Identifier = serde_json::from_str(
        metadata
            .get("id")
            .ok_or(DirectScheduleError::InvalidWitness)?,
    )
    .map_err(|_| DirectScheduleError::InvalidWitness)?;
    let context_value: Value = serde_json::from_str(
        metadata
            .get("ctx")
            .ok_or(DirectScheduleError::InvalidWitness)?,
    )
    .map_err(|_| DirectScheduleError::InvalidWitness)?;
    let context = context_value
        .as_object()
        .cloned()
        .ok_or(DirectScheduleError::InvalidWitness)?;
    let span_id = metadata
        .get("sid")
        .cloned()
        .ok_or(DirectScheduleError::InvalidWitness)?;
    let request_version = metadata
        .get("rv")
        .and_then(|value| value.parse::<i64>().ok())
        .ok_or(DirectScheduleError::InvalidWitness)?;
    let events: Vec<Box<RawValue>> =
        serde_json::from_str(witness.events()).map_err(|_| DirectScheduleError::InvalidWitness)?;
    if events.is_empty() {
        return Err(DirectScheduleError::InvalidWitness);
    }
    let rerun_from_step = source.rerun_from_step;
    let steps = rerun_from_step.map_or_else(Vec::new, |from_step| {
        from_step
            .steps
            .iter()
            .map(|step| MemoizedStep {
                id: step.id.clone(),
                data: step.data.clone(),
            })
            .collect()
    });
    let step_inputs = rerun_from_step
        .and_then(|from_step| from_step.input.as_ref().map(|input| (from_step, input)))
        .map_or_else(Vec::new, |(from_step, input)| {
            vec![MemoizedStep {
                id: from_step.step_id.clone(),
                data: input.clone(),
            }]
        });
    let mut create_identifier = identifier.clone();
    if source.apply_batch_id {
        create_identifier.batch_id = source.batch_id.map(str::to_owned);
    }
    let create = CreateState {
        identifier: create_identifier,
        events: events
            .iter()
            .map(|event| event.get().as_bytes().to_vec())
            .collect(),
        steps,
        step_inputs,
        request_version,
        context: Some(context),
        span_id,
        scheduled_at_ms: source.scheduled_at_ms,
    };
    let queue_item: QueueItem = serde_json::from_str(witness.queue_item())
        .map_err(|_| DirectScheduleError::InvalidWitness)?;
    let expected_outgoing = rerun_from_step
        .and_then(|from_step| from_step.steps.last())
        .map_or("", |step| step.id.as_str());
    let expected_generator =
        rerun_from_step.and_then(|from_step| match from_step.step_op.as_deref() {
            None | Some("Step") | Some("StepRun") => Some(from_step.step_id.as_str()),
            Some(_) => None,
        });
    let payload: PayloadEdge = queue_item
        .data
        .payload
        .as_deref()
        .and_then(|payload| serde_json::from_str(payload.get()).ok())
        .ok_or(DirectScheduleError::InvalidWitness)?;
    let logical = format!(
        "{}-{}",
        hash_id(&source.identity.function_id),
        hash_id(&source.effective_event_id)
    );
    let job_id = format!("{}:{logical}", source.identity.function_id);
    let expected_item_id = hash_id(&job_id);
    // The run-state metadata identifier retains Go's logical idempotency key;
    // the initial queue payload omits that field and recomputes its job key.
    let mut queue_identifier = identifier.clone();
    queue_identifier.key.clear();
    if expected_item_id != witness.item_id()
        || queue_item.id != witness.item_id()
        || identifier.run_id != source.identity.run_id
        || identifier.function_id != source.identity.function_id
        || identifier.account_id != source.identity.account_id
        || identifier.env_id != source.identity.env_id
        || identifier.app_id != source.identity.app_id
        || identifier.original_run_id.as_deref() != source.original_run_id
        || identifier.function_version != i64::from(source.function_version)
        || identifier.event_id != source.internal_event_id
        || source
            .internal_event_ids
            .as_ref()
            .is_some_and(|ids| identifier.event_ids.as_slice() != ids.as_slice())
        || queue_item.data.identifier != queue_identifier
        || queue_item.data.kind != native_step_state::queue_item::KIND_START
        || payload.edge.incoming != "$trigger"
        || payload.edge.outgoing != expected_outgoing
        || payload.edge.generator_step.as_str() != expected_generator.unwrap_or("")
        || queue_item.function_id != source.identity.function_id
        || queue_item.env_id != source.identity.env_id
    {
        return Err(DirectScheduleError::InvalidWitness);
    }
    let mut item = queue_item.data;
    item.job_id = Some(job_id.clone());
    if source.apply_batch_id {
        item.identifier.batch_id = source.batch_id.map(str::to_owned);
    }
    Ok((create, item, job_id))
}

fn verify_run_state(state: &RunState, expected: &CreateState) -> Result<(), DirectScheduleError> {
    let events_match = state.events.len() == expected.events.len()
        && state
            .events
            .iter()
            .zip(&expected.events)
            .all(|(stored, wanted)| stored.as_bytes() == wanted.as_slice());
    if state.metadata.identifier != expected.identifier
        || state.metadata.context != expected.context
        || state.metadata.span_id != expected.span_id
        || state.metadata.request_version != expected.request_version
        || state.metadata.scheduled_at_ms != expected.scheduled_at_ms
        || !events_match
        || !run_state_steps_match(state, expected)?
    {
        return Err(DirectScheduleError::Invariant);
    }
    Ok(())
}

fn progressed(state: &RunState, expected: &CreateState) -> bool {
    state.metadata.status != RUN_STATUS_SCHEDULED
        || !state.metadata.stack.is_empty()
        || !run_state_steps_match(state, expected).unwrap_or(false)
}

fn run_state_steps_match(
    state: &RunState,
    expected: &CreateState,
) -> Result<bool, DirectScheduleError> {
    if state.steps.len() != expected.steps.len() {
        return Ok(false);
    }
    for step in &expected.steps {
        let Some(stored) = state.steps.get(&step.id) else {
            return Ok(false);
        };
        let encoded = native_step_state::go_json::go_json(&step.data)
            .map_err(|_| DirectScheduleError::Invariant)?;
        if stored.as_slice() != encoded.as_bytes() {
            return Ok(false);
        }
    }
    Ok(true)
}

fn run_state_step_inputs_match(
    stored: &std::collections::BTreeMap<String, Vec<u8>>,
    expected: &CreateState,
) -> Result<bool, DirectScheduleError> {
    if stored.len() != expected.step_inputs.len() {
        return Ok(false);
    }
    for step in &expected.step_inputs {
        let Some(stored) = stored.get(&step.id) else {
            return Ok(false);
        };
        let encoded = native_step_state::go_json::go_json(&step.data)
            .map_err(|_| DirectScheduleError::Invariant)?;
        if stored.as_slice() != encoded.as_bytes() {
            return Ok(false);
        }
    }
    Ok(true)
}

fn queue_item_matches(
    stored: &QueueItem,
    expected: &Item,
    job_id: &str,
    expected_item_id: &str,
) -> Result<bool, DirectScheduleError> {
    let mut expected = expected.clone();
    expected.job_id = Some(job_id.to_owned());
    expected.attempt = stored.data.attempt;
    let same_data = serde_json::to_value(&expected)
        .map_err(|_| DirectScheduleError::InvalidWitness)?
        == serde_json::to_value(&stored.data).map_err(|_| DirectScheduleError::InvalidWitness)?;
    Ok(stored.id == expected_item_id
        && stored.function_id == expected.identifier.function_id
        && stored.env_id == expected.env_id
        && same_data)
}

#[cfg(test)]
fn run_state_for_create(create: &CreateState) -> RunState {
    RunState {
        metadata: native_step_state::run_state::RunMetadata {
            identifier: create.identifier.clone(),
            status: RUN_STATUS_SCHEDULED,
            state_size: 0,
            event_size: 0,
            step_count: 0,
            metadata_size: 0,
            version: 1,
            request_version: create.request_version,
            context: create.context.clone(),
            force_step_plan: false,
            span_id: create.span_id.clone(),
            started_at_ms: 0,
            scheduled_at_ms: create.scheduled_at_ms,
            has_ai: false,
            stack: Vec::new(),
        },
        events: create
            .events
            .iter()
            .map(|event| String::from_utf8(event.clone()).unwrap())
            .collect(),
        steps: std::collections::BTreeMap::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        operation_store::StoreError,
        schedule_dispatch::effect_dispatch::direct_terminal::DirectTerminalError,
    };
    use native_step_state::{
        schedule::{
            ScheduleBatch, ScheduleBatchEvent, ScheduleEvent, ScheduleFunction, ScheduleSourceV1,
            prepare_source,
        },
        terminal::{
            InternalBatchMemberVersioned, InternalScheduleBatchVersionedV4,
            InternalSourceVersionedV2, TerminalProvenanceV2, TerminalProvenanceWire,
            TerminalStatus,
        },
    };
    use serde_json::{Value, json};

    const NOW_MS: i64 = 1_700_000_000_000;
    const EVENT_TS: i64 = 1_700_000_001_000;

    fn identity(run_id: &str) -> RunIdentity {
        RunIdentity {
            run_id: run_id.into(),
            function_id: "10000000-0000-4000-8000-000000000001".into(),
            account_id: "10000000-0000-4000-8000-000000000002".into(),
            env_id: "10000000-0000-4000-8000-000000000003".into(),
            app_id: "10000000-0000-4000-8000-000000000004".into(),
        }
    }

    fn schedule_source(run_id: &str) -> ScheduleSourceV1 {
        ScheduleSourceV1 {
            v: 1,
            identity: identity(run_id),
            internal_event_id: "01HF7YATZ8000000000000001C".into(),
            function: ScheduleFunction {
                version: 7,
                name: "scheduled function".into(),
                slug: "scheduled/function".into(),
                step_id: "step".into(),
                step_name: "step".into(),
                step_uri: "http://127.0.0.1:9999/step".into(),
                retries: 3,
                priority_factor: None,
            },
            event: ScheduleEvent {
                id: "primary-event".into(),
                name: "test/scheduled".into(),
                data: json!({"ordinal": 0}),
                ts: NOW_MS,
                v: None,
                user: json!({}),
                meta: None,
            },
            constraints: None,
            received_at_ms: EVENT_TS,
            scheduled_at_ms: EVENT_TS,
            batch: None,
        }
    }

    fn deferred_event(
        identity: &RunIdentity,
        function: &ScheduleFunction,
    ) -> (String, ScheduleEvent) {
        let event_id = "01HF7YATZ8000000000000001A";
        let parent_run_id = "01HF7YAT000000000000000001";
        let data = json!({
            "_inngest": {
                "fn_slug": function.slug,
                "parent_app_id": identity.app_id,
                "parent_defer_span": {
                    "tp": format!("00-{}-{}-00", "1".repeat(32), "2".repeat(16)),
                    "dstp": format!("00-{}-{}-00", "1".repeat(32), "3".repeat(16)),
                    "dsid": "2".repeat(16)
                },
                "parent_fn_id": identity.function_id,
                "parent_fn_slug": function.slug,
                "parent_run_id": parent_run_id
            }
        });
        let data_json = native_step_state::go_json::go_json(&data).unwrap();
        let event_json = format!(
            "{{\"id\":{},\"name\":\"inngest/deferred.schedule\",\"data\":{data_json},\"ts\":{EVENT_TS}}}",
            serde_json::to_string(event_id).unwrap()
        );
        let event =
            serde_json::from_str::<native_step_state::terminal::ProjectionEventV1>(&event_json)
                .unwrap();
        let mapped: ScheduleEvent = serde_json::from_str(&event.map_json().unwrap()).unwrap();
        (event_json, mapped)
    }

    fn compact_provenance(
        internal_event_id: &str,
        external_event_id: &str,
    ) -> TerminalProvenanceWire {
        TerminalProvenanceWire::V2(TerminalProvenanceV2 {
            v: 2,
            parent_run_id: "01HF7YAT000000000000000001".into(),
            parent_outbox_id: 1,
            parent_source_sha256: "1".repeat(64),
            parent_schedule_sha256: "2".repeat(64),
            terminal_sha256: "3".repeat(64),
            status: TerminalStatus::Completed,
            generated_index: 256,
            event_rowid: 1,
            external_event_id: external_event_id.into(),
            internal_event_id: internal_event_id.into(),
        })
    }

    fn internal_v2_source(run_id: &str) -> InternalSourceVersionedV2 {
        let identity = identity(run_id);
        let function = schedule_source(run_id).function;
        let (event_json, _) = deferred_event(&identity, &function);
        InternalSourceVersionedV2 {
            v: 2,
            identity,
            internal_event_id: "01HF7YATZ8000000000000001B".into(),
            function,
            event_json,
            received_at_ms: EVENT_TS,
            scheduled_at_ms: EVENT_TS,
            provenance: compact_provenance(
                "01HF7YATZ8000000000000001B",
                "01HF7YATZ8000000000000001A",
            ),
        }
    }

    fn decoded_events(create: &CreateState) -> Vec<Value> {
        create
            .events
            .iter()
            .map(|event| serde_json::from_slice(event).unwrap())
            .collect()
    }

    fn assert_start_item(create: &CreateState, item: &Item, job_id: &str, event_ids: &[&str]) {
        assert_eq!(item.job_id.as_deref(), Some(job_id));
        assert_eq!(item.kind, native_step_state::queue_item::KIND_START);
        let mut expected_identifier = create.identifier.clone();
        expected_identifier.key.clear();
        assert_eq!(item.identifier, expected_identifier);
        assert_eq!(item.env_id, create.identifier.env_id);
        assert_eq!(
            item.identifier
                .event_ids
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            event_ids
        );
        let payload: PayloadEdge =
            serde_json::from_str(item.payload.as_deref().unwrap().get()).unwrap();
        assert_eq!(payload.edge.incoming, "$trigger");
    }

    #[test]
    fn direct_schedule_versioned_v2_index_256_builds_state_and_start_item() {
        let source = internal_v2_source("01HF7YATZ8000000000000001D");
        let source_bytes = source.to_bytes().unwrap();
        let versioned = VersionedScheduleSource::from_bytes(&source_bytes).unwrap();
        let witness =
            native_step_state::schedule::prepare_source_versioned(&versioned, EVENT_TS).unwrap();
        let (create, item, job_id) =
            build_direct_inputs_versioned(&source_bytes, witness.as_bytes(), witness.digest())
                .unwrap();

        assert_eq!(create.identifier.run_id, source.identity.run_id);
        assert_eq!(create.identifier.function_id, source.identity.function_id);
        assert_eq!(create.identifier.account_id, source.identity.account_id);
        assert_eq!(create.identifier.env_id, source.identity.env_id);
        assert_eq!(create.identifier.app_id, source.identity.app_id);
        assert_eq!(create.identifier.event_id, source.internal_event_id);
        assert_eq!(
            create.identifier.event_ids.as_slice(),
            std::slice::from_ref(&source.internal_event_id)
        );
        assert_eq!(
            decoded_events(&create)[0]["id"],
            "01HF7YATZ8000000000000001A"
        );
        let expected_job = format!(
            "{}:{}-{}",
            source.identity.function_id,
            hash_id(&source.identity.function_id),
            hash_id("01HF7YATZ8000000000000001A")
        );
        assert_eq!(job_id, expected_job);
        assert_start_item(&create, &item, &job_id, &["01HF7YATZ8000000000000001B"]);
    }

    #[test]
    fn direct_schedule_versioned_mixed_v4_keeps_event_order_and_batch_job_identity() {
        let mut schedule = schedule_source("01HF7YATZ8000000000000001D");
        let (event_json, generated_event) = deferred_event(&schedule.identity, &schedule.function);
        let generated_id = "01HF7YATZ8000000000000001A";
        let generated_internal_id = "01HF7YATZ8000000000000001B";
        schedule.batch = Some(ScheduleBatch {
            id: "01HF7YATZ8000000000000001E".into(),
            events: vec![ScheduleBatchEvent {
                internal_event_id: generated_internal_id.into(),
                event: generated_event,
            }],
        });
        let source = InternalScheduleBatchVersionedV4 {
            v: 4,
            schedule,
            members: vec![
                InternalBatchMemberVersioned {
                    event_json: None,
                    provenance: None,
                },
                InternalBatchMemberVersioned {
                    event_json: Some(event_json),
                    provenance: Some(compact_provenance(generated_internal_id, generated_id)),
                },
            ],
        };
        let source_bytes = source.to_bytes().unwrap();
        let versioned = VersionedScheduleSource::from_bytes(&source_bytes).unwrap();
        let witness =
            native_step_state::schedule::prepare_source_versioned(&versioned, EVENT_TS).unwrap();
        let (create, item, job_id) =
            build_direct_inputs_versioned(&source_bytes, witness.as_bytes(), witness.digest())
                .unwrap();

        assert_eq!(
            decoded_events(&create)
                .iter()
                .map(|event| event["id"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["primary-event", generated_id]
        );
        assert_eq!(
            create.identifier.event_ids,
            [
                source.schedule.internal_event_id.clone(),
                generated_internal_id.into()
            ]
        );
        let expected_job = format!(
            "{}:{}-{}",
            source.schedule.identity.function_id,
            hash_id(&source.schedule.identity.function_id),
            hash_id("01HF7YATZ8000000000000001E")
        );
        assert_eq!(job_id, expected_job);
        assert_start_item(
            &create,
            &item,
            &job_id,
            &[
                source.schedule.internal_event_id.as_str(),
                generated_internal_id,
            ],
        );
    }

    #[test]
    fn direct_schedule_versioned_builder_rejects_source_and_witness_tampering() {
        let source = schedule_source("01HF7YATZ8000000000000001D");
        let source_bytes = source.to_bytes().unwrap();
        let prepared = prepare_source(&ScheduleSource::PublicV1(source.clone()), EVENT_TS).unwrap();

        assert!(matches!(
            build_direct_inputs_versioned(&source_bytes, prepared.as_bytes(), &"0".repeat(64)),
            Err(DirectScheduleError::InvalidWitness)
        ));
        assert!(matches!(
            build_direct_inputs_versioned(
                &[source_bytes.as_slice(), b" "].concat(),
                prepared.as_bytes(),
                prepared.digest()
            ),
            Err(DirectScheduleError::InvalidSource)
        ));

        let mut changed_source = source;
        changed_source.event.data = json!({"changed": true});
        assert!(matches!(
            build_direct_inputs_versioned(
                &changed_source.to_bytes().unwrap(),
                prepared.as_bytes(),
                prepared.digest()
            ),
            Err(DirectScheduleError::InvalidWitness)
        ));

        let mut changed_witness = prepared.as_bytes().to_vec();
        let marker = b"$trigger";
        let offset = changed_witness
            .windows(marker.len())
            .position(|window| window == marker)
            .unwrap();
        changed_witness[offset..offset + marker.len()].copy_from_slice(b"bad-edge");
        let changed_witness_sha = format!("{:x}", Sha256::digest(&changed_witness));
        assert!(matches!(
            build_direct_inputs_versioned(&source_bytes, &changed_witness, &changed_witness_sha),
            Err(DirectScheduleError::InvalidWitness)
        ));
    }

    #[test]
    fn legacy_batch_recovery_matches_pre_change_state_and_queued_start() {
        let mut source = schedule_source("01HF7YATZ8000000000000001D");
        source.batch = Some(ScheduleBatch {
            id: "01HF7YATZ8000000000000001E".into(),
            events: vec![ScheduleBatchEvent {
                internal_event_id: "01HF7YATZ8000000000000001F".into(),
                event: ScheduleEvent {
                    id: "batched-event".into(),
                    name: "test/scheduled".into(),
                    data: json!({"ordinal": 1}),
                    ts: NOW_MS,
                    v: None,
                    user: json!({}),
                    meta: None,
                },
            }],
        });
        let legacy_source = ScheduleSource::PublicV1(source);
        let witness = prepare_source(&legacy_source, EVENT_TS).unwrap();
        let (create, item, job_id) = build_direct_inputs(&legacy_source, &witness).unwrap();

        // The metadata ID and queue item are the exact persisted shapes from
        // before batch IDs were added to the inactive versioned path.
        let pre_change_identifier: Identifier =
            serde_json::from_str(&witness.metadata()["id"]).unwrap();
        assert_eq!(create.identifier, pre_change_identifier);
        assert_eq!(item.identifier.batch_id, pre_change_identifier.batch_id);
        assert!(item.identifier.batch_id.is_none());

        // Crash after run-state creation: the old state can still be found
        // and validated against the replayed schedule.
        let pre_change_state = run_state_for_create(&create);
        assert!(verify_run_state(&pre_change_state, &create).is_ok());

        // Crash after both run-state creation and enqueue: the exact old start
        // item still satisfies the queue's idempotent retry comparison.
        let pre_change_queue_item: QueueItem = serde_json::from_str(witness.queue_item()).unwrap();
        assert!(
            queue_item_matches(&pre_change_queue_item, &item, &job_id, witness.item_id(),).unwrap()
        );
    }

    #[test]
    fn direct_schedule_public_v1_inputs_match_the_legacy_builder() {
        let source = schedule_source("01HF7YATZ8000000000000001D");
        let source_bytes = source.to_bytes().unwrap();
        let legacy_source = ScheduleSource::PublicV1(source);
        let witness = prepare_source(&legacy_source, EVENT_TS).unwrap();

        let legacy = build_direct_inputs(&legacy_source, &witness).unwrap();
        let versioned =
            build_direct_inputs_versioned(&source_bytes, witness.as_bytes(), witness.digest())
                .unwrap();

        assert_eq!(legacy.0.identifier, versioned.0.identifier);
        assert_eq!(legacy.0.events, versioned.0.events);
        assert_eq!(legacy.0.request_version, versioned.0.request_version);
        assert_eq!(legacy.0.context, versioned.0.context);
        assert_eq!(legacy.0.span_id, versioned.0.span_id);
        assert_eq!(legacy.0.scheduled_at_ms, versioned.0.scheduled_at_ms);
        assert_eq!(legacy.1.job_id, versioned.1.job_id);
        assert_eq!(
            serde_json::to_value(legacy.1).unwrap(),
            serde_json::to_value(versioned.1).unwrap()
        );
        assert_eq!(legacy.2, versioned.2);
    }

    #[tokio::test]
    async fn cancellation_batch_joins_siblings_after_one_finalizer_errors() {
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        };

        let sibling_finished = Arc::new(AtomicBool::new(false));
        let sibling_signal = sibling_finished.clone();
        let mut tasks = JoinSet::new();
        tasks.spawn(async { Err(DirectScheduleError::Invariant) });
        tasks.spawn(async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            sibling_signal.store(true, Ordering::SeqCst);
            Ok(DirectScheduleOutcome::Applied { outbox_id: 7 })
        });

        assert!(join_cancel_dispatches(tasks).await.is_err());
        assert!(sibling_finished.load(Ordering::SeqCst));
    }

    #[test]
    fn terminal_schedule_errors_show_safe_reasons() {
        let invalid = DirectScheduleError::Terminal(DirectTerminalError::Invalid(
            "consumed cancellation is not active",
        ));
        assert_eq!(
            invalid.to_string(),
            "direct schedule cancellation terminalization failed: consumed cancellation is not active"
        );

        let sql =
            DirectScheduleError::Terminal(DirectTerminalError::Sql(StoreError::InvariantConflict));
        assert_eq!(
            sql.to_string(),
            "direct schedule cancellation terminalization failed: terminal SQL projection failed"
        );
    }
}
