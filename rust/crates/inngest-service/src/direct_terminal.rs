//! Inactive direct-native finalization through a queue-slot receipt.
//!
//! The queue Lua write fences the current run-item lease and stores the exact
//! terminal payload before SQLite projects any effects. SQL projection is
//! transactional and idempotent; `direct_terminal_projected.lua` only clears
//! the bounded recovery index after the SQL receipt has been confirmed.

#[cfg(test)]
use native_step_state::terminal::{
    CompactDeferredEventV2, CompactTerminalInputV2, TerminalHistoryResultV1, TerminalPayloadView,
};
use native_step_state::{
    pause_store::PauseKeys,
    queue_consumer::RunInfo,
    queue_item::{Item, KIND_EDGE, KIND_EDGE_ERROR, KIND_PAUSE, KIND_SLEEP, KIND_START, QueueItem},
    queue_store::QueueKeys,
    run_state::{Identifier, RunStateKeys},
    schedule::PreparedScheduleV1,
    terminal::{
        GeneratedEventV1, PinnedEventIdentityV1, TerminalBinding, TerminalInputV1,
        TerminalOutputV1, TerminalPayload, TerminalStatus,
    },
};
use redis::{Script, aio::ConnectionLike};
use sha2::Digest;
use sqlx::{Connection, Row, SqlitePool};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, LazyLock,
        atomic::{AtomicU8, Ordering},
    },
    time::Duration,
};
use ulid::Ulid;

const SQL_DEADLINE: Duration = Duration::from_secs(5);
const REDIS_DEADLINE: Duration = Duration::from_secs(2);
const MAX_RECOVERY_PAGE: usize = 64;
const MAX_QUEUE_ITEM_BYTES: usize = native_step_state::DEFAULT_MAX_STATE + 1024 * 1024;

static WRITE_RECEIPT: LazyLock<Script> =
    LazyLock::new(|| Script::new(include_str!("direct_terminal_receipt.lua")));
static WRITE_UNSTARTED_RECEIPT: LazyLock<Script> =
    LazyLock::new(|| Script::new(include_str!("direct_terminal_unstarted.lua")));
static MARK_PROJECTED: LazyLock<Script> =
    LazyLock::new(|| Script::new(include_str!("direct_terminal_projected.lua")));

#[derive(Debug)]
pub enum DirectTerminalError {
    Invalid(&'static str),
    LeaseLost,
    Injected(DirectTerminalFaultPoint),
    Redis(redis::RedisError),
    Sql(crate::operation_store::StoreError),
    Fence(String),
    RedisDeadline,
    SqlDeadline,
}
impl std::fmt::Display for DirectTerminalError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(message) => formatter.write_str(message),
            Self::LeaseLost => formatter.write_str("direct terminal queue lease was lost"),
            Self::Injected(point) => write!(formatter, "injected direct terminal fault: {point:?}"),
            Self::Redis(error) => write!(formatter, "direct terminal receipt store: {error}"),
            Self::Sql(error) => write!(formatter, "direct terminal SQL projection: {error}"),
            Self::Fence(error) => write!(formatter, "direct cancellation fence: {error}"),
            Self::RedisDeadline => formatter.write_str("direct terminal Redis deadline exceeded"),
            Self::SqlDeadline => formatter.write_str("direct terminal SQL deadline exceeded"),
        }
    }
}
impl std::error::Error for DirectTerminalError {}

/// Deterministic clock and event-ID source for direct terminal simulation.
/// Production uses the system implementation; tests can replay identical
/// receipts without depending on wall-clock time or thread-local randomness.
pub trait DirectTerminalIdentitySource: Send + Sync {
    fn now_ms(&self) -> Option<i64>;
    fn random_ulid(&self, now_ms: i64) -> Option<[u8; 16]>;
}

struct SystemTerminalIdentitySource;
impl DirectTerminalIdentitySource for SystemTerminalIdentitySource {
    fn now_ms(&self) -> Option<i64> {
        crate::intake::now_millis()
    }

    fn random_ulid(&self, now_ms: i64) -> Option<[u8; 16]> {
        crate::intake::random_ulid(now_ms).ok()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum DirectTerminalFaultPoint {
    /// Simulates a crash or lost response after Redis committed the receipt.
    AfterReceiptWrite = 1,
    /// Simulates a lost SQL commit response before Redis projection ACK.
    AfterSqlProjection = 2,
}

/// One-shot fault points at the two cross-store commit boundaries. The next
/// matching operation returns an error after its durable side effect.
#[derive(Clone, Default)]
pub struct DirectTerminalFaults(Arc<AtomicU8>);
impl DirectTerminalFaults {
    pub fn fail_once(&self, point: DirectTerminalFaultPoint) {
        self.0.store(point as u8, Ordering::SeqCst);
    }

    fn take(&self, point: DirectTerminalFaultPoint) -> bool {
        self.0
            .compare_exchange(point as u8, 0, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
    }
}

#[derive(Clone, Debug)]
pub enum DirectTerminalEnd {
    Completed(TerminalOutputV1),
    CompletedWithHistory {
        output: TerminalOutputV1,
        history_result: native_step_state::terminal::TerminalHistoryResultV1,
    },
    Failed {
        output: TerminalOutputV1,
        error_json: String,
    },
    Cancelled,
}

#[derive(Debug)]
pub struct DirectTerminalResult {
    pub terminal: TerminalPayload,
    /// True when this call recovered the receipt written by an earlier owner.
    pub replayed: bool,
}

#[derive(Debug)]
pub enum DirectTerminalUnstarted {
    /// No consumed cancellation was present, so normal schedule admission may
    /// proceed.
    NotCancelled,
    /// A queue item already exists (or is being leased), so its live claim
    /// owns terminalization instead of the schedule dispatcher.
    NeedsClaim,
    /// The unstarted cancellation receipt was persisted and projected.
    Finished(Box<DirectTerminalResult>),
}

/// A constructed, inactive finalizer. It starts no consumer and does not
/// change the service's current owner. The supplied connection uses only
/// queue-slot keys for receipt persistence and recovery.
#[derive(Clone)]
pub struct DirectTerminalFinalizer<C> {
    pool: SqlitePool,
    connection: C,
    queue_keys: QueueKeys,
    state_keys: RunStateKeys,
    pause_keys: PauseKeys,
    identity: Arc<dyn DirectTerminalIdentitySource>,
    faults: DirectTerminalFaults,
}

impl<C> DirectTerminalFinalizer<C>
where
    C: ConnectionLike + Clone + Send + Sync,
{
    pub fn new(pool: SqlitePool, connection: C) -> Self {
        Self::new_with_queue_keys(pool, connection, QueueKeys::default())
    }

    /// Constructs a finalizer whose receipt and queue lease share the supplied
    /// native queue hash slot. Direct sessions use a durable per-store prefix;
    /// the default constructor retains the compatibility queue for existing
    /// direct integration tests and callers.
    pub fn new_with_queue_keys(pool: SqlitePool, connection: C, queue_keys: QueueKeys) -> Self {
        Self::new_with_keyspaces(
            pool,
            connection,
            queue_keys,
            RunStateKeys::default(),
            PauseKeys::default(),
        )
    }

    /// Constructs a finalizer using all three isolated native keyspaces.
    pub fn new_with_keyspaces(
        pool: SqlitePool,
        connection: C,
        queue_keys: QueueKeys,
        state_keys: RunStateKeys,
        pause_keys: PauseKeys,
    ) -> Self {
        Self {
            pool,
            connection,
            queue_keys,
            state_keys,
            pause_keys,
            identity: Arc::new(SystemTerminalIdentitySource),
            faults: DirectTerminalFaults::default(),
        }
    }

    pub fn with_identity_source(mut self, identity: Arc<dyn DirectTerminalIdentitySource>) -> Self {
        self.identity = identity;
        self
    }

    pub fn with_faults(mut self, faults: DirectTerminalFaults) -> Self {
        self.faults = faults;
        self
    }

    /// Persist the immutable terminal outcome under the current queue item
    /// lease, then project its exact bytes to the legacy and native SQL tables.
    pub async fn finish_claimed(
        &self,
        info: &RunInfo,
        item: &Item,
        end: DirectTerminalEnd,
    ) -> Result<DirectTerminalResult, DirectTerminalError> {
        let run = run_bytes(&item.identifier.run_id)?;
        let retained = crate::operation_store::retained_source(&self.pool, run)
            .await
            .map_err(DirectTerminalError::Sql)?;
        verify_item_source(item, &retained.source)?;
        let binding = terminal_binding(&retained.facts, retained.witness.metadata())?;
        require_direct_owner(&self.pool, &retained.facts).await?;
        let cancelled = matches!(&end, DirectTerminalEnd::Cancelled);

        if let Some(terminal) = self.read_receipt(&run, &binding).await? {
            self.project_trace_receipts_best_effort(&item.identifier.run_id)
                .await;
            self.project_and_mark(&terminal).await?;
            return Ok(DirectTerminalResult {
                terminal,
                replayed: true,
            });
        }

        if cancelled {
            self.require_consumed_cancel(&retained.source).await?;
            let identity = retained.source.identity();
            let target = crate::direct_fence::DirectFenceTarget {
                run_id: identity.run_id.clone(),
                function_id: identity.function_id.clone(),
                account_id: identity.account_id.clone(),
                workspace_id: identity.env_id.clone(),
                app_id: identity.app_id.clone(),
            };
            let fenced = crate::direct_fence::ensure_consumed_cancel_fenced(
                &self.pool,
                &self.connection,
                &self.state_keys,
                &self.pause_keys,
                &self.queue_keys,
                &target,
            )
            .await
            .map_err(DirectTerminalError::Fence)?;
            if !fenced {
                return Err(DirectTerminalError::Invalid(
                    "consumed cancellation disappeared before its fences were installed",
                ));
            }
            self.require_cancel_fences(&item.identifier).await?;
        }
        self.project_trace_receipts_best_effort(&item.identifier.run_id)
            .await;

        let run_state = native_step_state::run_state::RunStateStore::new_direct(
            self.connection.clone(),
            self.state_keys.clone(),
        );
        let defers = match tokio::time::timeout(
            REDIS_DEADLINE,
            run_state.load_defers(
                &retained.source.identity().function_id,
                &item.identifier.run_id,
            ),
        )
        .await
        {
            Ok(Ok(defers)) => defers,
            Ok(Err(error)) => {
                eprintln!(
                    "inngest-service: run {}: could not load defers for finalization: {error}",
                    item.identifier.run_id
                );
                BTreeMap::new()
            }
            Err(_) => {
                eprintln!(
                    "inngest-service: run {}: defer load timed out during finalization",
                    item.identifier.run_id
                );
                BTreeMap::new()
            }
        };

        let proposed = build_terminal(
            &binding,
            &retained.source,
            end,
            self.identity.as_ref(),
            Some(item),
            &defers,
        )?;
        let (terminal, replayed) = self
            .persist_receipt(info, item, &proposed, &binding)
            .await?;
        self.project_and_mark(&terminal).await?;
        Ok(DirectTerminalResult { terminal, replayed })
    }

    /// Finalizes a consumed cancellation that won before any start item was
    /// inserted. The queue-slot Lua check serializes against enqueue: if any
    /// run item or the exact witnessed start item exists, the live item path
    /// owns cancellation instead.
    pub async fn finish_unstarted(
        &self,
        claim: &crate::schedule_store::Claim,
        source: &native_step_state::schedule::ScheduleSource,
        witness: &PreparedScheduleV1,
    ) -> Result<DirectTerminalUnstarted, DirectTerminalError> {
        let run = run_bytes(&claim.run_id)?;
        if claim.run_id != source.identity().run_id {
            return Err(DirectTerminalError::Invalid(
                "unstarted cancellation claim does not match retained run",
            ));
        }
        let retained = crate::operation_store::retained_source(&self.pool, run)
            .await
            .map_err(DirectTerminalError::Sql)?;
        verify_schedule_binding(claim, source, witness, &retained)?;
        let binding = terminal_binding(&retained.facts, retained.witness.metadata())?;
        require_direct_owner(&self.pool, &retained.facts).await?;

        if let Some(terminal) = self.read_receipt(&run, &binding).await? {
            if terminal.payload().status != TerminalStatus::Cancelled {
                return Err(DirectTerminalError::Invalid(
                    "unstarted cancellation conflicts with another terminal outcome",
                ));
            }
            self.project_and_mark(&terminal).await?;
            return Ok(DirectTerminalUnstarted::Finished(Box::new(
                DirectTerminalResult {
                    terminal,
                    replayed: true,
                },
            )));
        }

        // A projected SQL terminal remains authoritative after its bounded
        // Valkey receipt is collected. Re-validate the sealed evidence against
        // the retained source before allowing the scheduler to settle.
        if let Some(terminal) = self.read_projected_terminal(&run, &binding).await? {
            if terminal.payload().status != TerminalStatus::Cancelled {
                return Err(DirectTerminalError::Invalid(
                    "unstarted cancellation conflicts with another terminal outcome",
                ));
            }
            return Ok(DirectTerminalUnstarted::Finished(Box::new(
                DirectTerminalResult {
                    terminal,
                    replayed: true,
                },
            )));
        }

        if !self
            .validate_unstarted_cancellation(claim, source, witness)
            .await?
        {
            return Ok(DirectTerminalUnstarted::NotCancelled);
        }
        let identity = source.identity();
        let fence_target = crate::direct_fence::DirectFenceTarget {
            run_id: identity.run_id.clone(),
            function_id: identity.function_id.clone(),
            account_id: identity.account_id.clone(),
            workspace_id: identity.env_id.clone(),
            app_id: identity.app_id.clone(),
        };
        let fenced = crate::direct_fence::ensure_consumed_cancel_fenced(
            &self.pool,
            &self.connection,
            &self.state_keys,
            &self.pause_keys,
            &self.queue_keys,
            &fence_target,
        )
        .await
        .map_err(DirectTerminalError::Fence)?;
        if !fenced {
            // Cancellation authority was just validated. If its row vanished
            // while fences were installed, only an exact terminal receipt or
            // projected terminal can safely resolve the race.
            if let Some(terminal) = self.read_receipt(&run, &binding).await? {
                if terminal.payload().status != TerminalStatus::Cancelled {
                    return Err(DirectTerminalError::Invalid(
                        "unstarted cancellation conflicts with another terminal outcome",
                    ));
                }
                self.project_and_mark(&terminal).await?;
                return Ok(DirectTerminalUnstarted::Finished(Box::new(
                    DirectTerminalResult {
                        terminal,
                        replayed: true,
                    },
                )));
            }
            if let Some(terminal) = self.read_projected_terminal(&run, &binding).await? {
                if terminal.payload().status != TerminalStatus::Cancelled {
                    return Err(DirectTerminalError::Invalid(
                        "unstarted cancellation conflicts with another terminal outcome",
                    ));
                }
                return Ok(DirectTerminalUnstarted::Finished(Box::new(
                    DirectTerminalResult {
                        terminal,
                        replayed: true,
                    },
                )));
            }
            return Err(DirectTerminalError::Invalid(
                "consumed cancellation disappeared before its fences were installed",
            ));
        }
        let identifier = witness_identifier(witness)?;
        self.require_cancel_fences(&identifier).await?;

        let proposed = build_terminal(
            &binding,
            &retained.source,
            DirectTerminalEnd::Cancelled,
            self.identity.as_ref(),
            None,
            &BTreeMap::new(),
        )?;
        let keys = DirectTerminalKeys::new(&self.queue_keys);
        let mut connection = self.connection.clone();
        let reply: (String, Option<String>) = redis_deadline(
            WRITE_UNSTARTED_RECEIPT
                .key(&keys.queue_items)
                .key(self.queue_keys.run_index(&claim.run_id))
                .key(&keys.receipts)
                .key(&keys.pending)
                .key(self.queue_keys.run_cancel_wake(&claim.run_id))
                .arg(&claim.run_id)
                .arg(witness.item_id())
                .arg(proposed.as_bytes())
                .invoke_async(&mut connection),
        )
        .await?;
        match reply.0.as_str() {
            "NEEDS_CLAIM" => Ok(DirectTerminalUnstarted::NeedsClaim),
            "NOT_READY" => Err(DirectTerminalError::Invalid(
                "direct cancellation fences are not installed",
            )),
            "WRITTEN" | "ALREADY" | "CONFLICT" => {
                let raw = reply.1.ok_or(DirectTerminalError::Invalid(
                    "unstarted terminal receipt reply omitted bytes",
                ))?;
                let terminal = parse_terminal(&raw, &binding)?;
                if terminal.payload().status != TerminalStatus::Cancelled {
                    return Err(DirectTerminalError::Invalid(
                        "unstarted cancellation conflicts with another terminal outcome",
                    ));
                }
                if self
                    .faults
                    .take(DirectTerminalFaultPoint::AfterReceiptWrite)
                {
                    return Err(DirectTerminalError::Injected(
                        DirectTerminalFaultPoint::AfterReceiptWrite,
                    ));
                }
                self.project_and_mark(&terminal).await?;
                Ok(DirectTerminalUnstarted::Finished(Box::new(
                    DirectTerminalResult {
                        replayed: reply.0 != "WRITTEN"
                            || terminal.as_bytes() != proposed.as_bytes(),
                        terminal,
                    },
                )))
            }
            _ => Err(DirectTerminalError::Invalid(
                "unknown unstarted terminal receipt reply",
            )),
        }
    }

    /// Cancellation is terminal only after the direct store fence workflow
    /// has closed pause, run-state, and enqueue writes. Its final queue marker
    /// is the terminal-ready signal consumed by the worker and this finalizer.
    async fn require_consumed_cancel(
        &self,
        source: &native_step_state::schedule::ScheduleSource,
    ) -> Result<(), DirectTerminalError> {
        let identity = source.identity();
        let run = run_bytes(&identity.run_id)?;
        let consumed: i64 = sqlx::query_scalar(
            "SELECT EXISTS(
                SELECT 1
                FROM native_pauses p
                JOIN native_run_owners ro
                  ON ro.run_id = p.run_id AND ro.owner = 'direct'
                JOIN native_outbox o ON o.id = ro.outbox_id
                JOIN native_run_status n
                  ON n.run_id = ? AND n.function_id = p.function_id
                JOIN function_runs fr
                  ON fr.run_id = n.run_id AND fr.function_id = n.function_id
                JOIN functions f ON f.id = n.function_id
                WHERE p.run_id = ? AND p.function_id = ? AND p.account_id = ?
                  AND p.cancel = 1 AND p.state = 'consumed'
                  AND n.status IN ('queued', 'running')
                  AND fr.workspace_id = ? AND f.app_id = ?
                  AND o.kind = 'schedule_run' AND o.dedupe_key = ?
                  AND o.account_id = ? AND o.workspace_id = ?
            )",
        )
        .bind(run.as_slice())
        .bind(&identity.run_id)
        .bind(&identity.function_id)
        .bind(&identity.account_id)
        .bind(&identity.env_id)
        .bind(&identity.app_id)
        .bind(format!("schedule:{}", identity.run_id))
        .bind(&identity.account_id)
        .bind(&identity.env_id)
        .fetch_one(&self.pool)
        .await
        .map_err(crate::operation_store::StoreError::from)
        .map_err(DirectTerminalError::Sql)?;
        if consumed != 1 {
            return Err(DirectTerminalError::Invalid(
                "direct cancellation has no consumed pause for the retained run",
            ));
        }
        Ok(())
    }

    async fn require_cancel_fences(
        &self,
        identifier: &Identifier,
    ) -> Result<(), DirectTerminalError> {
        let run_id = &identifier.run_id;
        let run_fence = self.state_keys.run_fence(run_id);
        let idempotency_fence = self.state_keys.idempotency_fence(identifier);
        let pause_fence = self.pause_keys.run_fence(run_id);
        let queue_fence = self.queue_keys.run_cancel_wake(run_id);
        for (key, message) in [
            (
                &pause_fence,
                "direct cancellation pause fence is not installed",
            ),
            (
                &run_fence,
                "direct cancellation run-state fence is not installed",
            ),
            (
                &idempotency_fence,
                "direct cancellation idempotency fence is not installed",
            ),
            (
                &queue_fence,
                "direct cancellation queue fence is not installed",
            ),
        ] {
            let mut connection = self.connection.clone();
            let present: bool =
                redis_deadline(redis::cmd("EXISTS").arg(key).query_async(&mut connection)).await?;
            if !present {
                return Err(DirectTerminalError::Invalid(message));
            }
        }
        Ok(())
    }

    async fn validate_unstarted_cancellation(
        &self,
        claim: &crate::schedule_store::Claim,
        source: &native_step_state::schedule::ScheduleSource,
        witness: &PreparedScheduleV1,
    ) -> Result<bool, DirectTerminalError> {
        let now = self.server_time_ms().await?;
        let run = run_bytes(&claim.run_id)?;
        let source_bytes = source
            .to_bytes()
            .map_err(|_| DirectTerminalError::Invalid("unstarted source is invalid"))?;
        if source_bytes.as_slice() != claim.source_payload.as_bytes()
            || witness.run_id() != claim.run_id
            || witness.source_digest() != format!("{:x}", sha2::Sha256::digest(&source_bytes))
        {
            return Err(DirectTerminalError::Invalid(
                "unstarted cancellation source or witness binding changed",
            ));
        }
        let Some(claim_witness) = claim.prepared.as_ref() else {
            return Err(DirectTerminalError::Invalid(
                "unstarted cancellation claim has no prepared witness",
            ));
        };
        if claim_witness.payload().as_bytes() != witness.as_bytes()
            || claim_witness.sha256() != witness.digest()
        {
            return Err(DirectTerminalError::Invalid(
                "unstarted cancellation witness differs from the claimed witness",
            ));
        }

        let mut connection = self.pool.acquire().await.map_err(|error| {
            DirectTerminalError::Sql(crate::operation_store::StoreError::Sqlite(error))
        })?;
        let mut transaction = connection
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(|error| {
                DirectTerminalError::Sql(crate::operation_store::StoreError::Sqlite(error))
            })?;
        let claimed = sqlx::query(
            "SELECT o.payload, o.prepared_payload, o.prepared_sha256
             FROM native_outbox o
             JOIN native_run_owners ro ON ro.outbox_id = o.id
             WHERE o.id = ? AND ro.run_id = ? AND ro.owner = 'direct'
               AND o.kind = 'schedule_run' AND o.dedupe_key = ?
               AND o.account_id = ? AND o.workspace_id = ?
               AND o.claim_token = ? AND o.claim_until_ms = ? AND o.claim_until_ms > ?
               AND o.outcome IS NULL AND o.completed_at IS NULL
               AND o.recovery_halt IS NULL
               AND NOT EXISTS (SELECT 1 FROM native_recovery_blocks)
               AND NOT EXISTS (SELECT 1 FROM native_outbox WHERE recovery_halt IS NOT NULL)",
        )
        .bind(claim.id)
        .bind(&claim.run_id)
        .bind(format!("schedule:{}", claim.run_id))
        .bind(&claim.account_id)
        .bind(&claim.workspace_id)
        .bind(&claim.token)
        .bind(claim.deadline_ms)
        .bind(now)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|error| {
            DirectTerminalError::Sql(crate::operation_store::StoreError::Sqlite(error))
        })?;
        let Some(claimed) = claimed else {
            return Err(DirectTerminalError::LeaseLost);
        };
        let stored_source: String = claimed.try_get("payload").map_err(|error| {
            DirectTerminalError::Sql(crate::operation_store::StoreError::Sqlite(error))
        })?;
        let stored_witness: Option<String> =
            claimed.try_get("prepared_payload").map_err(|error| {
                DirectTerminalError::Sql(crate::operation_store::StoreError::Sqlite(error))
            })?;
        let stored_digest: Option<String> =
            claimed.try_get("prepared_sha256").map_err(|error| {
                DirectTerminalError::Sql(crate::operation_store::StoreError::Sqlite(error))
            })?;
        if stored_source.as_bytes() != source_bytes.as_slice()
            || stored_witness.as_deref()
                != Some(
                    std::str::from_utf8(witness.as_bytes()).map_err(|_| {
                        DirectTerminalError::Invalid("unstarted witness is not UTF-8")
                    })?,
                )
            || stored_digest.as_deref() != Some(witness.digest())
        {
            return Err(DirectTerminalError::Invalid(
                "unstarted cancellation outbox claim changed",
            ));
        }

        let source_event = Ulid::from_string(source.internal_event_id())
            .map_err(|_| DirectTerminalError::Invalid("unstarted event ID is invalid"))?
            .to_bytes();
        let consumed: i64 = sqlx::query_scalar(
            "SELECT EXISTS(
                SELECT 1
                FROM native_pauses p
                JOIN native_run_status n
                  ON n.run_id = ? AND n.function_id = p.function_id
                JOIN function_runs fr
                  ON fr.run_id = n.run_id AND fr.function_id = n.function_id
                JOIN functions f ON f.id = n.function_id
                WHERE p.run_id = ? AND p.function_id = ? AND p.account_id = ?
                  AND p.cancel = 1 AND p.state = 'consumed'
                  AND n.status IN ('queued', 'running')
                  AND n.event_internal_id = ? AND fr.event_id = ?
                  AND fr.function_version = ? AND fr.workspace_id = ?
                  AND f.app_id = ?
            )",
        )
        .bind(run.as_slice())
        .bind(&claim.run_id)
        .bind(&source.identity().function_id)
        .bind(&source.identity().account_id)
        .bind(source_event.as_slice())
        .bind(source_event.as_slice())
        .bind(i64::from(source.function().version))
        .bind(&source.identity().env_id)
        .bind(&source.identity().app_id)
        .fetch_one(&mut *transaction)
        .await
        .map_err(|error| {
            DirectTerminalError::Sql(crate::operation_store::StoreError::Sqlite(error))
        })?;
        let status: Option<String> =
            sqlx::query_scalar("SELECT status FROM native_run_status WHERE run_id = ?")
                .bind(run.as_slice())
                .fetch_optional(&mut *transaction)
                .await
                .map_err(|error| {
                    DirectTerminalError::Sql(crate::operation_store::StoreError::Sqlite(error))
                })?;
        transaction.commit().await.map_err(|error| {
            DirectTerminalError::Sql(crate::operation_store::StoreError::Sqlite(error))
        })?;
        if consumed == 0
            && status
                .as_deref()
                .is_some_and(|status| !matches!(status, "queued" | "running"))
        {
            return Err(DirectTerminalError::Invalid(
                "terminal direct run has no confirmed terminal receipt",
            ));
        }
        Ok(consumed == 1)
    }

    async fn read_projected_terminal(
        &self,
        run: &[u8; 16],
        binding: &TerminalBinding,
    ) -> Result<Option<TerminalPayload>, DirectTerminalError> {
        let raw: Option<String> =
            sqlx::query_scalar("SELECT payload FROM native_finalizations WHERE run_id = ?")
                .bind(run.as_slice())
                .fetch_optional(&self.pool)
                .await
                .map_err(crate::operation_store::StoreError::from)
                .map_err(DirectTerminalError::Sql)?;
        let Some(raw) = raw else {
            return Ok(None);
        };
        let terminal = parse_terminal(&raw, binding)?;
        let confirmed = tokio::time::timeout(
            SQL_DEADLINE,
            crate::operation_store::terminal_store::project_direct(&self.pool, &terminal),
        )
        .await
        .map_err(|_| DirectTerminalError::SqlDeadline)?
        .map_err(DirectTerminalError::Sql)?;
        if confirmed.terminal().as_bytes() != terminal.as_bytes() {
            return Err(DirectTerminalError::Invalid(
                "SQL terminal evidence differs from its stored payload",
            ));
        }
        Ok(Some(terminal))
    }

    async fn server_time_ms(&self) -> Result<i64, DirectTerminalError> {
        let mut connection = self.connection.clone();
        let (seconds, micros): (i64, i64) =
            redis_deadline(redis::cmd("TIME").query_async(&mut connection)).await?;
        if seconds < 0 || !(0..1_000_000).contains(&micros) {
            return Err(DirectTerminalError::Invalid(
                "unstarted cancellation clock is invalid",
            ));
        }
        seconds
            .checked_mul(1000)
            .and_then(|millis| millis.checked_add(micros / 1000))
            .ok_or(DirectTerminalError::Invalid(
                "unstarted cancellation clock overflowed",
            ))
    }

    /// Recover one exact receipt, including the case where the Redis write
    /// committed but its reply or the later SQL projection acknowledgement was
    /// lost. No SDK call or new terminal IDs are generated on this path.
    pub async fn recover_run(
        &self,
        run_id: &str,
    ) -> Result<Option<DirectTerminalResult>, DirectTerminalError> {
        let run = run_bytes(run_id)?;
        let retained = crate::operation_store::retained_source(&self.pool, run)
            .await
            .map_err(DirectTerminalError::Sql)?;
        let binding = terminal_binding(&retained.facts, retained.witness.metadata())?;
        require_direct_owner(&self.pool, &retained.facts).await?;
        self.project_trace_receipts_best_effort(run_id).await;
        let Some(terminal) = self.read_receipt(&run, &binding).await? else {
            return Ok(None);
        };
        self.project_and_mark(&terminal).await?;
        Ok(Some(DirectTerminalResult {
            terminal,
            replayed: true,
        }))
    }

    async fn project_trace_receipts_best_effort(&self, run_id: &str) {
        if let Err(error) =
            crate::run_trace::project_pending_trace_receipts(&self.pool, run_id).await
        {
            eprintln!(
                "inngest-service: run {run_id}: leave pending trace receipt for recovery: {error}"
            );
        }
    }

    /// Bounded crash recovery for receipts whose SQLite projection or Valkey
    /// acknowledgement was interrupted. Each successful row is removed from
    /// the pending index only after the exact SQL payload has been rechecked.
    pub async fn recover_pending_page(&self, limit: usize) -> Result<usize, DirectTerminalError> {
        if !(1..=MAX_RECOVERY_PAGE).contains(&limit) {
            return Err(DirectTerminalError::Invalid(
                "direct terminal recovery page is outside its bound",
            ));
        }
        let mut connection = self.connection.clone();
        let keys = DirectTerminalKeys::new(&self.queue_keys);
        let rows: Vec<String> = redis_deadline(
            redis::cmd("ZRANGE")
                .arg(&keys.pending)
                .arg(0)
                .arg(limit as i64 - 1)
                .query_async(&mut connection),
        )
        .await?;
        let mut recovered = 0;
        for run in rows {
            if self.recover_run(&run).await?.is_some() {
                recovered += 1;
            }
        }
        Ok(recovered)
    }

    /// Test-only counterpart to the V1 production page. It probes each exact
    /// stored receipt as a versioned view, then dispatches through the existing
    /// V1 recovery path or the inactive V2 projection path. Production routing
    /// and the public pending page remain unchanged.
    #[cfg(test)]
    pub(crate) async fn recover_pending_page_for_test(
        &self,
        limit: usize,
    ) -> Result<usize, DirectTerminalError> {
        if !(1..=MAX_RECOVERY_PAGE).contains(&limit) {
            return Err(DirectTerminalError::Invalid(
                "direct terminal recovery page is outside its bound",
            ));
        }
        let keys = DirectTerminalKeys::new(&self.queue_keys);
        let mut connection = self.connection.clone();
        let rows: Vec<String> = redis_deadline(
            redis::cmd("ZRANGE")
                .arg(&keys.pending)
                .arg(0)
                .arg(limit as i64 - 1)
                .query_async(&mut connection),
        )
        .await?;
        let mut recovered = 0;
        for run_id in rows {
            let run = run_bytes(&run_id)?;
            let mut connection = self.connection.clone();
            let raw: Option<Vec<u8>> = redis_deadline(
                redis::cmd("HGET")
                    .arg(&keys.receipts)
                    .arg(&run_id)
                    .query_async(&mut connection),
            )
            .await?;
            let Some(raw) = raw else {
                continue;
            };
            let retained = Box::new(
                crate::operation_store::retained_source_for_pending_recovery_with_proofs_for_test(
                    &self.pool, run,
                )
                .await
                .map_err(DirectTerminalError::Sql)?,
            );
            let binding = terminal_binding(&retained.facts, retained.witness.metadata())?;
            let digest = crate::operation_store::terminal_store::digest(&raw);
            let receipt =
                TerminalPayloadView::from_bytes(&raw, &digest, &binding).map_err(|_| {
                    DirectTerminalError::Invalid("terminal receipt is not canonical or bound")
                })?;
            let recovered_run = match receipt.version() {
                1 => self.recover_run(&run_id).await?.is_some(),
                2 => {
                    self.recover_v2_pending_page_receipt_for_test(&receipt, &retained)
                        .await?;
                    true
                }
                _ => {
                    return Err(DirectTerminalError::Invalid(
                        "terminal receipt version is unsupported",
                    ));
                }
            };
            if recovered_run {
                recovered += 1;
            }
        }
        Ok(recovered)
    }

    async fn persist_receipt(
        &self,
        info: &RunInfo,
        item: &Item,
        proposed: &TerminalPayload,
        binding: &TerminalBinding,
    ) -> Result<(TerminalPayload, bool), DirectTerminalError> {
        let (stored, replayed, receipt_written) = self
            .persist_receipt_bytes(info, item, proposed.as_bytes())
            .await?;
        let stored = std::str::from_utf8(&stored)
            .map_err(|_| DirectTerminalError::Invalid("terminal receipt is not UTF-8"))?;
        let terminal = parse_terminal(stored, binding)?;
        if receipt_written
            && self
                .faults
                .take(DirectTerminalFaultPoint::AfterReceiptWrite)
        {
            return Err(DirectTerminalError::Injected(
                DirectTerminalFaultPoint::AfterReceiptWrite,
            ));
        }
        Ok((terminal, replayed))
    }

    /// The byte-level half of the direct receipt boundary is shared by the
    /// existing V1 path and the inactive test-only V2 path. Redis returns the
    /// stored bytes from the lease-fenced Lua write; callers parse those bytes
    /// with their exact terminal representation.
    async fn persist_receipt_bytes(
        &self,
        info: &RunInfo,
        item: &Item,
        proposed: &[u8],
    ) -> Result<(Vec<u8>, bool, bool), DirectTerminalError> {
        for _ in 0..2 {
            let Some(lease_id) = info.current_lease_id().await else {
                return Err(DirectTerminalError::LeaseLost);
            };
            let keys = DirectTerminalKeys::new(&self.queue_keys);
            let mut connection = self.connection.clone();
            let raw_len: usize = redis_deadline(
                redis::cmd("HSTRLEN")
                    .arg(&keys.queue_items)
                    .arg(&info.job_id)
                    .query_async(&mut connection),
            )
            .await?;
            if raw_len == 0 {
                return Err(DirectTerminalError::LeaseLost);
            }
            if raw_len > MAX_QUEUE_ITEM_BYTES {
                return Err(DirectTerminalError::Invalid(
                    "leased queue item exceeds its byte bound",
                ));
            }
            let raw: Option<Vec<u8>> = redis_deadline(
                redis::cmd("HGET")
                    .arg(&keys.queue_items)
                    .arg(&info.job_id)
                    .query_async(&mut connection),
            )
            .await?;
            let Some(raw) = raw else {
                return Err(DirectTerminalError::LeaseLost);
            };
            let raw_text = std::str::from_utf8(&raw)
                .map_err(|_| DirectTerminalError::Invalid("queue item is not UTF-8"))?;
            let queued: QueueItem = serde_json::from_slice(&raw)
                .map_err(|_| DirectTerminalError::Invalid("leased queue item is malformed"))?;
            verify_claim(info, item, &queued, &lease_id)?;
            if info.current_lease_id().await.as_deref() != Some(&lease_id) {
                continue;
            }
            let expiry = Ulid::from_string(&lease_id)
                .map_err(|_| DirectTerminalError::Invalid("queue lease ID is malformed"))?
                .timestamp_ms();
            let run = queued.data.identifier.run_id.as_str();
            let mut connection = self.connection.clone();
            let reply: (String, Option<Vec<u8>>) = redis_deadline(
                WRITE_RECEIPT
                    .key(&keys.queue_items)
                    .key(
                        self.queue_keys
                            .scavenger_index(&item.identifier.function_id),
                    )
                    .key(&keys.receipts)
                    .key(&keys.pending)
                    .arg(run)
                    .arg(&queued.id)
                    .arg(&lease_id)
                    .arg(&item.identifier.function_id)
                    .arg(&item.identifier.account_id)
                    .arg(&item.env_id)
                    .arg(expiry)
                    .arg(queued.generation_id)
                    .arg(proposed)
                    .arg(raw_text)
                    .arg(&item.identifier.app_id)
                    .invoke_async(&mut connection),
            )
            .await?;
            match reply.0.as_str() {
                "WRITTEN" | "ALREADY" => {
                    let stored = reply.1.ok_or(DirectTerminalError::Invalid(
                        "terminal receipt reply omitted bytes",
                    ))?;
                    let replayed = reply.0 == "ALREADY" || stored.as_slice() != proposed;
                    return Ok((stored, replayed, true));
                }
                "CONFLICT" => {
                    let stored = reply.1.ok_or(DirectTerminalError::Invalid(
                        "conflicting receipt omitted bytes",
                    ))?;
                    return Ok((stored, true, false));
                }
                "LOST" => {
                    if info.current_lease_id().await.as_deref() != Some(&lease_id) {
                        continue;
                    }
                    return Err(DirectTerminalError::LeaseLost);
                }
                "INVALID" => {
                    return Err(DirectTerminalError::Invalid(
                        "queue item failed the terminal lease fence",
                    ));
                }
                _ => {
                    return Err(DirectTerminalError::Invalid(
                        "unknown terminal receipt reply",
                    ));
                }
            }
        }
        Err(DirectTerminalError::LeaseLost)
    }

    async fn read_receipt(
        &self,
        run: &[u8; 16],
        binding: &TerminalBinding,
    ) -> Result<Option<TerminalPayload>, DirectTerminalError> {
        let run_id = crate::intake::ulid_string(run);
        let keys = DirectTerminalKeys::new(&self.queue_keys);
        let mut connection = self.connection.clone();
        let raw: Option<String> = redis_deadline(
            redis::cmd("HGET")
                .arg(&keys.receipts)
                .arg(&run_id)
                .query_async(&mut connection),
        )
        .await?;
        raw.map(|raw| parse_terminal(&raw, binding)).transpose()
    }

    #[cfg(test)]
    async fn persist_receipt_v2_for_test(
        &self,
        info: &RunInfo,
        item: &Item,
        proposed: &TerminalPayloadView,
        binding: &TerminalBinding,
    ) -> Result<(TerminalPayloadView, bool), DirectTerminalError> {
        if proposed.version() != 2 {
            return Err(DirectTerminalError::Invalid(
                "test terminal receipt is not compact V2",
            ));
        }
        parse_terminal_view(proposed.as_bytes(), proposed.digest(), binding)?;
        let (stored, replayed, receipt_written) = self
            .persist_receipt_bytes(info, item, proposed.as_bytes())
            .await?;
        let terminal = parse_terminal_view(
            &stored,
            &crate::operation_store::terminal_store::digest(&stored),
            binding,
        )?;
        if receipt_written
            && self
                .faults
                .take(DirectTerminalFaultPoint::AfterReceiptWrite)
        {
            return Err(DirectTerminalError::Injected(
                DirectTerminalFaultPoint::AfterReceiptWrite,
            ));
        }
        Ok((terminal, replayed))
    }

    #[cfg(test)]
    async fn read_receipt_v2_for_test(
        &self,
        run: &[u8; 16],
        binding: &TerminalBinding,
    ) -> Result<Option<TerminalPayloadView>, DirectTerminalError> {
        let run_id = crate::intake::ulid_string(run);
        let keys = DirectTerminalKeys::new(&self.queue_keys);
        let mut connection = self.connection.clone();
        let raw: Option<Vec<u8>> = redis_deadline(
            redis::cmd("HGET")
                .arg(&keys.receipts)
                .arg(&run_id)
                .query_async(&mut connection),
        )
        .await?;
        raw.map(|raw| {
            let digest = crate::operation_store::terminal_store::digest(&raw);
            parse_terminal_view(&raw, &digest, binding)
        })
        .transpose()
    }

    #[cfg(test)]
    pub(crate) async fn finish_v2_claimed_for_test(
        &self,
        info: &RunInfo,
        item: &Item,
        proposed: &TerminalPayloadView,
    ) -> Result<bool, DirectTerminalError> {
        let run = run_bytes(&item.identifier.run_id)?;
        let retained = crate::operation_store::retained_source(&self.pool, run)
            .await
            .map_err(DirectTerminalError::Sql)?;
        verify_item_source(item, &retained.source)?;
        let binding = terminal_binding(&retained.facts, retained.witness.metadata())?;
        require_direct_owner(&self.pool, &retained.facts).await?;
        let (terminal, replayed) = self
            .persist_receipt_v2_for_test(info, item, proposed, &binding)
            .await?;
        let prevalidated = if retained.internal.is_some() && retained.versioned.is_some() {
            Some(&retained)
        } else {
            None
        };
        self.project_and_mark_v2_for_test(&terminal, prevalidated)
            .await?;
        Ok(replayed)
    }

    /// Loads and validates the retained V2 source before SDK dispatch.
    /// Call before starting the queue consumer so the test completion deadline
    /// covers only the SDK response and lease-fenced terminal write.
    #[cfg(test)]
    pub(crate) async fn retain_versioned_v2_for_test(
        &self,
        facts: &crate::operation_store::SourceFacts,
    ) -> Result<crate::operation_store::RetainedSource, DirectTerminalError> {
        let mut connection = self
            .pool
            .acquire()
            .await
            .map_err(crate::operation_store::StoreError::from)
            .map_err(DirectTerminalError::Sql)?;
        let retained = crate::operation_store::retained_source_versioned_v2_for_test_in(
            &mut connection,
            facts,
        )
        .await
        .map_err(DirectTerminalError::Sql)?;
        drop(connection);
        require_direct_owner(&self.pool, &retained.facts).await?;
        Ok(retained)
    }

    /// Finalizes one completed versioned child after its SDK response has
    /// already been handled. Its exact source was retained before SDK dispatch;
    /// defers come from direct run state, the receipt is fenced by
    /// the live queue lease, and V2 projection runs after receipt persistence.
    #[cfg(test)]
    pub(crate) async fn finish_versioned_v2_claimed_for_test(
        &self,
        info: &RunInfo,
        item: &Item,
        retained: &crate::operation_store::RetainedSource,
        output: TerminalOutputV1,
        history_result: Option<TerminalHistoryResultV1>,
    ) -> Result<TerminalPayloadView, DirectTerminalError> {
        verify_item_source(item, &retained.source)?;
        let binding = terminal_binding(&retained.facts, retained.witness.metadata())?;
        require_direct_owner(&self.pool, &retained.facts).await?;

        let now = self.identity.now_ms().ok_or(DirectTerminalError::Invalid(
            "terminal clock is unavailable",
        ))?;
        let finished_at = format!(
            "{}Z",
            crate::intake::sqlite_timestamp(now).replace(' ', "T")
        );
        let run_state = native_step_state::run_state::RunStateStore::new_direct(
            self.connection.clone(),
            self.state_keys.clone(),
        );
        let defers = tokio::time::timeout(
            REDIS_DEADLINE,
            run_state.load_defers(&item.identifier.function_id, &item.identifier.run_id),
        )
        .await
        .map_err(|_| DirectTerminalError::RedisDeadline)?
        .map_err(|_| DirectTerminalError::Invalid("persisted terminal defers could not be read"))?;
        let deferred_events = build_deferred_events(&retained.source, &defers, now, 0)
            .into_iter()
            .map(|event| CompactDeferredEventV2 {
                external_id: event.external_id,
                internal_id: event.internal_id,
                publication_json: event.publication_json,
                delivery_event_json: event.delivery_event_json,
                sql_data_json: event.sql_data_json,
                sql_user_json: event.sql_user_json,
            })
            .collect();
        let group_id = uuid::Uuid::parse_str(&item.group_id)
            .ok()
            .map(|group| group.to_string());
        let proposed = TerminalPayloadView::new_compact_v2(
            &binding,
            CompactTerminalInputV2 {
                status: TerminalStatus::Completed,
                finished_at_ms: now,
                finished_at,
                output,
                error_json: None,
                lifecycle_ids: Vec::new(),
                deferred_events,
                attempt: item.attempt,
                group_id,
                history_result,
            },
        )
        .map_err(|_| DirectTerminalError::Invalid("compact V2 terminal failed validation"))?;
        let (terminal, _) = self
            .persist_receipt_v2_for_test(info, item, &proposed, &binding)
            .await?;
        self.project_and_mark_v2_for_test(&terminal, Some(retained))
            .await?;
        Ok(terminal)
    }

    #[cfg(test)]
    pub(crate) async fn recover_v2_run_for_test(
        &self,
        run_id: &str,
    ) -> Result<Option<TerminalPayloadView>, DirectTerminalError> {
        let run = run_bytes(run_id)?;
        let retained = Box::new(
            crate::operation_store::retained_source_for_pending_recovery_with_proofs_for_test(
                &self.pool, run,
            )
            .await
            .map_err(DirectTerminalError::Sql)?,
        );
        let binding = terminal_binding(&retained.facts, retained.witness.metadata())?;
        require_direct_owner(&self.pool, &retained.facts).await?;
        let Some(terminal) = self.read_receipt_v2_for_test(&run, &binding).await? else {
            return Ok(None);
        };
        let prevalidated = if retained.internal.is_some() && retained.versioned.is_some() {
            Some(retained.as_ref())
        } else {
            None
        };
        self.project_and_mark_v2_for_test(&terminal, prevalidated)
            .await?;
        Ok(Some(terminal))
    }

    /// Complete the exact SQL proof before the page acknowledges this decoded
    /// V2 receipt. The page has already checked its retained source binding.
    #[cfg(test)]
    async fn recover_v2_pending_page_receipt_for_test(
        &self,
        terminal: &TerminalPayloadView,
        retained: &crate::operation_store::RetainedSource,
    ) -> Result<(), DirectTerminalError> {
        let run_id = crate::intake::ulid_string(&terminal.source().run_id);
        self.project_trace_receipts_best_effort(&run_id).await;
        tokio::time::timeout(
            SQL_DEADLINE,
            Box::pin(
                crate::operation_store::terminal_store::project_direct_v2_for_test(
                    &self.pool,
                    terminal,
                    (retained.internal.is_some() && retained.versioned.is_some())
                        .then_some(retained),
                ),
            ),
        )
        .await
        .map_err(|_| DirectTerminalError::SqlDeadline)?
        .map_err(DirectTerminalError::Sql)?;
        self.mark_v2_projected_for_test(terminal).await
    }

    #[cfg(test)]
    async fn project_and_mark_v2_for_test(
        &self,
        terminal: &TerminalPayloadView,
        prevalidated: Option<&crate::operation_store::RetainedSource>,
    ) -> Result<(), DirectTerminalError> {
        tokio::time::timeout(
            SQL_DEADLINE,
            Box::pin(
                crate::operation_store::terminal_store::project_direct_v2_for_test(
                    &self.pool,
                    terminal,
                    prevalidated,
                ),
            ),
        )
        .await
        .map_err(|_| DirectTerminalError::SqlDeadline)?
        .map_err(DirectTerminalError::Sql)?;
        if self
            .faults
            .take(DirectTerminalFaultPoint::AfterSqlProjection)
        {
            return Err(DirectTerminalError::Injected(
                DirectTerminalFaultPoint::AfterSqlProjection,
            ));
        }
        self.mark_v2_projected_for_test(terminal).await
    }

    #[cfg(test)]
    async fn mark_v2_projected_for_test(
        &self,
        terminal: &TerminalPayloadView,
    ) -> Result<(), DirectTerminalError> {
        let run_id = crate::intake::ulid_string(&terminal.source().run_id);
        let keys = DirectTerminalKeys::new(&self.queue_keys);
        let mut connection = self.connection.clone();
        let marked: String = redis_deadline(
            MARK_PROJECTED
                .key(&keys.receipts)
                .key(&keys.projected)
                .key(&keys.pending)
                .arg(&run_id)
                .arg(terminal.as_bytes())
                .arg(terminal.digest())
                .invoke_async(&mut connection),
        )
        .await?;
        if marked != "MARKED" {
            return Err(DirectTerminalError::Invalid(
                "terminal SQL projection acknowledgement did not match receipt",
            ));
        }
        Ok(())
    }

    async fn project_and_mark(
        &self,
        terminal: &TerminalPayload,
    ) -> Result<(), DirectTerminalError> {
        let confirmed = tokio::time::timeout(
            SQL_DEADLINE,
            crate::operation_store::terminal_store::project_direct(&self.pool, terminal),
        )
        .await
        .map_err(|_| DirectTerminalError::SqlDeadline)?
        .map_err(DirectTerminalError::Sql)?;
        if confirmed.terminal().as_bytes() != terminal.as_bytes() {
            return Err(DirectTerminalError::Invalid(
                "SQL terminal projection changed receipt bytes",
            ));
        }
        if self
            .faults
            .take(DirectTerminalFaultPoint::AfterSqlProjection)
        {
            return Err(DirectTerminalError::Injected(
                DirectTerminalFaultPoint::AfterSqlProjection,
            ));
        }
        let run_id = crate::intake::ulid_string(&terminal.payload().source.run_id);
        let keys = DirectTerminalKeys::new(&self.queue_keys);
        let mut connection = self.connection.clone();
        let marked: String = redis_deadline(
            MARK_PROJECTED
                .key(&keys.receipts)
                .key(&keys.projected)
                .key(&keys.pending)
                .arg(&run_id)
                .arg(terminal.as_bytes())
                .arg(terminal.digest())
                .invoke_async(&mut connection),
        )
        .await?;
        if marked != "MARKED" {
            return Err(DirectTerminalError::Invalid(
                "terminal SQL projection acknowledgement did not match receipt",
            ));
        }
        Ok(())
    }
}

struct DirectTerminalKeys {
    queue_items: String,
    receipts: String,
    projected: String,
    pending: String,
}

impl DirectTerminalKeys {
    fn new(queue: &QueueKeys) -> Self {
        Self {
            queue_items: format!("{{{}}}:queue:item", queue.prefix),
            receipts: format!("{{{}}}:direct:terminal:receipts", queue.prefix),
            projected: format!("{{{}}}:direct:terminal:projected", queue.prefix),
            pending: format!("{{{}}}:direct:terminal:pending", queue.prefix),
        }
    }
}

async fn require_direct_owner(
    pool: &SqlitePool,
    facts: &native_step_state::operation::SourceFacts,
) -> Result<(), DirectTerminalError> {
    let outbox_id = match &facts.authority {
        native_step_state::operation::SourceAuthority::Schedule { outbox_id } => *outbox_id,
        _ => {
            return Err(DirectTerminalError::Invalid(
                "terminal source has no schedule owner",
            ));
        }
    };
    let run_id = crate::intake::ulid_string(&facts.run_id);
    let owner: Option<String> = sqlx::query_scalar(
        "SELECT owner FROM native_run_owners WHERE run_id = ? AND outbox_id = ?",
    )
    .bind(run_id)
    .bind(outbox_id)
    .fetch_optional(pool)
    .await
    .map_err(crate::operation_store::StoreError::from)
    .map_err(DirectTerminalError::Sql)?;
    if owner.as_deref() != Some("direct") {
        return Err(DirectTerminalError::Invalid(
            "run does not have direct terminal ownership",
        ));
    }
    Ok(())
}

fn verify_claim(
    info: &RunInfo,
    item: &Item,
    queued: &QueueItem,
    lease_id: &str,
) -> Result<(), DirectTerminalError> {
    let same_data = matches!(
        (serde_json::to_value(&queued.data), serde_json::to_value(item)),
        (Ok(stored), Ok(expected)) if stored == expected
    );
    if queued.id != info.job_id
        || queued.generation_id != info.generation_id
        || queued.lease_id.as_deref() != Some(lease_id)
        || !same_data
        || !matches!(
            item.kind.as_str(),
            KIND_START | KIND_EDGE | KIND_EDGE_ERROR | KIND_SLEEP | KIND_PAUSE
        )
        || item.identifier.run_id.is_empty()
        || item.identifier.function_id.is_empty()
        || item.identifier.account_id.is_empty()
        || item.env_id != item.identifier.env_id
    {
        return Err(DirectTerminalError::LeaseLost);
    }
    Ok(())
}

fn verify_item_source(
    item: &Item,
    source: &native_step_state::schedule::ScheduleSource,
) -> Result<(), DirectTerminalError> {
    if item.identifier.run_id != source.identity().run_id
        || item.identifier.function_id != source.identity().function_id
        || item.identifier.function_version != i64::from(source.function().version)
        || item.identifier.account_id != source.identity().account_id
        || item.identifier.env_id != source.identity().env_id
        || item.identifier.app_id != source.identity().app_id
        || item.env_id != source.identity().env_id
    {
        return Err(DirectTerminalError::Invalid(
            "queue item does not match retained function source",
        ));
    }
    Ok(())
}

fn verify_schedule_binding(
    claim: &crate::schedule_store::Claim,
    source: &native_step_state::schedule::ScheduleSource,
    witness: &PreparedScheduleV1,
    retained: &crate::operation_store::RetainedSource,
) -> Result<(), DirectTerminalError> {
    let source_bytes = source
        .to_bytes()
        .map_err(|_| DirectTerminalError::Invalid("unstarted source is invalid"))?;
    let source_outbox_id = match retained.facts.authority {
        native_step_state::operation::SourceAuthority::Schedule { outbox_id } => outbox_id,
        _ => {
            return Err(DirectTerminalError::Invalid(
                "unstarted cancellation source has no schedule outbox",
            ));
        }
    };
    let claim_witness = claim.prepared.as_ref().ok_or(DirectTerminalError::Invalid(
        "unstarted cancellation claim has no prepared witness",
    ))?;
    if source_bytes.as_slice() != claim.source_payload.as_bytes()
        || source_bytes.as_slice()
            != retained
                .source
                .to_bytes()
                .map_err(|_| DirectTerminalError::Invalid("retained unstarted source is invalid"))?
        || claim.run_id != source.identity().run_id
        || claim.account_id != source.identity().account_id
        || claim.workspace_id != source.identity().env_id
        || source_outbox_id != claim.id
        || claim_witness.payload().as_bytes() != witness.as_bytes()
        || claim_witness.sha256() != witness.digest()
        || retained.witness.as_bytes() != witness.as_bytes()
        || retained.witness.digest() != witness.digest()
        || witness.run_id() != claim.run_id
        || witness.source_digest() != format!("{:x}", sha2::Sha256::digest(&source_bytes))
    {
        return Err(DirectTerminalError::Invalid(
            "unstarted cancellation source or witness binding changed",
        ));
    }
    Ok(())
}

fn witness_identifier(witness: &PreparedScheduleV1) -> Result<Identifier, DirectTerminalError> {
    let raw = witness
        .metadata()
        .get("id")
        .ok_or(DirectTerminalError::Invalid(
            "unstarted witness has no run identifier",
        ))?;
    serde_json::from_str(raw)
        .map_err(|_| DirectTerminalError::Invalid("unstarted witness identifier is invalid"))
}

fn terminal_binding(
    facts: &crate::operation_store::SourceFacts,
    metadata: &std::collections::BTreeMap<String, String>,
) -> Result<TerminalBinding, DirectTerminalError> {
    let metadata_identifier = metadata
        .get("id")
        .ok_or(DirectTerminalError::Invalid(
            "schedule witness has no identifier",
        ))?
        .clone();
    TerminalBinding::from_data(facts.clone(), metadata_identifier)
        .map_err(|_| DirectTerminalError::Invalid("retained terminal binding is invalid"))
}

#[cfg(test)]
fn parse_terminal_view(
    raw: &[u8],
    digest: &str,
    binding: &TerminalBinding,
) -> Result<TerminalPayloadView, DirectTerminalError> {
    if raw.len() > native_step_state::terminal::MAX_TERMINAL_BYTES {
        return Err(DirectTerminalError::Invalid(
            "terminal receipt exceeds its bound",
        ));
    }
    let terminal = TerminalPayloadView::from_bytes(raw, digest, binding)
        .map_err(|_| DirectTerminalError::Invalid("terminal receipt is not canonical or bound"))?;
    if terminal.version() != 2 {
        return Err(DirectTerminalError::Invalid(
            "terminal receipt is not compact V2",
        ));
    }
    Ok(terminal)
}

fn parse_terminal(
    raw: &str,
    binding: &TerminalBinding,
) -> Result<TerminalPayload, DirectTerminalError> {
    if raw.len() > native_step_state::terminal::MAX_TERMINAL_BYTES {
        return Err(DirectTerminalError::Invalid(
            "terminal receipt exceeds its bound",
        ));
    }
    let digest = crate::operation_store::terminal_store::digest(raw.as_bytes());
    TerminalPayload::from_bytes(raw.as_bytes(), &digest, binding)
        .map_err(|_| DirectTerminalError::Invalid("terminal receipt is not canonical or bound"))
}

fn build_terminal(
    binding: &TerminalBinding,
    source: &native_step_state::schedule::ScheduleSource,
    end: DirectTerminalEnd,
    identity: &dyn DirectTerminalIdentitySource,
    item: Option<&Item>,
    defers: &BTreeMap<String, native_step_state::run_state::DeferredRun>,
) -> Result<TerminalPayload, DirectTerminalError> {
    let now = identity.now_ms().ok_or(DirectTerminalError::Invalid(
        "terminal clock is unavailable",
    ))?;
    let finished_at = format!(
        "{}Z",
        crate::intake::sqlite_timestamp(now).replace(' ', "T")
    );
    let status = match &end {
        DirectTerminalEnd::Completed(_) | DirectTerminalEnd::CompletedWithHistory { .. } => {
            TerminalStatus::Completed
        }
        DirectTerminalEnd::Failed { .. } => TerminalStatus::Failed,
        DirectTerminalEnd::Cancelled => TerminalStatus::Cancelled,
    };
    let event = source
        .event()
        .map_err(|_| DirectTerminalError::Invalid("retained terminal event is invalid"))?;
    let pinned_ids = if matches!(
        event.name.as_str(),
        "inngest/function.finished" | "inngest/function.failed"
    ) {
        Vec::new()
    } else {
        let make_id = || {
            identity
                .random_ulid(now)
                .map(|bytes| crate::intake::ulid_string(&bytes))
                .ok_or(DirectTerminalError::Invalid(
                    "terminal event ID generation failed",
                ))
        };
        let mut ids = vec![PinnedEventIdentityV1 {
            external_id: make_id()?,
            internal_id: make_id()?,
        }];
        if status != TerminalStatus::Completed {
            ids.push(PinnedEventIdentityV1 {
                external_id: source.identity().run_id.clone(),
                internal_id: make_id()?,
            });
        }
        ids
    };
    let (output, error_json, history_result) = match end {
        DirectTerminalEnd::Completed(output) => (output, None, None),
        DirectTerminalEnd::CompletedWithHistory {
            output,
            history_result,
        } => (output, None, Some(history_result)),
        DirectTerminalEnd::Failed { output, error_json } => (output, Some(error_json), None),
        DirectTerminalEnd::Cancelled => (TerminalOutputV1::Absent, None, None),
    };
    let (attempt, group_id) = if status == TerminalStatus::Cancelled {
        let bytes = identity
            .random_ulid(now)
            .ok_or(DirectTerminalError::Invalid(
                "terminal group ID generation failed",
            ))?;
        (0, Some(uuid::Uuid::from_bytes(bytes).to_string()))
    } else {
        let item = item.ok_or(DirectTerminalError::Invalid(
            "non-cancelled terminal has no leased queue item",
        ))?;
        (
            item.attempt,
            uuid::Uuid::parse_str(&item.group_id)
                .ok()
                .map(|group| group.to_string()),
        )
    };
    // Keep ownership explicit: the IDs are copied into the terminal value once,
    // before the queue-slot receipt makes them durable.
    let input = TerminalInputV1 {
        status,
        finished_at_ms: now,
        finished_at,
        output,
        error_json,
        pinned_ids,
        attempt,
        group_id,
        history_result,
    };
    let first_deferred_index = if matches!(
        event.name.as_str(),
        "inngest/function.finished" | "inngest/function.failed"
    ) {
        0
    } else if status == TerminalStatus::Completed {
        1
    } else {
        2
    };
    let deferred_events = build_deferred_events(source, defers, now, first_deferred_index);
    TerminalPayload::new_with_deferred_events(binding, input, deferred_events)
        .map_err(|_| DirectTerminalError::Invalid("terminal payload failed validation"))
}

fn build_deferred_events(
    source: &native_step_state::schedule::ScheduleSource,
    defers: &BTreeMap<String, native_step_state::run_state::DeferredRun>,
    now_ms: i64,
    first_generated_index: usize,
) -> Vec<GeneratedEventV1> {
    let mut generated = Vec::new();
    for (hashed_id, defer) in defers {
        if defer.schedule_status != native_step_state::run_state::DeferStatus::AfterRun {
            continue;
        }
        let Some(mut data) = deferred_input(defer.input.as_deref()) else {
            eprintln!(
                "inngest-service: run {}: invalid deferred input for {}",
                source.identity().run_id,
                hashed_id
            );
            continue;
        };
        if defer.fn_slug.is_empty() || defer.fn_slug.len() > 1024 {
            eprintln!(
                "inngest-service: run {}: invalid deferred function slug for {}",
                source.identity().run_id,
                hashed_id
            );
            continue;
        }
        let sessions = match resolve_deferred_sessions(defer.meta.as_deref()) {
            Ok(sessions) => sessions,
            Err(reason) => {
                eprintln!(
                    "inngest-service: run {}: invalid deferred metadata for {}: {}",
                    source.identity().run_id,
                    hashed_id,
                    reason
                );
                continue;
            }
        };
        let event_id = match crate::run_trace::defer_event_id(&source.identity().run_id, hashed_id)
        {
            Ok(event_id) => event_id,
            Err(error) => {
                eprintln!(
                    "inngest-service: run {}: invalid deferred event identity for {}: {}",
                    source.identity().run_id,
                    hashed_id,
                    error
                );
                continue;
            }
        };
        let internal_id =
            match crate::run_trace::defer_internal_event_id(&source.identity().run_id, hashed_id) {
                Ok(internal_id) => internal_id,
                Err(error) => {
                    eprintln!(
                        "inngest-service: run {}: invalid deferred internal identity for {}: {}",
                        source.identity().run_id,
                        hashed_id,
                        error
                    );
                    continue;
                }
            };
        let span_id = crate::run_trace::defer_span_id(&source.identity().run_id, hashed_id);
        let trace_id = crate::run_trace::trace_id(&source.identity().run_id);
        let root_span_id = crate::run_trace::root_span_id(&source.identity().run_id);
        data.insert(
            "_inngest".to_owned(),
            serde_json::json!({
                "fn_slug": defer.fn_slug,
                "parent_app_id": source.identity().app_id,
                "parent_defer_span": {
                    "tp": format!("00-{trace_id}-{span_id}-00"),
                    "dsid": span_id,
                    "dstp": format!("00-{trace_id}-{root_span_id}-00")
                },
                "parent_fn_id": source.identity().function_id,
                "parent_fn_slug": source.function().slug,
                "parent_run_id": source.identity().run_id
            }),
        );
        let mut data = serde_json::Value::Object(data);
        crate::intake::normalize_go_numbers(&mut data);
        let Ok(sql_data_json) = native_step_state::go_json::go_json(&data) else {
            continue;
        };
        let mut event = format!(
            "{{\"id\":{},\"name\":\"inngest/deferred.schedule\",\"data\":{},\"ts\":{}",
            serde_json::to_string(&event_id).expect("ULID is JSON-safe"),
            sql_data_json,
            now_ms,
        );
        let meta = sessions.map(|sessions| serde_json::json!({ "sessions": sessions }));
        if let Some(meta) = meta
            && let Ok(meta_json) = native_step_state::go_json::go_json(&meta)
        {
            event.push_str(&format!(",\"meta\":{meta_json}"));
        }
        event.push('}');
        let publication_json = format!(
            "{{\"internal_id\":{},\"account_id\":\"00000000-0000-0000-0000-000000000000\",\"workspace_id\":\"00000000-0000-0000-0000-000000000000\",\"event\":{event}}}",
            serde_json::to_string(&internal_id).expect("ULID is JSON-safe")
        );
        let generated_index = first_generated_index.saturating_add(generated.len());
        let Ok(generated_index) = u8::try_from(generated_index) else {
            eprintln!(
                "inngest-service: run {}: too many generated defer events",
                source.identity().run_id
            );
            break;
        };
        generated.push(GeneratedEventV1 {
            generated_index,
            external_id: event_id,
            internal_id,
            publication_json,
            delivery_event_json: event,
            sql_data_json,
            sql_user_json: "null".into(),
        });
    }
    generated
}

fn deferred_input(raw: Option<&[u8]>) -> Option<serde_json::Map<String, serde_json::Value>> {
    match raw {
        None | Some(b"") => Some(serde_json::Map::new()),
        Some(raw) => match serde_json::from_slice::<serde_json::Value>(raw).ok()? {
            serde_json::Value::Null => Some(serde_json::Map::new()),
            serde_json::Value::Object(data) => Some(data),
            _ => None,
        },
    }
}

fn resolve_deferred_sessions(
    raw: Option<&[u8]>,
) -> Result<Option<serde_json::Value>, &'static str> {
    let Some(raw) = raw.map(|bytes| bytes.trim_ascii()) else {
        return Ok(None);
    };
    if raw.is_empty() || raw == b"null" {
        return Ok(None);
    }
    let metadata: serde_json::Value = serde_json::from_slice(raw).map_err(|_| "invalid JSON")?;
    let metadata = metadata.as_object().ok_or("metadata is not an object")?;
    let mut propagated = BTreeMap::<String, String>::new();
    if let Some(layer) = metadata.get("propagated_sessions")
        && !layer.is_null()
    {
        let layer = layer
            .as_object()
            .ok_or("propagated sessions are not an object")?;
        for (key, value) in layer {
            let value = match value {
                serde_json::Value::String(value) => value.clone(),
                serde_json::Value::Number(value) => value.to_string(),
                _ => return Err("propagated session ID is not a string or number"),
            };
            propagated.insert(key.clone(), value);
        }
    }
    let mut manual = BTreeMap::<String, String>::new();
    let mut tombstones = Vec::new();
    let mut clear_propagated = false;
    if let Some(layer) = metadata.get("sessions") {
        if layer.is_null() {
            clear_propagated = true;
        } else {
            let layer = layer
                .as_object()
                .ok_or("manual sessions are not an object")?;
            for (key, value) in layer {
                match value {
                    serde_json::Value::Null => tombstones.push(key.clone()),
                    serde_json::Value::String(value) => {
                        manual.insert(key.clone(), value.clone());
                    }
                    serde_json::Value::Number(value) => {
                        manual.insert(key.clone(), value.to_string());
                    }
                    _ => return Err("manual session ID is not a string or number"),
                }
            }
        }
    }
    if clear_propagated {
        propagated.clear();
    } else {
        for key in tombstones {
            propagated.remove(&key);
        }
    }
    for (key, value) in propagated {
        if manual.len() >= 5 || manual.contains_key(&key) {
            continue;
        }
        manual.insert(key, value);
        if manual.len() >= 5 {
            break;
        }
    }
    if manual.len() > 5
        || manual.iter().any(|(key, value)| {
            key.is_empty() || key.len() > 128 || value.is_empty() || value.len() > 512
        })
    {
        return Err("resolved sessions exceed Go limits");
    }
    if manual.is_empty() {
        Ok(None)
    } else {
        Ok(Some(serde_json::Value::Object(
            manual
                .into_iter()
                .map(|(key, value)| (key, serde_json::Value::String(value)))
                .collect(),
        )))
    }
}

fn run_bytes(run_id: &str) -> Result<[u8; 16], DirectTerminalError> {
    let id = Ulid::from_string(run_id)
        .map_err(|_| DirectTerminalError::Invalid("terminal run ID is malformed"))?;
    Ok(id.to_bytes())
}

async fn redis_deadline<T>(
    operation: impl std::future::Future<Output = redis::RedisResult<T>>,
) -> Result<T, DirectTerminalError> {
    tokio::time::timeout(REDIS_DEADLINE, operation)
        .await
        .map_err(|_| DirectTerminalError::RedisDeadline)?
        .map_err(DirectTerminalError::Redis)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        event_delivery::test_support::Fixture,
        pause::{NewCancellations, create_cancellations},
        schedule_store::{PreparedWitness, claim_next_direct},
    };
    use native_step_state::{
        pause_store::PauseKeys,
        queue_consumer::{ConsumerOptions, RunError, consume},
        queue_item::{QueueItem, hash_id},
        queue_store::{QueueKeys, QueueStore},
        run_state::{CreateState, DeferStatus, DeferredRun, RunStateKeys, RunStateStore},
        schedule::{
            PreparedScheduleV1, ScheduleBatch, ScheduleBatchEvent, ScheduleEvent, ScheduleSource,
            VersionedPreparedScheduleV1, VersionedScheduleSource, prepare_source,
        },
        terminal::{
            CompactTerminalInputV2, PinnedEventIdentityV1, ProjectionEventV1,
            TerminalGeneratedEventView,
        },
    };
    use serde_json::json;
    use tokio::sync::oneshot;

    async fn direct_v2_fixture() -> (
        Fixture,
        native_step_state::schedule::ScheduleSource,
        native_step_state::schedule::PreparedScheduleV1,
        TerminalPayloadView,
        Vec<TerminalGeneratedEventView>,
        String,
        String,
        String,
    ) {
        direct_v2_fixture_with_input_count(1).await
    }

    async fn direct_v2_fixture_with_input_count(
        input_count: usize,
    ) -> (
        Fixture,
        native_step_state::schedule::ScheduleSource,
        native_step_state::schedule::PreparedScheduleV1,
        TerminalPayloadView,
        Vec<TerminalGeneratedEventView>,
        String,
        String,
        String,
    ) {
        assert!((1..=129).contains(&input_count));
        let mut fixture = if input_count > 1 {
            Fixture::new_persistent().await
        } else {
            Fixture::new().await
        };
        crate::compact_terminal_evidence::apply_v32_test_migration(&fixture.pool).await;
        let source_payload: String =
            sqlx::query_scalar("SELECT payload FROM native_outbox WHERE dedupe_key = ?")
                .bind(format!("schedule:{}", fixture.run_id))
                .fetch_one(&fixture.pool)
                .await
                .unwrap();
        let mut source = ScheduleSource::from_bytes(source_payload.as_bytes()).unwrap();
        if input_count > 1 {
            let ScheduleSource::PublicV1(mut schedule) = source else {
                panic!("the wide direct V2 fixture starts from a public schedule");
            };
            let make_input = |index: usize| ScheduleEvent {
                id: format!("direct-input-{index}"),
                name: native_step_state::schedule::INVOKE_EVENT_NAME.into(),
                data: json!({
                    "_inngest": { "correlation_id": format!("direct-correlation-{index}") },
                    "ordinal": index
                }),
                ts: fixture.now_ms,
                v: None,
                user: json!({}),
                meta: None,
            };
            let wide_run_id = Ulid::from_parts(fixture.now_ms as u64, 8_000).to_string();
            let wide_internal_event_id = Ulid::from_parts(fixture.now_ms as u64, 8_001).to_string();
            schedule.identity.run_id = wide_run_id.clone();
            schedule.internal_event_id = wide_internal_event_id.clone();
            schedule.event = make_input(0);
            schedule.batch = Some(ScheduleBatch {
                id: Ulid::from_parts(fixture.now_ms as u64, 900).to_string(),
                events: (1..input_count)
                    .map(|index| ScheduleBatchEvent {
                        internal_event_id: Ulid::from_parts(
                            fixture.now_ms as u64,
                            1_000 + index as u128,
                        )
                        .to_string(),
                        event: make_input(index),
                    })
                    .collect(),
            });
            source = ScheduleSource::PublicV1(schedule);
            let bytes = source.to_bytes().unwrap();
            let payload = String::from_utf8(bytes).unwrap();
            let wide_run = run_bytes(&wide_run_id).unwrap();
            let wide_internal_event_bytes = Ulid::from_string(&wide_internal_event_id)
                .unwrap()
                .to_bytes();
            let wide_outbox_id = sqlx::query(
                "INSERT INTO native_outbox(account_id,workspace_id,dedupe_key,kind,payload)
                 VALUES(?,?,?,'schedule_run',?)",
            )
            .bind(&source.identity().account_id)
            .bind(&source.identity().env_id)
            .bind(format!("schedule:{wide_run_id}"))
            .bind(payload)
            .execute(&fixture.pool)
            .await
            .unwrap()
            .last_insert_rowid();
            sqlx::query("UPDATE native_run_owners SET owner='direct' WHERE outbox_id=?")
                .bind(wide_outbox_id)
                .execute(&fixture.pool)
                .await
                .unwrap();
            let wide_batch_id = Ulid::from_string(source.batch_id().unwrap())
                .unwrap()
                .to_bytes();
            sqlx::query(
                "INSERT INTO function_runs
                   (run_id,function_id,function_version,trigger_type,event_id,batch_id,workspace_id)
                 VALUES(?,?,1,'event',?,?,?)",
            )
            .bind(wide_run.as_slice())
            .bind(&source.identity().function_id)
            .bind(wide_internal_event_bytes.as_slice())
            .bind(wide_batch_id.as_slice())
            .bind(&source.identity().env_id)
            .execute(&fixture.pool)
            .await
            .unwrap();
            sqlx::query(
                "INSERT INTO native_run_status(run_id,function_id,event_internal_id,status)
                 VALUES(?,?,?,'queued')",
            )
            .bind(wide_run.as_slice())
            .bind(&source.identity().function_id)
            .bind(wide_internal_event_bytes.as_slice())
            .execute(&fixture.pool)
            .await
            .unwrap();
            fixture.run_id = wide_run_id;
            fixture.event_internal_id = wide_internal_event_bytes;
        }
        let witness = prepare_source(&source, fixture.now_ms).unwrap();
        let saved_witness =
            PreparedWitness::new(String::from_utf8(witness.as_bytes().to_vec()).unwrap());
        sqlx::query(
            "UPDATE native_outbox SET prepared_payload = ?, prepared_sha256 = ?
             WHERE dedupe_key = ?",
        )
        .bind(saved_witness.payload())
        .bind(saved_witness.sha256())
        .bind(format!("schedule:{}", fixture.run_id))
        .execute(&fixture.pool)
        .await
        .unwrap();

        let input_events = match &source {
            ScheduleSource::PublicV1(schedule) => {
                let mut events = vec![(schedule.internal_event_id.clone(), schedule.event.clone())];
                if let Some(batch) = &schedule.batch {
                    events.extend(
                        batch
                            .events
                            .iter()
                            .map(|event| (event.internal_event_id.clone(), event.event.clone())),
                    );
                }
                events
            }
            _ => vec![(
                source.internal_event_id().to_owned(),
                source.event().unwrap(),
            )],
        };
        assert_eq!(input_events.len(), input_count);
        for (internal_event_id, event) in &input_events {
            let internal_event_id = Ulid::from_string(internal_event_id).unwrap().to_bytes();
            sqlx::query(
                "INSERT INTO events(internal_id,event_id,event_name,event_data,event_user,event_v,event_ts,received_at)
                 VALUES(?,?,?,?,?,?,?,?)",
            )
            .bind(internal_event_id.as_slice())
            .bind(&event.id)
            .bind(&event.name)
            .bind(native_step_state::go_json::go_json(&event.data).unwrap())
            .bind(native_step_state::go_json::go_json(&event.user).unwrap())
            .bind(&event.v)
            .bind(crate::intake::sqlite_timestamp(event.ts))
            .bind(crate::intake::sqlite_timestamp(source.received_at_ms()))
            .execute(&fixture.pool)
            .await
            .unwrap();
        }

        let retained = crate::operation_store::retained_source(
            &fixture.pool,
            Ulid::from_string(&fixture.run_id).unwrap().to_bytes(),
        )
        .await
        .unwrap();
        let binding = terminal_binding(&retained.facts, retained.witness.metadata()).unwrap();
        let finished_at_ms = fixture.now_ms + 1;
        let finished_at = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(finished_at_ms)
            .unwrap()
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let lifecycle_ids = (0..input_count * 2)
            .map(|index| PinnedEventIdentityV1 {
                external_id: if index % 2 == 1 {
                    source.identity().run_id.clone()
                } else {
                    Ulid::from_parts(finished_at_ms as u64, 700 + index as u128).to_string()
                },
                internal_id: Ulid::from_parts(finished_at_ms as u64, 701 + index as u128 * 2)
                    .to_string(),
            })
            .collect();
        let terminal = TerminalPayloadView::new_compact_v2(
            &binding,
            CompactTerminalInputV2 {
                status: TerminalStatus::Failed,
                finished_at_ms,
                finished_at,
                output: TerminalOutputV1::RawJson("null".into()),
                error_json: None,
                lifecycle_ids,
                deferred_events: vec![],
                attempt: 0,
                group_id: None,
                history_result: None,
            },
        )
        .unwrap();
        let generated = (0..terminal.generated_count())
            .map(|index| terminal.generated_at(index as u16).unwrap().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(generated.len(), input_count * 2);

        let skip_app = "00000000-0000-4000-c000-000000000041";
        let skip_function = "11111111-1111-4111-a111-111111111141";
        let dedup_app = "00000000-0000-4000-c000-000000000042";
        let dedup_function = "22222222-2222-4222-a222-222222222242";
        let child_app = "00000000-0000-4000-c000-000000000043";
        let child_function = "33333333-3333-4333-a333-333333333343";
        let registrations = if input_count > 1 {
            vec![(
                child_app,
                child_function,
                "direct-v2-child",
                "inngest/function.finished",
            )]
        } else {
            vec![
                (skip_app, skip_function, "direct-v2-skip", "orders/*"),
                (
                    dedup_app,
                    dedup_function,
                    "direct-v2-dedup",
                    "inngest/function.finished",
                ),
                (
                    child_app,
                    child_function,
                    "direct-v2-child",
                    "inngest/function.finished",
                ),
            ]
        };
        for (app, function, name, trigger) in registrations {
            sqlx::query(
                "INSERT INTO apps(id,name,sdk_language,sdk_version,status,checksum,url,method)
                 VALUES(?,?,'js','4.3.0','ok','fixture','http://127.0.0.1:9999','serve')",
            )
            .bind(app)
            .bind(name)
            .execute(&fixture.pool)
            .await
            .unwrap();
            let expression = if input_count > 1 && function == dedup_function {
                Some("event.data.event.data.ordinal == 0")
            } else if input_count > 1 && function == child_function {
                Some("event.data.event.data.ordinal == 128")
            } else {
                None
            };
            let trigger_config = match expression {
                Some(expression) => json!({"event": trigger, "expression": expression}),
                None => json!({"event": trigger}),
            };
            let config = json!({
                "fv": 1,
                "name": name,
                "slug": name,
                "triggers": [trigger_config],
                "steps": [{"id": "step", "name": "step", "uri": "http://127.0.0.1:9999/step", "retries": 0}]
            });
            sqlx::query("INSERT INTO functions(id,app_id,name,slug,config) VALUES(?,?,?,?,?)")
                .bind(function)
                .bind(app)
                .bind(name)
                .bind(name)
                .bind(config.to_string())
                .execute(&fixture.pool)
                .await
                .unwrap();
        }
        if input_count > 1 {
            sqlx::query("UPDATE functions SET archived_at=1 WHERE id=?")
                .bind(&source.identity().function_id)
                .execute(&fixture.pool)
                .await
                .unwrap();
        }
        sqlx::query(
            "INSERT INTO native_function_event_dedupe
               (account_id,workspace_id,function_id,event_id,run_id,created_at_ms,expires_at_ms)
             VALUES(?,?,?,?,?,?,?)",
        )
        .bind(&source.identity().account_id)
        .bind(&source.identity().env_id)
        .bind(dedup_function)
        .bind(&generated[0].external_id)
        .bind([9_u8; 16].as_slice())
        .bind(fixture.now_ms)
        .bind(fixture.now_ms + 86_400_000)
        .execute(&fixture.pool)
        .await
        .unwrap();
        (
            fixture,
            source,
            witness,
            terminal,
            generated,
            skip_function.to_owned(),
            dedup_function.to_owned(),
            child_function.to_owned(),
        )
    }

    async fn generated_sql_counts(
        pool: &SqlitePool,
        generated: &[TerminalGeneratedEventView],
    ) -> (i64, i64) {
        let (first, second) = (&generated[0].external_id, &generated[1].external_id);
        let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM events WHERE event_id IN (?,?)")
            .bind(first)
            .bind(second)
            .fetch_one(pool)
            .await
            .unwrap();
        let deliveries: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_direct_event_deliveries d
             JOIN events e ON e.rowid=d.event_rowid WHERE e.event_id IN (?,?)",
        )
        .bind(first)
        .bind(second)
        .fetch_one(pool)
        .await
        .unwrap();
        (rows, deliveries)
    }

    async fn seed_direct_start_state(
        fixture: &Fixture,
        source: &ScheduleSource,
        witness: &PreparedScheduleV1,
    ) {
        let queued: QueueItem = serde_json::from_str(witness.queue_item()).unwrap();
        let input_events = match source {
            ScheduleSource::PublicV1(schedule) => {
                let mut events = vec![schedule.event.clone()];
                if let Some(batch) = &schedule.batch {
                    events.extend(batch.events.iter().map(|entry| entry.event.clone()));
                }
                events
            }
            _ => vec![source.event().unwrap()],
        };
        let events = input_events
            .iter()
            .map(|event| {
                serde_json::to_vec(&json!({
                    "id": &event.id,
                    "name": &event.name,
                    "ts": event.ts,
                    "data": &event.data,
                    "user": &event.user,
                }))
                .unwrap()
            })
            .collect();
        let created = fixture
            .run_state
            .create(CreateState {
                identifier: queued.data.identifier,
                events,
                request_version: -1,
                context: Some(serde_json::Map::new()),
                span_id: "1234567890abcdef".into(),
                scheduled_at_ms: source.scheduled_at_ms(),
                ..CreateState::default()
            })
            .await
            .unwrap();
        assert!(matches!(
            created,
            native_step_state::run_state::Created::New(_)
        ));
    }

    async fn enqueue_direct_start(
        fixture: &Fixture,
        source: &native_step_state::schedule::ScheduleSource,
        witness: &native_step_state::schedule::PreparedScheduleV1,
    ) {
        let queued: QueueItem = serde_json::from_str(witness.queue_item()).unwrap();
        let mut item = queued.data;
        let effective_event_id = source.effective_event_id().unwrap();
        let logical = format!(
            "{}-{}",
            hash_id(&source.identity().function_id),
            hash_id(&effective_event_id),
        );
        item.job_id = Some(format!("{}:{logical}", source.identity().function_id));
        fixture
            .queue
            .enqueue(item, source.scheduled_at_ms(), fixture.now_ms, None)
            .await
            .unwrap();
    }

    async fn enqueue_versioned_direct_start(
        fixture: &Fixture,
        source: &VersionedScheduleSource,
        witness: &VersionedPreparedScheduleV1,
    ) {
        let queued: QueueItem = serde_json::from_str(witness.queue_item()).unwrap();
        let mut item = queued.data;
        let effective_event_id = source.effective_event_id().unwrap();
        let logical = format!(
            "{}-{}",
            hash_id(&source.identity().function_id),
            hash_id(&effective_event_id),
        );
        item.job_id = Some(format!("{}:{logical}", source.identity().function_id));
        fixture
            .queue
            .enqueue(item, source.scheduled_at_ms(), fixture.now_ms, None)
            .await
            .unwrap();
    }

    async fn insert_pause_ownership_probes(fixture: &Fixture) -> (String, String) {
        let event_name = crate::pause::FUNCTION_FINISHED;
        let legacy_run_id = Ulid::from_parts((fixture.now_ms - 1_000) as u64, 11).to_string();
        let direct_run_id = Ulid::from_parts((fixture.now_ms - 1_000) as u64, 12).to_string();
        sqlx::query(
            "INSERT INTO native_pauses
             (run_id, step_id, function_id, account_id, event_name, expression,
              trigger_event, created_at_ms, expires_at_ms, state, cancel)
             VALUES (?, 'legacy-finished', ?, ?, ?, NULL, '{}', ?, ?, 'pending', 1)",
        )
        .bind(&legacy_run_id)
        .bind("11111111-1111-4111-a111-111111111101")
        .bind("10000000-0000-4000-8000-000000000099")
        .bind(event_name)
        .bind(fixture.now_ms - 1_000)
        .bind(fixture.now_ms + 60_000)
        .execute(&fixture.pool)
        .await
        .unwrap();

        // Direct-owned event waits live in Valkey. This SQL row is a guard
        // probe proving generated function.finished handling leaves direct
        // ownership alone while still transitioning the legacy SQL pause.
        sqlx::query(
            "INSERT INTO native_outbox
             (account_id, workspace_id, dedupe_key, kind, payload)
             VALUES (?, ?, ?, 'schedule_run', '{}')",
        )
        .bind("10000000-0000-4000-8000-000000000099")
        .bind("10000000-0000-4000-8000-000000000098")
        .bind(format!("schedule:{direct_run_id}"))
        .execute(&fixture.pool)
        .await
        .unwrap();
        sqlx::query("UPDATE native_run_owners SET owner = 'direct' WHERE run_id = ?")
            .bind(&direct_run_id)
            .execute(&fixture.pool)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO native_pauses
             (run_id, step_id, function_id, account_id, event_name, expression,
              trigger_event, created_at_ms, expires_at_ms, state, cancel)
             VALUES (?, 'direct-finished', ?, ?, ?, NULL, '{}', ?, ?, 'pending', 1)",
        )
        .bind(&direct_run_id)
        .bind("10000000-0000-4000-8000-000000000099")
        .bind("10000000-0000-4000-8000-000000000098")
        .bind(event_name)
        .bind(fixture.now_ms - 1_000)
        .bind(fixture.now_ms + 60_000)
        .execute(&fixture.pool)
        .await
        .unwrap();

        (legacy_run_id, direct_run_id)
    }

    fn rebound_v2_terminal(
        facts: crate::operation_store::SourceFacts,
        witness: &PreparedScheduleV1,
        template: &TerminalPayloadView,
    ) -> TerminalPayloadView {
        let binding = terminal_binding(&facts, witness.metadata()).unwrap();
        let lifecycle_ids = (0..template.generated_count())
            .map(|index| {
                let generated = template.generated_at(index as u16).unwrap().unwrap();
                PinnedEventIdentityV1 {
                    external_id: generated.external_id,
                    internal_id: generated.internal_id,
                }
            })
            .collect();
        TerminalPayloadView::new_compact_v2(
            &binding,
            CompactTerminalInputV2 {
                status: template.status(),
                finished_at_ms: template.finished_at_ms(),
                finished_at: template.finished_at().to_owned(),
                output: template.output().clone(),
                error_json: template.error_json().map(str::to_owned),
                lifecycle_ids,
                deferred_events: vec![],
                attempt: template.attempt(),
                group_id: template.group_id().map(str::to_owned),
                history_result: template.history_result().cloned(),
            },
        )
        .unwrap()
    }

    fn facts_and_witness_for_source(
        source: &ScheduleSource,
        authority: native_step_state::operation::SourceAuthority,
        prepared_at_ms: i64,
    ) -> (crate::operation_store::SourceFacts, PreparedScheduleV1) {
        let source_payload = String::from_utf8(source.to_bytes().unwrap()).unwrap();
        let witness = prepare_source(source, prepared_at_ms).unwrap();
        let facts = crate::operation_store::SourceFacts {
            authority,
            run_id: Ulid::from_string(&source.identity().run_id)
                .unwrap()
                .to_bytes(),
            source_sha256: format!("{:x}", sha2::Sha256::digest(source_payload.as_bytes())),
            source_payload,
            schedule_sha256: witness.digest().to_owned(),
        };
        (facts, witness)
    }

    #[test]
    fn deferred_input_matches_go_null_to_empty_map_behavior() {
        assert_eq!(deferred_input(Some(b"null")), Some(serde_json::Map::new()));
        assert_eq!(deferred_input(Some(b"{}")), Some(serde_json::Map::new()));
        assert!(deferred_input(Some(b"[]")).is_none());
    }

    #[test]
    fn deferred_sessions_resolve_numeric_values_tombstones_and_null_layers() {
        assert_eq!(
            resolve_deferred_sessions(Some(
                br#"{"propagated_sessions":{"keep":73,"replace":"old","remove":"old"},"sessions":{"replace":42,"remove":null}}"#,
            ))
            .unwrap(),
            Some(json!({"keep":"73","replace":"42"}))
        );
        assert_eq!(
            resolve_deferred_sessions(Some(br#"{"propagated_sessions":null}"#)).unwrap(),
            None
        );
        assert_eq!(
            resolve_deferred_sessions(Some(
                br#"{"propagated_sessions":{"keep":"1"},"sessions":null}"#
            ))
            .unwrap(),
            None
        );
    }

    #[test]
    fn compact_terminal_deferred_event_producer_omits_version_and_only_maps_resolved_sessions() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../native-step-state/tests/fixtures/terminal-v1/binding.json"
        ))
        .unwrap();
        let source = ScheduleSource::from_bytes(
            fixture["source"]["source_payload"]
                .as_str()
                .unwrap()
                .as_bytes(),
        )
        .unwrap();

        for (meta, has_sessions) in [
            (None, false),
            (
                Some(br#"{"sessions":{"account":"authentic-session"}}"#.to_vec()),
                true,
            ),
        ] {
            let hashed_id = "fixture-defer".to_owned();
            let deferred = DeferredRun {
                fn_slug: "handler".into(),
                hashed_id: hashed_id.clone(),
                schedule_status: DeferStatus::AfterRun,
                input: Some(br#"{"order_id":"order-42"}"#.to_vec()),
                meta,
            };
            let generated = build_deferred_events(
                &source,
                &BTreeMap::from([(hashed_id, deferred)]),
                1_700_000_001_000,
                0,
            );
            assert_eq!(generated.len(), 1);

            let event: serde_json::Value =
                serde_json::from_str(&generated[0].delivery_event_json).unwrap();
            let mut expected_event_fields =
                std::collections::BTreeSet::from(["data", "id", "name", "ts"]);
            if has_sessions {
                expected_event_fields.insert("meta");
            }
            let event_fields = event
                .as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect::<std::collections::BTreeSet<_>>();
            assert_eq!(event_fields, expected_event_fields);
            assert!(event.get("v").is_none());

            let projection =
                ProjectionEventV1::from_json(&generated[0].delivery_event_json).unwrap();
            let mapped: serde_json::Value =
                serde_json::from_str(&projection.map_json().unwrap()).unwrap();
            let mut expected_map_fields =
                std::collections::BTreeSet::from(["data", "id", "name", "ts", "user"]);
            if has_sessions {
                expected_map_fields.insert("meta");
                assert_eq!(
                    mapped["meta"]["sessions"],
                    serde_json::json!({"account": "authentic-session"})
                );
            }
            let mapped_fields = mapped
                .as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect::<std::collections::BTreeSet<_>>();
            assert_eq!(mapped_fields, expected_map_fields);
            assert!(mapped.get("v").is_none());
        }
    }

    #[tokio::test]
    async fn not_cancelled_hands_an_existing_start_back_to_schedule_dispatch() {
        let fixture = Fixture::new().await;
        let source_payload: String =
            sqlx::query_scalar("SELECT payload FROM native_outbox WHERE dedupe_key = ?")
                .bind(format!("schedule:{}", fixture.run_id))
                .fetch_one(&fixture.pool)
                .await
                .unwrap();
        let source = ScheduleSource::from_bytes(source_payload.as_bytes()).unwrap();
        let event = source.event().unwrap();
        let event_internal_id = Ulid::from_string(source.internal_event_id())
            .unwrap()
            .to_bytes();
        sqlx::query(
            "INSERT INTO events
             (internal_id, received_at, event_id, event_name, event_data, event_user,
              event_v, event_ts)
             VALUES (?, strftime('%Y-%m-%dT%H:%M:%fZ', ? / 1000.0, 'unixepoch'),
                     ?, ?, ?, ?, ?,
                     strftime('%Y-%m-%dT%H:%M:%fZ', ? / 1000.0, 'unixepoch'))",
        )
        .bind(event_internal_id.as_slice())
        .bind(source.received_at_ms())
        .bind(&event.id)
        .bind(&event.name)
        .bind(event.data.to_string())
        .bind(event.user.to_string())
        .bind(&event.v)
        .bind(event.ts)
        .execute(&fixture.pool)
        .await
        .unwrap();

        let prepared = prepare_source(&source, fixture.now_ms).unwrap();
        let persisted =
            PreparedWitness::new(String::from_utf8(prepared.as_bytes().to_vec()).unwrap());
        let outbox_id =
            sqlx::query_scalar::<_, i64>("SELECT id FROM native_outbox WHERE dedupe_key = ?")
                .bind(format!("schedule:{}", fixture.run_id))
                .fetch_one(&fixture.pool)
                .await
                .unwrap();
        sqlx::query(
            "UPDATE native_outbox SET prepared_payload = ?, prepared_sha256 = ? WHERE id = ?",
        )
        .bind(persisted.payload())
        .bind(persisted.sha256())
        .bind(outbox_id)
        .execute(&fixture.pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO native_pauses
             (run_id, step_id, function_id, account_id, event_name, trigger_event,
              created_at_ms, expires_at_ms, state, opcode, cancel)
             VALUES (?, 'cancel:0', ?, ?, NULL, '{}', ?, ?, 'consumed', 'WaitForEvent', 1)",
        )
        .bind(&source.identity().run_id)
        .bind(&source.identity().function_id)
        .bind(&source.identity().account_id)
        .bind(source.scheduled_at_ms())
        .bind(source.scheduled_at_ms() + 60_000)
        .execute(&fixture.pool)
        .await
        .unwrap();
        let claim = claim_next_direct(&fixture.pool, fixture.now_ms + 5)
            .await
            .unwrap()
            .expect("the direct schedule should be claimable");
        let claimed_witness = claim.prepared.as_ref().unwrap();
        let witness = PreparedScheduleV1::from_bytes(
            claimed_witness.payload().as_bytes(),
            claimed_witness.sha256(),
        )
        .unwrap();

        let queue_item: native_step_state::queue_item::QueueItem =
            serde_json::from_str(witness.queue_item()).unwrap();
        let logical = format!(
            "{}-{}",
            hash_id(&source.identity().function_id),
            hash_id(&source.effective_event_id().unwrap())
        );
        let mut item = queue_item.data;
        item.job_id = Some(format!("{}:{logical}", source.identity().function_id));
        fixture
            .queue
            .enqueue(item, source.scheduled_at_ms(), fixture.now_ms + 5, None)
            .await
            .unwrap();

        // Model the consumed pause disappearing after the scheduler probe.
        // The existing start remains, so the finalizer must hand it back.
        sqlx::query("DELETE FROM native_pauses WHERE run_id = ? AND cancel = 1")
            .bind(&source.identity().run_id)
            .execute(&fixture.pool)
            .await
            .unwrap();
        let queue_keys = fixture.queue.keys().clone();
        let prefix = queue_keys.prefix.strip_suffix(":queue").unwrap();
        let state_keys = RunStateKeys {
            prefix: format!("{prefix}:estate"),
            sharded: true,
        };
        let pause_keys = PauseKeys::new(format!("{prefix}:state"));
        let finalizer = DirectTerminalFinalizer::new_with_keyspaces(
            fixture.pool.clone(),
            fixture.queue.connection_clone(),
            queue_keys.clone(),
            state_keys.clone(),
            pause_keys.clone(),
        );
        assert!(matches!(
            finalizer.finish_unstarted(&claim, &source, &witness).await,
            Ok(DirectTerminalUnstarted::NotCancelled)
        ));

        assert_eq!(
            fixture
                .queue
                .run_jobs(&source.identity().run_id, &source.identity().env_id)
                .await
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn unstarted_cancel_installs_missing_fences_and_replays_after_receipt_write() {
        let fixture = Fixture::new().await;
        let source_payload: String =
            sqlx::query_scalar("SELECT payload FROM native_outbox WHERE dedupe_key = ?")
                .bind(format!("schedule:{}", fixture.run_id))
                .fetch_one(&fixture.pool)
                .await
                .unwrap();
        let source = ScheduleSource::from_bytes(source_payload.as_bytes()).unwrap();
        let event = source.event().unwrap();
        let internal_event_id = Ulid::from_string(source.internal_event_id())
            .unwrap()
            .to_bytes();
        sqlx::query(
            "INSERT INTO events
             (internal_id, received_at, event_id, event_name, event_data, event_user,
              event_v, event_ts)
             VALUES (?, strftime('%Y-%m-%dT%H:%M:%fZ', ? / 1000.0, 'unixepoch'),
                     ?, ?, ?, ?, ?,
                     strftime('%Y-%m-%dT%H:%M:%fZ', ? / 1000.0, 'unixepoch'))",
        )
        .bind(internal_event_id.as_slice())
        .bind(source.received_at_ms())
        .bind(&event.id)
        .bind(&event.name)
        .bind(event.data.to_string())
        .bind(event.user.to_string())
        .bind(&event.v)
        .bind(event.ts)
        .execute(&fixture.pool)
        .await
        .unwrap();
        let witness = prepare_source(&source, source.received_at_ms()).unwrap();
        let stored_witness =
            PreparedWitness::new(String::from_utf8(witness.as_bytes().to_vec()).unwrap());
        sqlx::query(
            "UPDATE native_outbox SET prepared_payload = ?, prepared_sha256 = ?
             WHERE dedupe_key = ?",
        )
        .bind(stored_witness.payload())
        .bind(stored_witness.sha256())
        .bind(format!("schedule:{}", fixture.run_id))
        .execute(&fixture.pool)
        .await
        .unwrap();

        let trigger = json!({
            "id": event.id,
            "name": event.name,
            "ts": event.ts,
            "data": event.data,
            "user": event.user,
        });
        let cancellations = [json!({"event": "direct/test.cancel"})];
        let mut transaction = fixture.pool.begin().await.unwrap();
        create_cancellations(
            &mut transaction,
            &NewCancellations {
                run_id: &source.identity().run_id,
                function_id: &source.identity().function_id,
                account_id: &source.identity().account_id,
                cancel: &cancellations,
                trigger_event: &trigger,
            },
            fixture.now_ms,
        )
        .await
        .unwrap();
        sqlx::query(
            "UPDATE native_pauses SET state = 'consumed'
             WHERE run_id = ? AND cancel = 1",
        )
        .bind(&fixture.run_id)
        .execute(&mut *transaction)
        .await
        .unwrap();
        transaction.commit().await.unwrap();

        let claim = claim_next_direct(&fixture.pool, fixture.now_ms + 5)
            .await
            .unwrap()
            .expect("the direct schedule should be claimable");
        let claimed_witness = claim
            .prepared
            .as_ref()
            .expect("the claim should retain the prepared witness");
        let witness = PreparedScheduleV1::from_bytes(
            claimed_witness.payload().as_bytes(),
            claimed_witness.sha256(),
        )
        .unwrap();

        let queue_keys = QueueKeys::default();
        let state_keys = RunStateKeys::default();
        let pause_keys = PauseKeys::default();
        let id = witness_identifier(&witness).unwrap();
        let marker_keys = [
            pause_keys.run_fence(&claim.run_id),
            state_keys.run_fence(&claim.run_id),
            state_keys.idempotency_fence(&id),
            queue_keys.run_cancel_wake(&claim.run_id),
        ];
        let mut connection = fixture.queue.connection_clone();
        for key in &marker_keys {
            let exists: i64 = redis::cmd("EXISTS")
                .arg(key)
                .query_async(&mut connection)
                .await
                .unwrap();
            assert_eq!(exists, 0, "marker was preinstalled: {key}");
        }

        let faults = DirectTerminalFaults::default();
        faults.fail_once(DirectTerminalFaultPoint::AfterReceiptWrite);
        let finalizer = DirectTerminalFinalizer::new_with_keyspaces(
            fixture.pool.clone(),
            fixture.queue.connection_clone(),
            queue_keys.clone(),
            state_keys.clone(),
            pause_keys,
        )
        .with_faults(faults);
        let first = finalizer.finish_unstarted(&claim, &source, &witness).await;
        assert!(
            matches!(
                &first,
                Err(DirectTerminalError::Injected(
                    DirectTerminalFaultPoint::AfterReceiptWrite
                ))
            ),
            "unexpected unstarted finalizer result: {first:?}"
        );

        let mut connection = fixture.queue.connection_clone();
        for key in &marker_keys {
            let exists: i64 = redis::cmd("EXISTS")
                .arg(key)
                .query_async(&mut connection)
                .await
                .unwrap();
            assert_eq!(exists, 1, "fence was not installed before receipt: {key}");
        }
        let run = run_bytes(&claim.run_id).unwrap();
        let receipt_key = DirectTerminalKeys::new(&queue_keys).receipts;
        let persisted_receipt: String = redis::cmd("HGET")
            .arg(receipt_key)
            .arg(&claim.run_id)
            .query_async(&mut connection)
            .await
            .unwrap();
        let projected: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM native_finalizations WHERE run_id = ?")
                .bind(run.as_slice())
                .fetch_one(&fixture.pool)
                .await
                .unwrap();
        assert_eq!(projected, 0, "fault must happen before SQL projection");

        let replay = finalizer.finish_unstarted(&claim, &source, &witness).await;
        assert!(
            replay.is_ok(),
            "unstarted cancellation replay failed: {replay:?}"
        );
        let replay = replay.unwrap();
        let DirectTerminalUnstarted::Finished(replay) = replay else {
            panic!("expected the persisted cancellation to replay");
        };
        assert!(replay.replayed);
        assert_eq!(replay.terminal.payload().status, TerminalStatus::Cancelled);
        assert_eq!(replay.terminal.as_bytes(), persisted_receipt.as_bytes());

        let (status, finish_status, receipt_count): (String, String, i64) = sqlx::query_as(
            "SELECT n.status, ff.status,
                    (SELECT COUNT(*) FROM native_finalizations nf WHERE nf.run_id = n.run_id)
             FROM native_run_status n
             JOIN function_finishes ff ON ff.run_id = n.run_id
             WHERE n.run_id = ?",
        )
        .bind(run.as_slice())
        .fetch_one(&fixture.pool)
        .await
        .unwrap();
        assert_eq!(status, "cancelled");
        assert_eq!(finish_status, "Cancelled");
        assert_eq!(receipt_count, 1);

        let state = RunStateStore::new_direct(fixture.queue.connection_clone(), state_keys);
        assert!(matches!(
            state.load_state(&claim.run_id).await,
            Err(native_step_state::run_state::RunStateError::RunNotFound)
        ));
        let queue = QueueStore::new_direct(fixture.queue.connection_clone(), queue_keys);
        assert!(
            queue
                .run_jobs(&claim.run_id, &claim.workspace_id)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn inactive_v2_direct_receipt_rolls_back_late_seal_and_recovers_exact_replay() {
        let (
            fixture,
            source,
            witness,
            terminal,
            generated,
            skip_function,
            dedup_function,
            child_function,
        ) = direct_v2_fixture().await;
        let run_id_bytes = run_bytes(&fixture.run_id).unwrap();
        let (legacy_pause_run_id, direct_pause_run_id) =
            insert_pause_ownership_probes(&fixture).await;
        enqueue_direct_start(&fixture, &source, &witness).await;

        let keys = DirectTerminalKeys::new(fixture.queue.keys());
        let faults = DirectTerminalFaults::default();
        faults.fail_once(DirectTerminalFaultPoint::AfterSqlProjection);
        let finalizer = DirectTerminalFinalizer::new_with_queue_keys(
            fixture.pool.clone(),
            fixture.queue.connection_clone(),
            fixture.queue.keys().clone(),
        )
        .with_faults(faults);

        sqlx::raw_sql(
            "CREATE TRIGGER direct_v2_test_reject_seal
             BEFORE INSERT ON native_terminal_evidence_v2
             BEGIN SELECT RAISE(ABORT, 'injected V32 seal rejection'); END",
        )
        .execute(&fixture.pool)
        .await
        .unwrap();

        let (first_tx, first_rx) = oneshot::channel::<Result<bool, String>>();
        let first_tx = Arc::new(std::sync::Mutex::new(Some(first_tx)));
        let (continue_tx, continue_rx) = oneshot::channel::<()>();
        let continue_rx = Arc::new(std::sync::Mutex::new(Some(continue_rx)));
        let (second_tx, second_rx) = oneshot::channel::<Result<bool, String>>();
        let second_tx = Arc::new(std::sync::Mutex::new(Some(second_tx)));
        let (second_release_tx, second_release_rx) = oneshot::channel::<()>();
        let second_release_rx = Arc::new(std::sync::Mutex::new(Some(second_release_rx)));
        let run_finalizer = finalizer.clone();
        let proposed = terminal.clone();
        let runner = move |info, item| {
            let finalizer = run_finalizer.clone();
            let proposed = proposed.clone();
            let first_tx = first_tx.clone();
            let continue_rx = continue_rx.clone();
            let second_tx = second_tx.clone();
            let second_release_rx = second_release_rx.clone();
            async move {
                let first = finalizer
                    .finish_v2_claimed_for_test(&info, &item, &proposed)
                    .await
                    .map_err(|error| error.to_string());
                if let Some(sender) = first_tx.lock().unwrap().take() {
                    let _ = sender.send(first);
                }
                let receiver = { continue_rx.lock().unwrap().take() };
                if let Some(receiver) = receiver {
                    let _ = receiver.await;
                }
                let second = finalizer
                    .finish_v2_claimed_for_test(&info, &item, &proposed)
                    .await
                    .map_err(|error| error.to_string());
                if let Some(sender) = second_tx.lock().unwrap().take() {
                    let _ = sender.send(second);
                }
                let receiver = { second_release_rx.lock().unwrap().take() };
                if let Some(receiver) = receiver {
                    let _ = receiver.await;
                }
                Ok::<(), RunError>(())
            }
        };
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let consumer = tokio::spawn(consume(
            fixture.queue.clone(),
            ConsumerOptions {
                workers: 5,
                partition_workers: 1,
                poll_tick: Duration::from_millis(10),
                sequential: false,
                scavenger: false,
                retry_interval: Some(Duration::from_millis(10)),
                ..ConsumerOptions::default()
            },
            runner,
            async move {
                let _ = shutdown_rx.await;
            },
        ));

        let first = tokio::time::timeout(Duration::from_secs(8), first_rx)
            .await
            .expect("direct V2 seal rejection did not run")
            .unwrap();
        assert!(
            first.is_err(),
            "late V32 rejection must abort SQL projection"
        );
        assert_eq!(
            generated_sql_counts(&fixture.pool, &generated).await,
            (0, 0)
        );
        let finalizations: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_finalizations WHERE run_id=?")
                .bind(run_id_bytes.as_slice())
                .fetch_one(&fixture.pool)
                .await
                .unwrap();
        assert_eq!(finalizations, 0);
        let child_rows_after_rollback: i64 =
            sqlx::query_scalar("SELECT count(*) FROM function_runs WHERE function_id = ?")
                .bind(&child_function)
                .fetch_one(&fixture.pool)
                .await
                .unwrap();
        let child_reservations_after_rollback: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_function_event_dedupe WHERE function_id = ?",
        )
        .bind(&child_function)
        .fetch_one(&fixture.pool)
        .await
        .unwrap();
        let schedules_after_rollback: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_outbox
                 WHERE kind = 'schedule_run'
                   AND json_extract(payload, '$.identity.functionId') = ?",
        )
        .bind(&child_function)
        .fetch_one(&fixture.pool)
        .await
        .unwrap();
        assert_eq!(
            child_rows_after_rollback, 0,
            "seal failure rolls back child run"
        );
        assert_eq!(
            child_reservations_after_rollback, 0,
            "seal failure rolls back child reservation"
        );
        assert_eq!(
            schedules_after_rollback, 0,
            "seal failure rolls back child outbox"
        );
        for pause_run_id in [&legacy_pause_run_id, &direct_pause_run_id] {
            let state: String =
                sqlx::query_scalar("SELECT state FROM native_pauses WHERE run_id = ?")
                    .bind(pause_run_id)
                    .fetch_one(&fixture.pool)
                    .await
                    .unwrap();
            assert_eq!(state, "pending", "the SQL rollback restores each pause");
        }
        let mut pending_connection = fixture.queue.connection_clone();
        let pending: i64 = redis::cmd("ZCARD")
            .arg(&keys.pending)
            .query_async(&mut pending_connection)
            .await
            .unwrap();
        assert_eq!(
            pending, 1,
            "persisted receipt remains pending after SQL rollback"
        );
        let persisted: Vec<u8> = redis::cmd("HGET")
            .arg(&keys.receipts)
            .arg(&fixture.run_id)
            .query_async(&mut pending_connection)
            .await
            .unwrap();
        assert_eq!(persisted, terminal.as_bytes());

        sqlx::query("DROP TRIGGER direct_v2_test_reject_seal")
            .execute(&fixture.pool)
            .await
            .unwrap();
        continue_tx.send(()).unwrap();
        let second = tokio::time::timeout(Duration::from_secs(8), second_rx)
            .await
            .expect("direct V2 SQL projection did not finish")
            .unwrap();
        assert!(
            second.unwrap_err().contains("AfterSqlProjection"),
            "the fault must occur after SQL commit and before the Valkey acknowledgement"
        );
        let pending_after_commit: i64 = redis::cmd("ZCARD")
            .arg(&keys.pending)
            .query_async(&mut pending_connection)
            .await
            .unwrap();
        assert_eq!(
            pending_after_commit, 1,
            "the exact receipt remains pending after SQL commit and before acknowledgement"
        );
        let committed_finalizations: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_finalizations WHERE run_id=?")
                .bind(run_id_bytes.as_slice())
                .fetch_one(&fixture.pool)
                .await
                .unwrap();
        assert_eq!(committed_finalizations, 1);
        let projected_before_recovery: Option<String> = redis::cmd("HGET")
            .arg(&keys.projected)
            .arg(&fixture.run_id)
            .query_async(&mut pending_connection)
            .await
            .unwrap();
        assert_eq!(projected_before_recovery, None);

        let queue_jobs_before_ack = fixture
            .queue
            .run_jobs(&fixture.run_id, &source.identity().env_id)
            .await
            .unwrap();
        assert_eq!(
            queue_jobs_before_ack.len(),
            1,
            "the held runner has not acknowledged the queue item"
        );
        second_release_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(4), async {
            loop {
                if fixture
                    .queue
                    .run_jobs(&fixture.run_id, &source.identity().env_id)
                    .await
                    .unwrap()
                    .is_empty()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("queue item was not acknowledged after releasing the runner");
        let pending_after_queue_ack: i64 = redis::cmd("ZCARD")
            .arg(&keys.pending)
            .query_async(&mut pending_connection)
            .await
            .unwrap();
        let projected_after_queue_ack: Option<String> = redis::cmd("HGET")
            .arg(&keys.projected)
            .arg(&fixture.run_id)
            .query_async(&mut pending_connection)
            .await
            .unwrap();
        assert_eq!(
            pending_after_queue_ack, 1,
            "queue acknowledgement does not acknowledge the terminal projection"
        );
        assert_eq!(projected_after_queue_ack, None);
        shutdown_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(4), consumer)
            .await
            .expect("direct V2 test consumer did not stop")
            .unwrap()
            .unwrap();

        assert_eq!(
            generated_sql_counts(&fixture.pool, &generated).await,
            (2, 2)
        );
        let final_payload: String =
            sqlx::query_scalar("SELECT payload FROM native_finalizations WHERE run_id=?")
                .bind(run_id_bytes.as_slice())
                .fetch_one(&fixture.pool)
                .await
                .unwrap();
        assert_eq!(final_payload.as_bytes(), terminal.as_bytes());
        let evidence_bytes: String =
            sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(run_id_bytes.as_slice())
                .fetch_one(&fixture.pool)
                .await
                .unwrap();
        let evidence =
            crate::compact_terminal_evidence::CompactMatchEvidenceV2::from_bounded_bytes(
                evidence_bytes.as_bytes(),
            )
            .unwrap();
        assert_eq!(evidence.generated_events.len(), 2);
        assert_eq!(
            evidence
                .matches
                .iter()
                .filter(|decision| {
                    decision.function_id == skip_function
                        && matches!(
                            &decision.disposition,
                            crate::compact_terminal_evidence::CompactMatchDispositionV2::Skipped { reason }
                                if reason == "no_matching_trigger"
                        )
                })
                .count(),
            2
        );
        assert!(evidence.matches.iter().any(|decision| {
            decision.generated_index == 0
                && decision.function_id == dedup_function
                && matches!(
                    decision.disposition,
                    crate::compact_terminal_evidence::CompactMatchDispositionV2::Deduplicated { .. }
                )
        }));
        let child_match = evidence
            .matches
            .iter()
            .find(|decision| {
                decision.generated_index == 0 && decision.function_id == child_function
            })
            .expect("the finished lifecycle event schedules the matching child");
        let crate::compact_terminal_evidence::CompactMatchDispositionV2::Scheduled {
            scheduled: child,
        } = &child_match.disposition
        else {
            panic!(
                "the matching generated child must have a scheduled disposition: {:?}",
                child_match.disposition
            );
        };
        assert_eq!(child_match.matching_trigger_indices, [0]);
        let schedule_runs: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_outbox
             WHERE kind = 'schedule_run'
               AND json_extract(payload, '$.identity.functionId') = ?",
        )
        .bind(&child_function)
        .fetch_one(&fixture.pool)
        .await
        .unwrap();
        assert_eq!(
            schedule_runs, 1,
            "only the matching generated event schedules a child"
        );

        let child_run_id = Ulid::from_bytes(child.run.run_id).to_string();
        let (child_source_payload, child_prepared_payload, child_prepared_sha256): (
            String,
            String,
            String,
        ) = sqlx::query_as(
            "SELECT payload,prepared_payload,prepared_sha256 FROM native_outbox
             WHERE id = ? AND dedupe_key = ? AND kind = 'schedule_run'",
        )
        .bind(child.outbox.id)
        .bind(format!("schedule:{child_run_id}"))
        .fetch_one(&fixture.pool)
        .await
        .unwrap();
        assert_eq!(
            crate::operation_store::terminal_store::digest(child_source_payload.as_bytes()),
            child.outbox.payload_sha256
        );
        let child_source =
            VersionedScheduleSource::from_bytes(child_source_payload.as_bytes()).unwrap();
        assert_eq!(child_source.identity().run_id, child_run_id);
        assert_eq!(child_source.identity().function_id, child_function);
        assert_eq!(child_source.internal_event_id(), &generated[0].internal_id);
        assert_eq!(
            child_source.to_bytes().unwrap().as_slice(),
            child_source_payload.as_bytes()
        );
        let child_source_sha256 =
            crate::operation_store::terminal_store::digest(child_source_payload.as_bytes());
        assert_eq!(child_source_sha256, child.outbox.payload_sha256);
        assert_eq!(
            child_prepared_sha256,
            crate::operation_store::terminal_store::digest(child_prepared_payload.as_bytes())
        );
        let child_witness = PreparedScheduleV1::from_bytes_versioned(
            child_prepared_payload.as_bytes(),
            &child_prepared_sha256,
        )
        .unwrap();
        assert_eq!(child_witness.as_bytes(), child_prepared_payload.as_bytes());
        assert_eq!(child_witness.digest(), child_prepared_sha256);
        assert_eq!(child_witness.source_digest(), child_source_sha256);
        assert_eq!(child_witness.run_id(), child_run_id);
        assert_eq!(child_witness.identity().function_id, child_function);
        assert_eq!(
            child_witness.identity().account_id,
            child_source.identity().account_id
        );
        assert_eq!(
            child_witness.identity().env_id,
            child_source.identity().env_id
        );
        assert_eq!(
            child_witness.identity().app_id,
            child_source.identity().app_id
        );
        let prepared_child_item: QueueItem =
            serde_json::from_str(child_witness.queue_item()).unwrap();
        assert_eq!(prepared_child_item.id, child_witness.item_id());
        assert_eq!(prepared_child_item.data.identifier.run_id, child_run_id);
        assert_eq!(
            prepared_child_item.data.identifier.function_id,
            child_function
        );
        assert_eq!(
            prepared_child_item.data.identifier.event_ids,
            child_source.internal_event_ids()
        );
        enqueue_versioned_direct_start(&fixture, &child_source, &child_witness).await;
        let child_jobs = fixture
            .queue
            .run_jobs(&child_run_id, &child_source.identity().env_id)
            .await
            .unwrap();
        assert_eq!(
            child_jobs.len(),
            1,
            "the valid scheduled child reaches real Valkey"
        );
        assert_eq!(child_jobs[0].id, child_witness.item_id());
        assert_eq!(child_jobs[0].function_id, child_function);
        assert_eq!(
            child_jobs[0].data.identifier.event_ids,
            child_source.internal_event_ids(),
            "the persisted witness preserves child event order in Valkey"
        );
        assert_eq!(child_jobs[0].data.identifier.run_id, child_run_id);
        assert_eq!(child_jobs[0].data.identifier.function_id, child_function);

        let (legacy_pause_state, direct_pause_state): (String, String) = sqlx::query_as(
            "SELECT
               (SELECT state FROM native_pauses WHERE run_id = ?),
               (SELECT state FROM native_pauses WHERE run_id = ?)",
        )
        .bind(&legacy_pause_run_id)
        .bind(&direct_pause_run_id)
        .fetch_one(&fixture.pool)
        .await
        .unwrap();
        assert_eq!(
            legacy_pause_state, "consumed",
            "generated delivery transitions legacy SQL pauses"
        );
        assert_eq!(
            direct_pause_state, "pending",
            "generated delivery excludes direct-owned pauses"
        );

        sqlx::query("UPDATE functions SET config='{}',archived_at=1 WHERE id IN (?,?,?)")
            .bind(&skip_function)
            .bind(&dedup_function)
            .bind(&child_function)
            .execute(&fixture.pool)
            .await
            .unwrap();
        sqlx::query("DELETE FROM native_function_event_dedupe WHERE function_id IN (?,?)")
            .bind(&dedup_function)
            .bind(&child_function)
            .execute(&fixture.pool)
            .await
            .unwrap();

        let replay = finalizer
            .recover_v2_run_for_test(&fixture.run_id)
            .await
            .unwrap()
            .expect("stored direct V2 hash receipt should recover");
        assert_eq!(replay.as_bytes(), terminal.as_bytes());
        assert_eq!(
            generated_sql_counts(&fixture.pool, &generated).await,
            (2, 2)
        );
        let child_counts_after_registry_removal: (i64, i64, i64) = sqlx::query_as(
            "SELECT
               (SELECT count(*) FROM function_runs WHERE function_id = ?),
               (SELECT count(*) FROM native_outbox WHERE dedupe_key = ? AND kind = 'schedule_run'),
               (SELECT count(*) FROM native_function_event_dedupe WHERE function_id = ?)",
        )
        .bind(&child_function)
        .bind(format!("schedule:{child_run_id}"))
        .bind(&child_function)
        .fetch_one(&fixture.pool)
        .await
        .unwrap();
        assert_eq!(child_counts_after_registry_removal, (1, 1, 0));
        let child_jobs_after_replay = fixture
            .queue
            .run_jobs(&child_run_id, &child_source.identity().env_id)
            .await
            .unwrap();
        assert_eq!(
            child_jobs_after_replay.len(),
            1,
            "registry removal replay does not enqueue a duplicate child"
        );
        let pause_states_after_replay: (String, String) = sqlx::query_as(
            "SELECT
               (SELECT state FROM native_pauses WHERE run_id = ?),
               (SELECT state FROM native_pauses WHERE run_id = ?)",
        )
        .bind(&legacy_pause_run_id)
        .bind(&direct_pause_run_id)
        .fetch_one(&fixture.pool)
        .await
        .unwrap();
        assert_eq!(
            pause_states_after_replay,
            ("consumed".into(), "pending".into())
        );
        let sidecars: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(run_id_bytes.as_slice())
                .fetch_one(&fixture.pool)
                .await
                .unwrap();
        assert_eq!(sidecars, 1, "sealed V32 evidence is reused on replay");
        let mut replay_connection = fixture.queue.connection_clone();
        let pending: i64 = redis::cmd("ZCARD")
            .arg(&keys.pending)
            .query_async(&mut replay_connection)
            .await
            .unwrap();
        assert_eq!(pending, 0);
        let marked_digest: Option<String> = redis::cmd("HGET")
            .arg(&keys.projected)
            .arg(&fixture.run_id)
            .query_async(&mut replay_connection)
            .await
            .unwrap();
        assert_eq!(marked_digest.as_deref(), Some(terminal.digest()));

        sqlx::query("DROP TRIGGER native_terminal_evidence_v2_update")
            .execute(&fixture.pool)
            .await
            .unwrap();
        sqlx::query("UPDATE native_terminal_evidence_v2 SET evidence='{}' WHERE run_id=?")
            .bind(run_id_bytes.as_slice())
            .execute(&fixture.pool)
            .await
            .unwrap();
        assert!(matches!(
            finalizer.recover_v2_run_for_test(&fixture.run_id).await,
            Err(DirectTerminalError::Sql(
                crate::operation_store::StoreError::InvalidSnapshot
            ))
        ));
        assert_eq!(
            generated_sql_counts(&fixture.pool, &generated).await,
            (2, 2)
        );
    }

    #[tokio::test]
    async fn inactive_v2_direct_wide_pending_page_recovers_exact_mixed_receipts_after_reopen() {
        let (
            mut fixture,
            source,
            witness,
            terminal,
            generated,
            skip_function,
            dedup_function,
            child_function,
        ) = direct_v2_fixture_with_input_count(129).await;
        assert_eq!(generated.len(), 258);
        seed_direct_start_state(&fixture, &source, &witness).await;
        enqueue_direct_start(&fixture, &source, &witness).await;
        let trace_identity = crate::run_trace::RunIdentity {
            run_id: source.identity().run_id.clone(),
            account_id: source.identity().account_id.clone(),
            workspace_id: source.identity().env_id.clone(),
            app_id: source.identity().app_id.clone(),
            function_id: source.identity().function_id.clone(),
        };
        crate::run_trace::start_run_from_source(
            &fixture.pool,
            &trace_identity,
            &source,
            fixture.now_ms,
            fixture.now_ms,
        )
        .await
        .unwrap();

        let keys = DirectTerminalKeys::new(fixture.queue.keys());
        let faults = DirectTerminalFaults::default();
        faults.fail_once(DirectTerminalFaultPoint::AfterReceiptWrite);
        let finalizer = DirectTerminalFinalizer::new_with_queue_keys(
            fixture.pool.clone(),
            fixture.queue.connection_clone(),
            fixture.queue.keys().clone(),
        )
        .with_faults(faults.clone());
        let (first_tx, first_rx) = oneshot::channel::<Result<bool, String>>();
        let first_tx = Arc::new(std::sync::Mutex::new(Some(first_tx)));
        let run_finalizer = finalizer.clone();
        let proposed = terminal.clone();
        let runner = move |info, item| {
            let finalizer = run_finalizer.clone();
            let proposed = proposed.clone();
            let first_tx = first_tx.clone();
            async move {
                let first = finalizer
                    .finish_v2_claimed_for_test(&info, &item, &proposed)
                    .await
                    .map_err(|error| error.to_string());
                if let Some(sender) = first_tx.lock().unwrap().take() {
                    let _ = sender.send(first);
                }
                std::future::pending::<()>().await;
                Ok::<(), RunError>(())
            }
        };
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let consumer = tokio::spawn(consume(
            fixture.queue.clone(),
            ConsumerOptions {
                workers: 5,
                partition_workers: 1,
                poll_tick: Duration::from_millis(10),
                sequential: false,
                scavenger: false,
                retry_interval: Some(Duration::from_millis(10)),
                ..ConsumerOptions::default()
            },
            runner,
            async move {
                let _ = shutdown_rx.await;
            },
        ));

        let first_message = tokio::time::timeout(Duration::from_secs(8), first_rx)
            .await
            .expect("direct V2 receipt write did not run");
        let first = match first_message {
            Ok(first) => first,
            Err(error) => {
                let remaining_jobs = fixture
                    .queue
                    .run_jobs(&fixture.run_id, &source.identity().env_id)
                    .await
                    .unwrap();
                let consumer_result = consumer.await;
                panic!(
                    "V2 consumer closed the runner channel: {error}; remaining jobs: {remaining_jobs:?}; consumer: {consumer_result:?}"
                );
            }
        };
        assert!(
            first.unwrap_err().contains("AfterReceiptWrite"),
            "the first injected crash must follow the durable Valkey write"
        );
        let mut connection = fixture.queue.connection_clone();
        let stored_receipt: Vec<u8> = redis::cmd("HGET")
            .arg(&keys.receipts)
            .arg(&fixture.run_id)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(stored_receipt, terminal.as_bytes());
        let pending_after_write: i64 = redis::cmd("ZCARD")
            .arg(&keys.pending)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(pending_after_write, 1);
        let run = run_bytes(&fixture.run_id).unwrap();
        let projection_after_write: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_finalizations WHERE run_id=?")
                .bind(run.as_slice())
                .fetch_one(&fixture.pool)
                .await
                .unwrap();
        assert_eq!(projection_after_write, 0);

        // Commit the exact test-only V2 projection while the lease holder is
        // still blocked, then drop that consumer before it can ACK the receipt.
        crate::operation_store::terminal_store::project_direct_v2_for_test(
            &fixture.pool,
            &terminal,
            None,
        )
        .await
        .unwrap();
        let pending_after_projection: i64 = redis::cmd("ZCARD")
            .arg(&keys.pending)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(pending_after_projection, 1);
        let projection_after_crash: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_finalizations WHERE run_id=?")
                .bind(run.as_slice())
                .fetch_one(&fixture.pool)
                .await
                .unwrap();
        assert_eq!(projection_after_crash, 1);
        let projected_before_ack: Option<String> = redis::cmd("HGET")
            .arg(&keys.projected)
            .arg(&fixture.run_id)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(projected_before_ack, None);
        consumer.abort();
        assert!(consumer.await.unwrap_err().is_cancelled());
        let unfinished_jobs = fixture
            .queue
            .run_jobs(&fixture.run_id, &source.identity().env_id)
            .await
            .unwrap();
        assert_eq!(
            unfinished_jobs.len(),
            1,
            "the dropped runner did not ACK its queue item"
        );
        drop(shutdown_tx);
        let pending_after_crash: i64 = redis::cmd("ZCARD")
            .arg(&keys.pending)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(pending_after_crash, 1);

        let evidence_bytes: String =
            sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(run.as_slice())
                .fetch_one(&fixture.pool)
                .await
                .unwrap();
        let evidence =
            crate::compact_terminal_evidence::CompactMatchEvidenceV2::from_bounded_bytes(
                evidence_bytes.as_bytes(),
            )
            .unwrap();
        assert_eq!(evidence.generated_events.len(), 258);
        assert_eq!(
            evidence
                .generated_events
                .iter()
                .map(|event| event.generated_index)
                .collect::<Vec<_>>(),
            (0..258).collect::<Vec<_>>(),
            "the compact evidence preserves generated event order"
        );
        assert_eq!(evidence.matches.len(), 258);
        assert_eq!(
            evidence
                .matches
                .iter()
                .map(|decision| decision.generated_index)
                .collect::<Vec<_>>(),
            (0..258).collect::<Vec<_>>(),
            "the compact evidence preserves one ordered decision per generated event"
        );
        assert!(
            evidence
                .matches
                .iter()
                .all(|decision| { decision.function_id == child_function })
        );
        let scheduled_decisions = evidence
            .matches
            .iter()
            .filter(|decision| {
                matches!(
                    decision.disposition,
                    crate::compact_terminal_evidence::CompactMatchDispositionV2::Scheduled { .. }
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(scheduled_decisions.len(), 1);
        let scheduled_decision = scheduled_decisions[0];
        assert_eq!(scheduled_decision.generated_index, 256);
        assert_eq!(scheduled_decision.function_id, child_function);
        assert_eq!(scheduled_decision.matching_trigger_indices, [0]);
        let crate::compact_terminal_evidence::CompactMatchDispositionV2::Scheduled {
            scheduled: child,
        } = &scheduled_decision.disposition
        else {
            panic!("the 256th generated event must schedule the single child");
        };
        let child_source_payload: String = sqlx::query_scalar(
            "SELECT payload FROM native_outbox WHERE id=? AND dedupe_key=? AND kind='schedule_run'",
        )
        .bind(child.outbox.id)
        .bind(&child.outbox.dedupe_key)
        .fetch_one(&fixture.pool)
        .await
        .unwrap();
        assert_eq!(
            crate::operation_store::terminal_store::digest(child_source_payload.as_bytes()),
            child.outbox.payload_sha256
        );
        let child_source = native_step_state::terminal::InternalSourceVersionedV2::from_bytes(
            child_source_payload.as_bytes(),
            &child.outbox.payload_sha256,
        )
        .unwrap();
        let native_step_state::terminal::TerminalProvenanceWire::V2(provenance) =
            &child_source.provenance
        else {
            panic!("the child source has compact V2 provenance");
        };
        assert_eq!(provenance.generated_index, 256);
        assert_eq!(provenance.internal_event_id, generated[256].internal_id);
        assert_eq!(child_source.event_json, generated[256].delivery_event_json);
        let child_run_id = Ulid::from_bytes(child.run.run_id).to_string();
        let child_outbox_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_outbox WHERE dedupe_key=? AND kind='schedule_run'",
        )
        .bind(format!("schedule:{child_run_id}"))
        .fetch_one(&fixture.pool)
        .await
        .unwrap();
        assert_eq!(child_outbox_count, 1);

        sqlx::query("UPDATE functions SET config='{}',archived_at=1 WHERE id IN (?,?,?)")
            .bind(&skip_function)
            .bind(&dedup_function)
            .bind(&child_function)
            .execute(&fixture.pool)
            .await
            .unwrap();
        sqlx::query("DELETE FROM native_function_event_dedupe WHERE function_id IN (?,?)")
            .bind(&dedup_function)
            .bind(&child_function)
            .execute(&fixture.pool)
            .await
            .unwrap();

        let ScheduleSource::PublicV1(mut v1_schedule) = source.clone() else {
            panic!("the mixed-page V1 receipt uses a public schedule");
        };
        let v1_run_id = Ulid::from_parts((fixture.now_ms + 1) as u64, 8_000).to_string();
        let v1_event_internal_id = Ulid::from_parts((fixture.now_ms + 1) as u64, 8_001).to_string();
        v1_schedule.identity.run_id = v1_run_id.clone();
        v1_schedule.internal_event_id = v1_event_internal_id.clone();
        v1_schedule.event = ScheduleEvent {
            id: "direct-v1-recovery-input".into(),
            name: "direct/test.started".into(),
            data: json!({"fixture": "mixed-v1-v2-pending"}),
            ts: fixture.now_ms,
            v: None,
            user: json!({}),
            meta: None,
        };
        v1_schedule.received_at_ms = fixture.now_ms;
        v1_schedule.scheduled_at_ms = fixture.now_ms + 1;
        v1_schedule.batch = None;
        let v1_source = ScheduleSource::PublicV1(v1_schedule);
        let v1_source_payload = String::from_utf8(v1_source.to_bytes().unwrap()).unwrap();
        let v1_witness = prepare_source(&v1_source, fixture.now_ms).unwrap();
        let v1_run = run_bytes(&v1_run_id).unwrap();
        let v1_event_internal_bytes = Ulid::from_string(&v1_event_internal_id).unwrap().to_bytes();
        let v1_event = v1_source.event().unwrap();
        let v1_outbox_id = sqlx::query(
            "INSERT INTO native_outbox(account_id,workspace_id,dedupe_key,kind,payload)\n             VALUES(?,?,?,'schedule_run',?)",
        )
        .bind(&v1_source.identity().account_id)
        .bind(&v1_source.identity().env_id)
        .bind(format!("schedule:{v1_run_id}"))
        .bind(v1_source_payload)
        .execute(&fixture.pool)
        .await
        .unwrap()
        .last_insert_rowid();
        sqlx::query("UPDATE native_run_owners SET owner='direct' WHERE outbox_id=?")
            .bind(v1_outbox_id)
            .execute(&fixture.pool)
            .await
            .unwrap();
        let saved_v1_witness =
            PreparedWitness::new(String::from_utf8(v1_witness.as_bytes().to_vec()).unwrap());
        sqlx::query("UPDATE native_outbox SET prepared_payload=?,prepared_sha256=? WHERE id=?")
            .bind(saved_v1_witness.payload())
            .bind(saved_v1_witness.sha256())
            .bind(v1_outbox_id)
            .execute(&fixture.pool)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO function_runs(run_id,function_id,function_version,event_id,workspace_id)\n             VALUES(?,?,1,?,?)",
        )
        .bind(v1_run.as_slice())
        .bind(&v1_source.identity().function_id)
        .bind(v1_event_internal_bytes.as_slice())
        .bind(&v1_source.identity().env_id)
        .execute(&fixture.pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO native_run_status(run_id,function_id,event_internal_id,status)\n             VALUES(?,?,?,'queued')",
        )
        .bind(v1_run.as_slice())
        .bind(&v1_source.identity().function_id)
        .bind(v1_event_internal_bytes.as_slice())
        .execute(&fixture.pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO events(internal_id,event_id,event_name,event_data,event_user,event_v,event_ts,received_at)\n             VALUES(?,?,?,?,?,?,?,?)",
        )
        .bind(v1_event_internal_bytes.as_slice())
        .bind(&v1_event.id)
        .bind(&v1_event.name)
        .bind(native_step_state::go_json::go_json(&v1_event.data).unwrap())
        .bind(native_step_state::go_json::go_json(&v1_event.user).unwrap())
        .bind(&v1_event.v)
        .bind(crate::intake::sqlite_timestamp(v1_event.ts))
        .bind(crate::intake::sqlite_timestamp(v1_source.received_at_ms()))
        .execute(&fixture.pool)
        .await
        .unwrap();
        seed_direct_start_state(&fixture, &v1_source, &v1_witness).await;
        enqueue_direct_start(&fixture, &v1_source, &v1_witness).await;
        let v1_faults = DirectTerminalFaults::default();
        v1_faults.fail_once(DirectTerminalFaultPoint::AfterSqlProjection);
        let v1_finalizer = DirectTerminalFinalizer::new_with_queue_keys(
            fixture.pool.clone(),
            fixture.queue.connection_clone(),
            fixture.queue.keys().clone(),
        )
        .with_faults(v1_faults);
        let (v1_tx, v1_rx) = oneshot::channel::<Result<(), String>>();
        let v1_tx = Arc::new(std::sync::Mutex::new(Some(v1_tx)));
        let v1_runner_finalizer = v1_finalizer.clone();
        let v1_runner = move |info, item| {
            let finalizer = v1_runner_finalizer.clone();
            let sender = v1_tx.clone();
            async move {
                let result = finalizer
                    .finish_claimed(
                        &info,
                        &item,
                        DirectTerminalEnd::Completed(TerminalOutputV1::RawJson("null".into())),
                    )
                    .await
                    .map(|_| ())
                    .map_err(|error| error.to_string());
                if let Some(sender) = sender.lock().unwrap().take() {
                    let _ = sender.send(result);
                }
                Ok::<(), RunError>(())
            }
        };
        let (v1_shutdown_tx, v1_shutdown_rx) = oneshot::channel::<()>();
        let v1_consumer = tokio::spawn(consume(
            fixture.queue.clone(),
            ConsumerOptions {
                workers: 5,
                partition_workers: 1,
                poll_tick: Duration::from_millis(10),
                sequential: false,
                scavenger: false,
                retry_interval: Some(Duration::from_millis(10)),
                ..ConsumerOptions::default()
            },
            v1_runner,
            async move {
                let _ = v1_shutdown_rx.await;
            },
        ));
        let v1_finish = tokio::time::timeout(Duration::from_secs(8), v1_rx)
            .await
            .expect("V1 terminal receipt did not finish")
            .unwrap();
        assert!(
            matches!(&v1_finish, Err(error) if error.contains("AfterSqlProjection")),
            "the V1 pending row retains its existing recovery boundary: {v1_finish:?}"
        );
        v1_shutdown_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(4), v1_consumer)
            .await
            .expect("V1 mixed-page consumer did not stop")
            .unwrap()
            .unwrap();
        let pending_before_reopen: i64 = redis::cmd("ZCARD")
            .arg(&keys.pending)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(pending_before_reopen, 2);
        crate::run_trace::enqueue_step_run_trace_receipt(
            &fixture.pool,
            &trace_identity,
            Some("pending-recovery-group"),
            "pending-recovery",
            "pending recovery",
            "StepRun",
            0,
            fixture.now_ms,
            fixture.now_ms + 1,
            Some(r#"{"recovered":true}"#),
        )
        .await
        .unwrap();

        fixture.reopen_sqlite().await;
        let reopened_outboxes: i64 = sqlx::query_scalar("SELECT count(*) FROM native_outbox")
            .fetch_one(&fixture.pool)
            .await
            .expect("the reopened SQLite snapshot retains its native outbox");
        assert!(reopened_outboxes > 0);
        fixture.restart_valkey().await;
        let reopened_connection = fixture.reopened_valkey_connection().await;
        let recovery = DirectTerminalFinalizer::new_with_queue_keys(
            fixture.pool.clone(),
            reopened_connection.clone(),
            fixture.queue.keys().clone(),
        );
        assert_eq!(recovery.recover_pending_page_for_test(64).await.unwrap(), 2);
        let recovered_trace_output: Option<String> = sqlx::query_scalar(
            "SELECT output FROM spans WHERE run_id=? AND name='executor.step'
             AND json_extract(attributes, '$.\"step.id\"')='pending-recovery'",
        )
        .bind(&fixture.run_id)
        .fetch_optional(&fixture.pool)
        .await
        .unwrap();
        assert_eq!(
            recovered_trace_output.as_deref(),
            Some(r#"{"recovered":true}"#)
        );
        let pending_trace_receipts: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_run_trace_receipts WHERE run_id=?")
                .bind(&fixture.run_id)
                .fetch_one(&fixture.pool)
                .await
                .unwrap();
        assert_eq!(pending_trace_receipts, 0);
        let mut reopened_connection = reopened_connection;
        let pending_after_recovery: i64 = redis::cmd("ZCARD")
            .arg(&keys.pending)
            .query_async(&mut reopened_connection)
            .await
            .unwrap();
        assert_eq!(pending_after_recovery, 0);
        let v1_receipt: Vec<u8> = redis::cmd("HGET")
            .arg(&keys.receipts)
            .arg(&v1_run_id)
            .query_async(&mut reopened_connection)
            .await
            .unwrap();
        let v1_digest = crate::operation_store::terminal_store::digest(&v1_receipt);
        for (run_id, digest) in [
            (&fixture.run_id, terminal.digest()),
            (&v1_run_id, v1_digest.as_str()),
        ] {
            let marked_digest: Option<String> = redis::cmd("HGET")
                .arg(&keys.projected)
                .arg(run_id)
                .query_async(&mut reopened_connection)
                .await
                .unwrap();
            assert_eq!(marked_digest.as_deref(), Some(digest));
        }
        let (v2_projection_count, v1_projection_count): (i64, i64) = sqlx::query_as(
            "SELECT\n               (SELECT count(*) FROM native_finalizations WHERE run_id=?),\n               (SELECT count(*) FROM native_finalizations WHERE run_id=?)",
        )
        .bind(run.as_slice())
        .bind(v1_run.as_slice())
        .fetch_one(&fixture.pool)
        .await
        .unwrap();
        assert_eq!((v2_projection_count, v1_projection_count), (1, 1));
        let recovered_v2_payload: String =
            sqlx::query_scalar("SELECT payload FROM native_finalizations WHERE run_id=?")
                .bind(run.as_slice())
                .fetch_one(&fixture.pool)
                .await
                .unwrap();
        assert_eq!(recovered_v2_payload.as_bytes(), terminal.as_bytes());
        let recovered_v1_payload: String =
            sqlx::query_scalar("SELECT payload FROM native_finalizations WHERE run_id=?")
                .bind(v1_run.as_slice())
                .fetch_one(&fixture.pool)
                .await
                .unwrap();
        assert_eq!(recovered_v1_payload.as_bytes(), v1_receipt.as_slice());
        let child_counts: (i64, i64) = sqlx::query_as(
            "SELECT\n               (SELECT count(*) FROM function_runs WHERE function_id=?),\n               (SELECT count(*) FROM native_outbox WHERE dedupe_key=? AND kind='schedule_run')",
        )
        .bind(&child_function)
        .bind(format!("schedule:{child_run_id}"))
        .fetch_one(&fixture.pool)
        .await
        .unwrap();
        assert_eq!(
            child_counts,
            (1, 1),
            "page replay does not rematch or duplicate the sealed child"
        );
        let sidecars: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(run.as_slice())
                .fetch_one(&fixture.pool)
                .await
                .unwrap();
        assert_eq!(sidecars, 1);

        redis::cmd("HSET")
            .arg(&keys.projected)
            .arg(&fixture.run_id)
            .arg("tampered-digest")
            .query_async::<()>(&mut reopened_connection)
            .await
            .unwrap();
        redis::cmd("ZADD")
            .arg(&keys.pending)
            .arg(fixture.now_ms)
            .arg(&fixture.run_id)
            .query_async::<()>(&mut reopened_connection)
            .await
            .unwrap();
        assert!(matches!(
            recovery.recover_pending_page_for_test(64).await,
            Err(DirectTerminalError::Invalid(_))
        ));
        let pending_after_digest_tamper: i64 = redis::cmd("ZCARD")
            .arg(&keys.pending)
            .query_async(&mut reopened_connection)
            .await
            .unwrap();
        assert_eq!(pending_after_digest_tamper, 1);
        redis::cmd("HSET")
            .arg(&keys.projected)
            .arg(&fixture.run_id)
            .arg(terminal.digest())
            .query_async::<()>(&mut reopened_connection)
            .await
            .unwrap();
        assert_eq!(recovery.recover_pending_page_for_test(64).await.unwrap(), 1);

        sqlx::query("DROP TRIGGER native_terminal_evidence_v2_update")
            .execute(&fixture.pool)
            .await
            .unwrap();
        redis::cmd("ZADD")
            .arg(&keys.pending)
            .arg(fixture.now_ms)
            .arg(&fixture.run_id)
            .query_async::<()>(&mut reopened_connection)
            .await
            .unwrap();
        sqlx::query("UPDATE native_terminal_evidence_v2 SET evidence='{}' WHERE run_id=?")
            .bind(run.as_slice())
            .execute(&fixture.pool)
            .await
            .unwrap();
        assert!(matches!(
            recovery.recover_pending_page_for_test(64).await,
            Err(DirectTerminalError::Sql(
                crate::operation_store::StoreError::InvalidSnapshot
            ))
        ));
        let pending_after_proof_tamper: i64 = redis::cmd("ZCARD")
            .arg(&keys.pending)
            .query_async(&mut reopened_connection)
            .await
            .unwrap();
        assert_eq!(pending_after_proof_tamper, 1);
    }

    #[tokio::test]
    async fn inactive_v2_direct_nested_child_pending_recovery_rechecks_ancestor_before_writes() {
        let (fixture, _, _, parent_terminal, _, _, _, child_function) = direct_v2_fixture().await;
        let parent_run = run_bytes(&fixture.run_id).unwrap();
        crate::operation_store::terminal_store::project_direct_v2_for_test(
            &fixture.pool,
            &parent_terminal,
            None,
        )
        .await
        .unwrap();

        let evidence_bytes: String =
            sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(parent_run.as_slice())
                .fetch_one(&fixture.pool)
                .await
                .unwrap();
        let evidence =
            crate::compact_terminal_evidence::CompactMatchEvidenceV2::from_bounded_bytes(
                evidence_bytes.as_bytes(),
            )
            .unwrap();
        let child = evidence
            .matches
            .iter()
            .find_map(|decision| match &decision.disposition {
                crate::compact_terminal_evidence::CompactMatchDispositionV2::Scheduled {
                    scheduled,
                } => Some(scheduled),
                _ => None,
            })
            .expect("the real V2 parent match scheduled a child");
        let child_run = child.run.run_id;
        let child_run_id = Ulid::from_bytes(child_run).to_string();
        let (child_source_payload, child_prepared_payload, child_prepared_sha256): (
            String,
            String,
            String,
        ) = sqlx::query_as(
            "SELECT payload,prepared_payload,prepared_sha256 FROM native_outbox
             WHERE id=? AND kind='schedule_run'",
        )
        .bind(child.outbox.id)
        .fetch_one(&fixture.pool)
        .await
        .unwrap();
        let child_source =
            VersionedScheduleSource::from_bytes(child_source_payload.as_bytes()).unwrap();
        assert_eq!(child_source.identity().run_id, child_run_id);
        assert_eq!(
            crate::operation_store::terminal_store::digest(child_source_payload.as_bytes()),
            child.outbox.payload_sha256
        );
        let child_witness = PreparedScheduleV1::from_bytes_versioned(
            child_prepared_payload.as_bytes(),
            &child_prepared_sha256,
        )
        .unwrap();
        assert_eq!(child_witness.source_digest(), child.outbox.payload_sha256);
        assert_eq!(child_witness.run_id(), child_run_id);

        // The parent match is already sealed. Removing its mutable registration
        // proves replay uses that receipt instead of rematching the event.
        sqlx::query("UPDATE functions SET config='{}',archived_at=1 WHERE id=?")
            .bind(&child_function)
            .execute(&fixture.pool)
            .await
            .unwrap();
        sqlx::query("DELETE FROM native_function_event_dedupe WHERE function_id=?")
            .bind(&child_function)
            .execute(&fixture.pool)
            .await
            .unwrap();

        let retained = crate::operation_store::retained_source_for_pending_recovery_for_test(
            &fixture.pool,
            child_run,
        )
        .await
        .unwrap();
        assert!(retained.versioned.is_some());
        let binding = terminal_binding(&retained.facts, retained.witness.metadata()).unwrap();
        let finished_at_ms = retained.source.scheduled_at_ms() + 100;
        let finished_at = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(finished_at_ms)
            .unwrap()
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let lifecycle_ids = vec![];
        let child_terminal = TerminalPayloadView::new_compact_v2(
            &binding,
            CompactTerminalInputV2 {
                status: TerminalStatus::Completed,
                finished_at_ms,
                finished_at,
                output: TerminalOutputV1::RawJson("null".into()),
                error_json: None,
                lifecycle_ids,
                deferred_events: vec![],
                attempt: 0,
                group_id: None,
                history_result: None,
            },
        )
        .unwrap();

        let keys = DirectTerminalKeys::new(fixture.queue.keys());
        let mut connection = fixture.queue.connection_clone();
        redis::cmd("HSET")
            .arg(&keys.receipts)
            .arg(&child_run_id)
            .arg(child_terminal.as_bytes())
            .query_async::<()>(&mut connection)
            .await
            .unwrap();
        redis::cmd("ZADD")
            .arg(&keys.pending)
            .arg(fixture.now_ms)
            .arg(&child_run_id)
            .query_async::<()>(&mut connection)
            .await
            .unwrap();
        let recovery = DirectTerminalFinalizer::new_with_queue_keys(
            fixture.pool.clone(),
            fixture.queue.connection_clone(),
            fixture.queue.keys().clone(),
        );
        assert_eq!(recovery.recover_pending_page_for_test(64).await.unwrap(), 1);
        let direct_replay = recovery
            .recover_v2_run_for_test(&child_run_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(direct_replay.as_bytes(), child_terminal.as_bytes());
        let child_finalization: String =
            sqlx::query_scalar("SELECT payload FROM native_finalizations WHERE run_id=?")
                .bind(child_run.as_slice())
                .fetch_one(&fixture.pool)
                .await
                .unwrap();
        assert_eq!(child_finalization.as_bytes(), child_terminal.as_bytes());
        let child_sidecars: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(child_run.as_slice())
                .fetch_one(&fixture.pool)
                .await
                .unwrap();
        assert_eq!(child_sidecars, 1);
        let schedule_count_before_tamper: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_outbox WHERE kind='schedule_run'")
                .fetch_one(&fixture.pool)
                .await
                .unwrap();
        assert_eq!(schedule_count_before_tamper, 2);

        sqlx::query("DROP TRIGGER native_terminal_evidence_v2_update")
            .execute(&fixture.pool)
            .await
            .unwrap();
        sqlx::query(
            "UPDATE native_terminal_evidence_v2
             SET evidence=json_set(evidence,'$.parent_run.row_sha256',printf('%064d',1))
             WHERE run_id=?",
        )
        .bind(parent_run.as_slice())
        .execute(&fixture.pool)
        .await
        .unwrap();
        let invalid_parent_evidence: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_terminal_evidence_v2_invalid WHERE run_id=?",
        )
        .bind(parent_run.as_slice())
        .fetch_one(&fixture.pool)
        .await
        .unwrap();
        assert_eq!(
            invalid_parent_evidence, 0,
            "the ancestor tamper keeps SQL shape valid"
        );

        redis::cmd("ZADD")
            .arg(&keys.pending)
            .arg(fixture.now_ms)
            .arg(&child_run_id)
            .query_async::<()>(&mut connection)
            .await
            .unwrap();
        assert!(
            recovery.recover_pending_page_for_test(64).await.is_err(),
            "a tampered V2 ancestor must fail closed during child projection revalidation"
        );
        assert!(
            recovery
                .recover_v2_run_for_test(&child_run_id)
                .await
                .is_err(),
            "single-run recovery must revalidate the same nested lineage"
        );
        let pending_after_tamper: i64 = redis::cmd("ZCARD")
            .arg(&keys.pending)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(pending_after_tamper, 1);
        let child_finalization_after_tamper: String =
            sqlx::query_scalar("SELECT payload FROM native_finalizations WHERE run_id=?")
                .bind(child_run.as_slice())
                .fetch_one(&fixture.pool)
                .await
                .unwrap();
        assert_eq!(
            child_finalization_after_tamper.as_bytes(),
            child_terminal.as_bytes()
        );
        let schedule_count_after_tamper: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_outbox WHERE kind='schedule_run'")
                .fetch_one(&fixture.pool)
                .await
                .unwrap();
        assert_eq!(schedule_count_after_tamper, schedule_count_before_tamper);
    }

    #[derive(Debug, PartialEq)]
    struct NineLinkProjectionSnapshot {
        table_counts: (i64, i64, i64, i64, i64, i64, i64, i64, i64, i64),
        finalization: String,
        evidence: String,
        outbox_payload: String,
        terminal_links: Vec<(String, String, Option<i64>)>,
        finish: Option<(String, String, i64, String)>,
    }

    async fn nine_link_projection_snapshot(
        pool: &sqlx::SqlitePool,
        run: [u8; 16],
        run_id: &str,
    ) -> NineLinkProjectionSnapshot {
        let table_counts = sqlx::query_as(
            "SELECT
                (SELECT count(*) FROM native_finalizations),
                (SELECT count(*) FROM native_terminal_evidence_v2),
                (SELECT count(*) FROM native_terminal_links),
                (SELECT count(*) FROM function_finishes),
                (SELECT count(*) FROM events),
                (SELECT count(*) FROM native_outbox),
                (SELECT count(*) FROM spans),
                (SELECT count(*) FROM native_operation_intents),
                (SELECT count(*) FROM native_run_status),
                (SELECT count(*) FROM native_run_owners)",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        let finalization =
            sqlx::query_scalar("SELECT payload FROM native_finalizations WHERE run_id=?")
                .bind(run.as_slice())
                .fetch_one(pool)
                .await
                .unwrap();
        let evidence =
            sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(run.as_slice())
                .fetch_one(pool)
                .await
                .unwrap();
        let outbox_payload =
            sqlx::query_scalar("SELECT payload FROM native_outbox WHERE dedupe_key=?")
                .bind(format!("schedule:{run_id}"))
                .fetch_one(pool)
                .await
                .unwrap();
        let terminal_links = sqlx::query_as(
            "SELECT kind,role,target_rowid FROM native_terminal_links
             WHERE receipt_run_id=? ORDER BY kind,role",
        )
        .bind(run.as_slice())
        .fetch_all(pool)
        .await
        .unwrap();
        let finish = sqlx::query_as(
            "SELECT status,output,completed_step_count,created_at
             FROM function_finishes WHERE run_id=?",
        )
        .bind(run.as_slice())
        .fetch_optional(pool)
        .await
        .unwrap();
        NineLinkProjectionSnapshot {
            table_counts,
            finalization,
            evidence,
            outbox_payload,
            terminal_links,
            finish,
        }
    }

    #[tokio::test]
    async fn inactive_v4_nine_link_pending_recovery_keeps_receipt_and_projection_unchanged() {
        let (pool, terminal, run) = crate::compact_terminal_evidence::tests::
            compact_ancestry_global_budget_tests::seed_nine_link_pending_recovery_fixture()
                .await;
        assert_eq!(terminal.version(), 2);
        assert_eq!(terminal.source().run_id, run);

        let valkey_fixture = Fixture::new().await;
        let keys = DirectTerminalKeys::new(valkey_fixture.queue.keys());
        let run_id = crate::intake::ulid_string(&run);
        let mut connection = valkey_fixture.queue.connection_clone();
        redis::cmd("HSET")
            .arg(&keys.receipts)
            .arg(&run_id)
            .arg(terminal.as_bytes())
            .query_async::<()>(&mut connection)
            .await
            .unwrap();
        redis::cmd("ZADD")
            .arg(&keys.pending)
            .arg(valkey_fixture.now_ms)
            .arg(&run_id)
            .query_async::<()>(&mut connection)
            .await
            .unwrap();

        let recovery = DirectTerminalFinalizer::new_with_queue_keys(
            pool.clone(),
            valkey_fixture.queue.connection_clone(),
            valkey_fixture.queue.keys().clone(),
        );
        let before = nine_link_projection_snapshot(&pool, run, &run_id).await;

        let page_result = recovery.recover_pending_page_for_test(64).await;
        assert!(
            matches!(
                &page_result,
                Err(DirectTerminalError::Sql(
                    crate::operation_store::StoreError::UnsupportedSource
                ))
            ),
            "pending-page recovery must reject the nine-link ancestry at the global budget: {page_result:?}"
        );
        let pending_after_page: i64 = redis::cmd("ZCARD")
            .arg(&keys.pending)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(pending_after_page, 1);

        let single_result = recovery.recover_v2_run_for_test(&run_id).await;
        assert!(
            matches!(
                &single_result,
                Err(DirectTerminalError::Sql(
                    crate::operation_store::StoreError::UnsupportedSource
                ))
            ),
            "single-run recovery must reject the same nine-link ancestry: {single_result:?}"
        );
        let after = nine_link_projection_snapshot(&pool, run, &run_id).await;
        assert_eq!(
            after, before,
            "failed ancestry projection leaves SQL effects intact"
        );

        let receipt_after: Vec<u8> = redis::cmd("HGET")
            .arg(&keys.receipts)
            .arg(&run_id)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(receipt_after, terminal.as_bytes());
        let pending_after_recovery: i64 = redis::cmd("ZCARD")
            .arg(&keys.pending)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(pending_after_recovery, 1);
        let pending_score: Option<f64> = redis::cmd("ZSCORE")
            .arg(&keys.pending)
            .arg(&run_id)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(pending_score, Some(valkey_fixture.now_ms as f64));
    }

    #[tokio::test]
    async fn inactive_v4_mixed_pending_recovery_keeps_receipt_until_ancestor_is_restored() {
        let mixed =
            crate::compact_terminal_evidence::tests::seed_mixed_v4_pending_recovery_fixture().await;
        assert!(mixed.source.members.iter().any(|member| matches!(
            member.provenance.as_ref(),
            Some(native_step_state::terminal::TerminalProvenanceWire::V1(_))
        )));
        assert!(mixed.source.members.iter().any(|member| matches!(
            member.provenance.as_ref(),
            Some(native_step_state::terminal::TerminalProvenanceWire::V2(_))
        )));
        assert_eq!(mixed.terminal.version(), 2);
        assert_eq!(mixed.terminal.source().run_id, mixed.run_id);

        let valkey_fixture = Fixture::new().await;
        let keys = DirectTerminalKeys::new(valkey_fixture.queue.keys());
        let run_id = crate::intake::ulid_string(&mixed.run_id);
        let mut connection = valkey_fixture.queue.connection_clone();
        redis::cmd("HSET")
            .arg(&keys.receipts)
            .arg(&run_id)
            .arg(mixed.terminal.as_bytes())
            .query_async::<()>(&mut connection)
            .await
            .unwrap();
        redis::cmd("ZADD")
            .arg(&keys.pending)
            .arg(valkey_fixture.now_ms)
            .arg(&run_id)
            .query_async::<()>(&mut connection)
            .await
            .unwrap();
        let recovery = DirectTerminalFinalizer::new_with_queue_keys(
            mixed.pool.clone(),
            valkey_fixture.queue.connection_clone(),
            valkey_fixture.queue.keys().clone(),
        );

        let parent_run = mixed.parent_terminal.source().run_id;
        let original_evidence: String =
            sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(parent_run.as_slice())
                .fetch_one(&mixed.pool)
                .await
                .unwrap();
        let witness_before: String =
            sqlx::query_scalar("SELECT prepared_payload FROM native_outbox WHERE dedupe_key=?")
                .bind(format!("schedule:{run_id}"))
                .fetch_one(&mixed.pool)
                .await
                .unwrap();
        let outbox_count_before: i64 = sqlx::query_scalar("SELECT count(*) FROM native_outbox")
            .fetch_one(&mixed.pool)
            .await
            .unwrap();

        sqlx::query("DROP TRIGGER IF EXISTS native_terminal_evidence_v2_update")
            .execute(&mixed.pool)
            .await
            .unwrap();
        let mut tampered =
            crate::compact_terminal_evidence::CompactMatchEvidenceV2::from_bounded_bytes(
                original_evidence.as_bytes(),
            )
            .unwrap();
        tampered.generated_events[256].rowid += 1_000;
        let tampered_evidence = String::from_utf8(tampered.bounded_bytes().unwrap()).unwrap();
        sqlx::query("UPDATE native_terminal_evidence_v2 SET evidence=? WHERE run_id=?")
            .bind(&tampered_evidence)
            .bind(parent_run.as_slice())
            .execute(&mixed.pool)
            .await
            .unwrap();

        assert!(
            recovery.recover_pending_page_for_test(64).await.is_err(),
            "the mixed V1/V2 V4 source must revalidate every ancestor before projection"
        );
        assert!(
            recovery.recover_v2_run_for_test(&run_id).await.is_err(),
            "single recovery must use the same V4 source binding and ancestor validation"
        );
        let evidence_after_rejection: String =
            sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(parent_run.as_slice())
                .fetch_one(&mixed.pool)
                .await
                .unwrap();
        assert_eq!(
            evidence_after_rejection.as_bytes(),
            tampered_evidence.as_bytes()
        );
        let receipt_after_rejection: Vec<u8> = redis::cmd("HGET")
            .arg(&keys.receipts)
            .arg(&run_id)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(receipt_after_rejection, mixed.terminal.as_bytes());
        let pending_after_rejection: i64 = redis::cmd("ZCARD")
            .arg(&keys.pending)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(pending_after_rejection, 1);
        let child_finalizations: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_finalizations WHERE run_id=?")
                .bind(mixed.run_id.as_slice())
                .fetch_one(&mixed.pool)
                .await
                .unwrap();
        let child_evidence: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(mixed.run_id.as_slice())
                .fetch_one(&mixed.pool)
                .await
                .unwrap();
        let outbox_count_after_rejection: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_outbox")
                .fetch_one(&mixed.pool)
                .await
                .unwrap();
        assert_eq!((child_finalizations, child_evidence), (0, 0));
        assert_eq!(outbox_count_after_rejection, outbox_count_before);

        sqlx::query("UPDATE native_terminal_evidence_v2 SET evidence=? WHERE run_id=?")
            .bind(&original_evidence)
            .bind(parent_run.as_slice())
            .execute(&mixed.pool)
            .await
            .unwrap();
        let retained = crate::operation_store::retained_source_for_pending_recovery_for_test(
            &mixed.pool,
            mixed.run_id,
        )
        .await
        .unwrap();
        assert!(retained.versioned.is_some());
        assert_eq!(recovery.recover_pending_page_for_test(64).await.unwrap(), 1);
        let pending_after_replay: i64 = redis::cmd("ZCARD")
            .arg(&keys.pending)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(pending_after_replay, 0);
        let replayed = recovery
            .recover_v2_run_for_test(&run_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(replayed.as_bytes(), mixed.terminal.as_bytes());
        let child_payload: String =
            sqlx::query_scalar("SELECT payload FROM native_finalizations WHERE run_id=?")
                .bind(mixed.run_id.as_slice())
                .fetch_one(&mixed.pool)
                .await
                .unwrap();
        assert_eq!(child_payload.as_bytes(), mixed.terminal.as_bytes());
        let finalization_count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_finalizations WHERE run_id=?")
                .bind(mixed.run_id.as_slice())
                .fetch_one(&mixed.pool)
                .await
                .unwrap();
        let sidecar_count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_terminal_evidence_v2 WHERE run_id=?")
                .bind(mixed.run_id.as_slice())
                .fetch_one(&mixed.pool)
                .await
                .unwrap();
        let witness_after: String =
            sqlx::query_scalar("SELECT prepared_payload FROM native_outbox WHERE dedupe_key=?")
                .bind(format!("schedule:{run_id}"))
                .fetch_one(&mixed.pool)
                .await
                .unwrap();
        assert_eq!((finalization_count, sidecar_count), (1, 1));
        assert_eq!(witness_after.as_bytes(), witness_before.as_bytes());
    }

    #[tokio::test]
    async fn inactive_v2_direct_pending_page_keeps_receipt_pending_after_sql_deadline() {
        let (fixture, source, witness, terminal, _, _, _, _) =
            direct_v2_fixture_with_input_count(2).await;
        seed_direct_start_state(&fixture, &source, &witness).await;

        let keys = DirectTerminalKeys::new(fixture.queue.keys());
        let mut connection = fixture.queue.connection_clone();
        redis::cmd("HSET")
            .arg(&keys.receipts)
            .arg(&fixture.run_id)
            .arg(terminal.as_bytes())
            .query_async::<()>(&mut connection)
            .await
            .unwrap();
        redis::cmd("ZADD")
            .arg(&keys.pending)
            .arg(fixture.now_ms)
            .arg(&fixture.run_id)
            .query_async::<()>(&mut connection)
            .await
            .unwrap();

        sqlx::query("PRAGMA busy_timeout = 30000")
            .execute(&fixture.pool)
            .await
            .unwrap();
        let blocker_pool = fixture.sqlite_blocker_pool().await;
        let mut blocker = blocker_pool.acquire().await.unwrap();
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut *blocker)
            .await
            .unwrap();
        let recovery = DirectTerminalFinalizer::new_with_queue_keys(
            fixture.pool.clone(),
            fixture.queue.connection_clone(),
            fixture.queue.keys().clone(),
        );
        let result = tokio::time::timeout(
            Duration::from_secs(7),
            recovery.recover_pending_page_for_test(64),
        )
        .await
        .expect("blocked V2 SQLite projection did not reach its SQL deadline");
        assert!(
            matches!(result, Err(DirectTerminalError::SqlDeadline)),
            "blocked projection must report the unchanged SQL deadline: {result:?}"
        );
        let pending_after_timeout: i64 = redis::cmd("ZCARD")
            .arg(&keys.pending)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(pending_after_timeout, 1);

        sqlx::query("ROLLBACK")
            .execute(&mut *blocker)
            .await
            .unwrap();
        drop(blocker);
        assert_eq!(recovery.recover_pending_page_for_test(64).await.unwrap(), 1);
        let pending_after_retry: i64 = redis::cmd("ZCARD")
            .arg(&keys.pending)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(pending_after_retry, 0);
        let run = run_bytes(&fixture.run_id).unwrap();
        let projected_payload: String =
            sqlx::query_scalar("SELECT payload FROM native_finalizations WHERE run_id=?")
                .bind(run.as_slice())
                .fetch_one(&fixture.pool)
                .await
                .unwrap();
        assert_eq!(projected_payload.as_bytes(), terminal.as_bytes());
    }

    #[tokio::test]
    async fn inactive_v2_direct_rejects_a_stale_queue_lease_before_receipt_write() {
        let (fixture, source, witness, terminal, _, _, _, _) = direct_v2_fixture().await;
        enqueue_direct_start(&fixture, &source, &witness).await;
        let queue_keys = fixture.queue.keys().clone();
        let finalizer = DirectTerminalFinalizer::new_with_queue_keys(
            fixture.pool.clone(),
            fixture.queue.connection_clone(),
            queue_keys.clone(),
        );
        let (result_tx, result_rx) = oneshot::channel::<Result<bool, String>>();
        let result_tx = Arc::new(std::sync::Mutex::new(Some(result_tx)));
        let runner_finalizer = finalizer.clone();
        let runner_terminal = terminal.clone();
        let runner_queue_keys = queue_keys.clone();
        let runner_connection = fixture.queue.connection_clone();
        let runner = move |info: RunInfo, item: Item| {
            let finalizer = runner_finalizer.clone();
            let terminal = runner_terminal.clone();
            let sender = result_tx.clone();
            let queue_keys = runner_queue_keys.clone();
            let mut connection = runner_connection.clone();
            async move {
                redis::cmd("ZREM")
                    .arg(queue_keys.scavenger_index(&item.identifier.function_id))
                    .arg(&info.job_id)
                    .query_async::<()>(&mut connection)
                    .await
                    .unwrap();
                let result = finalizer
                    .finish_v2_claimed_for_test(&info, &item, &terminal)
                    .await
                    .map_err(|error| error.to_string());
                if let Some(sender) = sender.lock().unwrap().take() {
                    let _ = sender.send(result);
                }
                Ok::<(), RunError>(())
            }
        };
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let consumer = tokio::spawn(consume(
            fixture.queue.clone(),
            ConsumerOptions {
                workers: 5,
                partition_workers: 1,
                poll_tick: Duration::from_millis(10),
                sequential: false,
                scavenger: false,
                retry_interval: Some(Duration::from_millis(10)),
                ..ConsumerOptions::default()
            },
            runner,
            async move {
                let _ = shutdown_rx.await;
            },
        ));
        let result = tokio::time::timeout(Duration::from_secs(8), result_rx)
            .await
            .expect("stale-lease V2 finish did not run")
            .unwrap();
        assert!(
            matches!(result, Err(ref message) if message.contains("lease was lost")),
            "a stale lease must fail closed before receipt persistence: {result:?}"
        );
        shutdown_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(4), consumer)
            .await
            .expect("stale-lease V2 consumer did not stop")
            .unwrap()
            .unwrap();

        let keys = DirectTerminalKeys::new(fixture.queue.keys());
        let mut connection = fixture.queue.connection_clone();
        let receipt: Option<Vec<u8>> = redis::cmd("HGET")
            .arg(&keys.receipts)
            .arg(&fixture.run_id)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(receipt, None);
        let pending: i64 = redis::cmd("ZCARD")
            .arg(&keys.pending)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(pending, 0);
        let run = run_bytes(&fixture.run_id).unwrap();
        let projected: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_finalizations WHERE run_id=?")
                .bind(run.as_slice())
                .fetch_one(&fixture.pool)
                .await
                .unwrap();
        assert_eq!(projected, 0);
    }

    #[tokio::test]
    async fn inactive_v2_direct_rejects_wrong_owner_and_malformed_receipt() {
        let (fixture, _, _, terminal, _, _, _, _) = direct_v2_fixture().await;
        let run = run_bytes(&fixture.run_id).unwrap();
        let authority = match &terminal.source().authority {
            native_step_state::operation::SourceAuthority::Schedule { outbox_id } => *outbox_id,
            _ => panic!("direct V2 fixture must have schedule authority"),
        };
        sqlx::query("DROP TRIGGER native_run_owners_owner_guard")
            .execute(&fixture.pool)
            .await
            .unwrap();
        sqlx::query("UPDATE native_run_owners SET owner='legacy' WHERE run_id=? AND outbox_id=?")
            .bind(&fixture.run_id)
            .bind(authority)
            .execute(&fixture.pool)
            .await
            .unwrap();
        assert!(matches!(
            crate::operation_store::terminal_store::project_direct_v2_for_test(
                &fixture.pool,
                &terminal,
                None,
            )
            .await,
            Err(crate::operation_store::StoreError::InvalidSource)
        ));
        let projected: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_finalizations WHERE run_id=?")
                .bind(run.as_slice())
                .fetch_one(&fixture.pool)
                .await
                .unwrap();
        assert_eq!(projected, 0);
        sqlx::query("UPDATE native_run_owners SET owner='direct' WHERE run_id=? AND outbox_id=?")
            .bind(&fixture.run_id)
            .bind(authority)
            .execute(&fixture.pool)
            .await
            .unwrap();
        sqlx::query("UPDATE native_run_status SET status='completed' WHERE run_id=?")
            .bind(run.as_slice())
            .execute(&fixture.pool)
            .await
            .unwrap();
        assert!(matches!(
            crate::operation_store::terminal_store::project_direct_v2_for_test(
                &fixture.pool,
                &terminal,
                None,
            )
            .await,
            Err(crate::operation_store::StoreError::InvalidSource)
        ));
        sqlx::query("UPDATE native_run_status SET status='queued' WHERE run_id=?")
            .bind(run.as_slice())
            .execute(&fixture.pool)
            .await
            .unwrap();

        let keys = DirectTerminalKeys::new(fixture.queue.keys());
        let mut connection = fixture.queue.connection_clone();
        redis::cmd("HSET")
            .arg(&keys.receipts)
            .arg(&fixture.run_id)
            .arg(b"{malformed-v2-receipt" as &[u8])
            .query_async::<()>(&mut connection)
            .await
            .unwrap();
        redis::cmd("ZADD")
            .arg(&keys.pending)
            .arg(fixture.now_ms)
            .arg(&fixture.run_id)
            .query_async::<()>(&mut connection)
            .await
            .unwrap();
        let finalizer = DirectTerminalFinalizer::new_with_queue_keys(
            fixture.pool.clone(),
            fixture.queue.connection_clone(),
            fixture.queue.keys().clone(),
        );
        assert!(matches!(
            finalizer.recover_pending_page_for_test(64).await,
            Err(DirectTerminalError::Invalid(_))
        ));
        let projected_after_malformed: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_finalizations WHERE run_id=?")
                .bind(run.as_slice())
                .fetch_one(&fixture.pool)
                .await
                .unwrap();
        assert_eq!(projected_after_malformed, 0);
        let mut pending_connection = fixture.queue.connection_clone();
        let pending: i64 = redis::cmd("ZCARD")
            .arg(&keys.pending)
            .query_async(&mut pending_connection)
            .await
            .unwrap();
        assert_eq!(pending, 1, "malformed receipt is not acknowledged");
    }

    #[tokio::test]
    async fn inactive_v2_direct_rejects_mismatched_source_witness_tenant_and_unsafe_journal() {
        let (fixture, source, witness, terminal, generated, _, _, _) = direct_v2_fixture().await;
        let authority = terminal.source().authority.clone();

        let ScheduleSource::PublicV1(mut changed_source) = source.clone() else {
            panic!("direct V2 fixture uses a public schedule source");
        };
        changed_source.event.data = json!({"changed": true});
        let changed_source = ScheduleSource::PublicV1(changed_source);
        let (changed_facts, changed_witness) =
            facts_and_witness_for_source(&changed_source, authority.clone(), fixture.now_ms);
        let changed_source_terminal =
            rebound_v2_terminal(changed_facts, &changed_witness, &terminal);
        assert!(matches!(
            crate::operation_store::terminal_store::project_direct_v2_for_test(
                &fixture.pool,
                &changed_source_terminal,
                None,
            )
            .await,
            Err(crate::operation_store::StoreError::InvalidSource)
        ));

        let alternate_witness = prepare_source(&source, fixture.now_ms + 1).unwrap();
        let mut witness_facts = terminal.source().clone();
        witness_facts.schedule_sha256 = alternate_witness.digest().to_owned();
        let changed_witness_terminal =
            rebound_v2_terminal(witness_facts, &alternate_witness, &terminal);
        assert!(matches!(
            crate::operation_store::terminal_store::project_direct_v2_for_test(
                &fixture.pool,
                &changed_witness_terminal,
                None,
            )
            .await,
            Err(crate::operation_store::StoreError::InvalidSource)
        ));

        let ScheduleSource::PublicV1(mut changed_tenant_source) = source else {
            panic!("direct V2 fixture uses a public schedule source");
        };
        changed_tenant_source.identity.env_id = "10000000-0000-4000-8000-000000000098".into();
        let changed_tenant_source = ScheduleSource::PublicV1(changed_tenant_source);
        let (tenant_facts, tenant_witness) =
            facts_and_witness_for_source(&changed_tenant_source, authority.clone(), fixture.now_ms);
        let changed_tenant_terminal = rebound_v2_terminal(tenant_facts, &tenant_witness, &terminal);
        assert!(matches!(
            crate::operation_store::terminal_store::project_direct_v2_for_test(
                &fixture.pool,
                &changed_tenant_terminal,
                None,
            )
            .await,
            Err(crate::operation_store::StoreError::InvalidSource)
        ));

        let run = terminal.source().run_id;
        let finalizations_before_unsafe_intent: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_finalizations WHERE run_id = ?")
                .bind(run.as_slice())
                .fetch_one(&fixture.pool)
                .await
                .unwrap();
        assert_eq!(finalizations_before_unsafe_intent, 0);

        sqlx::raw_sql("DROP TRIGGER native_operation_intents_insert_guard")
            .execute(&fixture.pool)
            .await
            .unwrap();
        let native_step_state::operation::SourceAuthority::Schedule { outbox_id } = authority
        else {
            panic!("direct V2 fixture uses schedule authority");
        };
        let unsafe_payload = b"{}";
        sqlx::query(
            "INSERT INTO native_operation_intents
             (operation_id, kind, run_id, source_kind, source_reference, source_outbox_id,
              schedule_sha256, operation_payload, operation_sha256, send_deadline_ms)
             VALUES ('direct-v2-unsafe-journal', 'terminal_intent', ?, 'schedule', ?, ?, ?, ?, ?, ?)",
        )
        .bind(run.as_slice())
        .bind(outbox_id.to_string())
        .bind(outbox_id)
        .bind(&terminal.source().schedule_sha256)
        .bind(unsafe_payload.as_slice())
        .bind(format!("{:x}", sha2::Sha256::digest(unsafe_payload)))
        .bind(fixture.now_ms + 60_000)
        .execute(&fixture.pool)
        .await
        .unwrap();
        assert!(matches!(
            crate::operation_store::terminal_store::project_direct_v2_for_test(
                &fixture.pool,
                &terminal,
                None,
            )
            .await,
            Err(crate::operation_store::StoreError::InvalidSource)
        ));
        let finalizations_after_unsafe_intent: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_finalizations WHERE run_id = ?")
                .bind(run.as_slice())
                .fetch_one(&fixture.pool)
                .await
                .unwrap();
        assert_eq!(finalizations_after_unsafe_intent, 0);
        let (generated_rows, generated_deliveries) =
            generated_sql_counts(&fixture.pool, &generated).await;
        assert_eq!((generated_rows, generated_deliveries), (0, 0));
        assert_eq!(witness.digest(), terminal.source().schedule_sha256);
    }
}
