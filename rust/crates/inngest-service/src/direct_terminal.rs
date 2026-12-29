//! Inactive direct-native finalization through a queue-slot receipt.
//!
//! The queue Lua write fences the current run-item lease and stores the exact
//! terminal payload before SQLite projects any effects. SQL projection is
//! transactional and idempotent; `direct_terminal_projected.lua` only clears
//! the bounded recovery index after the SQL receipt has been confirmed.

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
        let binding = terminal_binding(&retained.facts, &retained.witness)?;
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
        let binding = terminal_binding(&retained.facts, &retained.witness)?;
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
        let binding = terminal_binding(&retained.facts, &retained.witness)?;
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

    async fn persist_receipt(
        &self,
        info: &RunInfo,
        item: &Item,
        proposed: &TerminalPayload,
        binding: &TerminalBinding,
    ) -> Result<(TerminalPayload, bool), DirectTerminalError> {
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
            let reply: (String, Option<String>) = redis_deadline(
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
                    .arg(proposed.as_bytes())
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
                    let terminal = parse_terminal(&stored, binding)?;
                    let replayed =
                        reply.0 == "ALREADY" || terminal.as_bytes() != proposed.as_bytes();
                    if self
                        .faults
                        .take(DirectTerminalFaultPoint::AfterReceiptWrite)
                    {
                        return Err(DirectTerminalError::Injected(
                            DirectTerminalFaultPoint::AfterReceiptWrite,
                        ));
                    }
                    return Ok((terminal, replayed));
                }
                "CONFLICT" => {
                    let stored = reply.1.ok_or(DirectTerminalError::Invalid(
                        "conflicting receipt omitted bytes",
                    ))?;
                    return Ok((parse_terminal(&stored, binding)?, true));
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
    witness: &PreparedScheduleV1,
) -> Result<TerminalBinding, DirectTerminalError> {
    let metadata_identifier = witness
        .metadata()
        .get("id")
        .ok_or(DirectTerminalError::Invalid(
            "schedule witness has no identifier",
        ))?
        .clone();
    TerminalBinding::from_data(facts.clone(), metadata_identifier)
        .map_err(|_| DirectTerminalError::Invalid("retained terminal binding is invalid"))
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
        queue_item::hash_id,
        queue_store::{QueueKeys, QueueStore},
        run_state::{DeferStatus, DeferredRun, RunStateKeys, RunStateStore},
        schedule::{PreparedScheduleV1, ScheduleSource, prepare_source},
        terminal::ProjectionEventV1,
    };
    use serde_json::json;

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
}
