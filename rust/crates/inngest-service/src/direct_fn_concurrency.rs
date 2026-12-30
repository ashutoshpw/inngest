//! Durable function-scoped semaphore holds for the isolated direct worker.
//!
//! Go attaches function concurrency to the start queue item and releases it
//! only when the run finishes. This module keeps the equivalent hold in one
//! direct keyspace hash, with a run record that makes acquire/release replay
//! safe. Direct-mode registration, start admission and terminal recovery all
//! use this owner; the legacy scheduler does not.

use crate::direct_admission::FunctionHold;
use native_step_state::{
    queue_consumer::RunInfo,
    queue_item::{Item, KIND_START},
    queue_store::{QueueKeys, QueueStore},
    schedule::ScheduleSource,
    terminal::TerminalPayload,
};
use redis::{Script, aio::ConnectionLike};
#[cfg(test)]
use serde::Deserialize;
use serde::Serialize;
use serde_json::{Map, Value, json};
use sqlx::{Connection, Row, SqliteConnection, SqlitePool};
#[cfg(test)]
use std::collections::BTreeMap;
use std::{
    sync::{
        Arc, LazyLock,
        atomic::{AtomicU8, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};
use ulid::Ulid;

const MAX_FUNCTION_SEMAPHORES: usize = 8;
const MAX_CAPACITY: i64 = i32::MAX as i64;
const MAX_CONFIG_VERSION: i64 = (1_i64 << 53) - 1;
const MAX_RECOVERY_SCAN: usize = 64;
#[cfg(test)]
const MAX_RECORD_BYTES: usize = 16 * 1024;

static SET_CAPACITIES: LazyLock<Script> =
    LazyLock::new(|| Script::new(include_str!("direct_fn_concurrency_capacities.lua")));
#[cfg(test)]
static ACQUIRE: LazyLock<Script> =
    LazyLock::new(|| Script::new(include_str!("direct_fn_concurrency_acquire.lua")));
static RELEASE: LazyLock<Script> =
    LazyLock::new(|| Script::new(include_str!("direct_fn_concurrency_release.lua")));

#[derive(Debug)]
pub(crate) enum DirectFnConcurrencyError {
    Invalid(&'static str),
    Sql(sqlx::Error),
    RetainedSource(crate::operation_store::StoreError),
    Retryable(&'static str),
    Redis(redis::RedisError),
    Script(String),
    Injected(DirectFnConcurrencyFaultPoint),
}

impl std::fmt::Display for DirectFnConcurrencyError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(message) => formatter.write_str(message),
            Self::Sql(error) => write!(formatter, "direct function concurrency SQL: {error}"),
            Self::RetainedSource(error) => {
                write!(formatter, "direct function concurrency source: {error}")
            }
            Self::Retryable(message) => formatter.write_str(message),
            Self::Redis(error) => write!(formatter, "direct function concurrency Valkey: {error}"),
            Self::Script(message) => write!(formatter, "direct function concurrency: {message}"),
            Self::Injected(point) => {
                write!(formatter, "injected function concurrency fault: {point:?}")
            }
        }
    }
}

impl std::error::Error for DirectFnConcurrencyError {}

impl From<sqlx::Error> for DirectFnConcurrencyError {
    fn from(error: sqlx::Error) -> Self {
        Self::Sql(error)
    }
}

impl From<redis::RedisError> for DirectFnConcurrencyError {
    fn from(error: redis::RedisError) -> Self {
        Self::Redis(error)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub(crate) enum DirectFnConcurrencyFaultPoint {
    #[cfg(test)]
    AfterAcquireWrite = 1,
    AfterReleaseWrite = 2,
}

#[derive(Clone, Default)]
pub(crate) struct DirectFnConcurrencyFaults(Arc<AtomicU8>);

impl DirectFnConcurrencyFaults {
    #[cfg(test)]
    pub(crate) fn fail_once(&self, point: DirectFnConcurrencyFaultPoint) {
        self.0.store(point as u8, Ordering::SeqCst);
    }

    fn take(&self, point: DirectFnConcurrencyFaultPoint) -> bool {
        self.0
            .compare_exchange(point as u8, 0, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
    }
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum AcquireOutcome {
    NoFunctionLimit,
    Acquired,
    AlreadyHeld,
    Limited,
    Terminal,
}

/// A start was verified against its retained direct source and current
/// registration. The function hold is returned for the joint admission Lua
/// transaction, so it is acquired atomically with the start's step buckets
/// and throttle.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum PreparedStartAdmission {
    Terminal,
    Ready(Option<crate::direct_admission::FunctionHold>),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ReleaseOutcome {
    Released,
    AlreadyReleased,
}

#[cfg(test)]
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct Bucket {
    usage: String,
    capacity: String,
    limit: i64,
    weight: i64,
}

#[cfg(test)]
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct RunHold {
    version: u8,
    account_id: String,
    function_id: String,
    buckets: Vec<Bucket>,
}

#[derive(Clone, Debug)]
struct FunctionLimit {
    limit: i64,
    sem_id: String,
    evaluated_key_hash: String,
}

#[derive(Clone, Debug)]
struct FunctionLimitSpec {
    limit: i64,
    sem_id: String,
    key_expression: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
struct CapacityEntry {
    field: String,
    limit: i64,
}

/// A constructed, inactive native function-concurrency owner. It shares the
/// direct queue's Redis cluster tag, while SQL still binds each acquired run
/// to its exact direct schedule owner and retained source.
#[derive(Clone)]
pub(crate) struct DirectFnConcurrency<C> {
    pool: SqlitePool,
    connection: C,
    queue_keys: QueueKeys,
    faults: DirectFnConcurrencyFaults,
    #[cfg(test)]
    priority_handoff_protocol: Option<String>,
}

impl<C> DirectFnConcurrency<C>
where
    C: ConnectionLike + Clone + Send + Sync,
{
    pub(crate) fn new(pool: SqlitePool, connection: C, queue_keys: QueueKeys) -> Self {
        Self {
            pool,
            connection,
            queue_keys,
            faults: DirectFnConcurrencyFaults::default(),
            #[cfg(test)]
            priority_handoff_protocol: None,
        }
    }

    #[cfg(test)]
    /// Enables the inactive handoff protocol for deterministic Valkey tests.
    /// Production use requires an explicit mixed-worker rollout fence.
    pub(crate) fn with_priority_handoff_for_test(mut self) -> Self {
        self.priority_handoff_protocol =
            Some(crate::direct_admission::priority_handoff_protocol_value_for_test(1));
        self
    }

    #[cfg(test)]
    pub(crate) fn with_priority_handoff_epoch_for_test(mut self, epoch: u64) -> Self {
        self.priority_handoff_protocol =
            Some(crate::direct_admission::priority_handoff_protocol_value_for_test(epoch));
        self
    }

    #[cfg(test)]
    fn handoff_protocol_key(&self) -> String {
        format!(
            "{{{}}}:direct:admission-handoff:protocol",
            self.queue_keys.prefix
        )
    }

    #[cfg(test)]
    pub(crate) fn with_faults(mut self, faults: DirectFnConcurrencyFaults) -> Self {
        self.faults = faults;
        self
    }

    #[cfg(test)]
    pub(crate) fn fail_once_for_test(&self, point: DirectFnConcurrencyFaultPoint) {
        self.faults.fail_once(point);
    }

    #[cfg(test)]
    pub(crate) async fn acquire_record_for_test(
        &self,
        run_id: &str,
        hold: crate::direct_admission::FunctionHold,
    ) -> Result<AcquireOutcome, DirectFnConcurrencyError> {
        let record = normalized_hold(
            &hold.account_id,
            &hold.function_id,
            hold.buckets
                .into_iter()
                .map(|bucket| Bucket {
                    usage: bucket.usage,
                    capacity: bucket.capacity,
                    limit: bucket.limit,
                    weight: bucket.weight,
                })
                .collect(),
        )?;
        self.acquire_record(run_id, &record).await
    }

    #[cfg(test)]
    pub(crate) async fn release_record_for_test(
        &self,
        run_id: &str,
        account_id: &str,
        function_id: &str,
        terminal_bytes: &[u8],
    ) -> Result<ReleaseOutcome, DirectFnConcurrencyError> {
        self.release_record(run_id, account_id, function_id, terminal_bytes)
            .await
    }

    /// Synchronizes the fn-scoped capacities from the just-stored function
    /// registration. A start claim will fail closed until this exact capacity
    /// is present in the direct Redis namespace.
    pub(crate) async fn sync_registration(
        &self,
        account_id: &str,
        function_id: &str,
        version: i64,
        config: &Value,
    ) -> Result<(), DirectFnConcurrencyError> {
        if !(0..=MAX_CONFIG_VERSION).contains(&version) {
            return Err(DirectFnConcurrencyError::Invalid(
                "direct fn concurrency registration version is invalid",
            ));
        }
        let limits = parse_function_limit_specs(function_id, config)?;
        let entries = limits
            .iter()
            .map(|limit| CapacityEntry {
                field: capacity_field(account_id, &limit.sem_id),
                limit: limit.limit,
            })
            .collect::<Vec<_>>();
        self.set_capacities(account_id, function_id, version, &entries)
            .await
    }

    /// Acquires the current registered fn semaphore for one live `start` item.
    /// The SQL check is a source/tenant/direct-owner fence; the Valkey script
    /// then atomically checks every bucket and writes the per-run hold.
    #[cfg(test)]
    pub(crate) async fn acquire_claimed_start(
        &self,
        info: &RunInfo,
        item: &Item,
    ) -> Result<AcquireOutcome, DirectFnConcurrencyError> {
        let prepared = self.prepare_claimed_start(info, item).await?;
        let hold = match prepared {
            PreparedStartAdmission::Terminal => return Ok(AcquireOutcome::Terminal),
            PreparedStartAdmission::Ready(None) => return Ok(AcquireOutcome::NoFunctionLimit),
            PreparedStartAdmission::Ready(Some(hold)) => hold,
        };
        let record = normalized_hold(
            &hold.account_id,
            &hold.function_id,
            hold.buckets
                .into_iter()
                .map(|bucket| Bucket {
                    usage: bucket.usage,
                    capacity: bucket.capacity,
                    limit: bucket.limit,
                    weight: bucket.weight,
                })
                .collect(),
        )?;
        self.acquire_record(&item.identifier.run_id, &record).await
    }

    /// Validates a live start item and materializes its function hold without
    /// acquiring it. DirectAdmission consumes the hold in the same Valkey Lua
    /// transaction as the start's step constraints and throttle.
    pub(crate) async fn prepare_claimed_start(
        &self,
        info: &RunInfo,
        item: &Item,
    ) -> Result<PreparedStartAdmission, DirectFnConcurrencyError> {
        if item.kind != KIND_START {
            return Err(DirectFnConcurrencyError::Invalid(
                "function concurrency applies only to a start item",
            ));
        }
        self.verify_claim(info, item).await?;
        let run = Ulid::from_string(&item.identifier.run_id)
            .map_err(|_| DirectFnConcurrencyError::Invalid("start item run ID is malformed"))?;
        if self.has_terminal_receipt(&item.identifier.run_id).await? {
            return Ok(PreparedStartAdmission::Terminal);
        }
        let (source, config) = match self.load_direct_run(run.to_bytes(), item).await {
            Ok(loaded) => loaded,
            Err(error @ DirectFnConcurrencyError::Invalid("start item run is not active")) => {
                // A different queue item may have finalized this run after the
                // first receipt check. Recheck the receipt before classifying
                // the stale start as a policy failure.
                if self.has_terminal_receipt(&item.identifier.run_id).await? {
                    return Ok(PreparedStartAdmission::Terminal);
                }
                return Err(error);
            }
            Err(error) => return Err(error),
        };
        let event = source
            .event()
            .map_err(|_| DirectFnConcurrencyError::Invalid("retained trigger event is invalid"))?;
        let limits = function_limits_for_event(&source.identity().function_id, &config, &event)?;
        let version = config
            .get("fv")
            .and_then(Value::as_i64)
            .unwrap_or_else(|| i64::from(source.function().version));
        self.sync_registration(
            &source.identity().account_id,
            &source.identity().function_id,
            version,
            &config,
        )
        .await?;
        if limits.is_empty() {
            return Ok(PreparedStartAdmission::Ready(None));
        }
        let buckets = limits
            .iter()
            .map(|limit| crate::direct_admission::FunctionBucket {
                usage: usage_field(
                    &source.identity().account_id,
                    &limit.sem_id,
                    &limit.evaluated_key_hash,
                ),
                capacity: capacity_field(&source.identity().account_id, &limit.sem_id),
                limit: limit.limit,
                weight: 1,
            })
            .collect();
        Ok(PreparedStartAdmission::Ready(Some(
            crate::direct_admission::FunctionHold {
                version: 1,
                account_id: source.identity().account_id.clone(),
                function_id: source.identity().function_id.clone(),
                buckets,
            },
        )))
    }

    /// Releases the run's fn hold after its durable terminal receipt and SQL
    /// projection have both succeeded. The terminal receipt is checked again
    /// in Lua, so a caller cannot release a still-running run by mistake.
    pub(crate) async fn release_after_terminal(
        &self,
        terminal: &TerminalPayload,
    ) -> Result<ReleaseOutcome, DirectFnConcurrencyError> {
        let payload = terminal.payload();
        let run_id = crate::intake::ulid_string(&payload.source.run_id);
        let source = ScheduleSource::from_bytes(payload.source.source_payload.as_bytes())
            .map_err(|_| DirectFnConcurrencyError::Invalid("terminal source is malformed"))?;
        if source.identity().run_id != run_id
            || source.identity().function_id.is_empty()
            || source.identity().account_id.is_empty()
            || source.identity().env_id.is_empty()
        {
            return Err(DirectFnConcurrencyError::Invalid(
                "terminal source identity is invalid",
            ));
        }
        let outbox_id = match payload.source.authority {
            native_step_state::operation::SourceAuthority::Schedule { outbox_id } => outbox_id,
            native_step_state::operation::SourceAuthority::Adoption { .. } => {
                return Err(DirectFnConcurrencyError::Invalid(
                    "terminal source has no schedule owner",
                ));
            }
        };
        self.verify_terminal_projection(terminal, &source, outbox_id)
            .await?;
        self.release_record(
            &run_id,
            &source.identity().account_id,
            &source.identity().function_id,
            terminal.as_bytes(),
        )
        .await
    }

    /// Reconcile terminal receipts for held runs after queue callback recovery
    /// has left the normal path. The HSCAN request is bounded by `limit`; its
    /// cursor is retained by the caller until Valkey wraps back to zero.
    pub(crate) async fn recover_terminal_releases(
        &self,
        finalizer: &crate::schedule_dispatch::effect_dispatch::direct_terminal::DirectTerminalFinalizer<C>,
        cursor: u64,
        limit: usize,
    ) -> Result<(u64, usize), DirectFnConcurrencyError> {
        if !(1..=MAX_RECOVERY_SCAN).contains(&limit) {
            return Err(DirectFnConcurrencyError::Invalid(
                "direct function concurrency recovery page is outside its bound",
            ));
        }
        let mut connection = self.connection.clone();
        let (next_cursor, fields): (u64, Vec<(String, String)>) = redis::cmd("HSCAN")
            .arg(self.state_key())
            .arg(cursor)
            .arg("MATCH")
            .arg("run:*")
            .arg("COUNT")
            .arg(limit as i64)
            .query_async(&mut connection)
            .await?;

        let mut released = 0;
        for (field, _hold) in fields {
            let Some(run_id) = field.strip_prefix("run:") else {
                continue;
            };
            if Ulid::from_string(run_id).is_err() {
                eprintln!(
                    "inngest-service: skip malformed direct fn concurrency run field during terminal recovery"
                );
                continue;
            }
            let mut connection = self.connection.clone();
            let receipt: Option<Vec<u8>> = redis::cmd("HGET")
                .arg(self.terminal_receipts_key())
                .arg(run_id)
                .query_async(&mut connection)
                .await?;
            if receipt.is_none() {
                continue;
            }

            let terminal = match finalizer.recover_run(run_id).await {
                Ok(Some(result)) => result.terminal,
                Ok(None) => continue,
                Err(error) => {
                    eprintln!(
                        "inngest-service: run {run_id}: recover terminal before function concurrency release: {error}"
                    );
                    continue;
                }
            };
            match self.release_after_terminal(&terminal).await {
                Ok(ReleaseOutcome::Released | ReleaseOutcome::AlreadyReleased) => released += 1,
                Err(error) => {
                    eprintln!(
                        "inngest-service: run {run_id}: reconcile function concurrency release: {error}"
                    );
                }
            }
        }
        Ok((next_cursor, released))
    }

    async fn release_record(
        &self,
        run_id: &str,
        account_id: &str,
        function_id: &str,
        terminal_bytes: &[u8],
    ) -> Result<ReleaseOutcome, DirectFnConcurrencyError> {
        Ulid::from_string(run_id)
            .map_err(|_| DirectFnConcurrencyError::Invalid("terminal run ID is malformed"))?;
        let mut connection = self.connection.clone();
        let raw_hold: Option<String> = redis::cmd("HGET")
            .arg(self.state_key())
            .arg(run_field(run_id))
            .query_async(&mut connection)
            .await?;
        let hold: Option<FunctionHold> = raw_hold
            .as_ref()
            .map(|raw| serde_json::from_str(raw))
            .transpose()
            .map_err(|_| DirectFnConcurrencyError::Invalid("function hold is malformed"))?;
        let admission = crate::direct_admission::DirectAdmission::new(
            self.pool.clone(),
            self.connection.clone(),
            self.queue_keys.clone(),
        );
        let generation_keys = hold
            .as_ref()
            .into_iter()
            .flat_map(|hold| &hold.buckets)
            .map(|bucket| admission.capacity_generation_key(&bucket.usage))
            .collect::<Vec<_>>();
        #[cfg(test)]
        let waiter_keys = hold
            .as_ref()
            .into_iter()
            .flat_map(|hold| &hold.buckets)
            .map(|bucket| admission.handoff_release_keys_for_test(&bucket.usage))
            .collect::<Vec<_>>();
        #[cfg(test)]
        let admission = if let Some(protocol) = &self.priority_handoff_protocol {
            admission.with_priority_handoff_protocol_for_test(protocol.clone())
        } else {
            admission
        };
        let mut script = RELEASE.prepare_invoke();
        script
            .key(self.state_key())
            .key(self.terminal_receipts_key());
        #[cfg(test)]
        if self.priority_handoff_protocol.is_some() {
            script.key(admission.handoff_protocol_key_for_test());
        }
        for key in &generation_keys {
            script.key(key);
        }
        #[cfg(test)]
        if self.priority_handoff_protocol.is_some() {
            for (waiters, pending, reservation, cursor) in &waiter_keys {
                script
                    .key(waiters)
                    .key(pending)
                    .key(reservation)
                    .key(cursor);
            }
        }
        script
            .arg(run_field(run_id))
            .arg(run_id)
            .arg(account_id)
            .arg(function_id)
            .arg(terminal_bytes)
            .arg(raw_hold.as_deref().unwrap_or(""));
        #[cfg(test)]
        if let Some(protocol) = &self.priority_handoff_protocol {
            script.arg("1").arg(protocol);
        }
        let mut connection = self.connection.clone();
        let result: String = script.invoke_async(&mut connection).await?;
        let outcome = match result.as_str() {
            "RELEASED" => ReleaseOutcome::Released,
            "ALREADY_RELEASED" => ReleaseOutcome::AlreadyReleased,
            "NOT_TERMINAL" => {
                return Err(DirectFnConcurrencyError::Script(
                    "terminal receipt is missing at release".into(),
                ));
            }
            "BINDING_MISMATCH" => {
                return Err(DirectFnConcurrencyError::Script(
                    "terminal release does not match the held run".into(),
                ));
            }
            "TERMINAL_RECEIPT_MISMATCH" => {
                return Err(DirectFnConcurrencyError::Script(
                    "terminal release receipt bytes changed".into(),
                ));
            }
            "EPOCH_MISMATCH" => {
                return Err(DirectFnConcurrencyError::Script(
                    "priority handoff protocol epoch changed".into(),
                ));
            }
            "HOLD_MISMATCH" => {
                return Err(DirectFnConcurrencyError::Retryable(
                    "function hold changed before terminal release",
                ));
            }
            _ => {
                return Err(DirectFnConcurrencyError::Script(
                    "release script returned an unknown result".into(),
                ));
            }
        };
        if outcome == ReleaseOutcome::Released
            && self
                .faults
                .take(DirectFnConcurrencyFaultPoint::AfterReleaseWrite)
        {
            return Err(DirectFnConcurrencyError::Injected(
                DirectFnConcurrencyFaultPoint::AfterReleaseWrite,
            ));
        }
        if outcome == ReleaseOutcome::Released
            && let Some(hold) = hold.as_ref()
        {
            for bucket in &hold.buckets {
                if let Err(error) = admission.wake_waiters_for_usage(&bucket.usage).await {
                    // The terminal release and usage generation increment
                    // already committed. Queue retries retain their 2s
                    // fallback, so a failed scan must not re-run accepted
                    // SDK work or terminal projection.
                    eprintln!(
                        "direct function concurrency: capacity waiter scan failed; queued retry will use its fallback: {error}"
                    );
                }
            }
        }
        Ok(outcome)
    }

    async fn has_terminal_receipt(&self, run_id: &str) -> Result<bool, DirectFnConcurrencyError> {
        Ulid::from_string(run_id)
            .map_err(|_| DirectFnConcurrencyError::Invalid("terminal run ID is malformed"))?;
        let mut connection = self.connection.clone();
        let exists: i64 = redis::cmd("HEXISTS")
            .arg(self.terminal_receipts_key())
            .arg(run_id)
            .query_async(&mut connection)
            .await?;
        Ok(exists == 1)
    }

    async fn verify_terminal_projection(
        &self,
        terminal: &TerminalPayload,
        source: &ScheduleSource,
        outbox_id: i64,
    ) -> Result<(), DirectFnConcurrencyError> {
        let payload = terminal.payload();
        if outbox_id <= 0
            || source.identity().run_id != crate::intake::ulid_string(&payload.source.run_id)
            || source.identity().account_id.is_empty()
            || source.identity().env_id.is_empty()
        {
            return Err(DirectFnConcurrencyError::Invalid(
                "terminal source binding is invalid",
            ));
        }
        let mut connection = self.pool.acquire().await?;
        let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await?;
        let retained =
            crate::operation_store::retained_source_in(&mut transaction, payload.source.run_id)
                .await
                .map_err(DirectFnConcurrencyError::RetainedSource)?;
        let retained_source_bytes = retained.source.to_bytes().map_err(|_| {
            DirectFnConcurrencyError::Invalid("retained terminal source is invalid")
        })?;
        let source_bytes = source
            .to_bytes()
            .map_err(|_| DirectFnConcurrencyError::Invalid("terminal source is invalid"))?;
        if retained.facts != payload.source || retained_source_bytes != source_bytes {
            return Err(DirectFnConcurrencyError::Invalid(
                "terminal source differs from its retained schedule",
            ));
        }
        let native_status = payload.status.native_status();
        let source_event_id = Ulid::from_string(source.internal_event_id())
            .map_err(|_| DirectFnConcurrencyError::Invalid("terminal event ID is malformed"))?
            .to_bytes();
        // Owner keys are canonical ULID text; run-state tables store the same
        // identity as its 16-byte ULID encoding, so bind both forms explicitly.
        let projected: i64 = sqlx::query_scalar(
            "SELECT EXISTS(
                 SELECT 1
                 FROM native_run_owners ro
                 JOIN native_outbox o ON o.id = ro.outbox_id
                 JOIN native_run_status n ON n.run_id = ?
                 JOIN function_runs fr ON fr.run_id = n.run_id AND fr.function_id = n.function_id
                 JOIN functions f ON f.id = n.function_id
                 JOIN native_finalizations nf ON nf.run_id = n.run_id
                 JOIN function_finishes ff ON ff.run_id = n.run_id
                 WHERE ro.run_id = ? AND ro.outbox_id = ? AND ro.owner = 'direct'
                   AND o.kind = 'schedule_run' AND o.payload = ?
                   AND o.account_id = ? AND o.workspace_id = ?
                   AND n.function_id = ? AND n.status = ?
                   AND n.event_internal_id = ?
                   AND fr.workspace_id = ? AND fr.event_id = n.event_internal_id
                   AND f.app_id = ?
                   AND nf.payload = ? AND nf.match_evidence IS NOT NULL
                   AND ff.status = ?
             )",
        )
        .bind(payload.source.run_id.as_slice())
        .bind(crate::intake::ulid_string(&payload.source.run_id))
        .bind(outbox_id)
        .bind(&payload.source.source_payload)
        .bind(&source.identity().account_id)
        .bind(&source.identity().env_id)
        .bind(&source.identity().function_id)
        .bind(native_status)
        .bind(source_event_id.as_slice())
        .bind(&source.identity().env_id)
        .bind(&source.identity().app_id)
        .bind(
            std::str::from_utf8(terminal.as_bytes())
                .map_err(|_| DirectFnConcurrencyError::Invalid("terminal payload is not UTF-8"))?,
        )
        .bind(payload.status.as_str())
        .fetch_one(&mut *transaction)
        .await?;
        if projected != 1 {
            return Err(DirectFnConcurrencyError::Invalid(
                "terminal projection does not match the direct run binding",
            ));
        }
        transaction.commit().await?;
        Ok(())
    }

    #[cfg(test)]
    async fn acquire_record(
        &self,
        run_id: &str,
        record: &RunHold,
    ) -> Result<AcquireOutcome, DirectFnConcurrencyError> {
        let json = serde_json::to_string(record)
            .map_err(|_| DirectFnConcurrencyError::Invalid("run hold could not be encoded"))?;
        if json.len() > MAX_RECORD_BYTES {
            return Err(DirectFnConcurrencyError::Invalid(
                "run hold exceeds its storage bound",
            ));
        }
        let mut connection = self.connection.clone();
        let mut script = ACQUIRE.prepare_invoke();
        script
            .key(self.state_key())
            .key(self.terminal_receipts_key());
        #[cfg(test)]
        if let Some(protocol) = &self.priority_handoff_protocol {
            let admission = crate::direct_admission::DirectAdmission::new(
                self.pool.clone(),
                self.connection.clone(),
                self.queue_keys.clone(),
            );
            script.key(admission.handoff_protocol_key_for_test());
            script
                .arg(run_field(run_id))
                .arg(run_id)
                .arg(json)
                .arg("1")
                .arg(protocol);
        } else {
            script.arg(run_field(run_id)).arg(run_id).arg(json);
        }
        let result: String = script.invoke_async(&mut connection).await?;
        let outcome = match result.as_str() {
            "ACQUIRED" => AcquireOutcome::Acquired,
            "ALREADY_HELD" => AcquireOutcome::AlreadyHeld,
            "LIMITED" => AcquireOutcome::Limited,
            "TERMINAL" => AcquireOutcome::Terminal,
            "CAPACITY_MISMATCH" => {
                return Err(DirectFnConcurrencyError::Retryable(
                    "registered function capacity is not synchronized",
                ));
            }
            "RUN_BINDING_MISMATCH" => {
                return Err(DirectFnConcurrencyError::Script(
                    "run already has a different function concurrency binding".into(),
                ));
            }
            "INVALID_RECORD" => {
                return Err(DirectFnConcurrencyError::Script(
                    "stored function concurrency state is malformed".into(),
                ));
            }
            "EPOCH_MISMATCH" => {
                return Err(DirectFnConcurrencyError::Script(
                    "priority handoff protocol epoch changed".into(),
                ));
            }
            _ => {
                return Err(DirectFnConcurrencyError::Script(
                    "acquire script returned an unknown result".into(),
                ));
            }
        };
        if outcome == AcquireOutcome::Acquired
            && self
                .faults
                .take(DirectFnConcurrencyFaultPoint::AfterAcquireWrite)
        {
            return Err(DirectFnConcurrencyError::Injected(
                DirectFnConcurrencyFaultPoint::AfterAcquireWrite,
            ));
        }
        Ok(outcome)
    }

    async fn set_capacities(
        &self,
        account_id: &str,
        function_id: &str,
        version: i64,
        entries: &[CapacityEntry],
    ) -> Result<(), DirectFnConcurrencyError> {
        if account_id.is_empty()
            || function_id.is_empty()
            || entries.len() > MAX_FUNCTION_SEMAPHORES
        {
            return Err(DirectFnConcurrencyError::Invalid(
                "direct fn concurrency registration is invalid",
            ));
        }
        let bytes = serde_json::to_string(entries)
            .map_err(|_| DirectFnConcurrencyError::Invalid("capacities could not be encoded"))?;
        let mut connection = self.connection.clone();
        let mut script = SET_CAPACITIES.prepare_invoke();
        script
            .key(self.state_key())
            .arg(config_field(account_id, function_id))
            .arg(bytes)
            .arg(version);
        #[cfg(test)]
        if let Some(protocol) = &self.priority_handoff_protocol {
            script
                .key(self.handoff_protocol_key())
                .arg("1")
                .arg(protocol);
        }
        let result: String = script.invoke_async(&mut connection).await?;
        match result.as_str() {
            "OK" => Ok(()),
            "STALE" => Err(DirectFnConcurrencyError::Retryable(
                "function concurrency registration changed during admission",
            )),
            "CONFLICT" => Err(DirectFnConcurrencyError::Script(
                "function concurrency registration version has conflicting capacities".into(),
            )),
            "CORRUPT_REGISTRATION" => Err(DirectFnConcurrencyError::Script(
                "stored function concurrency registration is malformed".into(),
            )),
            "EPOCH_MISMATCH" => Err(DirectFnConcurrencyError::Script(
                "priority handoff protocol epoch changed".into(),
            )),
            _ => Err(DirectFnConcurrencyError::Script(
                "capacity script returned an unknown result".into(),
            )),
        }
    }

    async fn load_direct_run(
        &self,
        run: [u8; 16],
        item: &Item,
    ) -> Result<(ScheduleSource, Value), DirectFnConcurrencyError> {
        let mut connection = self.pool.acquire().await?;
        let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await?;
        let retained = crate::operation_store::retained_source_in(&mut transaction, run)
            .await
            .map_err(DirectFnConcurrencyError::RetainedSource)?;
        let source = &retained.source;
        let outbox_id = match retained.facts.authority {
            native_step_state::operation::SourceAuthority::Schedule { outbox_id } => outbox_id,
            native_step_state::operation::SourceAuthority::Adoption { .. } => {
                return Err(DirectFnConcurrencyError::Invalid(
                    "direct fn concurrency requires a schedule source",
                ));
            }
        };
        if source.identity().run_id != item.identifier.run_id
            || source.identity().function_id != item.identifier.function_id
            || source.identity().account_id != item.identifier.account_id
            || source.identity().env_id != item.env_id
            || source.identity().app_id != item.identifier.app_id
            || source.function().version as i64 != item.identifier.function_version
            || source.internal_event_id() != &item.identifier.event_id
        {
            return Err(DirectFnConcurrencyError::Invalid(
                "start item does not match its retained schedule source",
            ));
        }
        if !direct_owner_in(
            &mut transaction,
            &source.identity().run_id,
            outbox_id,
            &source.identity().account_id,
            &source.identity().env_id,
        )
        .await?
        {
            return Err(DirectFnConcurrencyError::Invalid(
                "start item has no matching direct schedule owner",
            ));
        }
        let active: i64 = sqlx::query_scalar(
            "SELECT EXISTS(
                 SELECT 1 FROM native_run_status n
                 WHERE n.run_id = ? AND n.function_id = ?
                   AND n.status IN ('queued', 'running') AND n.blocked_reason IS NULL
                   AND NOT EXISTS(SELECT 1 FROM native_finalizations t WHERE t.run_id = n.run_id)
                   AND NOT EXISTS(SELECT 1 FROM function_finishes f WHERE f.run_id = n.run_id)
             )",
        )
        .bind(run.as_slice())
        .bind(&source.identity().function_id)
        .fetch_one(&mut *transaction)
        .await?;
        if active != 1 {
            return Err(DirectFnConcurrencyError::Invalid(
                "start item run is not active",
            ));
        }
        let row = sqlx::query("SELECT config, app_id FROM functions WHERE id = ?")
            .bind(&source.identity().function_id)
            .fetch_optional(&mut *transaction)
            .await?
            .ok_or(DirectFnConcurrencyError::Invalid(
                "direct function registration is missing",
            ))?;
        let config: String = row.try_get("config")?;
        let app_id: Option<String> = row.try_get("app_id")?;
        if app_id.as_deref() != Some(source.identity().app_id.as_str()) {
            return Err(DirectFnConcurrencyError::Invalid(
                "direct function registration app does not match the run source",
            ));
        }
        let config: Value = serde_json::from_str(&config).map_err(|_| {
            DirectFnConcurrencyError::Invalid("registered function config is invalid")
        })?;
        transaction.commit().await?;
        Ok((source.clone(), config))
    }

    async fn verify_claim(
        &self,
        info: &RunInfo,
        item: &Item,
    ) -> Result<(), DirectFnConcurrencyError> {
        let before = info
            .current_lease_id()
            .await
            .ok_or(DirectFnConcurrencyError::Invalid(
                "start item has no current lease",
            ))?;
        let queue = QueueStore::new(self.connection.clone(), self.queue_keys.clone());
        let stored = queue
            .load(&info.job_id)
            .await
            .map_err(|_| DirectFnConcurrencyError::Invalid("start item queue lease is missing"))?;
        let after = info
            .current_lease_id()
            .await
            .ok_or(DirectFnConcurrencyError::Invalid(
                "start item lease was lost",
            ))?;
        let now_ms = now_ms();
        if before != after
            || stored.id != info.job_id
            || stored.generation_id != info.generation_id
            || stored.lease_id.as_deref() != Some(after.as_str())
            || !stored.is_leased(now_ms)
            || serde_json::to_value(&stored.data).ok() != serde_json::to_value(item).ok()
        {
            return Err(DirectFnConcurrencyError::Invalid(
                "start item queue claim changed before concurrency admission",
            ));
        }
        Ok(())
    }

    fn state_key(&self) -> String {
        format!("{{{}}}:direct:fn-concurrency", self.queue_keys.prefix)
    }

    fn terminal_receipts_key(&self) -> String {
        format!("{{{}}}:direct:terminal:receipts", self.queue_keys.prefix)
    }
}

async fn direct_owner_in(
    connection: &mut SqliteConnection,
    run_id: &str,
    outbox_id: i64,
    account_id: &str,
    workspace_id: &str,
) -> Result<bool, sqlx::Error> {
    let matches: i64 = sqlx::query_scalar(
        "SELECT EXISTS(
             SELECT 1 FROM native_run_owners ro
             JOIN native_outbox o ON o.id = ro.outbox_id
             WHERE ro.run_id = ? AND ro.outbox_id = ? AND ro.owner = 'direct'
               AND o.kind = 'schedule_run' AND o.account_id = ? AND o.workspace_id = ?
         )",
    )
    .bind(run_id)
    .bind(outbox_id)
    .bind(account_id)
    .bind(workspace_id)
    .fetch_one(connection)
    .await?;
    Ok(matches == 1)
}

fn parse_function_limit_specs(
    function_id: &str,
    config: &Value,
) -> Result<Vec<FunctionLimitSpec>, DirectFnConcurrencyError> {
    let Some(concurrency) = config.get("concurrency").filter(|value| !value.is_null()) else {
        return Ok(Vec::new());
    };
    let Some(concurrency) = concurrency.as_object() else {
        // Legacy numeric/array forms are step limits and are enforced by the
        // direct admission owner from the retained schedule snapshot.
        return if config.get("concurrency").is_some_and(Value::is_array) {
            Ok(Vec::new())
        } else {
            Err(DirectFnConcurrencyError::Invalid(
                "registered function concurrency config is malformed",
            ))
        };
    };
    if !concurrency.contains_key("fn") && !concurrency.contains_key("step") {
        return Err(DirectFnConcurrencyError::Invalid(
            "registered function concurrency config is malformed",
        ));
    }
    if let Some(step_limits) = concurrency.get("step") {
        match step_limits {
            Value::Null => {}
            Value::Array(limits) if limits.is_empty() => {}
            Value::Array(_) => {}
            _ => {
                return Err(DirectFnConcurrencyError::Invalid(
                    "registered function concurrency step field is not an array",
                ));
            }
        }
    }
    let Some(fn_limits) = concurrency.get("fn") else {
        return Ok(Vec::new());
    };
    let fn_limits = fn_limits
        .as_array()
        .ok_or(DirectFnConcurrencyError::Invalid(
            "registered function concurrency fn field is not an array",
        ))?;
    if fn_limits.len() > 1 {
        return Err(DirectFnConcurrencyError::Invalid(
            "Go permits only one function-scoped concurrency limit",
        ));
    }
    let Some(limit) = fn_limits.first() else {
        return Ok(Vec::new());
    };
    let limit = limit.as_object().ok_or(DirectFnConcurrencyError::Invalid(
        "registered function concurrency entry is not an object",
    ))?;
    let capacity = limit
        .get("limit")
        .and_then(Value::as_i64)
        .filter(|value| (1..=MAX_CAPACITY).contains(value))
        .ok_or(DirectFnConcurrencyError::Invalid(
            "registered function concurrency limit is invalid",
        ))?;
    match limit.get("scope").and_then(Value::as_str).unwrap_or("fn") {
        "fn" => {}
        _ => {
            return Err(DirectFnConcurrencyError::Invalid(
                "direct function concurrency supports only fn scope",
            ));
        }
    }
    let key_expression = match limit.get("key") {
        None | Some(Value::Null) => None,
        Some(Value::String(expression)) => {
            crate::expression::Expression::parse(expression).map_err(|_| {
                DirectFnConcurrencyError::Invalid("registered function concurrency key is invalid")
            })?;
            Some(expression.clone())
        }
        Some(_) => {
            return Err(DirectFnConcurrencyError::Invalid(
                "registered function concurrency key is not a string",
            ));
        }
    };
    let sem_id = key_expression.as_ref().map_or_else(
        || format!("fn:{function_id}"),
        |expression| {
            format!(
                "fnkey:{}",
                crate::flow::xxhash36(&format!("{function_id}{expression}"))
            )
        },
    );
    Ok(vec![FunctionLimitSpec {
        limit: capacity,
        sem_id,
        key_expression,
    }])
}

/// Direct registrations normalize legacy step limits and accept function
/// semaphores in the `{fn, step}` form. The legacy parser stays on its existing
/// non-semaphore validation path.
pub(crate) fn parse_registration_concurrency(
    value: Option<&Value>,
) -> Result<Option<Value>, &'static str> {
    let Some(value) = value.filter(|value| !value.is_null()) else {
        return Ok(None);
    };
    let Some(fields) = value.as_object() else {
        return crate::flow::parse_concurrency(Some(value));
    };
    if !fields.contains_key("fn") && !fields.contains_key("step") {
        return crate::flow::parse_concurrency(Some(value));
    }
    let step = fields
        .get("step")
        .filter(|value| !value.is_null())
        .map(|value| crate::flow::parse_concurrency(Some(value)))
        .transpose()?
        .flatten()
        .filter(|value| !value.as_array().is_some_and(Vec::is_empty));
    let fn_limits = match fields.get("fn") {
        Some(Value::Array(limits)) => limits,
        Some(Value::Null) | None => {
            return Ok(step.map(|step| json!({ "step": step })));
        }
        Some(_) => return Err("function concurrency fn field is not an array"),
    };
    if fn_limits.len() > 1 {
        return Err("Only one function concurrency limit is allowed");
    }
    let Some(limit) = fn_limits.first() else {
        return Ok(step.map(|step| json!({ "step": step })));
    };
    let Some(limit_fields) = limit.as_object() else {
        return Err("function concurrency entry is not an object");
    };
    let capacity = limit_fields
        .get("limit")
        .and_then(Value::as_i64)
        .filter(|value| (1..=MAX_CAPACITY).contains(value))
        .ok_or("function concurrency limit is invalid")?;
    let scope = limit_fields
        .get("scope")
        .and_then(Value::as_str)
        .unwrap_or("fn");
    if scope != "fn" {
        return Err("direct function concurrency supports only fn scope");
    }
    let mut canonical_limit = Map::new();
    canonical_limit.insert("limit".to_owned(), json!(capacity));
    if limit_fields.get("scope").and_then(Value::as_str) == Some("fn") {
        canonical_limit.insert("scope".to_owned(), json!("fn"));
    }
    if let Some(key) = limit_fields.get("key") {
        let Some(key) = key.as_str() else {
            return Err("function concurrency key is not a string");
        };
        crate::expression::Expression::parse(key)
            .map_err(|_| "function concurrency key is invalid")?;
        canonical_limit.insert("key".to_owned(), json!(key));
        canonical_limit.insert("id".to_owned(), json!(crate::flow::xxhash36(key)));
    }
    let function = json!([Value::Object(canonical_limit)]);
    Ok(Some(match step {
        Some(step) => json!({ "fn": function, "step": step }),
        None => json!({ "fn": function }),
    }))
}

#[cfg(test)]
fn normalized_hold(
    account_id: &str,
    function_id: &str,
    buckets: Vec<Bucket>,
) -> Result<RunHold, DirectFnConcurrencyError> {
    if account_id.is_empty() || function_id.is_empty() || buckets.is_empty() {
        return Err(DirectFnConcurrencyError::Invalid("run hold is empty"));
    }
    let mut by_usage = BTreeMap::<String, Bucket>::new();
    for bucket in buckets {
        if bucket.usage.is_empty()
            || bucket.capacity.is_empty()
            || !(1..=MAX_CAPACITY).contains(&bucket.limit)
            || !(1..=MAX_CAPACITY).contains(&bucket.weight)
        {
            return Err(DirectFnConcurrencyError::Invalid(
                "function semaphore bucket is invalid",
            ));
        }
        match by_usage.get_mut(&bucket.usage) {
            Some(existing)
                if existing.capacity == bucket.capacity && existing.limit == bucket.limit =>
            {
                existing.weight = existing
                    .weight
                    .checked_add(bucket.weight)
                    .filter(|weight| *weight <= MAX_CAPACITY)
                    .ok_or(DirectFnConcurrencyError::Invalid(
                        "function semaphore weight overflowed",
                    ))?;
            }
            Some(_) => {
                return Err(DirectFnConcurrencyError::Invalid(
                    "duplicate function semaphore bucket has conflicting capacity",
                ));
            }
            None => {
                by_usage.insert(bucket.usage.clone(), bucket);
            }
        }
    }
    if by_usage.len() > MAX_FUNCTION_SEMAPHORES {
        return Err(DirectFnConcurrencyError::Invalid(
            "function semaphore count exceeds its bound",
        ));
    }
    Ok(RunHold {
        version: 1,
        account_id: account_id.to_owned(),
        function_id: function_id.to_owned(),
        buckets: by_usage.into_values().collect(),
    })
}

fn capacity_field(account_id: &str, sem_id: &str) -> String {
    format!("cap:{account_id}:{sem_id}")
}

fn usage_field(account_id: &str, sem_id: &str, evaluated_key_hash: &str) -> String {
    format!("usage:{account_id}:{sem_id}:{evaluated_key_hash}")
}

fn config_field(account_id: &str, function_id: &str) -> String {
    format!("config:{account_id}:{function_id}")
}

fn run_field(run_id: &str) -> String {
    format!("run:{run_id}")
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| i64::try_from(duration.as_millis()).ok())
        .unwrap_or(0)
}

fn event_map(event: &native_step_state::schedule::ScheduleEvent) -> Value {
    let empty_map = || Value::Object(Map::new());
    let mut fields = Map::new();
    fields.insert("name".into(), Value::String(event.name.clone()));
    fields.insert(
        "data".into(),
        if event.data.is_null() {
            empty_map()
        } else {
            event.data.clone()
        },
    );
    fields.insert(
        "user".into(),
        if event.user.is_null() {
            empty_map()
        } else {
            event.user.clone()
        },
    );
    fields.insert("id".into(), Value::String(event.id.clone()));
    fields.insert("ts".into(), json!(event.ts as f64));
    if let Some(version) = &event.v {
        fields.insert("v".into(), Value::String(version.clone()));
    }
    if let Some(sessions) = event
        .meta
        .as_ref()
        .and_then(|meta| meta.get("sessions"))
        .and_then(Value::as_object)
        .filter(|sessions| !sessions.is_empty())
    {
        fields.insert("meta".into(), json!({"sessions": sessions}));
    }
    Value::Object(fields)
}

fn evaluate_function_limit(
    limit: &FunctionLimitSpec,
    event: &native_step_state::schedule::ScheduleEvent,
) -> Result<FunctionLimit, DirectFnConcurrencyError> {
    let evaluated_key_hash = match &limit.key_expression {
        None => String::new(),
        Some(raw) => {
            let expression = crate::expression::Expression::parse(raw).map_err(|_| {
                DirectFnConcurrencyError::Invalid("registered function concurrency key is invalid")
            })?;
            let value = expression
                .value(&event_map(event))
                .unwrap_or(Value::String(String::new()));
            crate::flow::xxhash36(&crate::expression::display_value(&value))
        }
    };
    Ok(FunctionLimit {
        limit: limit.limit,
        sem_id: limit.sem_id.clone(),
        evaluated_key_hash,
    })
}

fn function_limits_for_event(
    function_id: &str,
    config: &Value,
    event: &native_step_state::schedule::ScheduleEvent,
) -> Result<Vec<FunctionLimit>, DirectFnConcurrencyError> {
    parse_function_limit_specs(function_id, config)?
        .iter()
        .map(|limit| evaluate_function_limit(limit, event))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};
    use sqlx::sqlite::SqlitePoolOptions;
    use std::{
        net::TcpListener,
        path::PathBuf,
        process::{Child, Command, Stdio},
        time::{Duration, Instant},
    };

    struct TestValkey {
        child: Child,
        _directory: tempfile::TempDir,
        address: std::net::SocketAddr,
        password: String,
    }

    impl Drop for TestValkey {
        fn drop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }

    impl TestValkey {
        async fn start() -> Self {
            let directory = tempfile::tempdir().unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap();
            drop(listener);
            let password = uuid::Uuid::new_v4().to_string();
            let binary = std::env::var_os("NATIVE_SCHEDULE_VALKEY")
                .map(PathBuf::from)
                .unwrap_or_else(|| {
                    PathBuf::from("/home/ashutosh/.cache/valkey-8.0.11/source/src/valkey-server")
                });
            let child = Command::new(binary)
                .args([
                    "--bind",
                    "127.0.0.1",
                    "--port",
                    &address.port().to_string(),
                    "--requirepass",
                    &password,
                    "--appendonly",
                    "yes",
                    "--appendfsync",
                    "always",
                    "--save",
                    "",
                    "--dir",
                    directory.path().to_str().unwrap(),
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap();
            let store = Self {
                child,
                _directory: directory,
                address,
                password,
            };
            let end = Instant::now() + Duration::from_secs(5);
            loop {
                if store.connection().await.is_ok() {
                    return store;
                }
                assert!(Instant::now() < end, "Valkey did not start");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }

        async fn connection(&self) -> redis::RedisResult<redis::aio::MultiplexedConnection> {
            redis::Client::open(format!("redis://:{}@{}/", self.password, self.address))?
                .get_multiplexed_async_connection()
                .await
        }
    }

    async fn test_owner() -> (
        TestValkey,
        DirectFnConcurrency<redis::aio::MultiplexedConnection>,
    ) {
        let valkey = TestValkey::start().await;
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        let keys = QueueKeys {
            prefix: "direct-fn-test".into(),
        };
        let owner = DirectFnConcurrency::new(pool, valkey.connection().await.unwrap(), keys);
        (valkey, owner)
    }

    fn bucket(name: &str, limit: i64) -> Bucket {
        Bucket {
            usage: format!("usage:account:{name}"),
            capacity: format!("cap:account:{name}"),
            limit,
            weight: 1,
        }
    }

    fn hold(function_id: &str, buckets: Vec<Bucket>) -> RunHold {
        normalized_hold("account", function_id, buckets).unwrap()
    }

    async fn set_caps(
        owner: &DirectFnConcurrency<redis::aio::MultiplexedConnection>,
        caps: &[(&str, i64)],
    ) {
        let entries = caps
            .iter()
            .map(|(name, limit)| CapacityEntry {
                field: format!("cap:account:{name}"),
                limit: *limit,
            })
            .collect::<Vec<_>>();
        owner
            .set_capacities("account", "function", 1, &entries)
            .await
            .unwrap();
    }

    async fn usage(
        owner: &DirectFnConcurrency<redis::aio::MultiplexedConnection>,
        name: &str,
    ) -> i64 {
        let mut connection = owner.connection.clone();
        redis::cmd("HGET")
            .arg(owner.state_key())
            .arg(format!("usage:account:{name}"))
            .query_async::<Option<i64>>(&mut connection)
            .await
            .unwrap()
            .unwrap_or(0)
    }

    fn terminal_test_source(now_ms: i64) -> native_step_state::schedule::ScheduleSourceV1 {
        let run_id = Ulid::new();
        let scheduled_at_ms = now_ms.max(i64::try_from(run_id.timestamp_ms()).unwrap());
        native_step_state::schedule::ScheduleSourceV1 {
            v: 1,
            identity: native_step_state::RunIdentity {
                run_id: run_id.to_string(),
                function_id: "10000000-0000-4000-8000-000000000001".into(),
                account_id: "10000000-0000-4000-8000-000000000002".into(),
                env_id: "10000000-0000-4000-8000-000000000003".into(),
                app_id: "10000000-0000-4000-8000-000000000004".into(),
            },
            internal_event_id: Ulid::new().to_string(),
            function: native_step_state::schedule::ScheduleFunction {
                version: 1,
                name: "direct-fn-test".into(),
                slug: "direct-fn-test".into(),
                step_id: "step".into(),
                step_name: "step".into(),
                step_uri: "http://localhost:3000/serve".into(),
                retries: 0,
                priority_factor: None,
            },
            event: native_step_state::schedule::ScheduleEvent {
                id: "direct-fn-test-event".into(),
                name: "direct-fn-test/event".into(),
                data: json!({}),
                ts: now_ms,
                v: None,
                user: json!({}),
                meta: None,
            },
            constraints: None,
            received_at_ms: now_ms,
            scheduled_at_ms,
            batch: None,
        }
    }

    async fn persist_terminal_test_source(
        pool: &SqlitePool,
        source: &native_step_state::schedule::ScheduleSourceV1,
    ) -> i64 {
        let run_id = Ulid::from_string(&source.identity.run_id)
            .unwrap()
            .to_bytes();
        let event_internal_id = Ulid::from_string(&source.internal_event_id)
            .unwrap()
            .to_bytes();
        sqlx::query(
            "INSERT INTO function_runs(run_id,function_id,function_version,event_id,workspace_id)
             VALUES(?,?,?,?,?)",
        )
        .bind(run_id.as_slice())
        .bind(&source.identity.function_id)
        .bind(i64::from(source.function.version))
        .bind(event_internal_id.as_slice())
        .bind(&source.identity.env_id)
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO native_run_status(run_id,function_id,event_internal_id,status)
             VALUES(?,?,?,'queued')",
        )
        .bind(run_id.as_slice())
        .bind(&source.identity.function_id)
        .bind(event_internal_id.as_slice())
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO events(internal_id,event_id,event_name,event_data,event_user,event_v,event_ts)
             VALUES(?,?,?,?,?,?,strftime('%Y-%m-%dT%H:%M:%fZ', ? / 1000.0,'unixepoch'))",
        )
        .bind(event_internal_id.as_slice())
        .bind(&source.event.id)
        .bind(&source.event.name)
        .bind(source.event.data.to_string())
        .bind(source.event.user.to_string())
        .bind(&source.event.v)
        .bind(source.event.ts)
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO apps(id,name,sdk_language,sdk_version,status,checksum,url)
             VALUES(?,'direct-fn-test','js','3.0.0','ok','direct-fn-test',?)",
        )
        .bind(&source.identity.app_id)
        .bind(&source.function.step_uri)
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO functions(id,app_id,name,slug,config)
             VALUES(?,?,'direct-fn-test','direct-fn-test',?)",
        )
        .bind(&source.identity.function_id)
        .bind(&source.identity.app_id)
        .bind(
            json!({
                "fv": source.function.version,
                "concurrency": {"fn": [{"limit": 1}]}
            })
            .to_string(),
        )
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO native_outbox(account_id,workspace_id,dedupe_key,kind,payload)
             VALUES(?,?,?,'schedule_run',?)",
        )
        .bind(&source.identity.account_id)
        .bind(&source.identity.env_id)
        .bind(format!("schedule:{}", source.identity.run_id))
        .bind(String::from_utf8(source.to_bytes().unwrap()).unwrap())
        .execute(pool)
        .await
        .unwrap()
        .last_insert_rowid()
    }

    #[tokio::test]
    async fn direct_admission_atomically_enforces_snapshot_and_function_limits() {
        use native_step_state::{
            queue_consumer::{ConsumerOptions, RetryWakeup, RunError, consume_with_retry_wakeup},
            queue_item::Item,
            queue_store::{QueueKeys, QueueStore},
            schedule::{ScheduleConcurrencyV1, ScheduleConstraintsV1, ScheduleThrottleV1},
        };
        use sha2::{Digest, Sha256};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::sync::{Mutex, mpsc, oneshot};

        let valkey = TestValkey::start().await;
        let connection = valkey.connection().await.unwrap();
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&pool).await.unwrap();

        let mut source = terminal_test_source(now_ms());
        source.constraints = Some(ScheduleConstraintsV1 {
            buckets: vec![ScheduleConcurrencyV1 {
                key: format!("f:{}:customer", source.identity.function_id),
                hash: "snapshot-customer-hash".into(),
                limit: 1,
            }],
            throttle: Some(ScheduleThrottleV1 {
                key: "snapshot-throttle-customer".into(),
                limit: 1,
                burst: 0,
                period: 60,
                key_expression_hash: "snapshot-throttle-expression".into(),
            }),
        });
        let outbox_id = persist_terminal_test_source(&pool, &source).await;
        let queue_keys = QueueKeys::default();
        let scheduler = crate::schedule_dispatch::direct::DirectScheduleConsumer::new_with_keys(
            pool.clone(),
            connection.clone(),
            native_step_state::run_state::RunStateKeys::default(),
            queue_keys.clone(),
        );
        assert_eq!(
            scheduler.dispatch_next().await.unwrap(),
            crate::schedule_dispatch::direct::DirectScheduleOutcome::Applied { outbox_id }
        );
        // A changed registration must not replace the per-run constraints
        // captured in the immutable schedule source.
        sqlx::query("UPDATE functions SET config = ? WHERE id = ?")
            .bind(
                json!({
                    "fv": 1,
                    "concurrency": {
                        "fn": [{"limit": 1}],
                        "step": []
                    }
                })
                .to_string(),
            )
            .bind(&source.identity.function_id)
            .execute(&pool)
            .await
            .unwrap();

        let queue = QueueStore::new(connection.clone(), queue_keys.clone());
        let admission = crate::direct_admission::DirectAdmission::new(
            pool.clone(),
            connection.clone(),
            queue_keys.clone(),
        );
        let fn_concurrency =
            DirectFnConcurrency::new(pool.clone(), connection.clone(), queue_keys.clone());
        let finalizer = crate::schedule_dispatch::effect_dispatch::direct_terminal::
            DirectTerminalFinalizer::new_with_queue_keys(
                pool,
                connection.clone(),
                queue_keys.clone(),
            );
        let constraint_key = &source.constraints.as_ref().unwrap().buckets[0].key;
        let constraint_digest = format!(
            "{:x}",
            Sha256::digest(format!("{}:{constraint_key}", source.identity.account_id).as_bytes())
        );
        let step_key = admission.step_key(&constraint_digest);
        let step_usage = format!("step-usage:{constraint_digest}");
        let throttle_key = admission.throttle_key(
            &source.identity.account_id,
            &source
                .constraints
                .as_ref()
                .unwrap()
                .throttle
                .as_ref()
                .unwrap()
                .key,
        );
        let mut check_connection = valkey.connection().await.unwrap();
        let capacity_holder_run = "01JTEST00000000000000000099";
        let capacity_holder_job = "capacity-holder";
        let capacity_holder = format!(
            "item:{:x}",
            Sha256::digest(format!("{capacity_holder_run}:{capacity_holder_job}").as_bytes())
        );
        let _: () = redis::cmd("ZADD")
            .arg(&step_key)
            .arg(now_ms() + 10_000)
            .arg(format!("{capacity_holder}|1"))
            .query_async(&mut check_connection)
            .await
            .unwrap();
        let _: () = redis::cmd("HSET")
            .arg(admission.state_key())
            .arg(&step_usage)
            .arg(1)
            .query_async(&mut check_connection)
            .await
            .unwrap();

        let (limited_tx, mut limited_rx) = mpsc::unbounded_channel();
        let (settle_limited_tx, settle_limited_rx) = oneshot::channel::<()>();
        let settle_limited_rx = std::sync::Arc::new(Mutex::new(Some(settle_limited_rx)));
        let (admitted_tx, mut admitted_rx) = mpsc::unbounded_channel();
        let (lease_renewed_tx, mut lease_renewed_rx) = mpsc::unbounded_channel();
        let (release_tx, release_rx) = oneshot::channel::<()>();
        let release_rx = std::sync::Arc::new(Mutex::new(Some(release_rx)));
        let (released_tx, mut released_rx) = mpsc::unbounded_channel();
        let (terminal_committed_tx, mut terminal_committed_rx) = mpsc::unbounded_channel();
        let (terminal_replayed_tx, mut terminal_replayed_rx) = mpsc::unbounded_channel();
        let callback_admission = admission.clone();
        let callback_fn_concurrency = fn_concurrency.clone();
        let callback_finalizer = finalizer.clone();
        let callback_release = release_rx.clone();
        let callback_settle_limited = settle_limited_rx.clone();
        let callback_calls = std::sync::Arc::new(AtomicUsize::new(0));
        let callback = move |info, item: Item| {
            let admission = callback_admission.clone();
            let fn_concurrency = callback_fn_concurrency.clone();
            let finalizer = callback_finalizer.clone();
            let release = callback_release.clone();
            let settle_limited = callback_settle_limited.clone();
            let limited = limited_tx.clone();
            let admitted = admitted_tx.clone();
            let lease_renewed = lease_renewed_tx.clone();
            let released = released_tx.clone();
            let terminal_committed = terminal_committed_tx.clone();
            let terminal_replayed = terminal_replayed_tx.clone();
            let call = callback_calls.fetch_add(1, Ordering::SeqCst);
            async move {
                if call >= 2 {
                    let result = finalizer
                        .finish_claimed(
                            &info,
                            &item,
                            crate::schedule_dispatch::effect_dispatch::direct_terminal::
                                DirectTerminalEnd::Completed(
                                    native_step_state::terminal::TerminalOutputV1::Empty,
                                ),
                        )
                        .await
                        .unwrap();
                    let released_step = admission.release_claimed(&info, &item).await;
                    let released_function = fn_concurrency
                        .release_after_terminal(&result.terminal)
                        .await;
                    let _ = terminal_replayed.send((
                        item.attempt,
                        result.replayed,
                        released_step,
                        released_function,
                    ));
                    return Ok::<(), RunError>(());
                }
                let function_hold = match fn_concurrency.prepare_claimed_start(&info, &item).await {
                    Ok(crate::direct_fn_concurrency::PreparedStartAdmission::Ready(hold)) => hold,
                    Ok(crate::direct_fn_concurrency::PreparedStartAdmission::Terminal) => {
                        return Err(RunError::new(
                            native_step_state::queue_consumer::Retry::Always,
                            "unexpected terminal start in admission test",
                        ));
                    }
                    Err(error) => {
                        return Err(RunError::new(
                            native_step_state::queue_consumer::Retry::Always,
                            error.to_string(),
                        ));
                    }
                };
                let first = admission
                    .admit_claimed(&info, &item, function_hold.clone())
                    .await;
                if call == 0 {
                    let mut wrong_item = item.clone();
                    wrong_item.env_id = "wrong-workspace".into();
                    let wrong_item_result = admission.admit_claimed(&info, &wrong_item, None).await;
                    let capacity_wakeup = first
                        .as_ref()
                        .ok()
                        .and_then(|outcome| match outcome {
                            crate::direct_admission::AdmissionOutcome::Limited {
                                capacity_wakeup,
                                ..
                            } => capacity_wakeup.as_ref(),
                            _ => None,
                        })
                        .map(|wakeup| RetryWakeup {
                            usage: wakeup.usage.clone(),
                            generation: wakeup.generation,
                        });
                    let _ = limited.send((info.clone(), item.clone(), first, wrong_item_result));
                    let Some(settle_limited) = settle_limited.lock().await.take() else {
                        return Err(RunError::new(
                            native_step_state::queue_consumer::Retry::Always,
                            "limited retry settlement signal was already taken",
                        ));
                    };
                    let _ = settle_limited.await;
                    let mut error = RunError::new(
                        native_step_state::queue_consumer::Retry::Always,
                        "direct concurrency limit reached",
                    );
                    // Use a long RetryAt fallback so this test can only pass
                    // through the release-before-settle wake path. Production
                    // keeps its normal bounded fallback for lost signals.
                    error.retry_at_ms = Some(now_ms().saturating_add(60_000));
                    error.capacity_wakeup = capacity_wakeup;
                    return Err(error);
                }
                // The first admission attempt above is the production-shaped
                // call. Do not call it twice here: a second call would only
                // prove the idempotent `AlreadyHeld` path and could hide a
                // retry that failed to acquire capacity.
                let accepted = first;
                let was_admitted = matches!(
                    &accepted,
                    Ok(crate::direct_admission::AdmissionOutcome::Admitted
                        | crate::direct_admission::AdmissionOutcome::AlreadyHeld)
                );
                let _ = admitted.send((call, info.clone(), item.clone(), item.attempt, accepted));
                if !was_admitted {
                    let mut error = RunError::new(
                        native_step_state::queue_consumer::Retry::Always,
                        "direct concurrency remained limited in retry test",
                    );
                    error.retry_at_ms = Some(now_ms().saturating_add(100));
                    return Err(error);
                }

                let Some(release) = release.lock().await.take() else {
                    return Err(RunError::new(
                        native_step_state::queue_consumer::Retry::Always,
                        "admission test release signal was already taken",
                    ));
                };
                tokio::pin!(release);
                let mut observed_lease = info.current_lease_id().await.ok_or_else(|| {
                    RunError::new(
                        native_step_state::queue_consumer::Retry::Always,
                        "queue claim was lost before admission heartbeat",
                    )
                })?;
                let heartbeat = Duration::from_millis(100);
                let mut renew =
                    tokio::time::interval_at((Instant::now() + heartbeat).into(), heartbeat);
                loop {
                    tokio::select! {
                        _ = &mut release => break,
                        _ = renew.tick() => {
                            match admission.renew_claimed(&info, &item).await {
                                Ok(true) => {}
                                Ok(false) => {
                                    return Err(RunError::new(
                                        native_step_state::queue_consumer::Retry::Always,
                                        "direct step lease was lost in admission test",
                                    ));
                                }
                                Err(error) => {
                                    return Err(RunError::new(
                                        native_step_state::queue_consumer::Retry::Always,
                                        error.to_string(),
                                    ));
                                }
                            }
                            if let Some(current_lease) = info.current_lease_id().await
                                && current_lease != observed_lease
                            {
                                observed_lease = current_lease.clone();
                                let _ = lease_renewed.send(current_lease);
                            }
                        }
                    }
                }
                let released_result = admission.release_claimed(&info, &item).await;
                let _ = released.send(released_result);
                let retry_hold = match fn_concurrency.prepare_claimed_start(&info, &item).await {
                    Ok(crate::direct_fn_concurrency::PreparedStartAdmission::Ready(hold)) => hold,
                    Ok(crate::direct_fn_concurrency::PreparedStartAdmission::Terminal) => {
                        return Err(RunError::new(
                            native_step_state::queue_consumer::Retry::Always,
                            "unexpected terminal start before test finalization",
                        ));
                    }
                    Err(error) => {
                        return Err(RunError::new(
                            native_step_state::queue_consumer::Retry::Always,
                            error.to_string(),
                        ));
                    }
                };
                let reacquired = admission.admit_claimed(&info, &item, retry_hold).await;
                if !matches!(
                    reacquired,
                    Ok(crate::direct_admission::AdmissionOutcome::Admitted
                        | crate::direct_admission::AdmissionOutcome::AlreadyHeld)
                ) {
                    return Err(RunError::new(
                        native_step_state::queue_consumer::Retry::Always,
                        "capacity could not be reacquired for terminal replay test",
                    ));
                }
                let terminal = finalizer
                    .finish_claimed(
                        &info,
                        &item,
                        crate::schedule_dispatch::effect_dispatch::direct_terminal::
                            DirectTerminalEnd::Completed(
                                native_step_state::terminal::TerminalOutputV1::Empty,
                            ),
                    )
                    .await
                    .map_err(|error| {
                        RunError::new(
                            native_step_state::queue_consumer::Retry::Always,
                            error.to_string(),
                        )
                    })?;
                let _ = terminal_committed.send(terminal.replayed);
                let mut error = RunError::new(
                    native_step_state::queue_consumer::Retry::Always,
                    "simulate crash after terminal projection before capacity release",
                );
                error.retry_at_ms = Some(now_ms().saturating_add(100));
                Err(error)
            }
        };
        let (capacity_wakeup_tx, mut capacity_wakeup_rx) = mpsc::channel(5);
        let consumer = tokio::spawn(consume_with_retry_wakeup(
            queue.clone(),
            ConsumerOptions {
                workers: 5,
                poll_tick: Duration::from_millis(10),
                sequential: true,
                scavenger: false,
                lease_duration: Duration::from_secs(5),
                ..ConsumerOptions::default()
            },
            callback,
            capacity_wakeup_tx,
            std::future::pending::<()>(),
        ));

        let (limited_info, limited_item, first, wrong_item_result) =
            tokio::time::timeout(Duration::from_secs(8), limited_rx.recv())
                .await
                .expect("native queue did not pass a claimed item to direct admission")
                .expect("direct admission proof channel closed");
        let capacity_wakeup = match first.unwrap() {
            crate::direct_admission::AdmissionOutcome::Limited {
                retry_at_ms: None,
                capacity_wakeup: Some(wakeup),
            } => wakeup,
            other => panic!("expected a capacity-limited admission, got {other:?}"),
        };
        let capacity_generation_key = admission.capacity_generation_key(&capacity_wakeup.usage);
        let registered_generation: Option<String> = redis::cmd("GET")
            .arg(&capacity_generation_key)
            .query_async(&mut check_connection)
            .await
            .unwrap();
        assert_eq!(registered_generation.as_deref(), Some("0"));
        assert!(matches!(
            wrong_item_result,
            Err(crate::direct_admission::AdmissionError::Invalid(
                "queue item claim changed before admission"
            ))
        ));
        let limited_holder = format!(
            "item:{:x}",
            Sha256::digest(
                format!("{}:{}", limited_item.identifier.run_id, limited_info.job_id).as_bytes()
            )
        );
        let hold_after_limit: Option<String> = redis::cmd("HGET")
            .arg(admission.holds_key())
            .arg(limited_holder)
            .query_async(&mut check_connection)
            .await
            .unwrap();
        assert_eq!(
            hold_after_limit, None,
            "a limited attempt must not hold step capacity"
        );

        let function_usage = usage_field(
            &source.identity.account_id,
            &format!("fn:{}", source.identity.function_id),
            "",
        );
        let function_hold: Option<String> = redis::cmd("HGET")
            .arg(admission.state_key())
            .arg(run_field(&source.identity.run_id))
            .query_async(&mut check_connection)
            .await
            .unwrap();
        let throttle_state: Option<String> = redis::cmd("GET")
            .arg(&throttle_key)
            .query_async(&mut check_connection)
            .await
            .unwrap();
        let function_usage_before: Option<String> = redis::cmd("HGET")
            .arg(admission.state_key())
            .arg(&function_usage)
            .query_async(&mut check_connection)
            .await
            .unwrap();
        assert_eq!(function_hold, None);
        assert_eq!(throttle_state, None);
        assert_eq!(function_usage_before, None);

        let capacity_holder_token = Ulid::from_parts((now_ms() + 30_000) as u64, 0).to_string();
        let capacity_holder_record = json!({
            "version": 1,
            "run_id": capacity_holder_run,
            "job_id": capacity_holder_job,
            "lease_id": capacity_holder_token,
            "lease_until_ms": now_ms() + 30_000,
            "buckets": [{
                "digest": constraint_digest,
                "usage": step_usage,
                "weight": 1,
            }],
        })
        .to_string();
        let _: () = redis::cmd("HSET")
            .arg(admission.holds_key())
            .arg(&capacity_holder)
            .arg(capacity_holder_record)
            .query_async(&mut check_connection)
            .await
            .unwrap();
        let released_before_settle = admission
            .release_holder_for_test(&capacity_holder, &capacity_holder_token)
            .await
            .unwrap();
        assert!(released_before_settle);
        let still_leased = queue.load(&limited_info.job_id).await.unwrap();
        assert_eq!(still_leased.generation_id, limited_info.generation_id);
        assert!(still_leased.lease_id.is_some());

        settle_limited_tx
            .send(())
            .expect("limited callback is waiting to settle");
        let (settled_item, queue_wakeup) =
            tokio::time::timeout(Duration::from_secs(8), capacity_wakeup_rx.recv())
                .await
                .expect("queue consumer did not publish the durable capacity retry")
                .expect("capacity retry wake channel closed");
        assert_eq!(queue_wakeup.usage, capacity_wakeup.usage);
        assert_eq!(queue_wakeup.generation, capacity_wakeup.generation);
        assert_eq!(settled_item.generation_id, limited_info.generation_id + 1);
        assert!(settled_item.lease_id.is_none());
        assert_eq!(
            queue
                .wake_requeued_if(
                    &settled_item.id,
                    "wrong-run",
                    settled_item.generation_id,
                    now_ms(),
                )
                .await
                .unwrap(),
            native_step_state::queue_store::WakeRequeueOutcome::Stale
        );
        assert_eq!(
            queue
                .wake_requeued_if(
                    &settled_item.id,
                    &settled_item.data.identifier.run_id,
                    settled_item.generation_id + 1,
                    now_ms(),
                )
                .await
                .unwrap(),
            native_step_state::queue_store::WakeRequeueOutcome::Stale
        );
        assert!(
            admission
                .wake_settled_retry(&settled_item, &capacity_wakeup)
                .await
                .unwrap()
        );
        let generation_after_wake: Option<String> = redis::cmd("GET")
            .arg(&capacity_generation_key)
            .query_async(&mut check_connection)
            .await
            .unwrap();
        assert_eq!(generation_after_wake, None);
        let (admission_call, admitted_info, admitted_item, admitted_attempt, admitted) =
            tokio::time::timeout(Duration::from_secs(8), admitted_rx.recv())
                .await
                .expect("queue did not retry direct admission after capacity became available")
                .expect("direct admission retry result channel closed");
        assert_eq!(admitted_info.job_id, limited_info.job_id);
        assert_eq!(
            admitted_item.identifier.run_id,
            limited_item.identifier.run_id
        );
        assert_eq!(
            admitted_attempt, 0,
            "capacity retry must not consume an attempt"
        );
        assert!(
            matches!(
                admitted.unwrap(),
                crate::direct_admission::AdmissionOutcome::Admitted
                    | crate::direct_admission::AdmissionOutcome::AlreadyHeld
            ),
            "admission callback call {admission_call} for {} was not admitted",
            admitted_info.job_id
        );
        let usage: Option<i64> = redis::cmd("HGET")
            .arg(format!(
                "{{{}}}:direct:fn-concurrency",
                QueueKeys::default().prefix
            ))
            .arg(&step_usage)
            .query_async(&mut check_connection)
            .await
            .unwrap();
        assert_eq!(usage, Some(1));
        let function_usage_after: Option<String> = redis::cmd("HGET")
            .arg(admission.state_key())
            .arg(&function_usage)
            .query_async(&mut check_connection)
            .await
            .unwrap();
        assert_eq!(function_usage_after.as_deref(), Some("1"));
        let throttle_state: Option<String> = redis::cmd("GET")
            .arg(&throttle_key)
            .query_async(&mut check_connection)
            .await
            .unwrap();
        assert!(throttle_state.is_some());

        let renewed_lease = tokio::time::timeout(Duration::from_secs(8), lease_renewed_rx.recv())
            .await
            .expect("queue consumer did not rotate the held queue lease")
            .expect("queue lease renewal channel closed");
        assert!(!renewed_lease.is_empty());
        release_tx.send(()).unwrap();
        let release_result = tokio::time::timeout(Duration::from_secs(8), released_rx.recv())
            .await
            .expect("direct step capacity release did not finish")
            .expect("direct step capacity release channel closed");
        assert!(release_result.unwrap());
        let terminal_first_projection =
            tokio::time::timeout(Duration::from_secs(8), terminal_committed_rx.recv())
                .await
                .expect("terminal projection did not finish in the first callback")
                .expect("terminal projection result channel closed");
        assert!(
            !terminal_first_projection,
            "first projection unexpectedly replayed"
        );
        let usage_after_reacquire: Option<String> = redis::cmd("HGET")
            .arg(admission.state_key())
            .arg(&step_usage)
            .query_async(&mut check_connection)
            .await
            .unwrap();
        assert_eq!(usage_after_reacquire.as_deref(), Some("1"));

        let (terminal_attempt, terminal_replayed, released_step, released_function) =
            tokio::time::timeout(Duration::from_secs(8), terminal_replayed_rx.recv())
                .await
                .expect("terminal receipt replay did not release capacity")
                .expect("terminal replay result channel closed");
        assert_eq!(
            terminal_attempt, 0,
            "terminal replay must not consume an attempt"
        );
        assert!(
            terminal_replayed,
            "second callback did not replay the durable receipt"
        );
        assert!(released_step.unwrap());
        assert_eq!(
            released_function.unwrap(),
            ReleaseOutcome::Released,
            "function capacity should release after receipt replay"
        );

        let usage_after_terminal_replay: Option<String> = redis::cmd("HGET")
            .arg(admission.state_key())
            .arg(&step_usage)
            .query_async(&mut check_connection)
            .await
            .unwrap();
        assert_eq!(usage_after_terminal_replay, None);
        let function_usage_after_terminal: Option<String> = redis::cmd("HGET")
            .arg(admission.state_key())
            .arg(&function_usage)
            .query_async(&mut check_connection)
            .await
            .unwrap();
        assert_eq!(function_usage_after_terminal, None);
        let function_hold_after_terminal: Option<String> = redis::cmd("HGET")
            .arg(admission.state_key())
            .arg(run_field(&source.identity.run_id))
            .query_async(&mut check_connection)
            .await
            .unwrap();
        assert_eq!(function_hold_after_terminal, None);

        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                match queue.load(&admitted_info.job_id).await {
                    Err(native_step_state::queue_store::QueueError::ItemNotFound) => break,
                    Ok(_) => tokio::time::sleep(Duration::from_millis(5)).await,
                    Err(error) => panic!("queue item lookup failed after release: {error}"),
                }
            }
        })
        .await
        .expect("queue item was not settled after callback release");
        assert!(matches!(
            admission
                .renew_claimed(&admitted_info, &admitted_item)
                .await,
            Err(crate::direct_admission::AdmissionError::Invalid(
                "queue item lease is missing"
            ))
        ));

        consumer.abort();
        let _ = consumer.await;
    }

    #[tokio::test]
    async fn renew_claimed_rejects_rotated_priority_epoch_without_mutating_hold() {
        use native_step_state::{
            queue_consumer::{ConsumerOptions, RetryWakeup, RunError, consume_with_retry_wakeup},
            queue_item::KIND_EDGE,
        };
        use tokio::sync::mpsc;

        let valkey = TestValkey::start().await;
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        let connection = valkey.connection().await.unwrap();
        let queue_keys = QueueKeys {
            prefix: "direct-renew-epoch-test".into(),
        };
        let queue = QueueStore::new(connection.clone(), queue_keys.clone());
        let admission = crate::direct_admission::DirectAdmission::new(
            pool.clone(),
            connection.clone(),
            queue_keys.clone(),
        )
        .with_priority_handoff_epoch_for_test(1);
        let _: String = redis::cmd("SET")
            .arg(admission.handoff_protocol_key_for_test())
            .arg(crate::direct_admission::priority_handoff_protocol_value_for_test(1))
            .query_async(&mut connection.clone())
            .await
            .unwrap();

        let run_id = Ulid::new().to_string();
        let now = now_ms();
        queue
            .enqueue(
                Item {
                    job_id: Some("direct-renew-epoch-job".into()),
                    kind: KIND_EDGE.into(),
                    env_id: "workspace-a".into(),
                    identifier: native_step_state::run_state::Identifier {
                        run_id,
                        account_id: "account-a".into(),
                        function_id: "function-a".into(),
                        app_id: "app-a".into(),
                        function_version: 1,
                        event_id: "01JTEST00000000000000000006".into(),
                        env_id: "workspace-a".into(),
                        ..native_step_state::run_state::Identifier::default()
                    },
                    ..Item::default()
                },
                now,
                now,
                None,
            )
            .await
            .unwrap();

        let (evidence_tx, mut evidence_rx) = mpsc::unbounded_channel();
        let callback_admission = admission.clone();
        let callback_connection = connection.clone();
        let callback_pool = pool.clone();
        let callback_queue_keys = queue_keys.clone();
        let callback = move |info: RunInfo, item: Item| {
            let admission = callback_admission.clone();
            let connection = callback_connection.clone();
            let pool = callback_pool.clone();
            let queue_keys = callback_queue_keys.clone();
            let evidence = evidence_tx.clone();
            async move {
                let result: Result<(String, String, String, Option<f64>, Option<f64>), String> =
                    async {
                        let lease_id = info
                            .current_lease_id()
                            .await
                            .ok_or_else(|| "queue claim has no current lease".to_owned())?;
                        let lease_until_ms = Ulid::from_string(&lease_id)
                            .map_err(|error| error.to_string())?
                            .timestamp_ms() as i64;
                        let holder = format!(
                            "item:{:x}",
                            Sha256::digest(
                                format!("{}:{}", item.identifier.run_id, info.job_id).as_bytes()
                            )
                        );
                        let bucket_digest =
                            format!("{:x}", Sha256::digest(b"direct-renew-epoch-test-bucket"));
                        let bucket_usage = format!("step-usage:{bucket_digest}");
                        let bucket_key = admission.step_key(&bucket_digest);
                        let hold = json!({
                            "version": 1,
                            "run_id": item.identifier.run_id,
                            "job_id": info.job_id,
                            "lease_id": lease_id,
                            "lease_until_ms": lease_until_ms,
                            "buckets": [{
                                "digest": bucket_digest,
                                "usage": bucket_usage,
                                "weight": 1,
                            }],
                        })
                        .to_string();
                        let mut check_connection = connection.clone();
                        let _: () = redis::cmd("ZADD")
                            .arg(&bucket_key)
                            .arg(lease_until_ms)
                            .arg(format!("{holder}|1"))
                            .query_async(&mut check_connection)
                            .await
                            .map_err(|error| error.to_string())?;
                        let _: () = redis::cmd("HSET")
                            .arg(admission.holds_key())
                            .arg(&holder)
                            .arg(hold)
                            .query_async(&mut check_connection)
                            .await
                            .map_err(|error| error.to_string())?;

                        if !admission
                            .renew_claimed(&info, &item)
                            .await
                            .map_err(|error| error.to_string())?
                        {
                            return Err("positive-control renewal was not accepted".into());
                        }

                        let hold_before: String = redis::cmd("HGET")
                            .arg(admission.holds_key())
                            .arg(&holder)
                            .query_async(&mut check_connection)
                            .await
                            .map_err(|error| error.to_string())?;
                        let deadline_before: Option<f64> = redis::cmd("ZSCORE")
                            .arg(&bucket_key)
                            .arg(format!("{holder}|1"))
                            .query_async(&mut check_connection)
                            .await
                            .map_err(|error| error.to_string())?;
                        let _: String = redis::cmd("SET")
                            .arg(admission.handoff_protocol_key_for_test())
                            .arg(
                                crate::direct_admission::priority_handoff_protocol_value_for_test(
                                    2,
                                ),
                            )
                            .query_async(&mut check_connection)
                            .await
                            .map_err(|error| error.to_string())?;
                        let stale_error = match admission.renew_claimed(&info, &item).await {
                            Err(crate::direct_admission::AdmissionError::Script(
                                "priority handoff protocol epoch changed",
                            )) => "EPOCH_MISMATCH".to_owned(),
                            Err(error) => {
                                return Err(format!(
                                    "stale renewal returned the wrong error: {error}"
                                ));
                            }
                            Ok(renewed) => {
                                return Err(format!(
                                    "stale epoch renewal unexpectedly returned {renewed}"
                                ));
                            }
                        };
                        let hold_after: String = redis::cmd("HGET")
                            .arg(admission.holds_key())
                            .arg(&holder)
                            .query_async(&mut check_connection)
                            .await
                            .map_err(|error| error.to_string())?;
                        let deadline_after: Option<f64> = redis::cmd("ZSCORE")
                            .arg(&bucket_key)
                            .arg(format!("{holder}|1"))
                            .query_async(&mut check_connection)
                            .await
                            .map_err(|error| error.to_string())?;
                        let current_admission = crate::direct_admission::DirectAdmission::new(
                            pool, connection, queue_keys,
                        )
                        .with_priority_handoff_epoch_for_test(2);
                        if !current_admission
                            .renew_claimed(&info, &item)
                            .await
                            .map_err(|error| error.to_string())?
                        {
                            return Err("current-epoch positive control was not accepted".into());
                        }

                        Ok((
                            stale_error,
                            hold_before,
                            hold_after,
                            deadline_before,
                            deadline_after,
                        ))
                    }
                    .await;
                let _ = evidence.send(result);
                Ok::<(), RunError>(())
            }
        };
        let (capacity_wakeup_tx, _capacity_wakeup_rx) =
            mpsc::channel::<(native_step_state::queue_item::QueueItem, RetryWakeup)>(1);
        let consumer = tokio::spawn(consume_with_retry_wakeup(
            queue,
            ConsumerOptions {
                workers: 5,
                poll_tick: Duration::from_millis(10),
                sequential: true,
                scavenger: false,
                lease_duration: Duration::from_secs(30),
                ..ConsumerOptions::default()
            },
            callback,
            capacity_wakeup_tx,
            std::future::pending::<()>(),
        ));

        let evidence = tokio::time::timeout(Duration::from_secs(8), evidence_rx.recv())
            .await
            .expect("queue consumer did not run the renewal test callback");
        let evidence = match evidence {
            Some(evidence) => evidence.unwrap(),
            None => {
                let consumer_result = consumer.await;
                panic!("renewal callback channel closed; consumer result: {consumer_result:?}");
            }
        };
        assert_eq!(evidence.0, "EPOCH_MISMATCH");
        assert_eq!(
            evidence.1, evidence.2,
            "stale renewal changed the stored hold"
        );
        assert_eq!(
            evidence.3, evidence.4,
            "stale renewal changed the bucket deadline"
        );
        assert!(
            evidence.3.is_some(),
            "test hold did not have a bucket deadline"
        );

        consumer.abort();
        let _ = consumer.await;
    }

    #[tokio::test]
    async fn multi_bucket_acquire_is_all_or_nothing() {
        let (_valkey, owner) = test_owner().await;
        set_caps(&owner, &[("a", 1), ("b", 1)]).await;
        assert_eq!(
            owner
                .acquire_record("run-a", &hold("fn-a", vec![bucket("b", 1)]))
                .await
                .unwrap(),
            AcquireOutcome::Acquired
        );
        assert_eq!(
            owner
                .acquire_record("run-b", &hold("fn-b", vec![bucket("a", 1), bucket("b", 1)]),)
                .await
                .unwrap(),
            AcquireOutcome::Limited
        );
        assert_eq!(usage(&owner, "a").await, 0);
        assert_eq!(usage(&owner, "b").await, 1);
        assert_eq!(
            owner
                .acquire_record("run-c", &hold("fn-c", vec![bucket("a", 1)]))
                .await
                .unwrap(),
            AcquireOutcome::Acquired
        );
        assert_eq!(usage(&owner, "a").await, 1);
    }

    #[tokio::test]
    async fn concurrent_acquires_serialize_on_the_capacity_hash() {
        let (_valkey, owner) = test_owner().await;
        set_caps(&owner, &[("one", 1)]).await;
        let first_hold = hold("fn-a", vec![bucket("one", 1)]);
        let second_hold = hold("fn-b", vec![bucket("one", 1)]);
        let first = owner.acquire_record("run-a", &first_hold);
        let second = owner.acquire_record("run-b", &second_hold);
        let (first, second) = tokio::join!(first, second);
        let outcomes = [first.unwrap(), second.unwrap()];
        assert_eq!(
            outcomes
                .iter()
                .filter(|o| **o == AcquireOutcome::Acquired)
                .count(),
            1
        );
        assert_eq!(
            outcomes
                .iter()
                .filter(|o| **o == AcquireOutcome::Limited)
                .count(),
            1
        );
        assert_eq!(usage(&owner, "one").await, 1);
    }

    #[tokio::test]
    async fn concurrent_retries_for_one_run_create_one_hold() {
        let (_valkey, owner) = test_owner().await;
        set_caps(&owner, &[("one", 2)]).await;
        let record = hold("fn-a", vec![bucket("one", 2)]);
        let first = owner.acquire_record("run-a", &record);
        let second = owner.acquire_record("run-a", &record);
        let (first, second) = tokio::join!(first, second);
        let outcomes = [first.unwrap(), second.unwrap()];
        assert_eq!(
            outcomes
                .iter()
                .filter(|outcome| **outcome == AcquireOutcome::Acquired)
                .count(),
            1
        );
        assert_eq!(
            outcomes
                .iter()
                .filter(|outcome| **outcome == AcquireOutcome::AlreadyHeld)
                .count(),
            1
        );
        assert_eq!(usage(&owner, "one").await, 1);
    }

    #[tokio::test]
    async fn registration_sync_removes_old_capacity_and_keeps_new_limit() {
        let (_valkey, owner) = test_owner().await;
        let function_id = "00000000-0000-4000-8000-000000000123";
        owner
            .sync_registration(
                "account",
                function_id,
                1,
                &json!({"concurrency":{"fn":[{"limit":3,"key":"event.data.customer"}]}}),
            )
            .await
            .unwrap();
        let old_field = capacity_field(
            "account",
            &format!(
                "fnkey:{}",
                crate::flow::xxhash36(&format!("{function_id}event.data.customer"))
            ),
        );
        let mut connection = owner.connection.clone();
        let old: Option<String> = redis::cmd("HGET")
            .arg(owner.state_key())
            .arg(&old_field)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(old.as_deref(), Some("3"));

        owner
            .sync_registration(
                "account",
                function_id,
                2,
                &json!({"concurrency":{"fn":[{"limit":1}]}}),
            )
            .await
            .unwrap();
        assert!(
            owner
                .sync_registration(
                    "account",
                    function_id,
                    1,
                    &json!({"concurrency":{"fn":[{"limit":3,"key":"event.data.customer"}]}}),
                )
                .await
                .is_err()
        );
        assert!(
            owner
                .sync_registration(
                    "account",
                    function_id,
                    2,
                    &json!({"concurrency":{"fn":[{"limit":2}]}}),
                )
                .await
                .is_err()
        );
        let old: Option<String> = redis::cmd("HGET")
            .arg(owner.state_key())
            .arg(&old_field)
            .query_async(&mut connection)
            .await
            .unwrap();
        let new_field = capacity_field("account", &format!("fn:{function_id}"));
        let new: Option<String> = redis::cmd("HGET")
            .arg(owner.state_key())
            .arg(new_field)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(old, None);
        assert_eq!(new.as_deref(), Some("1"));
    }

    #[tokio::test]
    async fn lost_acquire_reply_replays_without_double_counting() {
        let (_valkey, owner) = test_owner().await;
        set_caps(&owner, &[("one", 2)]).await;
        let faults = DirectFnConcurrencyFaults::default();
        faults.fail_once(DirectFnConcurrencyFaultPoint::AfterAcquireWrite);
        let owner = owner.with_faults(faults);
        let record = hold("fn-a", vec![bucket("one", 2)]);
        assert!(matches!(
            owner.acquire_record("run-a", &record).await,
            Err(DirectFnConcurrencyError::Injected(
                DirectFnConcurrencyFaultPoint::AfterAcquireWrite
            ))
        ));
        assert_eq!(
            owner.acquire_record("run-a", &record).await.unwrap(),
            AcquireOutcome::AlreadyHeld
        );
        assert_eq!(usage(&owner, "one").await, 1);
    }

    #[tokio::test]
    async fn terminal_receipt_fences_reacquire_and_release_replays() {
        let (_valkey, owner) = test_owner().await;
        set_caps(&owner, &[("one", 1)]).await;
        let record = hold("fn-a", vec![bucket("one", 1)]);
        assert_eq!(
            owner
                .acquire_record("01ARZ3NDEKTSV4RRFFQ69G5FAV", &record)
                .await
                .unwrap(),
            AcquireOutcome::Acquired
        );
        let mut connection = owner.connection.clone();
        redis::cmd("HSET")
            .arg(owner.terminal_receipts_key())
            .arg("01ARZ3NDEKTSV4RRFFQ69G5FAV")
            .arg("immutable-terminal-receipt")
            .query_async::<i64>(&mut connection)
            .await
            .unwrap();
        let faults = DirectFnConcurrencyFaults::default();
        faults.fail_once(DirectFnConcurrencyFaultPoint::AfterReleaseWrite);
        let owner = owner.with_faults(faults);
        assert!(matches!(
            owner
                .release_record(
                    "01ARZ3NDEKTSV4RRFFQ69G5FAV",
                    "account",
                    "fn-a",
                    b"immutable-terminal-receipt",
                )
                .await,
            Err(DirectFnConcurrencyError::Injected(
                DirectFnConcurrencyFaultPoint::AfterReleaseWrite
            ))
        ));
        assert_eq!(
            owner
                .release_record(
                    "01ARZ3NDEKTSV4RRFFQ69G5FAV",
                    "account",
                    "fn-a",
                    b"immutable-terminal-receipt",
                )
                .await
                .unwrap(),
            ReleaseOutcome::AlreadyReleased
        );
        assert_eq!(usage(&owner, "one").await, 0);
        assert_eq!(
            owner
                .acquire_record("01ARZ3NDEKTSV4RRFFQ69G5FAV", &record)
                .await
                .unwrap(),
            AcquireOutcome::Terminal
        );
    }

    #[tokio::test]
    async fn waiter_scan_failure_after_terminal_release_does_not_retry_completion() {
        let (_valkey, owner) = test_owner().await;
        set_caps(&owner, &[("wake-failure", 1)]).await;
        let run_id = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
        let hold = hold("fn-a", vec![bucket("wake-failure", 1)]);
        assert_eq!(
            owner.acquire_record(run_id, &hold).await.unwrap(),
            AcquireOutcome::Acquired
        );

        let mut connection = owner.connection.clone();
        redis::cmd("HSET")
            .arg(owner.terminal_receipts_key())
            .arg(run_id)
            .arg("immutable-terminal-receipt")
            .query_async::<i64>(&mut connection)
            .await
            .unwrap();
        let usage_key = &hold.buckets[0].usage;
        let suffix = format!("{:x}", Sha256::digest(usage_key.as_bytes()));
        let waiters_key = format!(
            "{{{}}}:direct:admission-waiters:{suffix}",
            owner.queue_keys.prefix
        );
        let generation_key = format!("{waiters_key}:generation");
        let _: () = redis::cmd("SET")
            .arg(&waiters_key)
            .arg("injected-wrong-type")
            .query_async(&mut connection)
            .await
            .unwrap();
        let _: () = redis::cmd("SET")
            .arg(&generation_key)
            .arg(0)
            .query_async(&mut connection)
            .await
            .unwrap();

        assert_eq!(
            owner
                .release_record(run_id, "account", "fn-a", b"immutable-terminal-receipt")
                .await
                .unwrap(),
            ReleaseOutcome::Released
        );
        assert_eq!(usage(&owner, "wake-failure").await, 0);
        let generation: Option<String> = redis::cmd("GET")
            .arg(&generation_key)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(generation.as_deref(), Some("1"));
    }

    #[tokio::test]
    async fn terminal_release_requires_matching_run_binding_and_receipt() {
        let (_valkey, owner) = test_owner().await;
        assert!(matches!(
            owner
                .release_record("01ARZ3NDEKTSV4RRFFQ69G5FAV", "account", "fn-a", b"receipt",)
                .await,
            Err(DirectFnConcurrencyError::Script(_))
        ));
        set_caps(&owner, &[("one", 1)]).await;
        let record = hold("fn-a", vec![bucket("one", 1)]);
        owner
            .acquire_record("01ARZ3NDEKTSV4RRFFQ69G5FAV", &record)
            .await
            .unwrap();
        let mut connection = owner.connection.clone();
        redis::cmd("HSET")
            .arg(owner.terminal_receipts_key())
            .arg("01ARZ3NDEKTSV4RRFFQ69G5FAV")
            .arg("receipt")
            .query_async::<i64>(&mut connection)
            .await
            .unwrap();
        assert!(matches!(
            owner
                .release_record(
                    "01ARZ3NDEKTSV4RRFFQ69G5FAV",
                    "wrong-account",
                    "fn-a",
                    b"receipt",
                )
                .await,
            Err(DirectFnConcurrencyError::Script(_))
        ));
        assert_eq!(usage(&owner, "one").await, 1);
    }

    #[tokio::test]
    async fn capacity_retry_uses_explicit_time_without_spending_the_only_attempt() {
        use native_step_state::{
            queue_consumer::{ConsumerOptions, Retry, RunError, consume},
            queue_item::{Item, KIND_START},
            queue_store::QueueStore,
            run_state::Identifier,
        };
        use tokio::sync::{mpsc, oneshot};

        let (_valkey, owner) = test_owner().await;
        set_caps(&owner, &[("one", 1)]).await;
        let holder_run = Ulid::new().to_string();
        let waiting_run = Ulid::new().to_string();
        let record = hold("function", vec![bucket("one", 1)]);
        assert_eq!(
            owner.acquire_record(&holder_run, &record).await.unwrap(),
            AcquireOutcome::Acquired
        );

        let queue = QueueStore::new(owner.connection.clone(), owner.queue_keys.clone());
        let item = Item {
            job_id: Some("fn-capacity-waiter".into()),
            kind: KIND_START.into(),
            env_id: "workspace".into(),
            max_attempts: Some(1),
            identifier: Identifier {
                run_id: waiting_run.clone(),
                function_id: "00000000-0000-4000-8000-000000000123".into(),
                account_id: "account".into(),
                env_id: "workspace".into(),
                ..Identifier::default()
            },
            ..Item::default()
        };
        queue.enqueue(item, now_ms(), now_ms(), None).await.unwrap();

        let (observed_tx, mut observed_rx) = mpsc::unbounded_channel();
        let callback_owner = owner.clone();
        let callback_record = record.clone();
        let callback = move |_, item: Item| {
            let owner = callback_owner.clone();
            let record = callback_record.clone();
            let observed = observed_tx.clone();
            async move {
                let outcome = owner
                    .acquire_record(&item.identifier.run_id, &record)
                    .await
                    .map_err(|error| RunError::new(Retry::Always, error.to_string()))?;
                match outcome {
                    AcquireOutcome::Limited => {
                        let retry_at_ms = now_ms().saturating_add(100);
                        let _ = observed.send((item.attempt, outcome, retry_at_ms));
                        let mut error = RunError::new(Retry::Always, "function capacity is full");
                        error.retry_at_ms = Some(retry_at_ms);
                        Err(error)
                    }
                    AcquireOutcome::Acquired | AcquireOutcome::AlreadyHeld => {
                        let _ = observed.send((item.attempt, outcome, now_ms()));
                        Ok(())
                    }
                    _ => Err(RunError::new(
                        Retry::Always,
                        "unexpected function capacity result in queue test",
                    )),
                }
            }
        };
        let (stop_tx, stop_rx) = oneshot::channel();
        let consumer = tokio::spawn(async move {
            consume(
                queue,
                ConsumerOptions {
                    workers: 5,
                    poll_tick: std::time::Duration::from_millis(10),
                    sequential: false,
                    scavenger: false,
                    retry_interval: Some(std::time::Duration::from_millis(10)),
                    ..ConsumerOptions::default()
                },
                callback,
                async move {
                    let _ = stop_rx.await;
                },
            )
            .await
            .unwrap();
        });

        let (first_attempt, first_outcome, retry_at_ms) =
            tokio::time::timeout(std::time::Duration::from_secs(5), observed_rx.recv())
                .await
                .expect("capacity-limited queue callback did not run")
                .expect("capacity result channel closed");
        assert_eq!(first_attempt, 0);
        assert_eq!(first_outcome, AcquireOutcome::Limited);

        let holder_receipt = b"terminal-receipt-for-holder";
        let mut connection = owner.connection.clone();
        redis::cmd("HSET")
            .arg(owner.terminal_receipts_key())
            .arg(&holder_run)
            .arg(holder_receipt)
            .query_async::<i64>(&mut connection)
            .await
            .unwrap();
        assert_eq!(
            owner
                .release_record(&holder_run, "account", "function", holder_receipt)
                .await
                .unwrap(),
            ReleaseOutcome::Released
        );

        let (second_attempt, second_outcome, second_at_ms) =
            tokio::time::timeout(std::time::Duration::from_secs(5), observed_rx.recv())
                .await
                .expect("capacity-limited start did not retry")
                .expect("capacity result channel closed");
        assert_eq!(second_attempt, 0, "Retry::Always must preserve the attempt");
        assert_eq!(second_outcome, AcquireOutcome::Acquired);
        assert!(second_at_ms >= retry_at_ms, "retry_at_ms was not respected");
        assert_eq!(usage(&owner, "one").await, 1);

        stop_tx.send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), consumer)
            .await
            .expect("queue consumer did not stop")
            .unwrap();
    }

    #[tokio::test]
    async fn terminal_release_scan_recovers_a_real_projected_receipt() {
        use native_step_state::{
            queue_consumer::{ConsumerOptions, Retry, RunError, consume},
            queue_store::{QueueKeys, QueueStore},
            schedule::ScheduleSource,
            terminal::TerminalOutputV1,
        };
        use tokio::sync::{mpsc, oneshot};

        let valkey = TestValkey::start().await;
        let connection = valkey.connection().await.unwrap();
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&pool).await.unwrap();

        let source = terminal_test_source(now_ms());
        let outbox_id = persist_terminal_test_source(&pool, &source).await;
        let scheduler = crate::schedule_dispatch::direct::DirectScheduleConsumer::new(
            pool.clone(),
            connection.clone(),
        );
        assert_eq!(
            scheduler.dispatch_next().await.unwrap(),
            crate::schedule_dispatch::direct::DirectScheduleOutcome::Applied { outbox_id }
        );

        let queue_keys = QueueKeys::default();
        let owner = DirectFnConcurrency::new(pool.clone(), connection.clone(), queue_keys.clone());
        let finalizer = crate::schedule_dispatch::effect_dispatch::direct_terminal::
            DirectTerminalFinalizer::new_with_queue_keys(
                pool.clone(),
                connection.clone(),
                queue_keys.clone(),
            );
        let queue = QueueStore::new(connection, queue_keys);
        assert_eq!(
            queue
                .run_jobs(&source.identity.run_id, &source.identity.env_id)
                .await
                .unwrap()
                .len(),
            1,
            "direct scheduler should leave one start item for the consumer"
        );
        let (receipt_tx, mut receipt_rx) = mpsc::unbounded_channel::<Result<Vec<u8>, String>>();
        let callback_owner = owner.clone();
        let callback_finalizer = finalizer.clone();
        let callback = move |info, item| {
            let owner = callback_owner.clone();
            let finalizer = callback_finalizer.clone();
            let receipts = receipt_tx.clone();
            async move {
                match owner.acquire_claimed_start(&info, &item).await {
                    Ok(AcquireOutcome::Acquired | AcquireOutcome::AlreadyHeld) => {}
                    Ok(outcome) => {
                        let error = format!("unexpected concurrency outcome: {outcome:?}");
                        let _ = receipts.send(Err(error.clone()));
                        return Err(RunError::new(Retry::Always, error));
                    }
                    Err(error) => {
                        let error = format!("acquire: {error}");
                        let _ = receipts.send(Err(error.clone()));
                        return Err(RunError::new(Retry::Always, error));
                    }
                }
                let result = match finalizer
                    .finish_claimed(
                        &info,
                        &item,
                        crate::schedule_dispatch::effect_dispatch::direct_terminal::
                            DirectTerminalEnd::Completed(TerminalOutputV1::Object(
                                "{\"done\":true}".into(),
                            )),
                    )
                    .await
                {
                    Ok(result) => result,
                    Err(error) => {
                        let error = format!("finish: {error}");
                        let _ = receipts.send(Err(error.clone()));
                        return Err(RunError::new(Retry::Always, error));
                    }
                };
                let _ = receipts.send(Ok(result.terminal.as_bytes().to_vec()));
                // Simulate process loss after SQL projection and before the
                // independent function-capacity release write.
                Ok(())
            }
        };
        let (stop_tx, stop_rx) = oneshot::channel();
        let consumer = tokio::spawn(async move {
            consume(
                queue,
                ConsumerOptions {
                    workers: 5,
                    poll_tick: std::time::Duration::from_millis(10),
                    sequential: false,
                    scavenger: false,
                    ..ConsumerOptions::default()
                },
                callback,
                async move {
                    let _ = stop_rx.await;
                },
            )
            .await
            .unwrap();
        });
        let written_receipt =
            tokio::time::timeout(std::time::Duration::from_secs(8), receipt_rx.recv())
                .await
                .expect("direct start did not write its terminal receipt")
                .expect("terminal receipt channel closed");
        let written_receipt = written_receipt.unwrap_or_else(|error| panic!("{error}"));
        stop_tx.send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), consumer)
            .await
            .expect("native queue consumer did not stop")
            .unwrap();

        let mut connection = owner.connection.clone();
        let retained_receipt: Option<Vec<u8>> = redis::cmd("HGET")
            .arg(owner.terminal_receipts_key())
            .arg(&source.identity.run_id)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(
            retained_receipt.as_deref(),
            Some(written_receipt.as_slice())
        );
        let terminal = finalizer
            .recover_run(&source.identity.run_id)
            .await
            .unwrap()
            .expect("projected terminal receipt should remain recoverable");
        assert_eq!(terminal.terminal.as_bytes(), written_receipt.as_slice());

        let (_, released) = owner
            .recover_terminal_releases(&finalizer, 0, MAX_RECOVERY_SCAN)
            .await
            .unwrap();
        assert_eq!(released, 1);
        let sem_id = format!("fn:{}", source.identity.function_id);
        let usage_key = usage_field(&source.identity.account_id, &sem_id, "");
        let usage: Option<i64> = redis::cmd("HGET")
            .arg(owner.state_key())
            .arg(&usage_key)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(usage.unwrap_or(0), 0);

        let retained_source = ScheduleSource::from_bytes(&source.to_bytes().unwrap()).unwrap();
        let record = normalized_hold(
            &source.identity.account_id,
            &source.identity.function_id,
            vec![Bucket {
                usage: usage_key,
                capacity: capacity_field(&source.identity.account_id, &sem_id),
                limit: 1,
                weight: 1,
            }],
        )
        .unwrap();
        assert_eq!(
            owner
                .acquire_record(retained_source.identity().run_id.as_str(), &record)
                .await
                .unwrap(),
            AcquireOutcome::Terminal
        );
    }

    #[test]
    fn function_key_uses_go_semaphore_name_and_event_map_value() {
        let config = json!({
            "concurrency": {
                "fn": [{ "limit": 2, "key": "event.data.customer" }]
            }
        });
        let specs =
            parse_function_limit_specs("00000000-0000-4000-8000-000000000123", &config).unwrap();
        assert_eq!(
            specs[0].sem_id,
            format!(
                "fnkey:{}",
                crate::flow::xxhash36("00000000-0000-4000-8000-000000000123event.data.customer")
            )
        );
        let event = native_step_state::schedule::ScheduleEvent {
            id: "event-id".into(),
            name: "example.event".into(),
            data: json!({"customer": "north"}),
            ts: 1_700_000_000_000,
            v: None,
            user: Value::Null,
            meta: None,
        };
        let limit = evaluate_function_limit(&specs[0], &event).unwrap();
        assert_eq!(limit.evaluated_key_hash, crate::flow::xxhash36("north"));
    }

    #[test]
    fn function_semaphore_parser_leaves_step_limits_to_direct_admission() {
        let function_id = "00000000-0000-4000-8000-000000000123";
        let step_only = json!({
            "concurrency":{"step":[{"limit":2,"key":"event.data.id"}]}
        });
        assert!(
            parse_function_limit_specs(function_id, &step_only)
                .unwrap()
                .is_empty()
        );

        let mixed = json!({
            "concurrency":{
                "fn":[{"limit":2}],
                "step":[{"limit":2,"key":"event.data.id"}]
            }
        });
        let function_limits = parse_function_limit_specs(function_id, &mixed).unwrap();
        assert_eq!(function_limits.len(), 1);
        assert_eq!(function_limits[0].limit, 2);
    }

    #[test]
    fn allows_empty_and_legacy_step_shapes_without_function_semaphores() {
        let function_id = "00000000-0000-4000-8000-000000000123";
        let config = json!({"concurrency":{
            "fn":[{"limit":2}],
            "step":[]
        }});
        assert_eq!(
            parse_function_limit_specs(function_id, &config)
                .unwrap()
                .len(),
            1
        );

        for concurrency in [
            json!({"concurrency":[{"limit":2,"key":"event.data.id"}]}),
            json!({"concurrency":{"limit":2,"key":"event.data.id"}}),
            json!({"concurrency":2}),
        ] {
            let normalized = parse_registration_concurrency(concurrency.get("concurrency"))
                .unwrap()
                .unwrap();
            let config = json!({"concurrency": normalized});
            assert!(
                parse_function_limit_specs(function_id, &config)
                    .unwrap()
                    .is_empty()
            );
        }
    }

    #[test]
    fn direct_registration_accepts_step_and_fn_constraints_with_legacy_rejection_separate() {
        let direct = parse_registration_concurrency(Some(&json!({
            "fn": [{ "limit": 2, "key": "event.data.customer" }],
            "step": []
        })))
        .unwrap()
        .unwrap();
        assert_eq!(direct["fn"][0]["limit"], 2);
        assert_eq!(direct["fn"][0]["key"], "event.data.customer");
        assert_eq!(
            direct["fn"][0]["id"],
            crate::flow::xxhash36("event.data.customer")
        );
        assert_eq!(direct.get("step"), None);

        for unsupported in [
            json!({"fn": [{"limit": 0}]}),
            json!({"fn": [{"limit": 1}, {"limit": 2}]}),
            json!({"fn": [{"limit": 2, "scope": "env"}]}),
            json!({"fn": [{"limit": 2, "key": 123}]}),
            json!({"fn": 2}),
        ] {
            assert!(
                parse_registration_concurrency(Some(&unsupported)).is_err(),
                "direct registration should reject {unsupported}"
            );
        }
        assert_eq!(parse_registration_concurrency(None).unwrap(), None);
        assert_eq!(
            parse_registration_concurrency(Some(&json!({"fn": []}))).unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn direct_owner_check_binds_account_workspace_and_outbox() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&pool).await.unwrap();
        let run_id = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
        let outbox_id = sqlx::query(
            "INSERT INTO native_outbox(account_id,workspace_id,dedupe_key,kind,payload)
             VALUES ('account-a','workspace-a',?,'schedule_run',?)",
        )
        .bind(format!("schedule:{run_id}"))
        .bind(format!(r#"{{"identity":{{"runId":"{run_id}"}}}}"#))
        .execute(&pool)
        .await
        .unwrap()
        .last_insert_rowid();
        assert!(
            !direct_owner_in(
                &mut pool.acquire().await.unwrap(),
                run_id,
                outbox_id,
                "account-a",
                "workspace-a",
            )
            .await
            .unwrap()
        );
        sqlx::query("UPDATE native_run_owners SET owner='direct' WHERE outbox_id=?")
            .bind(outbox_id)
            .execute(&pool)
            .await
            .unwrap();
        let mut connection = pool.acquire().await.unwrap();
        assert!(
            direct_owner_in(
                &mut connection,
                run_id,
                outbox_id,
                "account-a",
                "workspace-a",
            )
            .await
            .unwrap()
        );
        assert!(
            !direct_owner_in(
                &mut connection,
                run_id,
                outbox_id,
                "account-b",
                "workspace-a",
            )
            .await
            .unwrap()
        );
        assert!(
            !direct_owner_in(
                &mut connection,
                run_id,
                outbox_id,
                "account-a",
                "workspace-b",
            )
            .await
            .unwrap()
        );
    }
}
