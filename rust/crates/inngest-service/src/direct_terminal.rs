//! Inactive direct-native finalization through a queue-slot receipt.
//!
//! The queue Lua write fences the current run-item lease and stores the exact
//! terminal payload before SQLite projects any effects. SQL projection is
//! transactional and idempotent; `direct_terminal_projected.lua` only clears
//! the bounded recovery index after the SQL receipt has been confirmed.

use native_step_state::{
    queue_consumer::RunInfo,
    queue_item::{Item, KIND_EDGE, KIND_EDGE_ERROR, KIND_SLEEP, KIND_START, QueueItem},
    queue_store::QueueKeys,
    schedule::PreparedScheduleV1,
    terminal::{
        PinnedEventIdentityV1, TerminalBinding, TerminalInputV1, TerminalOutputV1, TerminalPayload,
        TerminalStatus,
    },
};
use redis::{Script, aio::ConnectionLike};
use sqlx::SqlitePool;
use std::{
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
static MARK_PROJECTED: LazyLock<Script> =
    LazyLock::new(|| Script::new(include_str!("direct_terminal_projected.lua")));

#[derive(Debug)]
pub enum DirectTerminalError {
    Invalid(&'static str),
    LeaseLost,
    Injected(DirectTerminalFaultPoint),
    Redis(redis::RedisError),
    Sql(crate::operation_store::StoreError),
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

/// A constructed, inactive finalizer. It starts no consumer and does not
/// change the service's current owner. The supplied connection uses only
/// queue-slot keys for receipt persistence and recovery.
#[derive(Clone)]
pub struct DirectTerminalFinalizer<C> {
    pool: SqlitePool,
    connection: C,
    queue_keys: QueueKeys,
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
        Self {
            pool,
            connection,
            queue_keys,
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
        self.project_trace_receipts_best_effort(&item.identifier.run_id)
            .await;

        if let Some(terminal) = self.read_receipt(&run, &binding).await? {
            self.project_and_mark(&terminal).await?;
            return Ok(DirectTerminalResult {
                terminal,
                replayed: true,
            });
        }

        let proposed = build_terminal(&binding, &retained.source, end, self.identity.as_ref())?;
        let (terminal, replayed) = self
            .persist_receipt(info, item, &proposed, &binding)
            .await?;
        self.project_and_mark(&terminal).await?;
        Ok(DirectTerminalResult { terminal, replayed })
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
            KIND_START | KIND_EDGE | KIND_EDGE_ERROR | KIND_SLEEP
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
) -> Result<TerminalPayload, DirectTerminalError> {
    let now = identity.now_ms().ok_or(DirectTerminalError::Invalid(
        "terminal clock is unavailable",
    ))?;
    let finished_at = format!(
        "{}Z",
        crate::intake::sqlite_timestamp(now).replace(' ', "T")
    );
    let status = match &end {
        DirectTerminalEnd::Completed(_) => TerminalStatus::Completed,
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
    let (output, error_json) = match end {
        DirectTerminalEnd::Completed(output) => (output, None),
        DirectTerminalEnd::Failed { output, error_json } => (output, Some(error_json)),
        DirectTerminalEnd::Cancelled => (TerminalOutputV1::Absent, None),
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
    };
    TerminalPayload::new(binding, input)
        .map_err(|_| DirectTerminalError::Invalid("terminal payload failed validation"))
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
