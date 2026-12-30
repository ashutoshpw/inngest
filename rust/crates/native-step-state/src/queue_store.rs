//! Queue item operations on Go's Lua scripts and Go's key layout, ported from
//! `pkg/execution/state/redis_state/{queue,queue_op,queue_indexes,
//! key_generator}.go` and the producer in `pkg/execution/queue/enqueue.go`.
//! `enqueue`, `lease`, `extendLease`, `requeue`, `requeueByID`, `dequeue` and
//! `removeItem` are the Go scripts themselves (expanded by build.rs).
//!
//! Callers pass the current time in Unix milliseconds (Go's injected clock).
//! Partition and account scanning, leasing and scavenging are in
//! `queue_partition`.
//!
//! Not ported here: key queues (backlogs and throttle refresh), backlog
//! normalization, the kind-to-queue mapping, job promotion, the earliest peek
//! time side key and queue metrics.

use crate::queue_item::{
    Item, KIND_EDGE, KIND_EDGE_ERROR, KIND_PAUSE, KIND_SLEEP, KIND_START, NIL_UUID, QueueItem,
    hash_id,
};
use redis::{Script, ScriptInvocation, aio::ConnectionLike};
use serde::Serialize;
use std::{sync::LazyLock, time::Duration};
use ulid::Ulid;

/// Go `redis_state.QueueDefaultKey`.
pub const QUEUE_DEFAULT_KEY: &str = "queue";
/// Go `queue.defaultIdempotencyTTL`.
const DEFAULT_IDEMPOTENCY_TTL: Duration = Duration::from_secs(12 * 60 * 60);

macro_rules! go_script {
    ($name:ident, $file:literal) => {
        static $name: LazyLock<Script> =
            LazyLock::new(|| Script::new(include_str!(concat!(env!("OUT_DIR"), "/", $file))));
    };
}
go_script!(ENQUEUE, "enqueue.lua");
go_script!(DIRECT_ENQUEUE, "direct-enqueue.lua");
go_script!(LEASE, "lease.lua");
go_script!(EXTEND_LEASE, "extendLease.lua");
go_script!(REQUEUE, "requeue.lua");
go_script!(REQUEUE_BY_ID, "requeueByID.lua");
go_script!(WAKE_REQUEUED, "wakeRequeued.lua");
go_script!(DEQUEUE, "dequeue.lua");
go_script!(REMOVE_ITEM, "removeItem.lua");

#[derive(Debug)]
pub enum QueueError {
    Redis(redis::RedisError),
    /// Direct-only per-run mutation fence is installed.
    Fenced,
    /// Go `queue.ErrQueueItemExists`, with the run of the queued item if it is
    /// still there.
    ItemExists {
        id: String,
        run_id: Option<String>,
    },
    /// Go `queue.ErrQueueItemSingletonExists`.
    SingletonExists,
    /// Go `queue.ErrQueueItemNotFound`.
    ItemNotFound,
    /// Go `queue.ErrQueueItemAlreadyLeased`.
    AlreadyLeased,
    /// Go `queue.ErrQueueItemNotLeased`.
    NotLeased,
    /// Go `queue.ErrQueueItemLeaseMismatch`.
    LeaseMismatch,
    /// Go `queue.ErrPartitionNotFound`.
    PartitionNotFound,
    /// Go `queue.ErrPartitionAlreadyLeased`.
    PartitionAlreadyLeased,
    /// Go `queue.ErrPartitionGarbageCollected`.
    PartitionGarbageCollected,
    /// Go `queue.ErrRoleAlreadyLeased`.
    RoleAlreadyLeased,
    /// A peek outlasted its partition lease (Go's `peekCtx` deadline).
    PeekTimeout,
    /// Go's partition scanner requires five free workers before it claims work.
    InsufficientWorkers {
        configured: usize,
        minimum: usize,
    },
    /// Stored or supplied data that cannot be encoded or decoded.
    Invalid(String),
}

/// Outcome of an exact capacity-wakeup requeue. A stale or leased item is a
/// normal race with another queue consumer and does not imply a Redis error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeRequeueOutcome {
    Woken,
    Missing,
    Leased,
    Stale,
}
impl std::fmt::Display for QueueError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Redis(error) => write!(f, "queue store: {error}"),
            Self::Fenced => f.write_str("queue store: run is fenced"),
            Self::ItemExists { .. } => f.write_str("queue item already exists"),
            Self::SingletonExists => f.write_str("queue item singleton already exists"),
            Self::ItemNotFound => f.write_str("queue item not found"),
            Self::AlreadyLeased => f.write_str("queue item already leased"),
            Self::NotLeased => f.write_str("queue item is not leased"),
            Self::LeaseMismatch => f.write_str("item lease does not match"),
            Self::PartitionNotFound => f.write_str("partition not found"),
            Self::PartitionAlreadyLeased => f.write_str("partition already leased"),
            Self::PartitionGarbageCollected => f.write_str("partition garbage collected"),
            Self::RoleAlreadyLeased => f.write_str("role already leased"),
            Self::PeekTimeout => f.write_str("peek outlasted the partition lease"),
            Self::InsufficientWorkers {
                configured,
                minimum,
            } => write!(
                f,
                "queue requires at least {minimum} workers to scan; configured {configured}"
            ),
            Self::Invalid(detail) => write!(f, "invalid queue data: {detail}"),
        }
    }
}
impl std::error::Error for QueueError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Redis(error) => Some(error),
            _ => None,
        }
    }
}
impl From<redis::RedisError> for QueueError {
    fn from(error: redis::RedisError) -> Self {
        Self::Redis(error)
    }
}
pub(crate) fn unknown(operation: &str, status: i64) -> QueueError {
    QueueError::Invalid(format!("unknown response {operation}: {status}"))
}
/// Go `json.Marshal`: compact, with HTML characters escaped.
fn marshal(value: &impl Serialize) -> Result<Vec<u8>, QueueError> {
    let invalid = |detail: String| QueueError::Invalid(format!("encoding: {detail}"));
    let raw = serde_json::to_vec(value).map_err(|error| invalid(error.to_string()))?;
    crate::json::compact(&raw).map_err(|error| invalid(error.to_string()))
}

/// Go `queue.QueuePartition` as enqueue writes it.
#[derive(Serialize)]
struct Partition<'a> {
    id: &'a str,
    #[serde(rename = "queue", skip_serializing_if = "Option::is_none")]
    queue_name: Option<&'a str>,
    #[serde(rename = "wid", skip_serializing_if = "Option::is_none")]
    function_id: Option<&'a str>,
    #[serde(rename = "aID")]
    account_id: &'a str,
    last: i64,
    #[serde(rename = "forceAtMS")]
    force_at_ms: i64,
}
impl<'a> Partition<'a> {
    /// Go `ItemPartition`: a system queue, or the function's queue.
    fn of(item: &'a QueueItem) -> Self {
        let (id, function_id, account_id) = match &item.queue_name {
            Some(queue) => (queue.as_str(), None, NIL_UUID),
            None => (
                item.function_id.as_str(),
                Some(item.function_id.as_str()),
                account(item),
            ),
        };
        Self {
            id,
            queue_name: item.queue_name.as_deref(),
            function_id,
            account_id,
            last: 0,
            force_at_ms: 0,
        }
    }
}
fn account(item: &QueueItem) -> &str {
    match item.data.identifier.account_id.as_str() {
        "" => NIL_UUID,
        account => account,
    }
}

/// Go `queueKeyGenerator`.
#[derive(Debug, Clone)]
pub struct QueueKeys {
    pub prefix: String,
}
impl Default for QueueKeys {
    fn default() -> Self {
        Self {
            prefix: QUEUE_DEFAULT_KEY.into(),
        }
    }
}
impl QueueKeys {
    pub(crate) fn key(&self, rest: &str) -> String {
        format!("{{{}}}:{rest}", self.prefix)
    }
    pub fn queue_item(&self) -> String {
        self.key("queue:item")
    }
    pub fn earliest_peek_time(&self, item: &str) -> String {
        self.key(&format!("queue:item:peek:{item}"))
    }
    pub fn partition_item(&self) -> String {
        self.key("partition:item")
    }
    pub fn global_partition_index(&self) -> String {
        self.key("partition:sorted")
    }
    pub fn global_account_index(&self) -> String {
        self.key("accounts:sorted")
    }
    pub fn account_partition_index(&self, account: &str) -> String {
        self.key(&format!("accounts:{account}:partition:sorted"))
    }
    /// The ready queue of a function or system queue.
    pub fn ready_queue(&self, partition: &str) -> String {
        self.key(&format!("queue:sorted:{partition}"))
    }
    pub fn idempotency(&self, item: &str) -> String {
        self.key(&format!("queue:seen:{item}"))
    }
    pub fn concurrency_index(&self) -> String {
        self.key("concurrency:sorted")
    }
    /// Leased items of a partition, scored by lease expiry.
    pub fn scavenger_index(&self, partition: &str) -> String {
        self.key(&format!("scavenger:{partition}:sorted"))
    }
    pub fn run_index(&self, run: &str) -> String {
        self.key(&format!("idx:run:{run}"))
    }
    /// Native-only cancellation signal observed by queue consumers before
    /// they sleep on an item's stored `at`. It leaves witnessed item bytes
    /// untouched.
    pub fn run_cancel_wake(&self, run: &str) -> String {
        self.key(&format!("cancel-wake:{run}"))
    }
    pub fn status(&self, status: &str, function: &str) -> String {
        self.key(&format!("queue:status:{function}:{status}"))
    }
    fn singleton(&self, key: Option<&str>) -> String {
        match key {
            Some(key) if !key.is_empty() => self.key(&format!("singleton:{key}")),
            _ => self.key("singleton:-"),
        }
    }
    fn singleton_run(&self, run: &str) -> String {
        self.key(&format!("singleton-run:{run}"))
    }
    // Key-queue keys. The scripts require them even with key queues off.
    fn backlog_set(&self, backlog: &str) -> String {
        match backlog {
            "" => self.key("backlog:sorted:-"),
            backlog => self.key(&format!("backlog:sorted:{backlog}")),
        }
    }
    fn backlog_meta(&self) -> String {
        self.key("backlogs")
    }
    fn global_shadow_partitions(&self) -> String {
        self.key("shadow:sorted")
    }
    pub(crate) fn shadow_partition_set(&self, partition: &str) -> String {
        self.key(&format!("shadow:sorted:{partition}"))
    }
    fn shadow_partition_meta(&self) -> String {
        self.key("shadows")
    }
    fn global_account_shadow_partitions(&self) -> String {
        self.key("accounts:shadows:sorted")
    }
    fn account_shadow_partitions(&self, account: &str) -> String {
        if account == NIL_UUID {
            self.key("accounts:shadows:sorted:-")
        } else {
            self.key(&format!("accounts:{account}:shadows:sorted"))
        }
    }
    fn account_normalize_set(&self, account: &str) -> String {
        if account == NIL_UUID {
            self.key("normalize:-")
        } else {
            self.key(&format!("normalize:accounts:{account}:sorted"))
        }
    }
    fn partition_normalize_set(&self, partition: &str) -> String {
        match partition {
            "" => self.key("normalize:-"),
            partition => self.key(&format!("normalize:partition:{partition}:sorted")),
        }
    }
    fn global_account_normalize_set(&self) -> String {
        self.key("normalize:sorted")
    }
    /// Go `QueueItemIndexerFunc`.
    fn indexes(&self, item: &QueueItem) -> Vec<String> {
        let status = match item.data.kind.as_str() {
            KIND_START => Some("start"),
            KIND_EDGE | KIND_EDGE_ERROR => Some("in-progress"),
            KIND_SLEEP => Some("sleep"),
            KIND_PAUSE => None,
            _ => return Vec::new(),
        };
        let mut indexes = vec![self.run_index(&item.data.identifier.run_id)];
        indexes.extend(status.map(|status| self.status(status, &item.function_id)));
        indexes
    }
}

pub(crate) fn keyed<'a>(script: &'a Script, keys: &[String]) -> ScriptInvocation<'a> {
    let mut invocation = script.prepare_invoke();
    for key in keys {
        invocation.key(key);
    }
    invocation
}

/// Go `ulid.New(now+duration, rnd)`: the lease ID carries its expiry.
pub(crate) fn new_lease(now_ms: i64, duration: Duration) -> String {
    let expiry = u64::try_from(now_ms).unwrap_or(0) + duration.as_millis() as u64;
    let random = Ulid::new().random();
    Ulid::from_parts(expiry, random).to_string()
}

#[derive(Clone)]
pub struct QueueStore<C> {
    pub(crate) connection: C,
    pub(crate) keys: QueueKeys,
    idempotency_ttl: Duration,
    direct_fence: bool,
}

impl<C> QueueStore<C>
where
    C: ConnectionLike + Clone + Send + Sync,
{
    pub fn new(connection: C, keys: QueueKeys) -> Self {
        Self {
            connection,
            keys,
            idempotency_ttl: DEFAULT_IDEMPOTENCY_TTL,
            direct_fence: false,
        }
    }

    /// Constructs a direct-owner queue store whose enqueue script atomically
    /// rejects new work after `mark_run_fenced` installs the run marker. Lease,
    /// requeue and dequeue remain available so a claimed cancellation can be
    /// retried and terminal cleanup can drain the existing item.
    pub fn new_direct(connection: C, keys: QueueKeys) -> Self {
        Self {
            connection,
            keys,
            idempotency_ttl: DEFAULT_IDEMPOTENCY_TTL,
            direct_fence: true,
        }
    }

    /// Go `WithIdempotencyTTL`: how long a dequeued item's ID stays reserved.
    pub fn with_idempotency_ttl(mut self, ttl: Duration) -> Self {
        self.idempotency_ttl = ttl;
        self
    }

    pub fn keys(&self) -> &QueueKeys {
        &self.keys
    }

    /// Clones the backing connection for another operation in this queue's
    /// keyspace, such as a request-scoped dispatch fence.
    pub fn connection_clone(&self) -> C {
        self.connection.clone()
    }

    pub async fn mark_run_fenced(&self, run_id: &str, ttl: Duration) -> Result<(), QueueError> {
        let ttl_ms = i64::try_from(ttl.as_millis())
            .map_err(|_| QueueError::Invalid("run fence TTL is too large".into()))?;
        if ttl_ms <= 0 {
            return Err(QueueError::Invalid("run fence TTL must be positive".into()));
        }
        let mut connection = self.connection.clone();
        redis::cmd("SET")
            .arg(self.keys.run_cancel_wake(run_id))
            .arg("1")
            .arg("PX")
            .arg(ttl_ms)
            .query_async::<()>(&mut connection)
            .await?;
        Ok(())
    }

    /// Go `queueProducer.Enqueue`: builds the queue item, scores it and applies
    /// the priority factor. `idempotency_period` overrides the store's TTL.
    pub async fn enqueue(
        &self,
        item: Item,
        at_ms: i64,
        now_ms: i64,
        idempotency_period: Option<Duration>,
    ) -> Result<QueueItem, QueueError> {
        let function_id = match item.identifier.function_id.as_str() {
            "" => NIL_UUID.to_owned(),
            function => function.to_owned(),
        };
        if item.queue_name.is_none() && function_id == NIL_UUID {
            return Err(QueueError::Invalid(
                "queue name or function ID must be set".into(),
            ));
        }
        let env_id = match item.env_id.as_str() {
            "" => NIL_UUID.to_owned(),
            env => env.to_owned(),
        };
        let mut queued = QueueItem {
            id: item.job_id.clone().unwrap_or_default(),
            at_ms,
            wall_time_ms: at_ms,
            function_id,
            env_id,
            queue_name: item.queue_name.clone(),
            idempotency_period: idempotency_period.map(|period| period.as_nanos() as i64),
            data: item,
            ..QueueItem::default()
        };
        let score = queued.score(now_ms);
        queued.at_ms -= queued.data.priority_factor_ms();
        self.enqueue_item(queued, score, now_ms).await
    }

    /// Go `EnqueueItem` without `PassthroughJobId`: a given ID is hashed, so
    /// enqueueing it again is refused while the item or its tombstone lives.
    pub async fn enqueue_item(
        &self,
        mut item: QueueItem,
        at_ms: i64,
        now_ms: i64,
    ) -> Result<QueueItem, QueueError> {
        item.id = if item.id.is_empty() {
            hash_id(&Ulid::new().to_string())
        } else {
            hash_id(&item.id)
        };
        if item.wall_time_ms == 0 {
            item.wall_time_ms = at_ms;
        }
        if at_ms < now_ms {
            item.wall_time_ms = now_ms;
        }
        if item.at_ms == 0 {
            item.at_ms = at_ms;
        }
        item.data.job_id.get_or_insert_with(|| item.id.clone());
        // 0 means "not sent" to the SDK, so the first dispatch is 1.
        if item.generation_id == 0 {
            item.generation_id = 1;
        }
        item.enqueued_at = now_ms;

        let keys = &self.keys;
        let partition = Partition::of(&item);
        let account = account(&item);
        let run = &item.data.identifier.run_id;
        let singleton = item.data.singleton.as_ref().map(|s| s.key.as_str());
        let mut names = vec![
            keys.queue_item(),
            keys.partition_item(),
            keys.global_partition_index(),
            keys.global_account_index(),
            keys.account_partition_index(account),
            keys.idempotency(&item.id),
            keys.ready_queue(partition.id),
            keys.backlog_set(""),
            keys.backlog_meta(),
            keys.global_shadow_partitions(),
            keys.shadow_partition_set(""),
            keys.shadow_partition_meta(),
            keys.global_account_shadow_partitions(),
            keys.account_shadow_partitions(account),
            keys.backlog_set(""),
            keys.partition_normalize_set(""),
            keys.account_normalize_set(account),
            keys.global_account_normalize_set(),
            keys.singleton_run(run),
            keys.singleton(singleton),
        ];
        names.extend(keys.indexes(&item));
        if self.direct_fence {
            names.push(keys.run_cancel_wake(run));
        }
        let mut connection = self.connection.clone();
        let script = if self.direct_fence {
            &*DIRECT_ENQUEUE
        } else {
            &*ENQUEUE
        };
        let status: i64 = keyed(script, &names)
            .arg(marshal(&item)?)
            .arg(&item.id)
            .arg(at_ms)
            // Partition pointers are in seconds and never before now.
            .arg(at_ms.max(now_ms).div_euclid(1000))
            .arg(now_ms)
            .arg(marshal(&partition)?)
            .arg(partition.id)
            .arg(account)
            .arg(run)
            .arg(0)
            // The zero shadow partition and backlog Go passes with key queues off.
            .arg(r#"{"fv":0}"#)
            .arg("{}")
            .arg("")
            .arg("")
            .invoke_async(&mut connection)
            .await?;
        match status {
            0 => Ok(item),
            1 => {
                let run_id = match self.load(&item.id).await {
                    Ok(existing) => Some(existing.data.identifier.run_id),
                    Err(QueueError::ItemNotFound) => None,
                    Err(error) => return Err(error),
                };
                Err(QueueError::ItemExists {
                    id: item.id,
                    run_id,
                })
            }
            2 => Err(QueueError::SingletonExists),
            3 if self.direct_fence => Err(QueueError::Fenced),
            other => Err(unknown("enqueueing item", other)),
        }
    }

    /// Go `LoadQueueItem`; `item_id` is the stored (hashed) ID.
    pub async fn load(&self, item_id: &str) -> Result<QueueItem, QueueError> {
        let mut connection = self.connection.clone();
        let stored: Option<String> = redis::cmd("HGET")
            .arg(self.keys.queue_item())
            .arg(item_id)
            .query_async(&mut connection)
            .await?;
        crate::queue_partition::decode_item(&stored.ok_or(QueueError::ItemNotFound)?)
    }

    /// Go `RunJobs`: the queued items of a run in this environment. One scan of
    /// the run index, as Go; an item leaves the index when it is dequeued.
    pub async fn run_jobs(&self, run: &str, env_id: &str) -> Result<Vec<QueueItem>, QueueError> {
        let mut connection = self.connection.clone();
        let (_, scored): (u64, Vec<String>) = redis::cmd("ZSCAN")
            .arg(self.keys.run_index(run))
            .arg(0)
            .arg("COUNT")
            .arg(1000)
            .query_async(&mut connection)
            .await?;
        // Members alternate with their scores.
        let ids: Vec<&String> = scored.iter().step_by(2).collect();
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let stored: Vec<Option<String>> = redis::cmd("HMGET")
            .arg(self.keys.queue_item())
            .arg(&ids)
            .query_async(&mut connection)
            .await?;
        let mut items = Vec::new();
        for stored in stored.into_iter().flatten() {
            let item = crate::queue_partition::decode_item(&stored)?;
            if item.data.identifier.env_id == env_id {
                items.push(item);
            }
        }
        Ok(items)
    }

    /// Returns whether a native cancellation wake signal exists for this run.
    pub async fn cancel_wake_requested(&self, run_id: &str) -> Result<bool, QueueError> {
        let mut connection = self.connection.clone();
        let present: bool = redis::cmd("EXISTS")
            .arg(self.keys.run_cancel_wake(run_id))
            .query_async(&mut connection)
            .await?;
        Ok(present)
    }

    /// Go `Lease`: takes the item off its ready queue until the returned lease
    /// ID's time. An expired lease may be taken over. A non-zero generation
    /// older than the stored one is refused as not found.
    pub async fn lease(
        &self,
        item: &QueueItem,
        duration: Duration,
        now_ms: i64,
    ) -> Result<String, QueueError> {
        let lease = new_lease(now_ms, duration);
        let partition = item.shadow_partition_id();
        let names = [
            self.keys.queue_item(),
            self.keys.concurrency_index(),
            self.keys.ready_queue(partition),
            self.keys.scavenger_index(partition),
        ];
        let mut connection = self.connection.clone();
        let status: i64 = keyed(&LEASE, &names)
            .arg(&item.id)
            .arg(partition)
            .arg(&lease)
            .arg(now_ms)
            .arg(0)
            .arg(item.earliest_peek_time)
            .arg(item.generation_id)
            .invoke_async(&mut connection)
            .await?;
        match status {
            0 => Ok(lease),
            -1 => Err(QueueError::ItemNotFound),
            -2 => Err(QueueError::AlreadyLeased),
            other => Err(unknown("leasing item", other)),
        }
    }

    /// Go `ExtendLease`: replaces `lease_id`, which the caller must still hold.
    pub async fn extend_lease(
        &self,
        item: &QueueItem,
        lease_id: &str,
        duration: Duration,
        now_ms: i64,
    ) -> Result<String, QueueError> {
        let lease = new_lease(now_ms, duration);
        let partition = item.shadow_partition_id();
        let names = [
            self.keys.queue_item(),
            self.keys.concurrency_index(),
            self.keys.scavenger_index(partition),
        ];
        let mut connection = self.connection.clone();
        let status: i64 = keyed(&EXTEND_LEASE, &names)
            .arg(&item.id)
            .arg(lease_id)
            .arg(&lease)
            .arg(partition)
            .invoke_async(&mut connection)
            .await?;
        match status {
            0 => Ok(lease),
            1 => Err(QueueError::ItemNotFound),
            2 => Err(QueueError::NotLeased),
            3 => Err(QueueError::LeaseMismatch),
            other => Err(unknown("extending lease", other)),
        }
    }

    /// Go `Requeue`: writes `item` (with the caller's attempt count) back to its
    /// queue, unleased, for `at_ms` but not before now. Returns what was stored.
    pub async fn requeue(
        &self,
        mut item: QueueItem,
        at_ms: i64,
        now_ms: i64,
    ) -> Result<QueueItem, QueueError> {
        let at_ms = at_ms.max(now_ms);
        item.lease_id = None;
        item.generation_id += 1;
        item.at_ms = at_ms;
        item.wall_time_ms = at_ms;
        item.refilled_from = String::new();
        item.refilled_at = 0;
        item.enqueued_at = now_ms;
        item.earliest_peek_time = 0;

        let keys = &self.keys;
        let partition = Partition::of(&item);
        let shadow = item.shadow_partition_id();
        let account = account(&item);
        let mut names = vec![
            keys.queue_item(),
            keys.partition_item(),
            keys.concurrency_index(),
            keys.global_partition_index(),
            keys.global_account_index(),
            keys.account_partition_index(account),
            keys.ready_queue(shadow),
            keys.backlog_set(&item.backlog_id()),
            keys.backlog_meta(),
            keys.global_shadow_partitions(),
            keys.shadow_partition_set(shadow),
            keys.shadow_partition_meta(),
            keys.global_account_shadow_partitions(),
            keys.account_shadow_partitions(account),
            keys.scavenger_index(shadow),
            keys.earliest_peek_time(&item.id),
        ];
        names.extend(keys.indexes(&item));
        let mut connection = self.connection.clone();
        let status: i64 = keyed(&REQUEUE, &names)
            .arg(&item.id)
            .arg(marshal(&item)?)
            .arg(at_ms)
            .arg(account)
            .arg(partition.id)
            .arg(marshal(&partition)?)
            .arg(now_ms)
            // Not to a backlog, so the shadow and backlog items are unread.
            .arg(0)
            .arg("")
            .arg("")
            .arg("")
            .invoke_async(&mut connection)
            .await?;
        match status {
            0 => Ok(item),
            // The run was cancelled and its items removed meanwhile.
            1 => Err(QueueError::ItemNotFound),
            other => Err(unknown("requeueing item", other)),
        }
    }

    /// Go `RequeueByJobID`: moves a queued, unleased item to `at_ms`. `job_id`
    /// is the ID it was enqueued with, before hashing.
    pub async fn requeue_by_job_id(
        &self,
        job_id: &str,
        at_ms: i64,
        now_ms: i64,
    ) -> Result<(), QueueError> {
        let item = self.load(&hash_id(job_id)).await?;
        let keys = &self.keys;
        let partition = Partition::of(&item);
        let account = account(&item);
        let names = [
            keys.queue_item(),
            keys.partition_item(),
            keys.global_partition_index(),
            keys.global_account_index(),
            keys.account_partition_index(account),
            keys.ready_queue(partition.id),
            keys.earliest_peek_time(&item.id),
        ];
        let mut connection = self.connection.clone();
        let status: i64 = keyed(&REQUEUE_BY_ID, &names)
            .arg(&item.id)
            .arg(at_ms.max(now_ms))
            .arg(now_ms)
            .arg(marshal(&partition)?)
            .arg(partition.id)
            .arg(account)
            .invoke_async(&mut connection)
            .await?;
        match status {
            0 => Ok(()),
            -1 => Err(QueueError::ItemNotFound),
            -2 => Err(QueueError::AlreadyLeased),
            other => Err(unknown("requeueing by ID", other)),
        }
    }

    /// Moves a requeued item to `now_ms` only while it is still the exact
    /// direct capacity retry. `stored_id` is the queue hash ID, not the
    /// original job ID accepted by `requeue_by_job_id`.
    pub async fn wake_requeued_if(
        &self,
        stored_id: &str,
        expected_run_id: &str,
        expected_generation: i64,
        now_ms: i64,
    ) -> Result<WakeRequeueOutcome, QueueError> {
        self.wake_requeued_if_with_protocol_fence(
            stored_id,
            expected_run_id,
            expected_generation,
            now_ms,
            None,
        )
        .await
    }

    /// Moves an exact capacity retry only while the supplied protocol scope
    /// still has the expected version and epoch. The extra fence is used by
    /// the inactive direct admission handoff protocol.
    pub async fn wake_requeued_if_with_protocol_fence(
        &self,
        stored_id: &str,
        expected_run_id: &str,
        expected_generation: i64,
        now_ms: i64,
        protocol_fence: Option<(&str, &str)>,
    ) -> Result<WakeRequeueOutcome, QueueError> {
        let item = match self.load(stored_id).await {
            Ok(item) => item,
            Err(QueueError::ItemNotFound) => return Ok(WakeRequeueOutcome::Missing),
            Err(error) => return Err(error),
        };
        let wake_score = item.capacity_wake_score(now_ms);
        let keys = &self.keys;
        let partition = Partition::of(&item);
        let account = account(&item);
        let mut names = vec![
            keys.queue_item(),
            keys.partition_item(),
            keys.global_partition_index(),
            keys.global_account_index(),
            keys.account_partition_index(account),
            keys.ready_queue(partition.id),
            keys.earliest_peek_time(&item.id),
        ];
        if let Some((protocol_key, _)) = protocol_fence {
            names.push(protocol_key.to_owned());
        }
        let mut connection = self.connection.clone();
        let mut script = keyed(&WAKE_REQUEUED, &names);
        script
            .arg(stored_id)
            .arg(wake_score)
            .arg(now_ms)
            .arg(marshal(&partition)?)
            .arg(partition.id)
            .arg(account)
            .arg(expected_run_id)
            .arg(expected_generation);
        if let Some((_, expected_protocol)) = protocol_fence {
            script.arg("1").arg(expected_protocol);
        }
        let status: i64 = script.invoke_async(&mut connection).await?;
        match status {
            0 => Ok(WakeRequeueOutcome::Woken),
            -1 => Ok(WakeRequeueOutcome::Missing),
            -2 => Ok(WakeRequeueOutcome::Leased),
            -3 => Ok(WakeRequeueOutcome::Stale),
            -4 => Err(QueueError::Invalid(
                "priority handoff protocol epoch changed".into(),
            )),
            other => Err(unknown("waking a capacity-limited item", other)),
        }
    }

    /// Go `Dequeue`: removes the item, its lease, indexes and singleton lock,
    /// and reserves its ID for the idempotency period.
    pub async fn dequeue(&self, item: &QueueItem) -> Result<(), QueueError> {
        let keys = &self.keys;
        let partition = item.shadow_partition_id();
        let backlog = item.backlog_id();
        let account = account(item);
        let run = &item.data.identifier.run_id;
        let mut names = vec![
            keys.queue_item(),
            keys.partition_item(),
            keys.concurrency_index(),
            keys.ready_queue(partition),
            keys.global_partition_index(),
            keys.global_account_index(),
            keys.account_partition_index(account),
            keys.shadow_partition_meta(),
            keys.backlog_meta(),
            keys.backlog_set(&backlog),
            keys.shadow_partition_set(partition),
            keys.global_shadow_partitions(),
            keys.global_account_shadow_partitions(),
            keys.account_shadow_partitions(account),
            keys.partition_normalize_set(partition),
            keys.idempotency(&item.id),
            keys.singleton_run(run),
            keys.scavenger_index(partition),
            keys.earliest_peek_time(&item.id),
        ];
        names.extend(keys.indexes(item));
        let idempotency = item.idempotency_period.map_or(self.idempotency_ttl, |ns| {
            Duration::from_nanos(u64::try_from(ns).unwrap_or(0))
        });
        let mut connection = self.connection.clone();
        let status: i64 = keyed(&DEQUEUE, &names)
            .arg(&item.id)
            .arg(partition)
            .arg(&backlog)
            .arg(account)
            .arg(run)
            .arg(idempotency.as_secs())
            .invoke_async(&mut connection)
            .await?;
        match status {
            0 => Ok(()),
            1 => Err(QueueError::ItemNotFound),
            other => Err(unknown("dequeueing item", other)),
        }
    }

    /// Go `DequeueByJobID`; a missing item is not an error. Unlike
    /// `requeue_by_job_id`, Go expects the stored ID here.
    pub async fn dequeue_by_job_id(&self, item_id: &str) -> Result<(), QueueError> {
        match self.load(item_id).await {
            Ok(item) => self.dequeue(&item).await,
            Err(QueueError::ItemNotFound) => Ok(()),
            Err(error) => Err(error),
        }
    }

    /// Go `RemoveQueueItem`: drops an item from a partition without leaving an
    /// idempotency reservation. A function partition also loses its status
    /// index entries.
    pub async fn remove_item(&self, partition: &str, item_id: &str) -> Result<(), QueueError> {
        let mut names = vec![
            self.keys.ready_queue(partition),
            self.keys.queue_item(),
            self.keys.earliest_peek_time(item_id),
        ];
        if uuid::Uuid::parse_str(partition).is_ok() {
            names.extend(
                ["start", "in-progress", "sleep"].map(|status| self.keys.status(status, partition)),
            );
        }
        let mut connection = self.connection.clone();
        let status: i64 = keyed(&REMOVE_ITEM, &names)
            .arg(item_id)
            .invoke_async(&mut connection)
            .await?;
        match status {
            0 => Ok(()),
            other => Err(unknown("removing item", other)),
        }
    }
}
