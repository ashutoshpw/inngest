//! Run state on Go's Lua scripts and Go's key layout, ported from
//! `pkg/execution/state/redis_state/{redis_state,v2_adapter,key_generator}.go`.
//! `new`, `saveResponse`, `savePending`, `updateMetadata` and `setStatus` are
//! the Go scripts themselves (copied by build.rs).
//!
//! Not ported here: `Migrate`, `LookupIdempotency`, pause deletion and state
//! metrics.

use crate::go_json::go_json;
use redis::{Script, aio::ConnectionLike};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Map, Value, value::RawValue};
use std::{collections::BTreeMap, future::Future, sync::LazyLock, time::Duration};
use uuid::Uuid;
use xxhash_rust::xxh64::xxh64;

/// Go `redis_state.StateDefaultKey`.
pub const STATE_DEFAULT_KEY: &str = "estate";
/// Go `consts.FunctionIdempotencyPeriod`, in seconds.
const IDEMPOTENCY_SECONDS: u64 = 24 * 60 * 60;
/// Go `consts.FunctionIdempotencyTombstone`.
const TOMBSTONE: char = '-';
/// Go `consts.MaxDefersPerRun`.
pub const MAX_DEFERS_PER_RUN: usize = 20;
/// Go `consts.MaxDeferInputSize`.
pub const MAX_DEFER_INPUT_SIZE: usize = 4 * 1024 * 1024;
/// Go `consts.MaxDeferInputAggregateSize`.
pub const MAX_DEFER_INPUT_AGGREGATE_SIZE: usize = 4 * 1024 * 1024;
/// Go `consts.RequestVersionUnknown`.
pub const REQUEST_VERSION_UNKNOWN: i64 = -1;
/// Go `redis_state.currentVersion`.
const CURRENT_VERSION: i64 = 1;
/// Go `enums.RunStatusScheduled`.
pub const RUN_STATUS_SCHEDULED: i64 = 5;

macro_rules! go_script {
    ($name:ident, $file:literal) => {
        static $name: LazyLock<Script> =
            LazyLock::new(|| Script::new(include_str!(concat!(env!("OUT_DIR"), "/", $file))));
    };
}
go_script!(NEW, "new.lua");
go_script!(DIRECT_NEW, "directNew.lua");
go_script!(SAVE_RESPONSE, "saveResponse.lua");
go_script!(DIRECT_SAVE_RESPONSE, "directSaveResponse.lua");
go_script!(SAVE_PENDING, "savePending.lua");
go_script!(DIRECT_SAVE_PENDING, "directSavePending.lua");
go_script!(UPDATE_METADATA, "updateMetadata.lua");
go_script!(DIRECT_UPDATE_METADATA, "directUpdateMetadata.lua");
go_script!(SET_STATUS, "setStatus.lua");
go_script!(SAVE_DEFER, "saveDefer.lua");
go_script!(SAVE_REJECTED_DEFER, "saveRejectedDefer.lua");
go_script!(SET_DEFER_STATUS, "setDeferStatus.lua");
go_script!(DIRECT_SAVE_DEFER, "directSaveDefer.lua");
go_script!(DIRECT_SAVE_REJECTED_DEFER, "directSaveRejectedDefer.lua");
go_script!(DIRECT_SET_DEFER_STATUS, "directSetDeferStatus.lua");
go_script!(DIRECT_SET_STATUS, "directSetStatus.lua");
/// Go `releaseFinalizationClaimLua`, which is a constant in `v2_adapter.go`.
static RELEASE_FINALIZATION: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r#"if redis.call("GET", KEYS[1]) == ARGV[1] then
	return redis.call("DEL", KEYS[1])
end
return 0"#,
    )
});
static DIRECT_IDEMPOTENCY: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r#"if redis.call("EXISTS", KEYS[2]) ~= 0 then return "__DIRECT_RUN_FENCED__" end
return redis.call("SET", KEYS[1], ARGV[1], "NX", "GET", "EX", ARGV[2])"#,
    )
});

#[derive(Debug)]
pub enum RunStateError {
    Redis(redis::RedisError),
    /// Direct-only per-run mutation fence is installed.
    Fenced,
    /// Go `state.ErrRunNotFound`.
    RunNotFound,
    /// Go `state.ErrEventNotFound`.
    EventNotFound,
    /// Go `state.ErrDuplicateResponse`: the step holds different data.
    DuplicateResponse,
    /// Stored or supplied data that cannot be encoded or decoded.
    Invalid(String),
}
impl std::fmt::Display for RunStateError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Redis(error) => write!(f, "run state store: {error}"),
            Self::Fenced => f.write_str("run state store: run is fenced"),
            Self::RunNotFound => f.write_str("run not found in state store"),
            Self::EventNotFound => f.write_str("event not found in state store"),
            Self::DuplicateResponse => f.write_str("duplicate response"),
            Self::Invalid(detail) => write!(f, "invalid run state: {detail}"),
        }
    }
}
impl std::error::Error for RunStateError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Redis(error) => Some(error),
            _ => None,
        }
    }
}
impl From<redis::RedisError> for RunStateError {
    fn from(error: redis::RedisError) -> Self {
        Self::Redis(error)
    }
}
fn invalid(context: &str) -> impl Fn(serde_json::Error) -> RunStateError + '_ {
    move |error| RunStateError::Invalid(format!("{context}: {error}"))
}

/// Go writes a nil slice as `null`; cjson would turn `[]` into `{}`, which Go
/// cannot read back.
fn nil_when_empty<S: Serializer>(value: &[String], serializer: S) -> Result<S::Ok, S::Error> {
    if value.is_empty() {
        serializer.serialize_none()
    } else {
        value.serialize(serializer)
    }
}
fn empty_when_nil<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<String>, D::Error> {
    Ok(Option::deserialize(deserializer)?.unwrap_or_default())
}

/// Go `state.CustomConcurrency`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CustomConcurrency {
    #[serde(rename = "k", default, skip_serializing_if = "String::is_empty")]
    pub key: String,
    #[serde(rename = "h", default, skip_serializing_if = "String::is_empty")]
    pub hash: String,
    #[serde(rename = "l", default)]
    pub limit: i64,
}

/// Go `constraintapi.Semaphore`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Semaphore {
    pub id: String,
    #[serde(rename = "uv", default, skip_serializing_if = "String::is_empty")]
    pub evaluated_key_hash: String,
    #[serde(rename = "w")]
    pub weight: i64,
    #[serde(rename = "r")]
    pub release: i64,
}

/// Go `state.Identifier`, stored as the metadata hash's `id` field. ULIDs and
/// UUIDs are kept in their string forms.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Identifier {
    #[serde(rename = "runID")]
    pub run_id: String,
    #[serde(rename = "wID")]
    pub function_id: String,
    #[serde(rename = "wv")]
    pub function_version: i64,
    #[serde(rename = "evtID")]
    pub event_id: String,
    #[serde(rename = "bID", default, skip_serializing_if = "Option::is_none")]
    pub batch_id: Option<String>,
    #[serde(
        rename = "eventIDs",
        default,
        serialize_with = "nil_when_empty",
        deserialize_with = "empty_when_nil"
    )]
    pub event_ids: Vec<String>,
    /// The hashed idempotency key; empty when the function defines none.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub key: String,
    #[serde(rename = "aID")]
    pub account_id: String,
    #[serde(rename = "wsID")]
    pub env_id: String,
    #[serde(rename = "appID")]
    pub app_id: String,
    #[serde(rename = "oRunID", default, skip_serializing_if = "Option::is_none")]
    pub original_run_id: Option<String>,
    #[serde(rename = "rID", default, skip_serializing_if = "Option::is_none")]
    pub replay_id: Option<String>,
    #[serde(rename = "pf", default, skip_serializing_if = "Option::is_none")]
    pub priority_factor: Option<i64>,
    #[serde(rename = "cck", default, skip_serializing_if = "Vec::is_empty")]
    pub concurrency_keys: Vec<CustomConcurrency>,
    #[serde(rename = "sem", default, skip_serializing_if = "Vec::is_empty")]
    pub semaphores: Vec<Semaphore>,
}
impl Identifier {
    /// Go `Identifier.IdempotencyKey`.
    pub fn idempotency_key(&self) -> Result<String, RunStateError> {
        if !self.key.is_empty() {
            return Ok(self.key.clone());
        }
        let function = Uuid::parse_str(&self.function_id)
            .map_err(|error| RunStateError::Invalid(format!("function ID: {error}")))?;
        Ok(format!(
            "{}:{}",
            base36(xxh64(function.as_bytes(), 0)),
            base36(xxh64(self.run_id.as_bytes(), 0))
        ))
    }
}
pub(crate) fn base36(mut value: u64) -> String {
    let mut digits = Vec::new();
    loop {
        digits.push(char::from_digit((value % 36) as u32, 36).expect("digit below radix"));
        value /= 36;
        if value == 0 {
            return digits.into_iter().rev().collect();
        }
    }
}

/// Go `runStateKeyGenerator`. `sharded` is Go's `AlwaysShardOnRun`, which the
/// dev server and self-hosted service use.
#[derive(Debug, Clone)]
pub struct RunStateKeys {
    pub prefix: String,
    pub sharded: bool,
}
impl Default for RunStateKeys {
    fn default() -> Self {
        Self {
            prefix: STATE_DEFAULT_KEY.into(),
            sharded: true,
        }
    }
}
impl RunStateKeys {
    fn tag(&self, shard: &str) -> String {
        if self.sharded {
            format!("{{{}:{shard}}}", self.prefix)
        } else {
            format!("{{{}}}", self.prefix)
        }
    }
    /// Sharded by account, unlike every other key here.
    pub fn idempotency(&self, id: &Identifier) -> Result<String, RunStateError> {
        Ok(format!(
            "{}:key:{}",
            self.tag(&id.account_id),
            id.idempotency_key()?
        ))
    }
    /// Direct-only fence sharing the account-sharded idempotency key slot.
    pub fn idempotency_fence(&self, id: &Identifier) -> String {
        format!("{}:direct-fence:{}", self.tag(&id.account_id), id.run_id)
    }
    pub fn metadata(&self, run: &str) -> String {
        format!("{}:metadata:{run}", self.tag(run))
    }
    /// Direct-only terminal fence in the same slot as this run's state keys.
    pub fn run_fence(&self, run: &str) -> String {
        format!("{}:direct-fence:{run}", self.tag(run))
    }
    pub fn stack(&self, run: &str) -> String {
        format!("{}:stack:{run}", self.tag(run))
    }
    fn per_function(&self, kind: &str, function: &str, run: &str) -> String {
        format!("{}:{kind}:{function}:{run}", self.tag(run))
    }
    pub fn events(&self, function: &str, run: &str) -> String {
        self.per_function("bulk-events", function, run)
    }
    pub fn actions(&self, function: &str, run: &str) -> String {
        self.per_function("actions", function, run)
    }
    pub fn inputs(&self, function: &str, run: &str) -> String {
        self.per_function("inputs", function, run)
    }
    pub fn pending(&self, function: &str, run: &str) -> String {
        self.per_function("pending", function, run)
    }
    pub fn defers_meta(&self, function: &str, run: &str) -> String {
        self.per_function("defers-meta", function, run)
    }
    pub fn defers_input(&self, function: &str, run: &str) -> String {
        self.per_function("defers-input", function, run)
    }
    pub fn defers_control_meta(&self, function: &str, run: &str) -> String {
        self.per_function("defers-control-meta", function, run)
    }
}

/// Go `state.MemoizedStep`.
#[derive(Debug, Clone, Serialize)]
pub struct MemoizedStep {
    pub id: String,
    pub data: Value,
}

/// Go `state/v2.CreateState`, flattened to what Redis stores.
#[derive(Debug, Clone, Default)]
pub struct CreateState {
    pub identifier: Identifier,
    /// JSON objects, one per triggering event.
    pub events: Vec<Vec<u8>>,
    pub steps: Vec<MemoizedStep>,
    pub step_inputs: Vec<MemoizedStep>,
    pub request_version: i64,
    pub context: Option<Map<String, Value>>,
    pub span_id: String,
    /// Unix milliseconds; 0 when unknown.
    pub scheduled_at_ms: i64,
}

/// Go `runMetadata` plus the run's stack.
#[derive(Debug, Clone, PartialEq)]
pub struct RunMetadata {
    pub identifier: Identifier,
    /// Go `enums.RunStatus`.
    pub status: i64,
    pub state_size: i64,
    pub event_size: i64,
    pub step_count: i64,
    pub metadata_size: i64,
    pub version: i64,
    pub request_version: i64,
    pub context: Option<Map<String, Value>>,
    pub force_step_plan: bool,
    pub span_id: String,
    pub started_at_ms: i64,
    pub scheduled_at_ms: i64,
    pub has_ai: bool,
    pub stack: Vec<String>,
}

/// Events and step data are the stored bytes.
#[derive(Debug, Clone)]
pub struct RunState {
    pub metadata: RunMetadata,
    pub events: Vec<String>,
    pub steps: BTreeMap<String, Vec<u8>>,
}

/// Go `enums.DeferStatus`, kept numeric to match the Lua/CJSON wire format.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i64)]
pub enum DeferStatus {
    Scheduled = 1,
    AfterRun = 2,
    Aborted = 3,
    Rejected = 4,
}
impl TryFrom<i64> for DeferStatus {
    type Error = RunStateError;

    fn try_from(value: i64) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Scheduled),
            2 => Ok(Self::AfterRun),
            3 => Ok(Self::Aborted),
            4 => Ok(Self::Rejected),
            other => Err(RunStateError::Invalid(format!(
                "unknown deferred schedule status {other}"
            ))),
        }
    }
}
impl DeferStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Scheduled => "scheduled",
            Self::AfterRun => "after_run",
            Self::Aborted => "aborted",
            Self::Rejected => "rejected",
        }
    }
}

/// Complete persisted defer record. Input and control metadata remain raw JSON
/// bytes because Lua must never decode user-controlled JSON through CJSON.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeferredRun {
    pub fn_slug: String,
    pub hashed_id: String,
    pub schedule_status: DeferStatus,
    pub input: Option<Vec<u8>>,
    pub meta: Option<Vec<u8>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SavedDefer {
    Written,
    Existing,
    CountLimit,
    AggregateRejected,
}

/// Raw bytes persisted with a newly scheduled defer.
#[derive(Debug, Clone, Copy, Default)]
pub struct SaveDeferPayload<'a> {
    pub input: Option<&'a [u8]>,
    pub meta: Option<&'a [u8]>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct StoredDeferMeta {
    #[serde(default)]
    fn_slug: String,
    #[serde(rename = "HashedID", default)]
    hashed_id: String,
    schedule_status: i64,
}

#[derive(Serialize)]
struct SaveDeferMeta<'a> {
    #[serde(rename = "FnSlug")]
    fn_slug: &'a str,
    #[serde(rename = "HashedID")]
    hashed_id: &'a str,
    #[serde(rename = "ScheduleStatus")]
    schedule_status: i64,
}

#[derive(Debug)]
pub enum Created {
    New(Box<RunState>),
    /// Go `state.ErrIdentifierExists`. The state is absent when the other run's
    /// state can no longer be loaded.
    Exists {
        run_id: String,
        state: Option<Box<RunState>>,
    },
    /// Go `state.ErrIdentifierTombstone`: the run for this key has finished.
    Tombstone {
        run_id: String,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SavedStep {
    New {
        has_pending: bool,
    },
    /// Go `state.ErrIdempotentResponse`: these exact bytes were already saved.
    Idempotent {
        has_pending: bool,
    },
}

/// Go `state/v2.MutableConfig`.
#[derive(Debug, Clone, Copy)]
pub struct MetadataUpdate {
    pub force_step_plan: bool,
    pub request_version: i64,
    /// Only the first non-zero start time is kept.
    pub started_at_ms: i64,
    pub has_ai: bool,
}

/// Go `util.RetryConf` defaults and the `SaveStep` override.
#[derive(Clone, Copy)]
struct Retry {
    attempts: usize,
    initial: Duration,
    max: Duration,
}
const DEFAULT_RETRY: Retry = Retry {
    attempts: 5,
    initial: Duration::from_millis(100),
    max: Duration::from_secs(5),
};
const SAVE_RETRY: Retry = Retry {
    attempts: 10,
    initial: Duration::from_millis(100),
    max: Duration::from_secs(10),
};
const LOAD_EXISTING_RETRY: Retry = Retry {
    attempts: 3,
    initial: Duration::from_millis(25),
    max: Duration::from_millis(150),
};

/// Returns the result and the number of attempts made.
async fn retrying<T, F, Fut>(policy: Retry, mut call: F) -> (Result<T, RunStateError>, usize)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, RunStateError>>,
{
    let mut backoff = policy.initial;
    let mut attempt = 1;
    loop {
        match call().await {
            Err(error @ RunStateError::Fenced) => return (Err(error), attempt),
            Err(_) if attempt < policy.attempts => {
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(policy.max);
                attempt += 1;
            }
            result => return (result, attempt),
        }
    }
}

#[derive(Clone)]
pub struct RunStateStore<C> {
    connection: C,
    keys: RunStateKeys,
    direct_fence: bool,
}

impl<C> RunStateStore<C>
where
    C: ConnectionLike + Clone + Send + Sync,
{
    pub fn new(connection: C, keys: RunStateKeys) -> Self {
        Self {
            connection,
            keys,
            direct_fence: false,
        }
    }

    /// Constructs a direct-owner state store whose mutating scripts atomically
    /// reject writes after `mark_run_fenced` has installed the per-run fence.
    pub fn new_direct(connection: C, keys: RunStateKeys) -> Self {
        Self {
            connection,
            keys,
            direct_fence: true,
        }
    }

    pub fn keys(&self) -> &RunStateKeys {
        &self.keys
    }

    /// Installs or refreshes the direct-only per-run write fence.
    pub async fn mark_run_fenced(
        &self,
        identifier: &Identifier,
        ttl: Duration,
    ) -> Result<(), RunStateError> {
        let ttl_ms = i64::try_from(ttl.as_millis())
            .map_err(|_| RunStateError::Invalid("run fence TTL is too large".into()))?;
        if ttl_ms <= 0 {
            return Err(RunStateError::Invalid(
                "run fence TTL must be positive".into(),
            ));
        }
        let mut connection = self.connection.clone();
        // These keys are in different Redis slots. Fence state mutations
        // first so a partial install still closes the run; direct create
        // checks this slot again in its NEW script after reserving idempotency.
        for fence in [
            self.keys.run_fence(&identifier.run_id),
            self.keys.idempotency_fence(identifier),
        ] {
            redis::cmd("SET")
                .arg(fence)
                .arg("1")
                .arg("PX")
                .arg(ttl_ms)
                .query_async::<()>(&mut connection)
                .await?;
        }
        Ok(())
    }

    pub async fn run_is_fenced(&self, identifier: &Identifier) -> Result<bool, RunStateError> {
        let mut connection = self.connection.clone();
        let run_fence: i64 = redis::cmd("EXISTS")
            .arg(self.keys.run_fence(&identifier.run_id))
            .query_async(&mut connection)
            .await?;
        let idempotency_fence: i64 = redis::cmd("EXISTS")
            .arg(self.keys.idempotency_fence(identifier))
            .query_async(&mut connection)
            .await?;
        Ok(run_fence != 0 || idempotency_fence != 0)
    }

    /// Go `v2.Create` over `shardedMgr.New`.
    pub async fn create(&self, input: CreateState) -> Result<Created, RunStateError> {
        let mut identifier = input.identifier;
        let mut connection = self.connection.clone();
        // Claimed outside the script: the key lives in the account's slot.
        let previous: Option<String> = if self.direct_fence {
            let previous: Option<String> = DIRECT_IDEMPOTENCY
                .key(self.keys.idempotency(&identifier)?)
                .key(self.keys.idempotency_fence(&identifier))
                .arg(&identifier.run_id)
                .arg(IDEMPOTENCY_SECONDS)
                .invoke_async(&mut connection)
                .await?;
            if previous.as_deref() == Some("__DIRECT_RUN_FENCED__") {
                return Err(RunStateError::Fenced);
            }
            previous
        } else {
            redis::cmd("SET")
                .arg(self.keys.idempotency(&identifier)?)
                .arg(&identifier.run_id)
                .arg("NX")
                .arg("GET")
                .arg("EX")
                .arg(IDEMPOTENCY_SECONDS)
                .query_async(&mut connection)
                .await?
        };
        if let Some(previous) = previous {
            if let Some(run) = previous.strip_prefix(TOMBSTONE) {
                let run_id = if is_ulid(run) {
                    run.into()
                } else {
                    identifier.run_id
                };
                return Ok(Created::Tombstone { run_id });
            }
            // A value that is not a ULID (Go's old empty strings) is ignored.
            if is_ulid(&previous) {
                identifier.run_id = previous;
            }
        }

        let events = input
            .events
            .iter()
            .map(|event| {
                let object: Map<String, Value> =
                    serde_json::from_slice(event).map_err(invalid("event"))?;
                Ok(Value::Object(object))
            })
            .collect::<Result<Vec<_>, RunStateError>>()?;
        let events = encode(&Value::Array(events))?;
        let steps = encode_steps(&input.steps)?;
        let step_inputs = encode_steps(&input.step_inputs)?;
        let event_size = events.len() as i64;
        let state_size = (events.len() + steps.len() + step_inputs.len()) as i64;
        let step_count = input.steps.len() as i64;
        let metadata = RunMetadata {
            identifier: identifier.clone(),
            status: RUN_STATUS_SCHEDULED,
            state_size,
            event_size,
            step_count,
            metadata_size: 0,
            version: CURRENT_VERSION,
            request_version: input.request_version,
            context: input.context,
            force_step_plan: false,
            span_id: input.span_id,
            started_at_ms: 0,
            scheduled_at_ms: input.scheduled_at_ms,
            has_ai: false,
            stack: Vec::new(),
        };
        let fields = serde_json::json!({
            "id": metadata.identifier,
            "status": metadata.status,
            "debugger": false,
            "runType": "",
            "version": metadata.version,
            "rv": metadata.request_version,
            "ctx": metadata.context,
            "die": false,
            "sid": metadata.span_id,
            "sat": 0,
            "schat": metadata.scheduled_at_ms,
            "hasAI": false,
            "state_size": state_size,
            "event_size": event_size,
            "step_count": step_count,
            "metadata_size": 0,
        });

        let function = &identifier.function_id;
        let run = &identifier.run_id;
        let script = if self.direct_fence {
            &*DIRECT_NEW
        } else {
            &*NEW
        };
        let mut invocation = script.prepare_invoke();
        invocation
            .key(self.keys.events(function, run))
            .key(self.keys.metadata(run))
            .key(self.keys.actions(function, run))
            .key(self.keys.stack(run))
            .key(self.keys.inputs(function, run));
        if self.direct_fence {
            invocation.key(self.keys.run_fence(run));
        }
        let status: i64 = invocation
            .arg(&events)
            .arg(serde_json::to_vec(&fields).map_err(invalid("metadata"))?)
            .arg(&steps)
            .arg(&step_inputs)
            .invoke_async(&mut connection)
            .await?;
        match status {
            0 => {
                let steps = input
                    .steps
                    .iter()
                    .map(|step| Ok((step.id.clone(), encode(&step.data)?.into_bytes())))
                    .collect::<Result<_, RunStateError>>()?;
                let events = input
                    .events
                    .into_iter()
                    .map(|event| {
                        String::from_utf8(event)
                            .map_err(|_| RunStateError::Invalid("event is not UTF-8".into()))
                    })
                    .collect::<Result<_, _>>()?;
                Ok(Created::New(Box::new(RunState {
                    metadata,
                    events,
                    steps,
                })))
            }
            1 => {
                // The claim and the state write are not atomic, so the other
                // writer may not have stored the state yet.
                let (state, _) = retrying(LOAD_EXISTING_RETRY, || self.load_state(run)).await;
                Ok(Created::Exists {
                    run_id: identifier.run_id,
                    state: state.ok().map(Box::new),
                })
            }
            -3 if self.direct_fence => Err(RunStateError::Fenced),
            other => Err(RunStateError::Invalid(format!(
                "unknown status {other} when creating run state"
            ))),
        }
    }

    /// Go `v2.LoadMetadata`.
    pub async fn load_metadata(&self, run: &str) -> Result<RunMetadata, RunStateError> {
        let mut connection = self.connection.clone();
        let fields: BTreeMap<String, String> = redis::cmd("HGETALL")
            .arg(self.keys.metadata(run))
            .query_async(&mut connection)
            .await?;
        let mut metadata = parse_metadata(&fields)?;
        metadata.stack = self.load_stack(run).await?;
        Ok(metadata)
    }

    pub async fn load_stack(&self, run: &str) -> Result<Vec<String>, RunStateError> {
        let mut connection = self.connection.clone();
        Ok(redis::cmd("LRANGE")
            .arg(self.keys.stack(run))
            .arg(0)
            .arg(-1)
            .query_async(&mut connection)
            .await?)
    }

    pub async fn load_events(
        &self,
        function: &str,
        run: &str,
    ) -> Result<Vec<String>, RunStateError> {
        let mut connection = self.connection.clone();
        let stored: Option<Vec<u8>> = redis::cmd("GET")
            .arg(self.keys.events(function, run))
            .query_async(&mut connection)
            .await?;
        let stored = stored.ok_or(RunStateError::EventNotFound)?;
        let events: Vec<Box<RawValue>> =
            serde_json::from_slice(&stored).map_err(invalid("stored events"))?;
        Ok(events.iter().map(|event| event.get().into()).collect())
    }

    async fn hash(&self, key: String) -> Result<BTreeMap<String, Vec<u8>>, RunStateError> {
        let mut connection = self.connection.clone();
        Ok(redis::cmd("HGETALL")
            .arg(key)
            .query_async(&mut connection)
            .await?)
    }

    /// Go `LoadSteps`: inputs wrapped as `{"input":..}`, overridden by outputs.
    pub async fn load_steps(
        &self,
        function: &str,
        run: &str,
    ) -> Result<BTreeMap<String, Vec<u8>>, RunStateError> {
        let mut steps = BTreeMap::new();
        for (id, input) in self.hash(self.keys.inputs(function, run)).await? {
            steps.insert(id, wrap_step_input(&input)?);
        }
        steps.extend(self.load_step_outputs(function, run).await?);
        Ok(steps)
    }

    /// Go `Load`'s action hash, without input-only entries.
    pub async fn load_step_outputs(
        &self,
        function: &str,
        run: &str,
    ) -> Result<BTreeMap<String, Vec<u8>>, RunStateError> {
        self.hash(self.keys.actions(function, run)).await
    }

    pub async fn load_step_inputs(
        &self,
        function: &str,
        run: &str,
    ) -> Result<BTreeMap<String, Vec<u8>>, RunStateError> {
        self.hash(self.keys.inputs(function, run)).await
    }

    /// Outputs of the given steps; absent steps are left out.
    pub async fn load_steps_with_ids(
        &self,
        function: &str,
        run: &str,
        ids: &[String],
    ) -> Result<BTreeMap<String, Vec<u8>>, RunStateError> {
        let mut connection = self.connection.clone();
        let key = self.keys.actions(function, run);
        let mut steps = BTreeMap::new();
        for id in ids {
            let output: Option<Vec<u8>> = redis::cmd("HGET")
                .arg(&key)
                .arg(id)
                .query_async(&mut connection)
                .await?;
            if let Some(output) = output {
                steps.insert(id.clone(), output);
            }
        }
        Ok(steps)
    }

    pub async fn load_pending(
        &self,
        function: &str,
        run: &str,
    ) -> Result<Vec<String>, RunStateError> {
        let mut connection = self.connection.clone();
        Ok(redis::cmd("SMEMBERS")
            .arg(self.keys.pending(function, run))
            .query_async(&mut connection)
            .await?)
    }

    /// Go `v2.LoadState`.
    pub async fn load_state(&self, run: &str) -> Result<RunState, RunStateError> {
        let metadata = self.load_metadata(run).await?;
        let function = metadata.identifier.function_id.clone();
        let events = self.load_events(&function, run).await?;
        let steps = self.load_steps(&function, run).await?;
        Ok(RunState {
            metadata,
            events,
            steps,
        })
    }

    /// Reads the compact defer map sent in every Go SDK request. A value is
    /// `true` only for `AfterRun`; scheduled, aborted, and rejected entries
    /// remain visible to the SDK but cannot be aborted.
    pub async fn load_defer_entries(
        &self,
        function: &str,
        run: &str,
    ) -> Result<BTreeMap<String, bool>, RunStateError> {
        let metadata = self.load_defer_meta(function, run).await?;
        Ok(metadata
            .into_iter()
            .map(|(hashed_id, meta)| (hashed_id, meta.schedule_status == DeferStatus::AfterRun))
            .collect())
    }

    /// Loads all persisted defers, including the user input and opaque control
    /// metadata. As in Go, metadata is read first and the other hashes are only
    /// fetched when at least one defer exists.
    pub async fn load_defers(
        &self,
        function: &str,
        run: &str,
    ) -> Result<BTreeMap<String, DeferredRun>, RunStateError> {
        let mut defers = self.load_defer_meta(function, run).await?;
        if defers.is_empty() {
            return Ok(defers);
        }

        let inputs = self.hash(self.keys.defers_input(function, run)).await?;
        let controls = self
            .hash(self.keys.defers_control_meta(function, run))
            .await?;
        for (hashed_id, defer) in &mut defers {
            defer.input = inputs.get(hashed_id).cloned().filter(|raw| !raw.is_empty());
            defer.meta = controls
                .get(hashed_id)
                .cloned()
                .filter(|raw| !raw.is_empty());
        }
        Ok(defers)
    }

    async fn load_defer_meta(
        &self,
        function: &str,
        run: &str,
    ) -> Result<BTreeMap<String, DeferredRun>, RunStateError> {
        let raw = self.hash(self.keys.defers_meta(function, run)).await?;
        let mut ids: Vec<_> = raw.keys().cloned().collect();
        ids.sort();
        // Go defensively truncates corrupt maps after sorting, since every
        // normal writer enforces this cap atomically.
        ids.truncate(MAX_DEFERS_PER_RUN);
        let mut defers = BTreeMap::new();
        for hashed_id in ids {
            let metadata: StoredDeferMeta = serde_json::from_slice(&raw[&hashed_id])
                .map_err(invalid("stored defer metadata"))?;
            if !metadata.hashed_id.is_empty() && metadata.hashed_id != hashed_id {
                return Err(RunStateError::Invalid(
                    "stored defer hash field does not match metadata".into(),
                ));
            }
            defers.insert(
                hashed_id.clone(),
                DeferredRun {
                    fn_slug: metadata.fn_slug,
                    hashed_id,
                    schedule_status: DeferStatus::try_from(metadata.schedule_status)?,
                    input: None,
                    meta: None,
                },
            );
        }
        Ok(defers)
    }

    /// Go `SaveDefer`: insert-only, with an atomic per-run count and aggregate
    /// input budget. Inputs/control metadata are kept as raw JSON bytes and
    /// never decoded by Lua.
    pub async fn save_defer(
        &self,
        function: &str,
        run: &str,
        hashed_id: &str,
        fn_slug: &str,
        status: DeferStatus,
        defer_payload: SaveDeferPayload<'_>,
    ) -> Result<SavedDefer, RunStateError> {
        if hashed_id.is_empty() {
            return Err(RunStateError::Invalid("defer hashed ID is empty".into()));
        }
        if !matches!(status, DeferStatus::AfterRun | DeferStatus::Rejected) {
            return Err(RunStateError::Invalid(
                "new defer status must be AfterRun or Rejected".into(),
            ));
        }
        let input = defer_payload.input.unwrap_or_default();
        let meta = defer_payload.meta.unwrap_or_default();
        if input.len() > MAX_DEFER_INPUT_SIZE {
            return Err(RunStateError::Invalid("defer input exceeds limit".into()));
        }
        let payload = serde_json::to_vec(&SaveDeferMeta {
            fn_slug,
            hashed_id,
            schedule_status: status as i64,
        })
        .map_err(invalid("defer metadata"))?;
        let mut connection = self.connection.clone();
        let script = if self.direct_fence {
            &*DIRECT_SAVE_DEFER
        } else {
            &*SAVE_DEFER
        };
        let mut invocation = script.prepare_invoke();
        invocation
            .key(self.keys.defers_meta(function, run))
            .key(self.keys.defers_input(function, run))
            .key(self.keys.metadata(run))
            .key(self.keys.defers_control_meta(function, run));
        if self.direct_fence {
            invocation.key(self.keys.run_fence(run));
        }
        let result: i64 = invocation
            .arg(hashed_id)
            .arg(payload)
            .arg(input)
            .arg(MAX_DEFERS_PER_RUN)
            .arg(MAX_DEFER_INPUT_AGGREGATE_SIZE)
            .arg(meta)
            .invoke_async(&mut connection)
            .await?;
        match result {
            1 => Ok(SavedDefer::Written),
            0 => Ok(SavedDefer::Existing),
            -1 => Ok(SavedDefer::CountLimit),
            -2 => Ok(SavedDefer::AggregateRejected),
            -3 if self.direct_fence => Err(RunStateError::Fenced),
            other => Err(RunStateError::Invalid(format!(
                "unknown response saving defer: {other}"
            ))),
        }
    }

    /// Go `SaveRejectedDefer`: persist a terminal sentinel when validation
    /// fails but the count cap still permits a field for this hashed ID.
    pub async fn save_rejected_defer(
        &self,
        function: &str,
        run: &str,
        hashed_id: &str,
        fn_slug: &str,
    ) -> Result<SavedDefer, RunStateError> {
        if hashed_id.is_empty() {
            return Err(RunStateError::Invalid("defer hashed ID is empty".into()));
        }
        let payload = serde_json::to_vec(&SaveDeferMeta {
            fn_slug,
            hashed_id,
            schedule_status: DeferStatus::Rejected as i64,
        })
        .map_err(invalid("rejected defer metadata"))?;
        let mut connection = self.connection.clone();
        let script = if self.direct_fence {
            &*DIRECT_SAVE_REJECTED_DEFER
        } else {
            &*SAVE_REJECTED_DEFER
        };
        let mut invocation = script.prepare_invoke();
        invocation.key(self.keys.defers_meta(function, run));
        if self.direct_fence {
            invocation.key(self.keys.run_fence(run));
        }
        let result: i64 = invocation
            .arg(hashed_id)
            .arg(payload)
            .arg(MAX_DEFERS_PER_RUN)
            .invoke_async(&mut connection)
            .await?;
        match result {
            1 => Ok(SavedDefer::Written),
            0 => Ok(SavedDefer::Existing),
            -1 => Ok(SavedDefer::CountLimit),
            -3 if self.direct_fence => Err(RunStateError::Fenced),
            other => Err(RunStateError::Invalid(format!(
                "unknown response saving rejected defer: {other}"
            ))),
        }
    }

    /// Go `SetDeferStatus(Aborted)`. The terminal marker stays in the meta
    /// hash, the input is removed, and its size is released atomically.
    pub async fn abort_defer(
        &self,
        function: &str,
        run: &str,
        hashed_id: &str,
    ) -> Result<bool, RunStateError> {
        let mut connection = self.connection.clone();
        let script = if self.direct_fence {
            &*DIRECT_SET_DEFER_STATUS
        } else {
            &*SET_DEFER_STATUS
        };
        let mut invocation = script.prepare_invoke();
        invocation
            .key(self.keys.defers_meta(function, run))
            .key(self.keys.defers_input(function, run))
            .key(self.keys.metadata(run));
        if self.direct_fence {
            invocation.key(self.keys.run_fence(run));
        }
        let result: i64 = invocation
            .arg(hashed_id)
            .arg(DeferStatus::Aborted as i64)
            .arg(DeferStatus::Aborted as i64)
            .invoke_async(&mut connection)
            .await?;
        match result {
            1 => Ok(true),
            0 => Ok(false),
            -3 if self.direct_fence => Err(RunStateError::Fenced),
            other => Err(RunStateError::Invalid(format!(
                "unknown response aborting defer: {other}"
            ))),
        }
    }

    pub async fn exists(&self, run: &str) -> Result<bool, RunStateError> {
        let mut connection = self.connection.clone();
        Ok(redis::cmd("EXISTS")
            .arg(self.keys.metadata(run))
            .query_async(&mut connection)
            .await?)
    }

    /// Go `v2.SaveStep`. `metadata_delta` is added to `metadata_size` when
    /// positive.
    pub async fn save_step(
        &self,
        function: &str,
        run: &str,
        step_id: &str,
        output: &[u8],
        metadata_delta: i64,
    ) -> Result<SavedStep, RunStateError> {
        // A duplicate is an answer, not a failure to retry.
        let (saved, attempts) = retrying(SAVE_RETRY, || async {
            let mut connection = self.connection.clone();
            let script = if self.direct_fence {
                &*DIRECT_SAVE_RESPONSE
            } else {
                &*SAVE_RESPONSE
            };
            let mut invocation = script.prepare_invoke();
            invocation
                .key(self.keys.actions(function, run))
                .key(self.keys.metadata(run))
                .key(self.keys.stack(run))
                .key(self.keys.inputs(function, run))
                .key(self.keys.pending(function, run));
            if self.direct_fence {
                invocation.key(self.keys.run_fence(run));
            }
            let reply: Vec<i64> = invocation
                .arg(step_id)
                .arg(output)
                .arg(metadata_delta)
                .invoke_async(&mut connection)
                .await?;
            Ok(reply)
        })
        .await;
        match saved?.as_slice() {
            // After a retry, the first attempt most likely landed.
            [-1] if attempts > 1 => Ok(SavedStep::New { has_pending: false }),
            [-1] => Err(RunStateError::DuplicateResponse),
            [-2, rest @ ..] => {
                let has_pending = rest.first() == Some(&1);
                Ok(if attempts > 1 {
                    SavedStep::New { has_pending }
                } else {
                    SavedStep::Idempotent { has_pending }
                })
            }
            [0] => Ok(SavedStep::New { has_pending: false }),
            [1] => Ok(SavedStep::New { has_pending: true }),
            [-3] if self.direct_fence => Err(RunStateError::Fenced),
            other => Err(RunStateError::Invalid(format!(
                "unknown response saving step: {other:?}"
            ))),
        }
    }

    /// Replaces the run's pending step set.
    pub async fn save_pending(
        &self,
        function: &str,
        run: &str,
        pending: &[String],
    ) -> Result<(), RunStateError> {
        let argument = serde_json::to_vec(pending).map_err(invalid("pending steps"))?;
        retrying(DEFAULT_RETRY, || async {
            let mut connection = self.connection.clone();
            let script = if self.direct_fence {
                &*DIRECT_SAVE_PENDING
            } else {
                &*SAVE_PENDING
            };
            let mut invocation = script.prepare_invoke();
            invocation.key(self.keys.pending(function, run));
            if self.direct_fence {
                invocation.key(self.keys.run_fence(run));
            }
            let status: i64 = invocation
                .arg(&argument)
                .invoke_async(&mut connection)
                .await?;
            if status == -3 && self.direct_fence {
                return Err(RunStateError::Fenced);
            }
            if status != 0 {
                return Err(RunStateError::Invalid(format!(
                    "unknown response saving pending steps: {status}"
                )));
            }
            Ok(())
        })
        .await
        .0
    }

    pub async fn update_metadata(
        &self,
        run: &str,
        update: MetadataUpdate,
    ) -> Result<(), RunStateError> {
        retrying(DEFAULT_RETRY, || async {
            let mut connection = self.connection.clone();
            let script = if self.direct_fence {
                &*DIRECT_UPDATE_METADATA
            } else {
                &*UPDATE_METADATA
            };
            let mut invocation = script.prepare_invoke();
            invocation.key(self.keys.metadata(run));
            if self.direct_fence {
                invocation.key(self.keys.run_fence(run));
            }
            let status: i64 = invocation
                .arg(u8::from(update.force_step_plan))
                .arg(update.request_version)
                .arg(update.started_at_ms)
                .arg(u8::from(update.has_ai))
                .invoke_async(&mut connection)
                .await?;
            if status == -3 && self.direct_fence {
                return Err(RunStateError::Fenced);
            }
            if status != 0 {
                return Err(RunStateError::Invalid(format!(
                    "unknown response updating metadata: {status}"
                )));
            }
            Ok(())
        })
        .await
        .0
    }

    pub async fn set_status(&self, run: &str, status: i64) -> Result<(), RunStateError> {
        let mut connection = self.connection.clone();
        let script = if self.direct_fence {
            &*DIRECT_SET_STATUS
        } else {
            &*SET_STATUS
        };
        let mut invocation = script.prepare_invoke();
        invocation.key(self.keys.metadata(run));
        if self.direct_fence {
            invocation.key(self.keys.run_fence(run));
        }
        let reply: i64 = invocation.arg(status).invoke_async(&mut connection).await?;
        if reply == -3 && self.direct_fence {
            return Err(RunStateError::Fenced);
        }
        if reply != 0 {
            return Err(RunStateError::Invalid(format!(
                "unknown response setting run status: {reply}"
            )));
        }
        Ok(())
    }

    pub async fn increment_metadata_size(
        &self,
        run: &str,
        delta: i64,
    ) -> Result<(), RunStateError> {
        let mut connection = self.connection.clone();
        if self.direct_fence {
            let reply: i64 = redis::Script::new(
                r#"if redis.call("EXISTS", KEYS[2]) ~= 0 then return -3 end
return redis.call("HINCRBY", KEYS[1], "metadata_size", ARGV[1])"#,
            )
            .key(self.keys.metadata(run))
            .key(self.keys.run_fence(run))
            .arg(delta)
            .invoke_async(&mut connection)
            .await?;
            if reply == -3 {
                return Err(RunStateError::Fenced);
            }
        } else {
            let _: i64 = redis::cmd("HINCRBY")
                .arg(self.keys.metadata(run))
                .arg("metadata_size")
                .arg(delta)
                .query_async(&mut connection)
                .await?;
        }
        Ok(())
    }

    /// Go `v2.ClaimFinalization`: one caller may publish a run's finish
    /// events. Returns the token that releases the claim, `None` when it is
    /// already taken.
    pub async fn claim_finalization(
        &self,
        id: &Identifier,
    ) -> Result<Option<String>, RunStateError> {
        let token = Uuid::new_v4().to_string();
        let mut connection = self.connection.clone();
        let set: Option<String> = redis::cmd("SET")
            .arg(self.finalization_claim_key(id)?)
            .arg(&token)
            .arg("NX")
            .arg("EX")
            .arg(IDEMPOTENCY_SECONDS)
            .query_async(&mut connection)
            .await?;
        Ok(set.map(|_| token))
    }

    /// Releases a claim after a failed publish, unless another took it since.
    pub async fn release_finalization(
        &self,
        id: &Identifier,
        token: &str,
    ) -> Result<(), RunStateError> {
        let mut connection = self.connection.clone();
        let _: i64 = RELEASE_FINALIZATION
            .key(self.finalization_claim_key(id)?)
            .arg(token)
            .invoke_async(&mut connection)
            .await?;
        Ok(())
    }

    fn finalization_claim_key(&self, id: &Identifier) -> Result<String, RunStateError> {
        Ok(format!("{}:finalize", self.keys.idempotency(id)?))
    }

    /// Intentional terminal cleanup: tombstone the idempotency key, keeping
    /// its TTL, then remove the run's keys. This bypasses direct mutation
    /// fences; response/resume mutations use the fenced methods above.
    /// `id.key` may be empty, in which case the key is derived from the stored
    /// identifier.
    pub async fn delete(&self, id: &Identifier) -> Result<(), RunStateError> {
        let mut connection = self.connection.clone();
        let idempotency = if id.key.is_empty() {
            match self.load_metadata(&id.run_id).await {
                Ok(metadata) => Some(self.keys.idempotency(&metadata.identifier)?),
                Err(_) => None,
            }
        } else {
            Some(self.keys.idempotency(id)?)
        };
        if let Some(key) = idempotency {
            // Best effort, as in Go.
            let _: Result<Option<String>, _> = redis::cmd("SET")
                .arg(key)
                .arg(format!("{TOMBSTONE}{}", id.run_id))
                .arg("XX")
                .arg("KEEPTTL")
                .query_async(&mut connection)
                .await;
        }
        let (function, run) = (id.function_id.as_str(), id.run_id.as_str());
        let _: i64 = redis::cmd("DEL")
            .arg(self.keys.events(function, run))
            .arg(self.keys.metadata(run))
            .arg(self.keys.actions(function, run))
            .arg(self.keys.inputs(function, run))
            .arg(self.keys.stack(run))
            .arg(self.keys.pending(function, run))
            .arg(self.keys.defers_meta(function, run))
            .arg(self.keys.defers_input(function, run))
            .arg(self.keys.defers_control_meta(function, run))
            .query_async(&mut connection)
            .await?;
        Ok(())
    }
}

/// Go `Load` wraps each stored input in a `json.RawMessage` field. Go then
/// stores the resulting `[]byte` as `any`, so `/actions` JSON encodes an
/// input-only entry as the base64 form of these wrapper bytes.
pub fn wrap_step_input(input: &[u8]) -> Result<Vec<u8>, RunStateError> {
    let input: Box<RawValue> =
        serde_json::from_slice(input).map_err(invalid("stored step input"))?;
    // Go's json.Marshal HTML-escapes the raw input it wraps.
    let escaped = input
        .get()
        .replace('<', "\\u003c")
        .replace('>', "\\u003e")
        .replace('&', "\\u0026")
        .replace('\u{2028}', "\\u2028")
        .replace('\u{2029}', "\\u2029");
    Ok(format!("{{\"input\":{escaped}}}").into_bytes())
}

/// What Go's `ulid.Parse` checks: length and overflow.
fn is_ulid(value: &str) -> bool {
    value.len() == 26 && value.as_bytes()[0] <= b'7'
}

/// Go `json.Marshal` of decoded JSON.
fn encode(value: &Value) -> Result<String, RunStateError> {
    go_json(value).map_err(|_| RunStateError::Invalid("unencodable JSON".into()))
}

/// Empty for no steps, which `new.lua` skips.
fn encode_steps(steps: &[MemoizedStep]) -> Result<String, RunStateError> {
    if steps.is_empty() {
        return Ok(String::new());
    }
    let encoded = steps
        .iter()
        .map(|step| {
            Ok(format!(
                "{{\"id\":{},\"data\":{}}}",
                encode(&Value::String(step.id.clone()))?,
                encode(&step.data)?
            ))
        })
        .collect::<Result<Vec<_>, RunStateError>>()?;
    Ok(format!("[{}]", encoded.join(",")))
}

/// Go `newRunMetadata`.
fn parse_metadata(fields: &BTreeMap<String, String>) -> Result<RunMetadata, RunStateError> {
    let identifier = fields
        .get("id")
        .filter(|id| !id.is_empty())
        .ok_or(RunStateError::RunNotFound)?;
    let identifier = serde_json::from_str(identifier).map_err(invalid("metadata identifier"))?;
    let number = |name: &str, value: &str| {
        value
            .strip_suffix(".0")
            .unwrap_or(value)
            .parse::<i64>()
            .map_err(|_| RunStateError::Invalid(format!("metadata field {name}: {value:?}")))
    };
    let optional = |name: &str, default: i64| match fields.get(name) {
        Some(value) if !value.is_empty() => number(name, value),
        _ => Ok(default),
    };
    // Go ignores errors on the size counters.
    let counter = |name: &str| optional(name, 0).unwrap_or(0);
    let flag = |name: &str| matches!(fields.get(name).map(String::as_str), Some("true" | "1"));
    let status = fields
        .get("status")
        .ok_or_else(|| RunStateError::Invalid("no status stored in metadata".into()))?;
    let context = match fields.get("ctx") {
        Some(context) if !context.is_empty() => {
            serde_json::from_str(context).map_err(invalid("metadata context"))?
        }
        _ => None,
    };
    Ok(RunMetadata {
        identifier,
        status: number("status", status)?,
        state_size: counter("state_size"),
        event_size: counter("event_size"),
        step_count: counter("step_count"),
        metadata_size: counter("metadata_size"),
        version: optional("version", 0)?,
        request_version: optional("rv", REQUEST_VERSION_UNKNOWN)?,
        context,
        force_step_plan: flag("die"),
        span_id: fields.get("sid").cloned().unwrap_or_default(),
        started_at_ms: optional("sat", 0)?,
        scheduled_at_ms: optional("schat", 0)?,
        has_ai: flag("hasAI"),
        stack: Vec::new(),
    })
}
