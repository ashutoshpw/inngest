//! Inactive r4 Package A schedule kernel. The SQL owner must persist `as_bytes()`
//! and `digest()` under its claim CAS BEFORE calling `ScheduleClient::apply`.
//! Receipts have no GC in M2. No consumer, service activation, or automatic retry.
use crate::{
    Layout, RunIdentity, StateConfig,
    cjson::Value as Cj,
    enqueue::{self, EnqueueRequest, QueueConfig, QueueMode, StartConfig},
    redis_connection::RedisConnectionTarget,
};
use redis::IntoConnectionInfo;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, net::SocketAddr, time::Duration};
use uuid::Uuid;

pub const SCHEDULE_LUA: &str = concat!(
    include_str!("lua/owner_lineage.lua"),
    "\n",
    include_str!("lua/schedule.lua")
);
pub const MAX_WITNESS_BYTES: usize = 512 * 1024;
const MAX_MS: i64 = (1_i64 << 53) - 1;
/// The most events one batched run holds (Go's batch size limit is
/// configurable; this keeps the source inside the admission limits).
pub const MAX_BATCH_EVENTS: usize = 1000;
// pkg/event/event.go Event.Validate: explicit event timestamps, inclusive.
// Go intake normalizes ts=0 before this bounded source format is constructed.
const MIN_EVENT_MS: i64 = 315_532_800_000;
const MAX_EVENT_MS: i64 = 4_102_444_800_000;
/// Go event.InvokeFnName (consts.FnInvokeName). step.invoke publishes it with
/// `_inngest` metadata (event.NewInvocationEvent); public intake refuses
/// `inngest/` names and strips `_inngest`, so only the executor creates it.
pub const INVOKE_EVENT_NAME: &str = "inngest/function.invoked";
/// Go consts.FnCronName: the event a cron tick publishes (executor.handleCron).
/// Like the invoke event, only the service creates it.
pub const CRON_EVENT_NAME: &str = "inngest/scheduled.timer";
/// Go `event.FnFinishedName`: internal completion events can trigger functions;
/// authenticated public intake still rejects every `inngest/` name.
pub const FUNCTION_FINISHED_EVENT_NAME: &str = "inngest/function.finished";

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ScheduleEvent {
    pub id: String,
    pub name: String,
    pub data: Value,
    pub ts: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub v: Option<String>,
    pub user: Value,
    /// Go `Event.Meta`: `{"sessions": {..}}`, absent without sessions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<Value>,
}
/// Go `consts.PriorityFactorMin..=PriorityFactorMax`, in seconds.
pub const PRIORITY_FACTOR_RANGE: std::ops::RangeInclusive<i64> = -43_200..=43_200;
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ScheduleFunction {
    pub version: u32,
    pub name: String,
    pub slug: String,
    pub step_id: String,
    pub step_name: String,
    pub step_uri: String,
    pub retries: u32,
    /// Go `Function.RunPriorityFactor` for this run's trigger event, in seconds
    /// (clamped to `consts.PriorityFactorMin..=PriorityFactorMax`). Absent is 0.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub priority_factor: Option<i64>,
}
impl ScheduleFunction {
    /// The run's priority factor in seconds.
    pub fn priority(&self) -> i64 {
        self.priority_factor.unwrap_or(0)
    }
    /// Whether a run of this function can be admitted at all, whatever its
    /// event: the function half of the source validator. Intake checks it per
    /// function so that one outside it does not fail the event for the others.
    pub fn is_admissible(&self) -> bool {
        self.is_admissible_with_connect(false)
    }

    /// Direct workers may route the reserved `ws://connect` URI through the
    /// injected Connect dispatcher. The legacy schedule profile stays HTTP
    /// only through `is_admissible()`.
    pub fn is_admissible_direct(&self) -> bool {
        self.is_admissible_with_connect(true)
    }

    fn is_admissible_with_connect(&self, allow_connect: bool) -> bool {
        self.step_uri.len() <= 4096
            && url::Url::parse(&self.step_uri).is_ok_and(|url| {
                let http = matches!(url.scheme(), "http" | "https") && url.host_str().is_some();
                let connect = allow_connect
                    && url.scheme() == "ws"
                    && url
                        .host_str()
                        .is_some_and(|host| host.eq_ignore_ascii_case("connect"))
                    && url.port().is_none()
                    && url.username().is_empty()
                    && url.password().is_none()
                    && matches!(url.path(), "" | "/");
                http || connect
            })
            && self.version != 0
            && self.version <= i32::MAX as u32
            && self.retries <= 20
            && PRIORITY_FACTOR_RANGE.contains(&self.priority())
            // Go preserves an omitted SDK step ID as the empty string. The
            // other function/step labels are required by registration.
            && [&self.name, &self.slug, &self.step_name]
                .iter()
                .all(|value| !value.is_empty() && value.len() <= 1024)
            && self.step_id.len() <= 1024
    }
}
/// Intake-owned source facts, separate from effect bytes. Public deserialization
/// does not grant admission: prepare/load always validates the complete schema.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScheduleSourceV1 {
    pub v: u32,
    pub identity: RunIdentity,
    pub internal_event_id: String,
    pub function: ScheduleFunction,
    pub event: ScheduleEvent,
    /// Flow-control facts evaluated from the registered function and this
    /// accepted event. Older schedule rows omit the field and retain their
    /// original serialized bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub constraints: Option<ScheduleConstraintsV1>,
    pub received_at_ms: i64,
    pub scheduled_at_ms: i64,
    /// Set for a run started by an event batch: `internal_event_id` and
    /// `event` are the batch's first event.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch: Option<ScheduleBatch>,
}

/// Provenance for a new run scheduled from an existing run. This data does not
/// grant authority by itself: the service must bind the outbox row, source and
/// prepared witness before accepting a rerun.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RerunProvenanceV1 {
    pub source_run_id: String,
    pub original_run_id: String,
    pub parent_outbox_id: i64,
    pub parent_source_sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_schedule_sha256: Option<String>,
}

/// New source format for reruns. The embedded V1 schedule retains the exact
/// event/function fields Go schedules while the outer envelope binds the
/// immediate source and the root of the rerun chain. Public V1 bytes remain
/// unchanged.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScheduleSourceRerunV3 {
    pub v: u32,
    pub schedule: ScheduleSourceV1,
    pub rerun: RerunProvenanceV1,
    /// Optional, validated `rerun(fromStep:)` replay facts. This was added as
    /// an omitempty V3 extension so old V3 payloads keep their exact bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_step: Option<RerunFromStepV1>,
    /// Optional debugger correlation IDs forwarded by GraphQL reruns. These
    /// remain absent from older V3 payloads byte-for-byte.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub debug_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub debug_run_id: Option<String>,
}

/// A prevalidated projection of the original trace needed to restart from one
/// step. The service builds this only after resolving the requested ID/name
/// against the root run's retained spans; dispatch never reinterprets a user
/// selector or consults mutable trace data.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct RerunFromStepV1 {
    pub step_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_op: Option<String>,
    pub steps: Vec<RerunMemoizedStepV1>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<Value>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct RerunMemoizedStepV1 {
    pub id: String,
    pub data: Value,
}
/// Immutable per-run concurrency and throttle facts. Keys are already
/// evaluated against the accepted trigger event, like Go's scheduled cck and
/// throttle fields.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ScheduleConstraintsV1 {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub buckets: Vec<ScheduleConcurrencyV1>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub throttle: Option<ScheduleThrottleV1>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ScheduleConcurrencyV1 {
    pub key: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub hash: String,
    pub limit: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ScheduleThrottleV1 {
    pub key: String,
    pub limit: i64,
    pub burst: i64,
    /// Whole seconds, matching Go's `int(Throttle.Period.Seconds())`.
    pub period: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub key_expression_hash: String,
}
/// Go `execution.ScheduleRequest.BatchID` and the batch's events after the
/// first (`Events[1:]`).
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScheduleBatch {
    pub id: String,
    pub events: Vec<ScheduleBatchEvent>,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScheduleBatchEvent {
    pub internal_event_id: String,
    pub event: ScheduleEvent,
}
/// Validated DATA view of the original source variant. Neither variant grants
/// SQL provenance or native execution authority. Serialization retains the exact
/// source wire; internal lifecycle data is never rewritten as public intake.
#[derive(Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ScheduleSource {
    PublicV1(ScheduleSourceV1),
    InternalV2(crate::terminal::InternalSourceV2),
    RerunV3(Box<ScheduleSourceRerunV3>),
    InternalBatchV4(crate::terminal::InternalScheduleBatchV4),
}
impl ScheduleSource {
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ScheduleError> {
        if bytes.len() > crate::terminal::MAX_INTERNAL_SOURCE_BYTES {
            return Err(ScheduleError::InvalidSource);
        }
        let v: Value = serde_json::from_slice(bytes).map_err(invalid)?;
        match v.get("v").and_then(Value::as_u64) {
            Some(1) => ScheduleSourceV1::from_bytes(bytes).map(Self::PublicV1),
            Some(2) => crate::terminal::InternalSourceV2::from_bytes(bytes, &sha(bytes))
                .map(Self::InternalV2)
                .map_err(invalid),
            Some(3) => ScheduleSourceRerunV3::from_bytes(bytes)
                .map(Box::new)
                .map(Self::RerunV3),
            Some(4) => crate::terminal::InternalScheduleBatchV4::from_bytes(bytes, &sha(bytes))
                .map(Self::InternalBatchV4)
                .map_err(invalid),
            _ => Err(ScheduleError::InvalidSource),
        }
    }

    /// Decode an internal source with the opt-in inner provenance codec.
    ///
    /// This adapter is for inactive inspection and compatibility checks. It is
    /// intentionally separate from `from_bytes`, whose legacy result is what
    /// production dispatch currently accepts. Compact projection input
    /// admission remains independent from the source envelope's byte limit.
    pub fn from_bytes_versioned(bytes: &[u8]) -> Result<VersionedScheduleSource, ScheduleError> {
        VersionedScheduleSource::from_bytes(bytes)
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>, ScheduleError> {
        match self {
            Self::PublicV1(s) => s.to_bytes(),
            Self::InternalV2(s) => {
                if s.event_json.len() > crate::terminal::MAX_SCHEDULE_EVENT_BYTES {
                    return Err(ScheduleError::InvalidSource);
                }
                s.to_bytes().map_err(invalid)
            }
            Self::RerunV3(s) => s.to_bytes(),
            Self::InternalBatchV4(s) => s.to_bytes().map_err(invalid),
        }
    }
    pub fn identity(&self) -> &RunIdentity {
        match self {
            Self::PublicV1(s) => &s.identity,
            Self::InternalV2(s) => &s.identity,
            Self::RerunV3(s) => &s.schedule.identity,
            Self::InternalBatchV4(s) => &s.schedule.identity,
        }
    }
    pub fn function(&self) -> &ScheduleFunction {
        match self {
            Self::PublicV1(s) => &s.function,
            Self::InternalV2(s) => &s.function,
            Self::RerunV3(s) => &s.schedule.function,
            Self::InternalBatchV4(s) => &s.schedule.function,
        }
    }
    pub fn constraints(&self) -> Option<&ScheduleConstraintsV1> {
        match self {
            Self::PublicV1(s) => s.constraints.as_ref(),
            Self::InternalV2(_) => None,
            Self::RerunV3(s) => s.schedule.constraints.as_ref(),
            Self::InternalBatchV4(s) => s.schedule.constraints.as_ref(),
        }
    }
    pub fn internal_event_id(&self) -> &String {
        match self {
            Self::PublicV1(s) => &s.internal_event_id,
            Self::InternalV2(s) => &s.internal_event_id,
            Self::RerunV3(s) => &s.schedule.internal_event_id,
            Self::InternalBatchV4(s) => &s.schedule.internal_event_id,
        }
    }
    pub fn received_at_ms(&self) -> i64 {
        match self {
            Self::PublicV1(s) => s.received_at_ms,
            Self::InternalV2(s) => s.received_at_ms,
            Self::RerunV3(s) => s.schedule.received_at_ms,
            Self::InternalBatchV4(s) => s.schedule.received_at_ms,
        }
    }
    pub fn scheduled_at_ms(&self) -> i64 {
        match self {
            Self::PublicV1(s) => s.scheduled_at_ms,
            Self::InternalV2(s) => s.scheduled_at_ms,
            Self::RerunV3(s) => s.schedule.scheduled_at_ms,
            Self::InternalBatchV4(s) => s.schedule.scheduled_at_ms,
        }
    }
    pub fn internal(&self) -> Option<&crate::terminal::InternalSourceV2> {
        match self {
            Self::InternalV2(s) => Some(s),
            _ => None,
        }
    }
    pub fn internal_batch(&self) -> Option<&crate::terminal::InternalScheduleBatchV4> {
        match self {
            Self::InternalBatchV4(source) => Some(source),
            _ => None,
        }
    }
    pub fn is_internal(&self) -> bool {
        self.internal().is_some() || self.internal_batch().is_some()
    }
    pub fn rerun(&self) -> Option<&ScheduleSourceRerunV3> {
        match self {
            Self::RerunV3(source) => Some(source),
            _ => None,
        }
    }
    pub fn rerun_from_step(&self) -> Option<&RerunFromStepV1> {
        self.rerun().and_then(|source| source.from_step.as_ref())
    }
    pub fn debug_session_id(&self) -> Option<&str> {
        self.rerun()
            .and_then(|source| source.debug_session_id.as_deref())
    }
    pub fn debug_run_id(&self) -> Option<&str> {
        self.rerun()
            .and_then(|source| source.debug_run_id.as_deref())
    }
    /// Go's default run idempotency event key. Reruns use their newly allocated
    /// run ID so each dispatch is independent while retaining the source event.
    pub fn effective_event_id(&self) -> Result<String, ScheduleError> {
        match self {
            Self::PublicV1(source) => Ok(source
                .batch
                .as_ref()
                .map_or_else(|| source.event.id.clone(), |batch| batch.id.clone())),
            Self::InternalV2(_) => Ok(self.event()?.id),
            Self::RerunV3(source) => Ok(source.schedule.identity.run_id.clone()),
            Self::InternalBatchV4(source) => source
                .schedule
                .batch
                .as_ref()
                .map(|batch| batch.id.clone())
                .ok_or(ScheduleError::InvalidSource),
        }
    }
    pub fn original_run_id(&self) -> Option<&str> {
        self.rerun()
            .map(|source| source.rerun.original_run_id.as_str())
    }
    pub fn batch_id(&self) -> Option<&str> {
        match self {
            Self::PublicV1(source) => source.batch.as_ref().map(|batch| batch.id.as_str()),
            Self::InternalV2(_) | Self::RerunV3(_) => None,
            Self::InternalBatchV4(source) => source
                .schedule
                .batch
                .as_ref()
                .map(|batch| batch.id.as_str()),
        }
    }
    pub fn event(&self) -> Result<ScheduleEvent, ScheduleError> {
        match self {
            Self::PublicV1(s) => Ok(s.event.clone()),
            Self::InternalV2(s) => {
                // InternalSourceV2 validates exact receiver Event JSON, including
                // normalized numbers and absent outer user. SQL keeps user null;
                // the bulk-state encoder below applies Event's omitempty rules.
                s.to_bytes().map_err(invalid)?;
                let v: Value = serde_json::from_str(&s.event_json).map_err(invalid)?;
                Ok(ScheduleEvent {
                    id: v["id"].as_str().ok_or(ScheduleError::InvalidSource)?.into(),
                    name: v["name"]
                        .as_str()
                        .ok_or(ScheduleError::InvalidSource)?
                        .into(),
                    data: v["data"].clone(),
                    ts: v["ts"].as_i64().ok_or(ScheduleError::InvalidSource)?,
                    v: None,
                    user: Value::Null,
                    meta: None,
                })
            }
            Self::RerunV3(s) => Ok(s.schedule.event.clone()),
            Self::InternalBatchV4(s) => Ok(s.schedule.event.clone()),
        }
    }
    fn view(&self) -> Result<SourceView<'_>, ScheduleError> {
        self.to_bytes()?;
        Ok(SourceView {
            identity: self.identity(),
            internal_event_id: self.internal_event_id(),
            function: self.function(),
            event: self.event()?,
            batch: match self {
                Self::PublicV1(s) => s.batch.as_ref(),
                Self::InternalV2(_) => None,
                Self::RerunV3(_) => None,
                Self::InternalBatchV4(s) => s.schedule.batch.as_ref(),
            },
            received_at_ms: self.received_at_ms(),
            scheduled_at_ms: self.scheduled_at_ms(),
            idempotency_event_id: self
                .rerun()
                .map(|source| source.schedule.identity.run_id.as_str()),
        })
    }
    fn witness_version(&self) -> u32 {
        if self.internal_batch().is_some() {
            4
        } else if self.rerun().is_some() {
            3
        } else if self.internal().is_some() {
            2
        } else {
            1
        }
    }
    fn witness_limit(&self) -> usize {
        if self.is_internal() || self.rerun().is_some() {
            crate::terminal::MAX_INTERNAL_WITNESS_BYTES
        } else {
            MAX_WITNESS_BYTES
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(untagged)]
enum VersionedScheduleSourceWire {
    PublicV1(ScheduleSourceV1),
    InternalV2(crate::terminal::InternalSourceVersionedV2),
    RerunV3(Box<ScheduleSourceRerunV3>),
    InternalBatchV4(crate::terminal::InternalScheduleBatchVersionedV4),
}

/// Read-only source adapter that understands V1/V2 inner provenance in the
/// existing outer V2 and V4 source envelopes. It is not accepted by
/// `ScheduleClient::apply`; service dispatch must still pass through its
/// existing source and provenance admission path.
#[derive(Clone, Serialize, Deserialize)]
#[serde(transparent)]
pub struct VersionedScheduleSource {
    source: VersionedScheduleSourceWire,
}

impl VersionedScheduleSource {
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ScheduleError> {
        // The individual source codecs enforce their own public or internal
        // byte limits; compact projection input budgeting applies elsewhere.
        if bytes.len() > crate::terminal::MAX_INTERNAL_SOURCE_BYTES {
            return Err(ScheduleError::InvalidSource);
        }
        let value: Value = serde_json::from_slice(bytes).map_err(invalid)?;
        let source = match value.get("v").and_then(Value::as_u64) {
            Some(1) => VersionedScheduleSourceWire::PublicV1(ScheduleSourceV1::from_bytes(bytes)?),
            Some(2) => VersionedScheduleSourceWire::InternalV2(
                crate::terminal::InternalSourceVersionedV2::from_bytes(bytes, &sha(bytes))
                    .map_err(invalid)?,
            ),
            Some(3) => VersionedScheduleSourceWire::RerunV3(Box::new(
                ScheduleSourceRerunV3::from_bytes(bytes)?,
            )),
            Some(4) => VersionedScheduleSourceWire::InternalBatchV4(
                crate::terminal::InternalScheduleBatchVersionedV4::from_bytes(bytes, &sha(bytes))
                    .map_err(invalid)?,
            ),
            _ => return Err(ScheduleError::InvalidSource),
        };
        let source = Self { source };
        if source.to_bytes()?.as_slice() != bytes {
            return Err(ScheduleError::InvalidSource);
        }
        Ok(source)
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>, ScheduleError> {
        let bytes = match &self.source {
            VersionedScheduleSourceWire::PublicV1(source) => source.to_bytes()?,
            VersionedScheduleSourceWire::InternalV2(source) => {
                source.to_bytes().map_err(invalid)?
            }
            VersionedScheduleSourceWire::RerunV3(source) => source.to_bytes()?,
            VersionedScheduleSourceWire::InternalBatchV4(source) => {
                source.to_bytes().map_err(invalid)?
            }
        };
        Ok(bytes)
    }

    pub fn source_digest(&self) -> Result<String, ScheduleError> {
        Ok(sha(&self.to_bytes()?))
    }

    pub fn identity(&self) -> &RunIdentity {
        match &self.source {
            VersionedScheduleSourceWire::PublicV1(source) => &source.identity,
            VersionedScheduleSourceWire::InternalV2(source) => &source.identity,
            VersionedScheduleSourceWire::RerunV3(source) => &source.schedule.identity,
            VersionedScheduleSourceWire::InternalBatchV4(source) => &source.schedule.identity,
        }
    }

    pub fn function(&self) -> &ScheduleFunction {
        match &self.source {
            VersionedScheduleSourceWire::PublicV1(source) => &source.function,
            VersionedScheduleSourceWire::InternalV2(source) => &source.function,
            VersionedScheduleSourceWire::RerunV3(source) => &source.schedule.function,
            VersionedScheduleSourceWire::InternalBatchV4(source) => &source.schedule.function,
        }
    }

    pub fn internal_event_id(&self) -> &str {
        match &self.source {
            VersionedScheduleSourceWire::PublicV1(source) => &source.internal_event_id,
            VersionedScheduleSourceWire::InternalV2(source) => &source.internal_event_id,
            VersionedScheduleSourceWire::RerunV3(source) => &source.schedule.internal_event_id,
            VersionedScheduleSourceWire::InternalBatchV4(source) => {
                &source.schedule.internal_event_id
            }
        }
    }

    /// Ordered, de-duplicated internal event IDs carried by this run.
    pub fn internal_event_ids(&self) -> Vec<String> {
        source_internal_event_ids(self.internal_event_id(), self.batch())
    }

    pub fn batch_id(&self) -> Option<&str> {
        self.batch().map(|batch| batch.id.as_str())
    }

    pub fn run_id(&self) -> &str {
        &self.identity().run_id
    }

    /// Return the exact event JSON stored by the single internal source.
    /// Public and batch sources store events as typed schedule records instead.
    pub(crate) fn internal_event_json(&self) -> Option<&str> {
        match &self.source {
            VersionedScheduleSourceWire::InternalV2(source) => Some(&source.event_json),
            _ => None,
        }
    }

    pub fn event(&self) -> Result<ScheduleEvent, ScheduleError> {
        match &self.source {
            VersionedScheduleSourceWire::PublicV1(source) => Ok(source.event.clone()),
            VersionedScheduleSourceWire::InternalV2(source) => {
                self.to_bytes()?;
                let value: Value = serde_json::from_str(&source.event_json).map_err(invalid)?;
                Ok(ScheduleEvent {
                    id: value["id"]
                        .as_str()
                        .ok_or(ScheduleError::InvalidSource)?
                        .into(),
                    name: value["name"]
                        .as_str()
                        .ok_or(ScheduleError::InvalidSource)?
                        .into(),
                    data: value["data"].clone(),
                    ts: value["ts"].as_i64().ok_or(ScheduleError::InvalidSource)?,
                    v: None,
                    user: Value::Null,
                    meta: None,
                })
            }
            VersionedScheduleSourceWire::RerunV3(source) => Ok(source.schedule.event.clone()),
            VersionedScheduleSourceWire::InternalBatchV4(source) => {
                Ok(source.schedule.event.clone())
            }
        }
    }

    pub(crate) fn batch(&self) -> Option<&ScheduleBatch> {
        match &self.source {
            VersionedScheduleSourceWire::PublicV1(source) => source.batch.as_ref(),
            VersionedScheduleSourceWire::InternalV2(_)
            | VersionedScheduleSourceWire::RerunV3(_) => None,
            VersionedScheduleSourceWire::InternalBatchV4(source) => source.schedule.batch.as_ref(),
        }
    }

    /// The external event identity used for the run's initial queue job.
    /// Internal V2 uses its single event ID; V4 uses the batch ID.
    pub fn effective_event_id(&self) -> Result<String, ScheduleError> {
        match &self.source {
            VersionedScheduleSourceWire::PublicV1(source) => Ok(source
                .batch
                .as_ref()
                .map_or_else(|| source.event.id.clone(), |batch| batch.id.clone())),
            VersionedScheduleSourceWire::InternalV2(_) => Ok(self.event()?.id),
            VersionedScheduleSourceWire::RerunV3(source) => {
                Ok(source.schedule.identity.run_id.clone())
            }
            VersionedScheduleSourceWire::InternalBatchV4(source) => source
                .schedule
                .batch
                .as_ref()
                .map(|batch| batch.id.clone())
                .ok_or(ScheduleError::InvalidSource),
        }
    }

    fn received_at_ms(&self) -> i64 {
        match &self.source {
            VersionedScheduleSourceWire::PublicV1(source) => source.received_at_ms,
            VersionedScheduleSourceWire::InternalV2(source) => source.received_at_ms,
            VersionedScheduleSourceWire::RerunV3(source) => source.schedule.received_at_ms,
            VersionedScheduleSourceWire::InternalBatchV4(source) => source.schedule.received_at_ms,
        }
    }

    pub fn scheduled_at_ms(&self) -> i64 {
        match &self.source {
            VersionedScheduleSourceWire::PublicV1(source) => source.scheduled_at_ms,
            VersionedScheduleSourceWire::InternalV2(source) => source.scheduled_at_ms,
            VersionedScheduleSourceWire::RerunV3(source) => source.schedule.scheduled_at_ms,
            VersionedScheduleSourceWire::InternalBatchV4(source) => source.schedule.scheduled_at_ms,
        }
    }

    pub fn original_run_id(&self) -> Option<&str> {
        match &self.source {
            VersionedScheduleSourceWire::RerunV3(source) => Some(&source.rerun.original_run_id),
            _ => None,
        }
    }

    pub fn rerun_from_step(&self) -> Option<&RerunFromStepV1> {
        match &self.source {
            VersionedScheduleSourceWire::RerunV3(source) => source.from_step.as_ref(),
            _ => None,
        }
    }

    fn witness_version(&self) -> u32 {
        match &self.source {
            VersionedScheduleSourceWire::InternalBatchV4(_) => 4,
            VersionedScheduleSourceWire::RerunV3(_) => 3,
            VersionedScheduleSourceWire::InternalV2(_) => 2,
            VersionedScheduleSourceWire::PublicV1(_) => 1,
        }
    }

    fn witness_limit(&self) -> usize {
        if self.witness_version() != 1 {
            crate::terminal::MAX_INTERNAL_WITNESS_BYTES
        } else {
            MAX_WITNESS_BYTES
        }
    }

    fn view(&self) -> Result<SourceView<'_>, ScheduleError> {
        self.to_bytes()?;
        let rerun_id = self
            .original_run_id()
            .map(|_| self.identity().run_id.as_str());
        Ok(SourceView {
            identity: self.identity(),
            internal_event_id: self.internal_event_id(),
            function: self.function(),
            event: self.event()?,
            batch: self.batch(),
            received_at_ms: self.received_at_ms(),
            scheduled_at_ms: self.scheduled_at_ms(),
            idempotency_event_id: rerun_id,
        })
    }
}

impl ScheduleSourceRerunV3 {
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ScheduleError> {
        if bytes.len() > crate::terminal::MAX_INTERNAL_SOURCE_BYTES {
            return Err(ScheduleError::InvalidSource);
        }
        let source: Self = serde_json::from_slice(bytes).map_err(invalid)?;
        source.validate()?;
        if source.to_bytes()?.as_slice() != bytes {
            return Err(ScheduleError::InvalidSource);
        }
        Ok(source)
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>, ScheduleError> {
        self.validate()?;
        let bytes = serde_json::to_vec(self).map_err(invalid)?;
        if bytes.len() > crate::terminal::MAX_INTERNAL_SOURCE_BYTES {
            return Err(ScheduleError::InvalidSource);
        }
        Ok(bytes)
    }

    fn validate(&self) -> Result<(), ScheduleError> {
        let provenance = &self.rerun;
        if self.v != 3
            || self.schedule.v != 1
            || self.schedule.batch.is_some()
            || self.schedule.identity.run_id == provenance.source_run_id
            || enqueue::ulid_time(&provenance.source_run_id).is_none()
            || enqueue::ulid_time(&provenance.original_run_id).is_none()
            || provenance.parent_outbox_id <= 0
            || provenance.parent_outbox_id > MAX_MS
            || !sha256_hex(&provenance.parent_source_sha256)
            || provenance
                .parent_schedule_sha256
                .as_deref()
                .is_some_and(|digest| !sha256_hex(digest))
            || self.schedule.validate().is_err()
            || self
                .from_step
                .as_ref()
                .is_some_and(|from_step| !valid_rerun_from_step(from_step))
            || self
                .debug_session_id
                .as_deref()
                .is_some_and(|id| enqueue::ulid_time(id).is_none())
            || self
                .debug_run_id
                .as_deref()
                .is_some_and(|id| enqueue::ulid_time(id).is_none())
        {
            return Err(ScheduleError::InvalidSource);
        }
        Ok(())
    }
}

fn valid_rerun_from_step(from_step: &RerunFromStepV1) -> bool {
    if from_step.step_id.is_empty()
        || from_step.step_id.len() > 1024
        || from_step
            .step_op
            .as_ref()
            .is_some_and(|op| op.is_empty() || op.len() > 64)
        || from_step.steps.len() > crate::MAX_STEP_COUNT
        || from_step
            .input
            .as_ref()
            .is_some_and(|input| !input.is_array())
    {
        return false;
    }
    if from_step.input.as_ref().is_some_and(|input| {
        !bounded_value(input, 0, &mut 32_768)
            || serde_json::to_vec(input)
                .map(|bytes| bytes.len() > crate::terminal::MAX_SCHEDULE_EVENT_BYTES)
                .unwrap_or(true)
    }) {
        return false;
    }
    let mut ids = std::collections::BTreeSet::new();
    from_step.steps.iter().all(|step| {
        !step.id.is_empty()
            && step.id.len() <= 1024
            && step.id != from_step.step_id
            && ids.insert(step.id.as_str())
            && bounded_value(&step.data, 0, &mut 32_768)
            && serde_json::to_vec(&step.data)
                .map(|bytes| bytes.len() <= crate::MAX_STEP_OUTPUT)
                .unwrap_or(false)
    })
}

fn sha256_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}
struct SourceView<'a> {
    identity: &'a RunIdentity,
    internal_event_id: &'a str,
    function: &'a ScheduleFunction,
    event: ScheduleEvent,
    batch: Option<&'a ScheduleBatch>,
    received_at_ms: i64,
    scheduled_at_ms: i64,
    idempotency_event_id: Option<&'a str>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScheduleError {
    InvalidSource,
    InvalidWitness,
    InvalidEnvelope,
    InvalidTopology,
    Transport,
    Blocked,
}
impl std::fmt::Display for ScheduleError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for ScheduleError {}
fn invalid<T>(_: T) -> ScheduleError {
    ScheduleError::InvalidSource
}
fn sha(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
pub(crate) fn canonical_uuid(s: &str) -> bool {
    Uuid::parse_str(s).is_ok_and(|id| id.to_string() == s && !id.is_nil())
}
fn hex_id(s: &str, len: usize) -> bool {
    s.len() == len
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        && s.bytes().any(|b| b != b'0')
}
fn timestamp(ms: i64) -> bool {
    (1..=MAX_MS).contains(&ms)
}

// Valkey Lua 5.1 lua_number2str uses %.14g (new.lua calls tostring).
// Positive exact integers are the complete admitted timestamp domain. Round as
// f64 first, then choose %g's fixed/exponent form after rounding, including carry.
fn lua_timestamp(ms: i64) -> String {
    let scientific = format!("{:.13e}", ms as f64);
    let (mantissa, exponent) = scientific.split_once('e').unwrap();
    let exponent: usize = exponent.parse().unwrap();
    let digits = mantissa.replace('.', "");
    let digits = digits.trim_end_matches('0');
    if exponent >= 14 {
        let fraction = if digits.len() > 1 {
            format!(".{}", &digits[1..])
        } else {
            String::new()
        };
        format!("{}{fraction}e+{exponent:02}", &digits[..1])
    } else if exponent + 1 >= digits.len() {
        format!("{digits}{}", "0".repeat(exponent + 1 - digits.len()))
    } else {
        format!("{}.{}", &digits[..exponent + 1], &digits[exponent + 1..])
    }
}

// Go encoding/json's float64 number boundary and HTML string escaping. Source
// values are normalized here once; later effects use the persisted exact bytes.
fn go_json(value: &Value) -> Result<String, ScheduleError> {
    crate::go_json::go_json(value)
}
fn bounded_value(v: &Value, depth: usize, nodes: &mut usize) -> bool {
    if depth > 64 || *nodes == 0 {
        return false;
    }
    *nodes -= 1;
    match v {
        Value::Array(a) => a.iter().all(|v| bounded_value(v, depth + 1, nodes)),
        Value::Object(o) => o
            .iter()
            .all(|(k, v)| k.len() <= 65536 && bounded_value(v, depth + 1, nodes)),
        Value::String(s) => s.len() <= 65536,
        Value::Number(n) => n.as_f64().is_some_and(f64::is_finite),
        _ => true,
    }
}
impl ScheduleSourceV1 {
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ScheduleError> {
        if bytes.len() > 128 * 1024 {
            return Err(ScheduleError::InvalidSource);
        }
        let source: Self = serde_json::from_slice(bytes).map_err(invalid)?;
        source.validate()?;
        Ok(source)
    }
    pub fn to_bytes(&self) -> Result<Vec<u8>, ScheduleError> {
        self.validate()?;
        serde_json::to_vec(self).map_err(invalid)
    }
    fn validate(&self) -> Result<(), ScheduleError> {
        self.validate_mode(false)
    }
    pub(crate) fn validate_internal_batch(&self) -> Result<(), ScheduleError> {
        self.validate_mode(true)
    }
    fn validate_mode(&self, allow_deferred_events: bool) -> Result<(), ScheduleError> {
        if !bounded_value(&self.event.data, 0, &mut 32768)
            || !bounded_value(&self.event.user, 0, &mut 32768)
        {
            return Err(ScheduleError::InvalidSource);
        }
        if !self.function.is_admissible_direct() {
            return Err(ScheduleError::InvalidSource);
        }
        let event_size = serde_json::to_vec(&self.event).map_err(invalid)?.len();
        if self.v != 1
            || !self.identity.valid()
            || !canonical_uuid(&self.identity.function_id)
            || enqueue::ulid_time(&self.internal_event_id).is_none()
            || !timestamp(self.received_at_ms)
            || !timestamp(self.scheduled_at_ms)
            || !(MIN_EVENT_MS..=MAX_EVENT_MS).contains(&self.event.ts)
            || self.scheduled_at_ms
                < self
                    .received_at_ms
                    .max(self.event.ts)
                    .max(enqueue::ulid_time(&self.identity.run_id).unwrap_or(0))
            || self.event.id.is_empty()
            || self.event.name.is_empty()
            || !valid_schedule_event_name(&self.event.name, allow_deferred_events)
            || !self.event.data.is_object()
            || !self.event.user.is_object()
            || (self.event.data.get("_inngest").is_some()
                && self.event.name != INVOKE_EVENT_NAME
                && !(allow_deferred_events && self.event.name == "inngest/deferred.schedule"))
            || event_size > 65536
        {
            return Err(ScheduleError::InvalidSource);
        }
        if let Some(batch) = &self.batch {
            // The first event of the batch is `self.event`; a batch that timed
            // out with one event has no others.
            if enqueue::ulid_time(&batch.id).is_none() || batch.events.len() >= MAX_BATCH_EVENTS {
                return Err(ScheduleError::InvalidSource);
            }
            for extra in &batch.events {
                let e = &extra.event;
                if enqueue::ulid_time(&extra.internal_event_id).is_none()
                    || !bounded_value(&e.data, 0, &mut 32768)
                    || !bounded_value(&e.user, 0, &mut 32768)
                    || !(MIN_EVENT_MS..=MAX_EVENT_MS).contains(&e.ts)
                    || self.scheduled_at_ms < e.ts
                    || e.id.is_empty()
                    || e.name.is_empty()
                    || !valid_schedule_event_name(&e.name, allow_deferred_events)
                    || !e.data.is_object()
                    || !e.user.is_object()
                    || (e.data.get("_inngest").is_some()
                        && e.name != INVOKE_EVENT_NAME
                        && !(allow_deferred_events && e.name == "inngest/deferred.schedule"))
                    || serde_json::to_vec(e).map_err(invalid)?.len() > 65536
                {
                    return Err(ScheduleError::InvalidSource);
                }
            }
        }
        if let Some(constraints) = &self.constraints
            && (constraints.buckets.len() > 8
                || constraints.buckets.iter().any(|bucket| {
                    let mut parts = bucket.key.split(':');
                    let scope = parts.next().unwrap_or_default();
                    let entity = parts.next().unwrap_or_default();
                    let value = parts.next().unwrap_or_default();
                    let tenant_matches = match scope {
                        "p" => entity == self.identity.function_id && value.is_empty(),
                        "f" => entity == self.identity.function_id && !value.is_empty(),
                        "e" => entity == self.identity.env_id && !value.is_empty(),
                        "a" => entity == self.identity.account_id && !value.is_empty(),
                        _ => false,
                    } && parts.next().is_none();
                    !tenant_matches
                        || bucket.key.is_empty()
                        || bucket.key.len() > 1024
                        || bucket.hash.len() > 1024
                        || (scope != "p" && bucket.hash.is_empty())
                        || !(1..=i32::MAX as i64).contains(&bucket.limit)
                })
                || constraints.throttle.as_ref().is_some_and(|throttle| {
                    throttle.key.is_empty()
                        || throttle.key.len() > 1024
                        || throttle.key_expression_hash.len() > 1024
                        || !(1..=i32::MAX as i64).contains(&throttle.limit)
                        || !(0..=i32::MAX as i64).contains(&throttle.burst)
                        || !(0..=MAX_MS).contains(&throttle.period)
                }))
        {
            return Err(ScheduleError::InvalidSource);
        }
        // M4 admission is intentionally narrower than Go event validation.
        // Check the actual Go-escaped bulk and doubly escaped event map before
        // intake commits; a later preparation failure cannot undo that commit.
        let events = self.events()?;
        let ctx = self.context("0000000000000000", "00000000000000000000000000000000")?;
        let source_size = serde_json::to_vec(self).map_err(invalid)?.len();
        // StartConfig's other inputs are fixed or checked above: canonical
        // identity/ULIDs, version, positive scheduled time and bounded clocks.
        // Base36 XXH64 IDs are <=13 bytes, hence logical/job IDs are <=27/64.
        // Bound the canonical witness without creating a witness, IDs or clock.
        // Only source/events/ctx have unbounded source-dependent lengths. The
        // remaining schema fits 16KiB: 33 keys <=144 JSON bytes each, 33 types
        // <=9 each, queue item <=4096, other args <=1024, identifier <=1024,
        // small metadata <=1024, generated fields <=256, framing <=2048.
        // Fixed-length UUID/hex values need no escaping; integer clocks have at
        // most 16 digits over 1..=MAX_MS. Context span values have fixed widths.
        let witness_bound = source_size
            + serde_json::to_vec(&events).map_err(invalid)?.len()
            + serde_json::to_vec(&ctx).map_err(invalid)?.len()
            + 16 * 1024;
        let source_limit = if allow_deferred_events {
            crate::terminal::MAX_INTERNAL_SOURCE_BYTES
        } else {
            128 * 1024
        };
        let witness_limit = if allow_deferred_events {
            crate::terminal::MAX_INTERNAL_WITNESS_BYTES
        } else {
            MAX_WITNESS_BYTES
        };
        if events.len() > 262144
            || ctx.len() > 65536
            || source_size > source_limit
            || witness_bound > witness_limit
        {
            return Err(ScheduleError::InvalidSource);
        }
        Ok(())
    }
    fn context(&self, run_span: &str, trace: &str) -> Result<String, ScheduleError> {
        SourceView {
            identity: &self.identity,
            internal_event_id: &self.internal_event_id,
            function: &self.function,
            event: self.event.clone(),
            batch: self.batch.as_ref(),
            received_at_ms: self.received_at_ms,
            scheduled_at_ms: self.scheduled_at_ms,
            idempotency_event_id: None,
        }
        .context(run_span, trace)
    }
    fn events(&self) -> Result<String, ScheduleError> {
        // This view avoids recursively invoking source validation.
        SourceView {
            identity: &self.identity,
            internal_event_id: &self.internal_event_id,
            function: &self.function,
            event: self.event.clone(),
            batch: self.batch.as_ref(),
            received_at_ms: self.received_at_ms,
            scheduled_at_ms: self.scheduled_at_ms,
            idempotency_event_id: None,
        }
        .events()
    }
}

fn valid_schedule_event_name(name: &str, allow_deferred_events: bool) -> bool {
    !name.to_ascii_lowercase().starts_with("inngest/")
        || name == INVOKE_EVENT_NAME
        || name == CRON_EVENT_NAME
        || name == FUNCTION_FINISHED_EVENT_NAME
        || (allow_deferred_events && name == "inngest/deferred.schedule")
}
impl SourceView<'_> {
    fn internal_event_ids(&self) -> Vec<String> {
        source_internal_event_ids(self.internal_event_id, self.batch)
    }

    fn idempotency_key(&self) -> String {
        format!(
            "{}-{}",
            enqueue::hash_id(&self.identity.function_id),
            // Go: a batch's key is `<function>-<batch ID>`.
            enqueue::hash_id(self.idempotency_event_id.unwrap_or_else(|| {
                self.batch
                    .map_or(self.event.id.as_str(), |batch| batch.id.as_str())
            }))
        )
    }
    // Same encoder for admission and effects: Go event-map keys are escaped
    // first, then cjson encodes the map string inside ctx (including slashes).
    fn context(&self, run_span: &str, trace: &str) -> Result<String, ScheduleError> {
        let mut ids = serde_json::Map::new();
        ids.insert(self.event.id.clone(), Value::from(self.internal_event_id));
        for extra in self.batch.iter().flat_map(|b| &b.events) {
            ids.insert(
                extra.event.id.clone(),
                Value::from(extra.internal_event_id.as_str()),
            );
        }
        let evtmap = go_json(&Value::Object(ids))?;
        let cstr = |s: &str| Cj::string(s);
        Ok(Cj::object(vec![
            ("__debounce", Cj::Bool(false)),
            ("__evtmap", cstr(&evtmap)),
            ("__fnslug", cstr(&self.function.slug)),
            (
                "sys.trace",
                Cj::object(vec![
                    (
                        "ctx",
                        Cj::object(vec![
                            ("sid", cstr(run_span)),
                            ("traceparent", cstr(&format!("00-{trace}-{run_span}-01"))),
                        ]),
                    ),
                    ("ts", cstr("0001-01-01T00:00:00Z")),
                ]),
            ),
        ])
        .encode())
    }
    fn events(&self) -> Result<String, ScheduleError> {
        let mut encoded = vec![Self::event_json(&self.event)?];
        for extra in self.batch.iter().flat_map(|b| &b.events) {
            encoded.push(Self::event_json(&extra.event)?);
        }
        Ok(format!("[{}]", encoded.join(",")))
    }
    fn event_json(e: &ScheduleEvent) -> Result<String, ScheduleError> {
        let mut fields = vec![
            ("id", go_json(&Value::String(e.id.clone()))?),
            ("name", go_json(&Value::String(e.name.clone()))?),
            ("data", go_json(&e.data)?),
            ("ts", e.ts.to_string()),
        ];
        if let Some(v) = &e.v
            && !v.is_empty()
        {
            fields.push(("v", go_json(&Value::String(v.clone()))?));
        }
        if let Some(meta) = &e.meta {
            fields.push(("meta", go_json(meta)?));
        }
        // Go omitempty drops an empty user map.
        if e.user.as_object().is_some_and(|o| !o.is_empty()) {
            fields.push(("user", go_json(&e.user)?));
        }
        fields.sort_by_key(|(k, _)| *k);
        Ok(format!(
            "{{{}}}",
            fields
                .into_iter()
                .map(|(k, v)| format!("\"{k}\":{v}"))
                .collect::<Vec<_>>()
                .join(",")
        ))
    }
}

/// Internal IDs carried by a scheduled run, with the primary trigger first.
/// A batch may repeat the primary event ID in its event slice; queue metadata
/// records that ID once, matching Go's event-ID set for the run.
pub(crate) fn source_internal_event_ids(
    primary: &str,
    batch: Option<&ScheduleBatch>,
) -> Vec<String> {
    let mut ids = Vec::new();
    for id in std::iter::once(primary).chain(batch.into_iter().flat_map(|batch| {
        batch
            .events
            .iter()
            .map(|event| event.internal_event_id.as_str())
    })) {
        if !ids.iter().any(|existing| existing == id) {
            ids.push(id.to_owned());
        }
    }
    ids
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Generated {
    group: String,
    run_span: String,
    discovery_span: String,
    trace: String,
    prepared_at_ms: i64,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Witness<S = ScheduleSource> {
    v: u32,
    effect_format: u32,
    source: S,
    source_sha256: String,
    generated: Generated,
    idempotency_key: String,
    job_id: String,
    item_id: String,
    keys: Vec<String>,
    key_types: Vec<String>,
    events: String,
    metadata: BTreeMap<String, String>,
    queue_keys: Vec<String>,
    queue_key_types: Vec<String>,
    queue_args: Vec<String>,
    /// Added after effect format 1 was in use. Absence means an older witness
    /// whose queue item intentionally carried only the first trigger event ID.
    /// Presence opts into the complete batch event ID list without changing
    /// the schedule source wire or invalidating an older prepared witness.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    queue_event_ids: Option<Vec<String>>,
}
/// Generic validated PublicV1/InternalV2 witness holder. The legacy type name
/// and public-v1 wire remain compatible.
/// Only validated construction/load yields a prepared witness. Never regenerate
/// timestamps/IDs when retrying; persist these bytes, and load them verbatim.
pub struct PreparedScheduleV1 {
    bytes: Vec<u8>,
    digest: String,
    witness: Witness<ScheduleSource>,
}

/// Prepared witness loaded through the opt-in versioned source adapter.
///
/// This type exposes the regenerated read-only witness facts, but deliberately
/// does not implement the input type accepted by `ScheduleClient::apply`.
pub struct VersionedPreparedScheduleV1 {
    bytes: Vec<u8>,
    digest: String,
    witness: Witness<VersionedScheduleSource>,
}
impl PreparedScheduleV1 {
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }
    pub fn digest(&self) -> &str {
        &self.digest
    }
    pub fn source_digest(&self) -> &str {
        &self.witness.source_sha256
    }
    pub fn run_id(&self) -> &str {
        &self.witness.source.identity().run_id
    }
    pub fn item_id(&self) -> &str {
        &self.witness.item_id
    }
    pub fn keys(&self) -> &[String] {
        &self.witness.keys
    }
    pub fn metadata(&self) -> &BTreeMap<String, String> {
        &self.witness.metadata
    }
    pub fn events(&self) -> &str {
        &self.witness.events
    }
    pub fn queue_item(&self) -> &str {
        &self.witness.queue_args[0]
    }
    pub fn queue_keys(&self) -> &[String] {
        &self.witness.queue_keys
    }
    pub fn from_bytes(bytes: &[u8], expected_sha256: &str) -> Result<Self, ScheduleError> {
        if bytes.len() > crate::terminal::MAX_INTERNAL_WITNESS_BYTES
            || sha(bytes) != expected_sha256
        {
            return Err(ScheduleError::InvalidWitness);
        }
        let w: Witness<ScheduleSource> =
            serde_json::from_slice(bytes).map_err(|_| ScheduleError::InvalidWitness)?;
        let regenerated = build(&w.source, w.generated.clone(), w.queue_event_ids.is_some())
            .map_err(|_| ScheduleError::InvalidWitness)?;
        // This is validation, never replacement: retain the caller's stored bytes.
        if regenerated.bytes != bytes {
            return Err(ScheduleError::InvalidWitness);
        }
        Ok(Self {
            bytes: bytes.to_vec(),
            digest: expected_sha256.to_owned(),
            witness: w,
        })
    }

    /// Validate a witness with opt-in versioned inner provenance and retain
    /// its exact stored bytes. The returned adapter is read-only and cannot be
    /// passed to the production schedule client.
    pub fn from_bytes_versioned(
        bytes: &[u8],
        expected_sha256: &str,
    ) -> Result<VersionedPreparedScheduleV1, ScheduleError> {
        if bytes.len() > crate::terminal::MAX_INTERNAL_WITNESS_BYTES
            || sha(bytes) != expected_sha256
        {
            return Err(ScheduleError::InvalidWitness);
        }
        let witness: Witness<VersionedScheduleSource> =
            serde_json::from_slice(bytes).map_err(|_| ScheduleError::InvalidWitness)?;
        let regenerated = build(
            &witness.source,
            witness.generated.clone(),
            witness.queue_event_ids.is_some(),
        )
        .map_err(|_| ScheduleError::InvalidWitness)?;
        if regenerated.bytes != bytes {
            return Err(ScheduleError::InvalidWitness);
        }
        Ok(VersionedPreparedScheduleV1 {
            bytes: bytes.to_vec(),
            digest: expected_sha256.to_owned(),
            witness,
        })
    }
}

impl VersionedPreparedScheduleV1 {
    /// Full run identity from the exact versioned source bound into this witness.
    pub fn identity(&self) -> &RunIdentity {
        self.witness.source.identity()
    }
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }
    pub fn digest(&self) -> &str {
        &self.digest
    }
    pub fn source_digest(&self) -> &str {
        &self.witness.source_sha256
    }
    pub fn run_id(&self) -> &str {
        self.witness.source.run_id()
    }
    pub fn item_id(&self) -> &str {
        &self.witness.item_id
    }
    pub fn keys(&self) -> &[String] {
        &self.witness.keys
    }
    pub fn metadata(&self) -> &BTreeMap<String, String> {
        &self.witness.metadata
    }
    pub fn events(&self) -> &str {
        &self.witness.events
    }
    pub fn queue_item(&self) -> &str {
        &self.witness.queue_args[0]
    }
    pub fn queue_keys(&self) -> &[String] {
        &self.witness.queue_keys
    }
}
pub fn prepare(
    source: &ScheduleSourceV1,
    prepared_at_ms: i64,
) -> Result<PreparedScheduleV1, ScheduleError> {
    source.validate()?;
    if !timestamp(prepared_at_ms) || prepared_at_ms < source.received_at_ms {
        return Err(ScheduleError::InvalidSource);
    }
    prepare_source(&ScheduleSource::PublicV1(source.clone()), prepared_at_ms)
}
/// Prepare either validated DATA variant; SQL provenance remains service-owned.
pub fn prepare_source(
    source: &ScheduleSource,
    prepared_at_ms: i64,
) -> Result<PreparedScheduleV1, ScheduleError> {
    let trace = crate::trace::run_trace_id(&source.identity().run_id)
        .ok_or(ScheduleError::InvalidSource)?;
    let prepared = build(
        source,
        Generated {
            group: Uuid::new_v4().to_string(),
            run_span: Uuid::new_v4().simple().to_string()[..16].to_owned(),
            discovery_span: Uuid::new_v4().simple().to_string()[..16].to_owned(),
            trace,
            prepared_at_ms,
        },
        true,
    )?;
    Ok(PreparedScheduleV1 {
        bytes: prepared.bytes,
        digest: prepared.digest,
        witness: prepared.witness,
    })
}

/// Prepare a version-aware source for inactive witness inspection. The result
/// retains the exact source digest/run identity but has no production dispatch
/// method.
pub fn prepare_source_versioned(
    source: &VersionedScheduleSource,
    prepared_at_ms: i64,
) -> Result<VersionedPreparedScheduleV1, ScheduleError> {
    let trace = crate::trace::run_trace_id(source.run_id()).ok_or(ScheduleError::InvalidSource)?;
    let prepared = build(
        source,
        Generated {
            group: Uuid::new_v4().to_string(),
            run_span: Uuid::new_v4().simple().to_string()[..16].to_owned(),
            discovery_span: Uuid::new_v4().simple().to_string()[..16].to_owned(),
            trace,
            prepared_at_ms,
        },
        true,
    )?;
    Ok(VersionedPreparedScheduleV1 {
        bytes: prepared.bytes,
        digest: prepared.digest,
        witness: prepared.witness,
    })
}

trait BuildScheduleSource: Clone + Serialize {
    fn to_bytes(&self) -> Result<Vec<u8>, ScheduleError>;
    fn view(&self) -> Result<SourceView<'_>, ScheduleError>;
    fn original_run_id(&self) -> Option<&str>;
    fn rerun_from_step(&self) -> Option<&RerunFromStepV1>;
    fn witness_version(&self) -> u32;
    fn witness_limit(&self) -> usize;
}

impl BuildScheduleSource for ScheduleSource {
    fn to_bytes(&self) -> Result<Vec<u8>, ScheduleError> {
        ScheduleSource::to_bytes(self)
    }
    fn view(&self) -> Result<SourceView<'_>, ScheduleError> {
        ScheduleSource::view(self)
    }
    fn original_run_id(&self) -> Option<&str> {
        ScheduleSource::original_run_id(self)
    }
    fn rerun_from_step(&self) -> Option<&RerunFromStepV1> {
        ScheduleSource::rerun_from_step(self)
    }
    fn witness_version(&self) -> u32 {
        ScheduleSource::witness_version(self)
    }
    fn witness_limit(&self) -> usize {
        ScheduleSource::witness_limit(self)
    }
}

impl BuildScheduleSource for VersionedScheduleSource {
    fn to_bytes(&self) -> Result<Vec<u8>, ScheduleError> {
        VersionedScheduleSource::to_bytes(self)
    }
    fn view(&self) -> Result<SourceView<'_>, ScheduleError> {
        VersionedScheduleSource::view(self)
    }
    fn original_run_id(&self) -> Option<&str> {
        VersionedScheduleSource::original_run_id(self)
    }
    fn rerun_from_step(&self) -> Option<&RerunFromStepV1> {
        VersionedScheduleSource::rerun_from_step(self)
    }
    fn witness_version(&self) -> u32 {
        VersionedScheduleSource::witness_version(self)
    }
    fn witness_limit(&self) -> usize {
        VersionedScheduleSource::witness_limit(self)
    }
}

struct PreparedScheduleResult<S> {
    bytes: Vec<u8>,
    digest: String,
    witness: Witness<S>,
}
#[cfg(test)]
impl<S> PreparedScheduleResult<S> {
    fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }
    fn digest(&self) -> &str {
        &self.digest
    }
    fn queue_item(&self) -> &str {
        &self.witness.queue_args[0]
    }
}

fn build<S: BuildScheduleSource>(
    original: &S,
    g: Generated,
    include_batch_event_ids: bool,
) -> Result<PreparedScheduleResult<S>, ScheduleError> {
    let view = original.view()?;
    let source = &view;
    if !timestamp(g.prepared_at_ms)
        || g.prepared_at_ms < source.received_at_ms
        || !canonical_uuid(&g.group)
        || !hex_id(&g.run_span, 16)
        || !hex_id(&g.discovery_span, 16)
        || !hex_id(&g.trace, 32)
    {
        return Err(ScheduleError::InvalidSource);
    }
    let id = source.identity;
    let state = StateConfig {
        prefix: "estate".into(),
        layout: Layout::AlwaysShard,
        identity: id.clone(),
    };
    let state_keys = state.keys().map_err(invalid)?;
    let tag = format!("{{estate:{}}}", id.run_id);
    let mut keys = vec![
        format!("{tag}:native:run:{}", id.run_id),
        format!("{tag}:bulk-events:{}:{}", id.function_id, id.run_id),
    ];
    keys.extend(state_keys);
    // Detect every currently known Go run state/defer key, without scans.
    for suffix in [
        format!("events:{}:{}", id.function_id, id.run_id),
        format!("defers-meta:{}:{}", id.function_id, id.run_id),
        format!("defers-input:{}:{}", id.function_id, id.run_id),
        format!("defers-control-meta:{}:{}", id.function_id, id.run_id),
    ] {
        keys.push(format!("{tag}:{suffix}"));
    }
    let logical = source.idempotency_key();
    let job_id = format!("{}:{logical}", id.function_id);
    let event_ids = source.internal_event_ids();
    let queue_event_ids = if include_batch_event_ids {
        event_ids.clone()
    } else {
        event_ids.iter().take(1).cloned().collect()
    };
    let carrier = enqueue::encode(
        &serde_json::json!({"ctx":{"sid":g.discovery_span,"traceparent":format!("00-{}-{}-01",g.trace,g.discovery_span)},"ts":"0001-01-01T00:00:00Z"}),
    );
    let carrier = String::from_utf8(carrier).map_err(invalid)?;
    let queue = QueueConfig {
        prefix: "queue".into(),
        mode: QueueMode::Partition,
    };
    let rerun_from_step = original.rerun_from_step();
    let outgoing = rerun_from_step
        .and_then(|from_step| from_step.steps.last())
        .map_or("", |step| step.id.as_str());
    let generator_step = rerun_from_step.and_then(|from_step| match from_step.step_op.as_deref() {
        None | Some("Step") | Some("StepRun") => Some(from_step.step_id.as_str()),
        Some(_) => None,
    });
    let request = EnqueueRequest::start_with_clock(
        &StartConfig {
            queue: &queue,
            identity: id,
            event_id: source.internal_event_id,
            event_ids: &queue_event_ids,
            original_run_id: original.original_run_id(),
            effective_event_id: if include_batch_event_ids {
                source.idempotency_event_id.unwrap_or_else(|| {
                    source
                        .batch
                        .map_or(source.event.id.as_str(), |batch| batch.id.as_str())
                })
            } else {
                // Old prepared witnesses used the external first event ID for
                // both their queue identity and first-run idempotency hash.
                source.event.id.as_str()
            },
            function_version: source.function.version,
            group_id: &g.group,
            carrier: &carrier,
            scheduled_at_ms: source.scheduled_at_ms,
            max_attempts: 21,
            priority_factor: source.function.priority(),
            outgoing,
            generator_step,
        },
        &mut || Ok(Duration::from_millis(g.prepared_at_ms as u64)),
    )
    .map_err(invalid)?;
    let events = source.events()?;
    let cstr = |s: &str| Cj::string(s);
    let mut ident_fields = vec![
        ("runID", cstr(&id.run_id)),
        ("wID", cstr(&id.function_id)),
        ("wv", Cj::Integer(source.function.version.into())),
        ("evtID", cstr(source.internal_event_id)),
        (
            "eventIDs",
            Cj::Array(
                queue_event_ids
                    .iter()
                    .map(|event_id| cstr(event_id))
                    .collect(),
            ),
        ),
        ("key", cstr(&logical)),
        ("aID", cstr(&id.account_id)),
        ("wsID", cstr(&id.env_id)),
        ("appID", cstr(&id.app_id)),
    ];
    if let Some(original_run_id) = original.original_run_id() {
        ident_fields.push(("oRunID", cstr(original_run_id)));
    }
    ident_fields.push(("pf", Cj::Integer(source.function.priority())));
    let ident = Cj::object(ident_fields);
    let ctx = source.context(&g.run_span, &g.trace)?;
    let metadata: BTreeMap<String, String> = BTreeMap::from([
        ("id".into(), ident.encode()),
        ("status".into(), "5".into()),
        ("debugger".into(), "false".into()),
        ("runType".into(), "".into()),
        ("version".into(), "1".into()),
        ("rv".into(), "-1".into()),
        ("ctx".into(), ctx),
        ("die".into(), "false".into()),
        ("sid".into(), g.run_span.clone()),
        ("sat".into(), "0".into()),
        ("schat".into(), lua_timestamp(source.scheduled_at_ms)),
        ("hasAI".into(), "false".into()),
        ("state_size".into(), events.len().to_string()),
        ("event_size".into(), events.len().to_string()),
        ("step_count".into(), "0".into()),
        ("metadata_size".into(), "0".into()),
    ]);
    if events.len() > 262144
        || metadata.values().any(|v| v.len() > 65536)
        || request.args.iter().any(|v| v.len() > 262144)
    {
        return Err(ScheduleError::InvalidSource);
    }
    let w = Witness {
        v: original.witness_version(),
        effect_format: 1,
        source: original.clone(),
        source_sha256: sha(&original.to_bytes()?),
        generated: g,
        idempotency_key: logical,
        job_id,
        item_id: request.stored_id,
        keys,
        key_types: [
            "hash", "string", "hash", "hash", "list", "hash", "set", "list", "hash", "hash", "hash",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect(),
        events,
        metadata,
        queue_keys: request.keys,
        queue_key_types: [
            "hash", "hash", "zset", "zset", "zset", "string", "zset", "zset", "hash", "zset",
            "zset", "hash", "zset", "zset", "zset", "zset", "zset", "zset", "string", "string",
            "zset", "zset",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect(),
        queue_args: request
            .args
            .into_iter()
            .map(|v| String::from_utf8(v).map_err(invalid))
            .collect::<Result<_, _>>()?,
        queue_event_ids: include_batch_event_ids.then_some(event_ids),
    };
    let bytes = serde_json::to_vec(&w).map_err(invalid)?;
    if bytes.len() > original.witness_limit() {
        return Err(ScheduleError::InvalidSource);
    }
    Ok(PreparedScheduleResult {
        digest: sha(&bytes),
        bytes,
        witness: w,
    })
}

/// Attempt envelope may change after SQL takeover; witness bytes may never change.
#[derive(Clone)]
pub struct ClaimEnvelope {
    token: String,
    deadline_ms: i64,
}
impl ClaimEnvelope {
    pub fn new(token: String, deadline_ms: i64) -> Result<Self, ScheduleError> {
        if !canonical_uuid(&token) || !timestamp(deadline_ms) {
            return Err(ScheduleError::InvalidEnvelope);
        }
        Ok(Self { token, deadline_ms })
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScheduleOutcome {
    Applied,
    Already {
        phase: String,
    },
    Stale,
    Conflict,
    Foreign,
    DuplicateItem,
    Preflight,
    /// No claim of rollback or absence, including a server script error.
    Unknown {
        reason: UnknownReason,
    },
    /// Halt persisted by BlockingPolicy; offline inspection/repair required.
    InvariantHalt,
    Blocked,
    NotSent,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnknownReason {
    Transport,
    ScriptError,
    InvalidReply,
    InvariantMismatch,
    BlockingPolicy,
}
/// The service implements this using restart-persistent SQL. A check failure
/// refuses writes. A script error/invariant mismatch blocks BOTH the run and
/// shared queue. Never implement this as a process-local boolean in production.
/// On persistence failure the SQL owner must fail closed, including on restart;
/// dropping an apply future is also Unknown and must never mark an outbox done.
pub trait BlockingPolicy: Send {
    fn is_blocked(
        &mut self,
        run_key: &str,
        queue_key: &str,
    ) -> impl std::future::Future<Output = Result<bool, ScheduleError>> + Send;
    fn block(
        &mut self,
        run_key: &str,
        queue_key: &str,
        reason: UnknownReason,
    ) -> impl std::future::Future<Output = Result<(), ScheduleError>> + Send;
}
/// A standalone endpoint or a Sentinel master set. Cluster stays unsupported
/// because the schedule Lua operation spans multiple Redis slots.
/// Connect/auth and topology commands have bounded deadlines (2s / 1s).
#[derive(Clone)]
pub struct ScheduleStoreConfig {
    pub address: SocketAddr,
    pub username: Option<String>,
    pub password: String,
    /// Overrides the three fields above when set.
    pub uri: Option<RedisConnectionTarget>,
}
impl ScheduleStoreConfig {
    /// What to open: the URI topology, else the loopback address and login.
    pub fn connection_target(&self) -> redis::RedisResult<RedisConnectionTarget> {
        if let Some(target) = &self.uri {
            return Ok(target.clone());
        }
        let mut settings = redis::RedisConnectionInfo::default()
            .set_password(&self.password)
            .set_protocol(redis::ProtocolVersion::RESP2)
            .set_skip_set_lib_name();
        if let Some(username) = &self.username {
            settings = settings.set_username(username);
        }
        Ok(RedisConnectionTarget::Standalone(
            (self.address.ip().to_string(), self.address.port())
                .into_connection_info()?
                .set_redis_settings(settings),
        ))
    }
}
pub struct ScheduleClient {
    connection: Option<redis::aio::MultiplexedConnection>,
}
impl ScheduleClient {
    pub async fn connect(config: &ScheduleStoreConfig) -> Result<Self, ScheduleError> {
        if config.uri.is_none()
            && (!config.address.ip().is_loopback()
                || config.password.is_empty()
                || config.address.port() == 0)
        {
            return Err(ScheduleError::InvalidTopology);
        }
        let target = config
            .connection_target()
            .map_err(|_| ScheduleError::InvalidTopology)?;
        let mut connection = target
            .connect(Duration::from_secs(2), Duration::from_secs(1))
            .await
            .map_err(|_| ScheduleError::Transport)?;
        // Read-only topology admission precedes any EVAL. Unsupported/denied INFO
        // is a refusal, never a reason to guess standalone. Sentinel resolution
        // and the independent ROLE check both reject demoted/replica endpoints.
        if RedisConnectionTarget::verify_standalone_primary(&mut connection, Duration::from_secs(1))
            .await
            .is_err()
        {
            return Err(ScheduleError::InvalidTopology);
        }
        Ok(Self {
            connection: Some(connection),
        })
    }
    /// Transfer the sole authenticated, topology-verified connection to the
    /// native queue owner without cloning its driver or repeating admission.
    pub(crate) fn into_connection(mut self) -> Option<redis::aio::MultiplexedConnection> {
        self.connection.take()
    }

    pub async fn server_time_ms(&mut self) -> Result<i64, ScheduleError> {
        let result = tokio::time::timeout(
            Duration::from_secs(1),
            redis::cmd("TIME").query_async::<(i64, i64)>(
                self.connection.as_mut().ok_or(ScheduleError::Transport)?,
            ),
        )
        .await;
        let (secs, micros) = match result {
            Ok(Ok(value)) => value,
            _ => {
                self.connection.take();
                return Err(ScheduleError::Transport);
            }
        };
        secs.checked_mul(1000)
            .and_then(|v| v.checked_add(micros / 1000))
            .ok_or(ScheduleError::Transport)
    }
    /// Sends at most once. The SQL owner caps sequential sends at three per
    /// claim and tracks any prior Unknown before reconciling a later result.
    pub async fn apply(
        &mut self,
        w: &PreparedScheduleV1,
        envelope: &ClaimEnvelope,
        policy: &mut impl BlockingPolicy,
    ) -> ScheduleOutcome {
        self.apply_witness(
            &w.bytes,
            &w.digest,
            &w.witness.keys,
            &w.witness.queue_keys,
            envelope,
            policy,
        )
        .await
    }

    /// Inactive apply seam for a witness validated with the version-aware
    /// source codec. The service deliberately does not call this until its own
    /// source/provenance admission path is ready for these source versions.
    /// The exact stored witness bytes, digest, and key lists go to the same Lua
    /// operation as the legacy entry point.
    pub async fn apply_versioned(
        &mut self,
        w: &VersionedPreparedScheduleV1,
        envelope: &ClaimEnvelope,
        policy: &mut impl BlockingPolicy,
    ) -> ScheduleOutcome {
        self.apply_witness(
            &w.bytes,
            &w.digest,
            &w.witness.keys,
            &w.witness.queue_keys,
            envelope,
            policy,
        )
        .await
    }

    async fn apply_witness(
        &mut self,
        bytes: &[u8],
        digest: &str,
        keys: &[String],
        queue_keys: &[String],
        envelope: &ClaimEnvelope,
        policy: &mut impl BlockingPolicy,
    ) -> ScheduleOutcome {
        let run = &keys[0];
        let queue = &queue_keys[0];
        if !matches!(policy.is_blocked(run, queue).await, Ok(false)) {
            return ScheduleOutcome::Blocked;
        }
        let now = match self.server_time_ms().await {
            Ok(t) => t,
            Err(_) => return ScheduleOutcome::NotSent,
        };
        if envelope.deadline_ms - now < 2000 || envelope.deadline_ms - now > 30_000 {
            return ScheduleOutcome::NotSent;
        }
        let mut cmd = redis::cmd("EVAL");
        cmd.arg(SCHEDULE_LUA).arg(keys.len() + queue_keys.len());
        for k in keys.iter().chain(queue_keys) {
            cmd.arg(k);
        }
        cmd.arg(bytes)
            .arg(digest)
            .arg(&envelope.token)
            .arg(envelope.deadline_ms);
        // Move the sole connection into the send scope. Cancellation drops it
        // and aborts redis-rs' driver; a later caller must explicitly reconnect.
        // Dropping this future still means Unknown to the durable SQL owner.
        let mut connection = self
            .connection
            .take()
            .expect("TIME verified live connection");
        let reply = tokio::time::timeout(
            Duration::from_secs(1),
            cmd.query_async::<Vec<String>>(&mut connection),
        )
        .await;
        let reply = match reply {
            Ok(value) => value,
            Err(_) => {
                return ScheduleOutcome::Unknown {
                    reason: UnknownReason::Transport,
                };
            }
        };
        if reply.is_ok() {
            self.connection = Some(connection);
        }
        let outcome = match reply {
            Ok(r) => match r.first().map(String::as_str) {
                Some("APPLIED") if r.len() == 1 => ScheduleOutcome::Applied,
                Some("ALREADY")
                    if r.len() == 2
                        && matches!(
                            r[1].as_str(),
                            "scheduled" | "skipped" | "finalizing" | "finished" | "blocked"
                        ) =>
                {
                    ScheduleOutcome::Already {
                        phase: r[1].clone(),
                    }
                }
                Some("STALE") if r.len() == 1 => ScheduleOutcome::Stale,
                Some("CONFLICT") if r.len() == 1 => ScheduleOutcome::Conflict,
                Some("FOREIGN") if r.len() == 1 => ScheduleOutcome::Foreign,
                Some("DUPLICATE_ITEM") if r.len() == 1 => ScheduleOutcome::DuplicateItem,
                Some("PREFLIGHT") if r.len() == 1 => ScheduleOutcome::Preflight,
                Some("INVARIANT") if r.len() == 1 => ScheduleOutcome::InvariantHalt,
                _ => ScheduleOutcome::Unknown {
                    reason: UnknownReason::InvalidReply,
                },
            },
            Err(e) => ScheduleOutcome::Unknown {
                reason: if e.is_io_error() {
                    UnknownReason::Transport
                } else {
                    UnknownReason::ScriptError
                },
            },
        };
        let halt = match outcome {
            ScheduleOutcome::InvariantHalt => Some(UnknownReason::InvariantMismatch),
            ScheduleOutcome::Unknown {
                reason: reason @ (UnknownReason::ScriptError | UnknownReason::InvalidReply),
            } => Some(reason),
            _ => None,
        };
        if let Some(reason) = halt
            && policy.block(run, queue, reason).await.is_err()
        {
            return ScheduleOutcome::Unknown {
                reason: UnknownReason::BlockingPolicy,
            };
        }
        outcome
    }
}

#[cfg(test)]
mod batch_event_id_tests {
    use super::*;

    #[test]
    fn reserved_connect_uri_is_direct_only() {
        let function = |uri: &str| ScheduleFunction {
            version: 1,
            name: "connect function".into(),
            slug: "connect-function".into(),
            step_id: "step".into(),
            step_name: "step".into(),
            step_uri: uri.into(),
            retries: 1,
            priority_factor: None,
        };
        assert!(function("http://localhost:3000/serve").is_admissible());
        assert!(!function("ws://connect?fnId=connect-function").is_admissible());
        assert!(function("ws://connect?fnId=connect-function").is_admissible_direct());
        assert!(!function("ws://localhost:3000/serve").is_admissible_direct());
        assert!(!function("ws://user@connect/serve").is_admissible_direct());
        assert!(!function("wss://connect").is_admissible_direct());
    }

    #[test]
    fn new_batch_ids_are_complete_and_old_witnesses_remain_loadable() {
        let source = ScheduleSource::PublicV1(ScheduleSourceV1 {
            v: 1,
            identity: RunIdentity {
                run_id: "01HF7YAT000000000000000001".into(),
                function_id: "10000000-0000-4000-8000-000000000001".into(),
                account_id: "10000000-0000-4000-8000-000000000002".into(),
                env_id: "10000000-0000-4000-8000-000000000003".into(),
                app_id: "10000000-0000-4000-8000-000000000004".into(),
            },
            internal_event_id: "01HF7YAT000000000000000002".into(),
            function: ScheduleFunction {
                version: 1,
                name: "batch test".into(),
                slug: "batch-test".into(),
                step_id: "step".into(),
                step_name: "step".into(),
                step_uri: "http://localhost:3000/serve".into(),
                retries: 0,
                priority_factor: None,
            },
            event: ScheduleEvent {
                id: "event-first".into(),
                name: "test/schedule".into(),
                data: serde_json::json!({"n": 1}),
                ts: 1_700_000_000_000,
                v: None,
                user: serde_json::json!({}),
                meta: None,
            },
            constraints: None,
            received_at_ms: 1_700_000_000_000,
            scheduled_at_ms: 1_700_000_000_100,
            batch: Some(ScheduleBatch {
                id: "01HF7YAT000000000000000003".into(),
                events: vec![ScheduleBatchEvent {
                    internal_event_id: "01HF7YAT000000000000000004".into(),
                    event: ScheduleEvent {
                        id: "event-second".into(),
                        name: "test/schedule".into(),
                        data: serde_json::json!({"n": 2}),
                        ts: 1_700_000_000_000,
                        v: None,
                        user: serde_json::json!({}),
                        meta: None,
                    },
                }],
            }),
        });
        let generated = Generated {
            group: "20000000-0000-4000-8000-000000000001".into(),
            run_span: "0123456789abcdef".into(),
            discovery_span: "fedcba9876543210".into(),
            trace: "0123456789abcdef0123456789abcdef".into(),
            prepared_at_ms: 1_700_000_000_100,
        };

        let old = build(&source, generated.clone(), false).unwrap();
        assert!(old.witness.queue_event_ids.is_none());
        let old_item: serde_json::Value = serde_json::from_str(old.queue_item()).unwrap();
        assert_eq!(
            old_item["data"]["identifier"]["eventIDs"],
            serde_json::json!(["01HF7YAT000000000000000002"])
        );
        assert!(old_item["data"]["identifier"].get("oRunID").is_none());
        assert!(PreparedScheduleV1::from_bytes(old.as_bytes(), old.digest()).is_ok());

        let current = build(&source, generated, true).unwrap();
        let current_item: serde_json::Value = serde_json::from_str(current.queue_item()).unwrap();
        assert_eq!(
            current_item["data"]["identifier"]["eventIDs"],
            serde_json::json!(["01HF7YAT000000000000000002", "01HF7YAT000000000000000004"])
        );
        assert!(PreparedScheduleV1::from_bytes(current.as_bytes(), current.digest()).is_ok());

        let newly_prepared = prepare_source(&source, 1_700_000_000_200).unwrap();
        let newly_prepared_item: serde_json::Value =
            serde_json::from_str(newly_prepared.queue_item()).unwrap();
        let carrier: serde_json::Value = serde_json::from_str(
            newly_prepared_item["data"]["metadata"]["user-otel-ctx"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        let parts = carrier["ctx"]["traceparent"]
            .as_str()
            .unwrap()
            .split('-')
            .collect::<Vec<_>>();
        assert_eq!(
            parts[1],
            crate::trace::run_trace_id(&source.identity().run_id).unwrap()
        );
    }

    #[test]
    fn rerun_v3_binds_parent_chain_and_uses_new_run_id_for_queue_identity() {
        let parent = ScheduleSourceV1 {
            v: 1,
            identity: RunIdentity {
                run_id: "01HF7YAT000000000000000001".into(),
                function_id: "10000000-0000-4000-8000-000000000001".into(),
                account_id: "10000000-0000-4000-8000-000000000002".into(),
                env_id: "10000000-0000-4000-8000-000000000003".into(),
                app_id: "10000000-0000-4000-8000-000000000004".into(),
            },
            internal_event_id: "01HF7YAT000000000000000002".into(),
            function: ScheduleFunction {
                version: 1,
                name: "rerun test".into(),
                slug: "rerun-test".into(),
                step_id: "step".into(),
                step_name: "step".into(),
                step_uri: "http://localhost:3000/serve".into(),
                retries: 1,
                priority_factor: None,
            },
            event: ScheduleEvent {
                id: "event-original".into(),
                name: "test/rerun".into(),
                data: serde_json::json!({"value": 7}),
                ts: 1_700_000_000_000,
                v: None,
                user: serde_json::json!({}),
                meta: None,
            },
            constraints: None,
            received_at_ms: 1_700_000_000_000,
            scheduled_at_ms: 1_700_000_000_100,
            batch: None,
        };
        let parent_bytes = parent.to_bytes().unwrap();
        let rerun = ScheduleSource::RerunV3(Box::new(ScheduleSourceRerunV3 {
            v: 3,
            schedule: ScheduleSourceV1 {
                identity: RunIdentity {
                    run_id: "01HF7YAT000000000000000005".into(),
                    ..parent.identity.clone()
                },
                ..parent.clone()
            },
            rerun: RerunProvenanceV1 {
                source_run_id: parent.identity.run_id.clone(),
                original_run_id: parent.identity.run_id,
                parent_outbox_id: 47,
                parent_source_sha256: sha(&parent_bytes),
                parent_schedule_sha256: Some("f".repeat(64)),
            },
            from_step: None,
            debug_session_id: None,
            debug_run_id: None,
        }));
        let bytes = rerun.to_bytes().unwrap();
        assert!(
            serde_json::from_slice::<Value>(&bytes)
                .unwrap()
                .get("from_step")
                .is_none()
        );
        let decoded = ScheduleSource::from_bytes(&bytes).unwrap();
        assert_eq!(decoded.to_bytes().unwrap(), bytes);
        assert_eq!(decoded.witness_version(), 3);
        assert_eq!(decoded.debug_session_id(), None);
        assert_eq!(decoded.debug_run_id(), None);
        assert_eq!(
            decoded.original_run_id(),
            Some("01HF7YAT000000000000000001")
        );
        assert_eq!(
            decoded.effective_event_id().unwrap(),
            "01HF7YAT000000000000000005"
        );

        let ScheduleSource::RerunV3(mut debug_rerun) = decoded.clone() else {
            panic!("expected rerun source");
        };
        debug_rerun.debug_session_id = Some("01HF7YAT000000000000000006".into());
        debug_rerun.debug_run_id = Some("01HF7YAT000000000000000007".into());
        let debug_source = ScheduleSource::RerunV3(debug_rerun);
        let debug_bytes = debug_source.to_bytes().unwrap();
        let debug_decoded = ScheduleSource::from_bytes(&debug_bytes).unwrap();
        assert_eq!(
            debug_decoded.debug_session_id(),
            Some("01HF7YAT000000000000000006")
        );
        assert_eq!(
            debug_decoded.debug_run_id(),
            Some("01HF7YAT000000000000000007")
        );
        assert_eq!(debug_decoded.to_bytes().unwrap(), debug_bytes);

        let prepared = prepare_source(&decoded, 1_700_000_000_200).unwrap();
        let item: serde_json::Value = serde_json::from_str(prepared.queue_item()).unwrap();
        assert_eq!(
            item["data"]["identifier"]["oRunID"],
            "01HF7YAT000000000000000001"
        );
        assert!(item["data"]["identifier"].get("key").is_none());
        let run_identifier: serde_json::Value =
            serde_json::from_str(&prepared.metadata()["id"]).unwrap();
        assert_eq!(
            run_identifier["key"],
            format!(
                "{}-{}",
                enqueue::hash_id(&parent.identity.function_id),
                enqueue::hash_id("01HF7YAT000000000000000005")
            )
        );
        assert_eq!(prepared.witness.v, 3);
        assert!(PreparedScheduleV1::from_bytes(prepared.as_bytes(), prepared.digest()).is_ok());

        let ScheduleSource::RerunV3(mut from_step) = decoded else {
            panic!("expected rerun source");
        };
        from_step.from_step = Some(RerunFromStepV1 {
            step_id: "target-step".into(),
            step_op: Some("StepRun".into()),
            steps: vec![RerunMemoizedStepV1 {
                id: "prior-step".into(),
                data: serde_json::json!({"data":{"value":1}}),
            }],
            input: Some(serde_json::json!([{"override":true}])),
        });
        let from_step = ScheduleSource::RerunV3(from_step);
        let prepared = prepare_source(&from_step, 1_700_000_000_200).unwrap();
        let item: Value = serde_json::from_str(prepared.queue_item()).unwrap();
        assert_eq!(item["data"]["payload"]["edge"]["incoming"], "$trigger");
        assert_eq!(item["data"]["payload"]["edge"]["outgoing"], "prior-step");
        assert_eq!(item["data"]["payload"]["edge"]["gen"], "target-step");
        assert_eq!(
            ScheduleSource::from_bytes(from_step.to_bytes().unwrap().as_slice())
                .unwrap()
                .rerun_from_step()
                .unwrap()
                .step_id,
            "target-step"
        );
    }

    #[test]
    fn rerun_v3_rejects_malformed_or_ambiguous_provenance() {
        let parent = ScheduleSourceV1 {
            v: 1,
            identity: RunIdentity {
                run_id: "01HF7YAT000000000000000001".into(),
                function_id: "10000000-0000-4000-8000-000000000001".into(),
                account_id: "10000000-0000-4000-8000-000000000002".into(),
                env_id: "10000000-0000-4000-8000-000000000003".into(),
                app_id: "10000000-0000-4000-8000-000000000004".into(),
            },
            internal_event_id: "01HF7YAT000000000000000002".into(),
            function: ScheduleFunction {
                version: 1,
                name: "rerun test".into(),
                slug: "rerun-test".into(),
                step_id: "step".into(),
                step_name: "step".into(),
                step_uri: "http://localhost:3000/serve".into(),
                retries: 1,
                priority_factor: None,
            },
            event: ScheduleEvent {
                id: "event-original".into(),
                name: "test/rerun".into(),
                data: serde_json::json!({"value": 7}),
                ts: 1_700_000_000_000,
                v: None,
                user: serde_json::json!({}),
                meta: None,
            },
            constraints: None,
            received_at_ms: 1_700_000_000_000,
            scheduled_at_ms: 1_700_000_000_100,
            batch: None,
        };
        let valid = ScheduleSourceRerunV3 {
            v: 3,
            schedule: ScheduleSourceV1 {
                identity: RunIdentity {
                    run_id: "01HF7YAT000000000000000005".into(),
                    ..parent.identity.clone()
                },
                ..parent.clone()
            },
            rerun: RerunProvenanceV1 {
                source_run_id: parent.identity.run_id.clone(),
                original_run_id: parent.identity.run_id,
                parent_outbox_id: 47,
                parent_source_sha256: "a".repeat(64),
                parent_schedule_sha256: None,
            },
            from_step: None,
            debug_session_id: None,
            debug_run_id: None,
        };
        let mut same_run = valid.clone();
        same_run.schedule.identity.run_id = same_run.rerun.source_run_id.clone();
        assert_eq!(same_run.to_bytes(), Err(ScheduleError::InvalidSource));

        let mut bad_digest = valid.clone();
        bad_digest.rerun.parent_source_sha256 = "z".repeat(64);
        assert_eq!(bad_digest.to_bytes(), Err(ScheduleError::InvalidSource));

        let mut malformed_debug_id = valid.clone();
        malformed_debug_id.debug_session_id = Some("not-a-ulid".into());
        assert_eq!(
            malformed_debug_id.to_bytes(),
            Err(ScheduleError::InvalidSource)
        );

        let mut batch = valid.clone();
        batch.schedule.batch = Some(ScheduleBatch {
            id: "01HF7YAT000000000000000003".into(),
            events: Vec::new(),
        });
        assert_eq!(batch.to_bytes(), Err(ScheduleError::InvalidSource));
    }
}

#[cfg(test)]
mod versioned_schedule_witness_tests {
    use super::*;

    #[test]
    fn fixed_generated_public_v1_has_identical_legacy_and_versioned_witnesses() {
        let source_bytes = serde_json::to_vec(&serde_json::json!({
            "v": 1,
            "identity": {
                "runId": "01HF7YAT000000000000000001",
                "functionId": "00000000-0000-0000-0000-000000000001",
                "accountId": "00000000-0000-4000-a000-000000000000",
                "envId": "00000000-0000-4000-b000-000000000000",
                "appId": "00000000-0000-4000-c000-000000000000"
            },
            "internal_event_id": "01HF7YAT000000000000000002",
            "function": {
                "version": 1,
                "name": "fixed generated witness",
                "slug": "fixed-generated-witness",
                "step_id": "step",
                "step_name": "step",
                "step_uri": "http://127.0.0.1:9999/step",
                "retries": 3
            },
            "event": {
                "id": "external-fixed",
                "name": "test/fixed-generated",
                "data": {"value": 1},
                "ts": 1700000000000_i64,
                "user": {}
            },
            "received_at_ms": 1700000000000_i64,
            "scheduled_at_ms": 1700000000000_i64
        }))
        .unwrap();
        let public = ScheduleSourceV1::from_bytes(&source_bytes).unwrap();
        let source_bytes = public.to_bytes().unwrap();
        let legacy = ScheduleSource::from_bytes(&source_bytes).unwrap();
        let versioned = VersionedScheduleSource::from_bytes(&source_bytes).unwrap();
        let generated = Generated {
            group: "00000000-0000-4000-d000-000000000001".into(),
            run_span: "1000000000000001".into(),
            discovery_span: "1000000000000002".into(),
            trace: "10000000000000000000000000000001".into(),
            prepared_at_ms: 1_700_000_000_100,
        };

        let legacy = build(&legacy, generated.clone(), true).unwrap();
        let versioned = build(&versioned, generated, true).unwrap();

        assert_eq!(legacy.as_bytes(), versioned.as_bytes());
        assert_eq!(legacy.digest(), versioned.digest());
        assert_eq!(legacy.digest(), sha(legacy.as_bytes()));
    }
}
