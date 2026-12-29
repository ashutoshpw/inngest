//! Inactive Package C DATA codecs. No I/O, SQL, time/ID generation or send authority.
//! A future private service adapter must consume sealed SDK/native facts.
mod compact_projection;
mod error_data;
mod payload_view;
mod projection;
mod provenance_codec;
use crate::{
    RunIdentity,
    operation::{self, OperationKind, SourceAuthority, SourceFacts, StorageEnvelopeV1},
    schedule::{ScheduleEvent, ScheduleFunction, ScheduleSourceV1},
};
pub use compact_projection::{
    CompactDeferredEventV2, CompactGeneratedEventV2, CompactGeneratedRefV2, CompactLifecycleKindV2,
    CompactProjectionV2, MAX_COMPACT_FINALIZE_EVENTS, MAX_COMPACT_INPUT_BYTES,
};
pub use error_data::{
    ErrorDataError, GoDriverOutputDataV1, GoErrorFieldDataV1, StandardErrorFieldsV1,
    TerminalErrorDataV1, TerminalErrorEncodingV1, UserErrorFieldsV1,
    history_result_output_from_driver_data, standard_error_from_driver_data,
};
pub use payload_view::{TerminalGeneratedEventView, TerminalPayloadView};
pub use projection::{
    GeneratedEventV1, PinnedEventIdentityV1, ProjectionEventV1, ProjectionInputV1,
    ProjectionMetaV1, TerminalProjection, project, project_with_error_data,
};
pub use provenance_codec::{
    InternalBatchMemberVersioned, InternalScheduleBatchVersionedV4, InternalSourceVersionedV2,
    MAX_COMPACT_PARENT_GENERATED_EVENTS, TerminalProvenanceV2, TerminalProvenanceWire,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use ulid::Ulid;
use uuid::Uuid;

pub const MAX_FINISH_BYTES: usize = crate::MAX_STEP_OUTPUT;
/// A 4 MiB Go step output can expand to six bytes per byte when Go's JSON
/// encoder escapes HTML-sensitive characters, plus the surrounding event.
pub const MAX_EVENT_BYTES: usize = 32 * 1024 * 1024;
/// Input-event admission keeps its existing bound; it is separate from events
/// generated while finalizing a run, which can carry a full Go step output.
pub const MAX_SCHEDULE_EVENT_BYTES: usize = 256 * 1024;
/// Terminal records can contain both finished and failed events, each with a
/// worst-case HTML-escaped 4 MiB output, plus the raw output and envelope.
pub const MAX_TERMINAL_BYTES: usize = 80 * 1024 * 1024;
// Go accepts SDK bodies up to 8 MiB. A valid JSON response can at most double
// when copied into raw_output as a JSON string (quotes and backslashes escape).
pub const MAX_TERMINAL_HISTORY_RESULT_BYTES: usize = 16 * 1024 * 1024;
pub const MAX_INTERNAL_SOURCE_BYTES: usize = 1024 * 1024;
pub const MAX_INTERNAL_WITNESS_BYTES: usize = 2 * 1024 * 1024;
pub const MAX_SDK_REQUEST_BYTES: usize = 1024 * 1024;
/// A terminal may publish at most two SDK lifecycle events and Go permits up
/// to twenty deferred schedule events per run.
pub const MAX_TERMINAL_GENERATED_EVENTS: usize = 2 + crate::run_state::MAX_DEFERS_PER_RUN;
const MAX_EXACT: i64 = (1_i64 << 53) - 1;
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TerminalError {
    ErrorData(ErrorDataError),
    InvalidData,
    InvalidSource,
    InvalidIdentity,
    NonCanonical,
    DigestMismatch,
    UnsupportedRepresentation,
    DeliveryBlocked,
    FinishOversize,
    EventOversize,
    PayloadOversize,
    OperationOversize,
}
impl std::fmt::Display for TerminalError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "terminal data: {self:?}")
    }
}
impl std::error::Error for TerminalError {}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TerminalStatus {
    Completed,
    Failed,
    /// Go enums.StepStatusCancelled: executor.Cancel finalizes with
    /// FinalizeOptional.Cancel and an empty driver response.
    Cancelled,
}
impl TerminalStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "Completed",
            Self::Failed => "Failed",
            Self::Cancelled => "Cancelled",
        }
    }
    pub fn native_status(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }
    /// The second lifecycle event finalizeEvents sends after
    /// `inngest/function.finished`, with the run ID as its event ID.
    pub fn lifecycle_event(self) -> Option<&'static str> {
        match self {
            Self::Completed => None,
            Self::Failed => Some("inngest/function.failed"),
            Self::Cancelled => Some("inngest/function.cancelled"),
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "representation", content = "value", deny_unknown_fields)]
pub enum TerminalOutputV1 {
    Absent,
    Empty,
    Object(String),
    RawJson(String),
    Text(String),
}
#[derive(Clone, Debug)]
pub struct TerminalInputV1 {
    pub status: TerminalStatus,
    pub finished_at_ms: i64,
    pub finished_at: String,
    pub output: TerminalOutputV1,
    pub error_json: Option<String>,
    pub pinned_ids: Vec<PinnedEventIdentityV1>,
    pub attempt: i64,
    pub group_id: Option<String>,
    pub history_result: Option<TerminalHistoryResultV1>,
}

/// The externally visible history output and the exact raw SDK output value.
/// This optional terminal fact is omitted from legacy payloads to preserve
/// their bytes and digest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TerminalHistoryResultV1 {
    pub output: String,
    pub raw_output: serde_json::Value,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TerminalPayloadV1 {
    pub v: u32,
    pub source: SourceFacts,
    pub metadata_identifier: String,
    pub status: TerminalStatus,
    pub completed_step_count: u32,
    pub finished_at_ms: i64,
    pub finished_at: String,
    pub output: TerminalOutputV1,
    pub error_json: Option<String>,
    pub finish_output: String,
    pub generated_events: Vec<GeneratedEventV1>,
    /// Generated by durable defers after the SDK's finished/failed events.
    /// Kept separate so the original pinned SDK projection remains bounded
    /// and exactly reconstructible from `pinned_ids`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deferred_events: Vec<GeneratedEventV1>,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub attempt: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_result: Option<TerminalHistoryResultV1>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_encoding: Option<TerminalErrorEncodingV1>,
}

impl TerminalPayloadV1 {
    pub fn all_generated_events(&self) -> impl Iterator<Item = &GeneratedEventV1> {
        self.generated_events.iter().chain(&self.deferred_events)
    }
}

fn is_zero_i64(value: &i64) -> bool {
    *value == 0
}
/// A fixed, validated data binding. It proves neither retained witness nor ownership.
#[derive(Clone)]
pub struct TerminalBinding {
    facts: SourceFacts,
    metadata_identifier: String,
    identity: RunIdentity,
    event: ProjectionEventV1,
    slug: String,
    scheduled_at_ms: i64,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Identifier {
    #[serde(rename = "runID")]
    run_id: String,
    #[serde(rename = "wID")]
    function_id: String,
    wv: u32,
    #[serde(rename = "evtID")]
    event_id: String,
    #[serde(rename = "eventIDs")]
    event_ids: Vec<String>,
    key: String,
    #[serde(rename = "aID")]
    account_id: String,
    #[serde(rename = "wsID")]
    env_id: String,
    #[serde(rename = "appID")]
    app_id: String,
    #[serde(rename = "oRunID", default)]
    original_run_id: Option<String>,
    pf: i64,
}
impl TerminalBinding {
    pub fn from_data(
        facts: SourceFacts,
        metadata_identifier: String,
    ) -> Result<Self, TerminalError> {
        if !matches!(facts.authority,SourceAuthority::Schedule{outbox_id} if (1..=MAX_EXACT).contains(&outbox_id))
            || facts.source_payload.len() > MAX_INTERNAL_SOURCE_BYTES
            || operation::digest(facts.source_payload.as_bytes()) != facts.source_sha256
            || !hex_sha(&facts.schedule_sha256)
            || metadata_identifier.len() > 4096
        {
            return Err(TerminalError::InvalidSource);
        }
        let v: Value = serde_json::from_str(&facts.source_payload)
            .map_err(|_| TerminalError::InvalidSource)?;
        let (
            identity,
            internal,
            function,
            event,
            scheduled_at_ms,
            expected_event_ids,
            original_run_id,
            effective_event_id,
        ) = match v.get("v").and_then(Value::as_u64) {
            Some(1) => {
                let s = ScheduleSourceV1::from_bytes(facts.source_payload.as_bytes())
                    .map_err(|_| TerminalError::InvalidSource)?;
                if s.to_bytes().map_err(|_| TerminalError::InvalidSource)?
                    != facts.source_payload.as_bytes()
                {
                    return Err(TerminalError::NonCanonical);
                }
                let e = ProjectionEventV1::from_json(
                    &serde_json::to_string(&s.event).map_err(|_| TerminalError::InvalidSource)?,
                )?;
                (
                    s.identity,
                    s.internal_event_id.clone(),
                    s.function,
                    e,
                    s.scheduled_at_ms,
                    crate::schedule::source_internal_event_ids(
                        &s.internal_event_id,
                        s.batch.as_ref(),
                    ),
                    None,
                    s.batch
                        .as_ref()
                        .map_or_else(|| s.event.id.clone(), |batch| batch.id.clone()),
                )
            }
            Some(2) => {
                let s = InternalSourceV2::from_bytes(
                    facts.source_payload.as_bytes(),
                    &facts.source_sha256,
                )?;
                let e = ProjectionEventV1::from_json(&s.event_json)?;
                let effective_event_id = e.id.clone();
                (
                    s.identity,
                    s.internal_event_id.clone(),
                    s.function,
                    e,
                    s.scheduled_at_ms,
                    vec![s.internal_event_id.clone()],
                    None,
                    effective_event_id,
                )
            }
            Some(3) => {
                let s = crate::schedule::ScheduleSourceRerunV3::from_bytes(
                    facts.source_payload.as_bytes(),
                )
                .map_err(|_| TerminalError::InvalidSource)?;
                let schedule = s.schedule;
                let e = ProjectionEventV1::from_json(
                    &serde_json::to_string(&schedule.event)
                        .map_err(|_| TerminalError::InvalidSource)?,
                )?;
                let effective_event_id = schedule.identity.run_id.clone();
                (
                    schedule.identity,
                    schedule.internal_event_id.clone(),
                    schedule.function,
                    e,
                    schedule.scheduled_at_ms,
                    vec![schedule.internal_event_id],
                    Some(s.rerun.original_run_id),
                    effective_event_id,
                )
            }
            Some(4) => {
                let source = InternalScheduleBatchV4::from_bytes(
                    facts.source_payload.as_bytes(),
                    &facts.source_sha256,
                )?;
                let schedule = source.schedule;
                let batch = schedule
                    .batch
                    .as_ref()
                    .ok_or(TerminalError::InvalidSource)?;
                let event = ProjectionEventV1::from_json(
                    &serde_json::to_string(&schedule.event)
                        .map_err(|_| TerminalError::InvalidSource)?,
                )?;
                let effective_event_id = batch.id.clone();
                (
                    schedule.identity,
                    schedule.internal_event_id.clone(),
                    schedule.function,
                    event,
                    schedule.scheduled_at_ms,
                    crate::schedule::source_internal_event_ids(
                        &schedule.internal_event_id,
                        schedule.batch.as_ref(),
                    ),
                    None,
                    effective_event_id,
                )
            }
            _ => return Err(TerminalError::InvalidSource),
        };
        if operation::run_bytes(&identity.run_id) != Some(facts.run_id) {
            return Err(TerminalError::InvalidSource);
        }
        let id = serde_json::from_str::<Identifier>(&metadata_identifier)
            .map_err(|_| TerminalError::InvalidIdentity)?;
        let legacy_single_event_ids = vec![internal.clone()];
        if id.run_id != identity.run_id
            || id.function_id != identity.function_id
            || id.wv != function.version
            || id.event_id != internal
            // Older V1 batch witnesses omit `queue_event_ids` and retain only
            // the first trigger ID. New witnesses bind the complete source
            // vector. Both forms are exact; partial/reordered vectors fail.
            || (id.event_ids != expected_event_ids && id.event_ids != legacy_single_event_ids)
            || id.account_id != identity.account_id
            || id.env_id != identity.env_id
            || id.app_id != identity.app_id
            || id.original_run_id != original_run_id
            || id.pf != function.priority()
            || id.key
                != format!(
                    "{}-{}",
                    crate::enqueue::hash_id(&identity.function_id),
                    crate::enqueue::hash_id(&effective_event_id)
                )
        {
            return Err(TerminalError::InvalidIdentity);
        }
        Ok(Self {
            facts,
            metadata_identifier,
            identity,
            event,
            slug: function.slug,
            scheduled_at_ms,
        })
    }
}
#[derive(Debug, Clone)]
pub struct TerminalPayload {
    payload: TerminalPayloadV1,
    bytes: Vec<u8>,
    sha256: String,
}
impl TerminalPayload {
    pub fn new(binding: &TerminalBinding, input: TerminalInputV1) -> Result<Self, TerminalError> {
        Self::assemble(binding, input, None)
    }
    pub fn new_with_error_data(
        binding: &TerminalBinding,
        input: TerminalInputV1,
        error: &TerminalErrorDataV1,
    ) -> Result<Self, TerminalError> {
        if input.error_json.is_some() {
            return Err(TerminalError::InvalidData);
        }
        error_data::binding_preflight(binding, &input.output)?;
        Self::assemble(binding, input, Some(error))
    }
    /// Add durable defer events after the SDK-generated terminal lifecycle
    /// events. The deferred events are part of the terminal digest and replay
    /// record; callers must have loaded them from fenced run state.
    pub fn new_with_deferred_events(
        binding: &TerminalBinding,
        input: TerminalInputV1,
        deferred_events: Vec<GeneratedEventV1>,
    ) -> Result<Self, TerminalError> {
        Self::new(binding, input)?.with_deferred_events(deferred_events)
    }
    pub fn new_with_error_data_and_deferred_events(
        binding: &TerminalBinding,
        input: TerminalInputV1,
        error: &TerminalErrorDataV1,
        deferred_events: Vec<GeneratedEventV1>,
    ) -> Result<Self, TerminalError> {
        Self::new_with_error_data(binding, input, error)?.with_deferred_events(deferred_events)
    }
    fn with_deferred_events(
        mut self,
        deferred_events: Vec<GeneratedEventV1>,
    ) -> Result<Self, TerminalError> {
        if self
            .payload
            .generated_events
            .len()
            .saturating_add(deferred_events.len())
            > MAX_TERMINAL_GENERATED_EVENTS
            || deferred_events.len() > crate::run_state::MAX_DEFERS_PER_RUN
        {
            return Err(TerminalError::InvalidIdentity);
        }
        let parent_run_id = Ulid::from_bytes(self.payload.source.run_id);
        let mut internal_ids = self
            .payload
            .generated_events
            .iter()
            .map(|event| event.internal_id.clone())
            .collect::<std::collections::BTreeSet<_>>();
        let mut external_ids = self
            .payload
            .generated_events
            .iter()
            .map(|event| event.external_id.clone())
            .collect::<std::collections::BTreeSet<_>>();
        let parent_run_text = parent_run_id.to_string();
        for (offset, event) in deferred_events.iter().enumerate() {
            let expected_index = self.payload.generated_events.len() + offset;
            let external_id = Ulid::from_string(&event.external_id)
                .map_err(|_| TerminalError::InvalidIdentity)?;
            let internal_id = Ulid::from_string(&event.internal_id)
                .map_err(|_| TerminalError::InvalidIdentity)?;
            if usize::from(event.generated_index) != expected_index
                || external_id.to_string() != event.external_id
                || internal_id.to_string() != event.internal_id
                || event.external_id == parent_run_text
                || event.internal_id == parent_run_text
                || !internal_ids.insert(event.internal_id.clone())
                || !external_ids.insert(event.external_id.clone())
                || event.publication_json.len() > MAX_EVENT_BYTES
                || event.delivery_event_json.len() > MAX_EVENT_BYTES
                || event.sql_data_json.len() > MAX_EVENT_BYTES
                || event.sql_user_json.len() > MAX_EVENT_BYTES
            {
                return Err(TerminalError::InvalidIdentity);
            }
            let delivery = ProjectionEventV1::from_json(&event.delivery_event_json)?;
            if delivery.id != event.external_id
                || delivery.name != "inngest/deferred.schedule"
                || delivery.user.is_some()
            {
                return Err(TerminalError::InvalidData);
            }
            let publication: Value = serde_json::from_str(&event.publication_json)
                .map_err(|_| TerminalError::InvalidData)?;
            let publication_event = publication
                .get("event")
                .cloned()
                .ok_or(TerminalError::InvalidData)?;
            let publication_event = ProjectionEventV1::from_json(
                &serde_json::to_string(&publication_event)
                    .map_err(|_| TerminalError::InvalidData)?,
            )?;
            let expected_publication = format!(
                "{{\"internal_id\":{},\"account_id\":\"00000000-0000-0000-0000-000000000000\",\"workspace_id\":\"00000000-0000-0000-0000-000000000000\",\"event\":{}}}",
                projection::encode(&json!(event.internal_id))?,
                event.delivery_event_json
            );
            if publication.get("internal_id").and_then(Value::as_str)
                != Some(event.internal_id.as_str())
                || event.publication_json != expected_publication
                || publication_event.id != delivery.id
                || publication_event.name != delivery.name
                || publication_event.ts != delivery.ts
                || publication_event.data != delivery.data
                || publication_event.user != delivery.user
                || publication_event.meta != delivery.meta
                || publication_event.v != delivery.v
                || serde_json::from_str::<Value>(&event.sql_data_json)
                    .map_err(|_| TerminalError::InvalidData)?
                    != delivery.data.unwrap_or_else(|| json!({}))
                || serde_json::from_str::<Value>(&event.sql_user_json)
                    .map_err(|_| TerminalError::InvalidData)?
                    != Value::Null
            {
                return Err(TerminalError::InvalidData);
            }
        }
        self.payload.deferred_events = deferred_events;
        self.bytes = serde_json::to_vec(&self.payload).map_err(|_| TerminalError::InvalidData)?;
        if self.bytes.len() > MAX_TERMINAL_BYTES {
            return Err(TerminalError::PayloadOversize);
        }
        self.sha256 = operation::digest(&self.bytes);
        Ok(self)
    }
    fn assemble(
        binding: &TerminalBinding,
        input: TerminalInputV1,
        error: Option<&TerminalErrorDataV1>,
    ) -> Result<Self, TerminalError> {
        if input.finished_at_ms < binding.scheduled_at_ms
            || !utc_matches(&input.finished_at, input.finished_at_ms)
            || input.attempt < 0
            || input.group_id.as_deref().is_some_and(|group_id| {
                Uuid::parse_str(group_id).map_or(true, |parsed| parsed.to_string() != group_id)
            })
        {
            return Err(TerminalError::InvalidData);
        }
        if input.history_result.as_ref().is_some_and(|result| {
            input.status != TerminalStatus::Completed
                || serde_json::to_vec(result).map_or(true, |bytes| {
                    bytes.len() > MAX_TERMINAL_HISTORY_RESULT_BYTES
                })
        }) {
            return Err(TerminalError::InvalidData);
        }
        let projection_input = ProjectionInputV1 {
            event: binding.event.clone(),
            function_slug: binding.slug.clone(),
            parent_run_id: binding.identity.run_id.clone(),
            status: input.status,
            finished_at_ms: input.finished_at_ms,
            output: input.output.clone(),
            error_json: input.error_json.clone(),
            pinned_ids: input.pinned_ids,
        };
        let projected = match error {
            Some(e) => project_with_error_data(&projection_input, e)?,
            None => project(&projection_input)?,
        };
        let payload = TerminalPayloadV1 {
            v: 1,
            source: binding.facts.clone(),
            metadata_identifier: binding.metadata_identifier.clone(),
            status: input.status,
            completed_step_count: 0,
            finished_at_ms: input.finished_at_ms,
            finished_at: input.finished_at,
            output: input.output,
            error_json: error
                .map(|e| e.publication_json().to_owned())
                .or(input.error_json),
            error_encoding: error.map(TerminalErrorDataV1::encoding),
            finish_output: projected.finish_output,
            generated_events: projected.generated_events,
            deferred_events: Vec::new(),
            attempt: input.attempt,
            group_id: input.group_id,
            history_result: input.history_result,
        };
        if error.is_some() {
            error_data::payload_budget(&payload)?;
        }
        let bytes = serde_json::to_vec(&payload).map_err(|_| TerminalError::InvalidData)?;
        if bytes.len() > MAX_TERMINAL_BYTES {
            return Err(TerminalError::PayloadOversize);
        }
        let sha256 = operation::digest(&bytes);
        Ok(Self {
            payload,
            bytes,
            sha256,
        })
    }
    pub fn from_bytes(
        bytes: &[u8],
        sha256: &str,
        binding: &TerminalBinding,
    ) -> Result<Self, TerminalError> {
        if bytes.len() > MAX_TERMINAL_BYTES {
            return Err(TerminalError::PayloadOversize);
        }
        if operation::digest(bytes) != sha256 {
            return Err(TerminalError::DigestMismatch);
        }
        let p: TerminalPayloadV1 =
            serde_json::from_slice(bytes).map_err(|_| TerminalError::InvalidData)?;
        if p.v != 1
            || p.completed_step_count != 0
            || p.source != binding.facts
            || p.metadata_identifier != binding.metadata_identifier
        {
            return Err(TerminalError::InvalidSource);
        }
        if p.generated_events.len() > 2
            || p.deferred_events.len() > crate::run_state::MAX_DEFERS_PER_RUN
            || p.generated_events.len() + p.deferred_events.len() > MAX_TERMINAL_GENERATED_EVENTS
            || p.generated_events
                .iter()
                .enumerate()
                .any(|(index, event)| usize::from(event.generated_index) != index)
        {
            return Err(TerminalError::InvalidIdentity);
        }
        let deferred_events = p.deferred_events.clone();
        let typed = p
            .error_encoding
            .map(|kind| {
                TerminalErrorDataV1::reload(
                    kind,
                    p.error_json
                        .as_deref()
                        .ok_or(TerminalError::UnsupportedRepresentation)?,
                )
            })
            .transpose()?;
        let input = TerminalInputV1 {
            status: p.status,
            finished_at_ms: p.finished_at_ms,
            finished_at: p.finished_at,
            output: p.output,
            error_json: if typed.is_some() { None } else { p.error_json },
            attempt: p.attempt,
            group_id: p.group_id,
            history_result: p.history_result,
            pinned_ids: p
                .generated_events
                .iter()
                .map(|e| PinnedEventIdentityV1 {
                    external_id: e.external_id.clone(),
                    internal_id: e.internal_id.clone(),
                })
                .collect(),
        };
        let rebuilt = match typed {
            Some(e) => Self::new_with_error_data(binding, input, &e)?,
            None => Self::new(binding, input)?,
        }
        .with_deferred_events(deferred_events)?;
        if rebuilt.bytes != bytes {
            return Err(TerminalError::NonCanonical);
        }
        Ok(rebuilt)
    }
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }
    pub fn digest(&self) -> &str {
        &self.sha256
    }
    pub fn payload(&self) -> &TerminalPayloadV1 {
        &self.payload
    }
    /// Counts the COMPLETE supplied outer wire, including escaping all nested
    /// strings. This is a data budget check, never catalog admission or a permit.
    pub fn check_operation_budget(
        &self,
        envelope: &StorageEnvelopeV1,
    ) -> Result<usize, TerminalError> {
        if envelope.kind != OperationKind::TerminalIntent
            || envelope.source != self.payload.source
            || envelope.semantic.mutation.as_bytes() != self.bytes
        {
            return Err(TerminalError::InvalidData);
        }
        let bytes = serde_json::to_vec(envelope).map_err(|_| TerminalError::InvalidData)?;
        if bytes.len() > operation::MAX_OPERATION_BYTES {
            return Err(TerminalError::OperationOversize);
        }
        Ok(bytes.len())
    }
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TerminalProvenanceV1 {
    pub v: u32,
    pub parent_run_id: String,
    pub parent_outbox_id: i64,
    pub parent_source_sha256: String,
    pub parent_schedule_sha256: String,
    pub terminal_sha256: String,
    pub status: TerminalStatus,
    pub generated_index: u8,
    pub event_rowid: i64,
    pub external_event_id: String,
    pub internal_event_id: String,
}
/// Standalone DATA codec; current public/schedule/operation readers DO NOT admit it.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InternalSourceV2 {
    pub v: u32,
    pub identity: RunIdentity,
    pub internal_event_id: String,
    pub function: ScheduleFunction,
    pub event_json: String,
    pub received_at_ms: i64,
    pub scheduled_at_ms: i64,
    pub provenance: TerminalProvenanceV1,
}

/// Per-event terminal provenance carried by a generated-event batch. The
/// member order matches `schedule.batch.events` with the source's primary
/// event at index zero. Publicly received batch members have neither field;
/// internally generated deferred events have both.
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InternalBatchMemberV1 {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_json: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provenance: Option<TerminalProvenanceV1>,
}

/// Source envelope for an ordered event batch containing generated deferred
/// events. V1 public source and V2 single-event internal source retain their
/// wire formats; only this distinct internal batch representation admits the
/// reserved deferred event metadata.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InternalScheduleBatchV4 {
    pub v: u32,
    pub schedule: ScheduleSourceV1,
    pub members: Vec<InternalBatchMemberV1>,
}

impl InternalScheduleBatchV4 {
    pub fn to_bytes(&self) -> Result<Vec<u8>, TerminalError> {
        self.validate()?;
        let bytes = serde_json::to_vec(self).map_err(|_| TerminalError::InvalidSource)?;
        if bytes.len() > MAX_INTERNAL_SOURCE_BYTES {
            return Err(TerminalError::PayloadOversize);
        }
        Ok(bytes)
    }

    pub fn from_bytes(bytes: &[u8], sha256: &str) -> Result<Self, TerminalError> {
        if bytes.len() > MAX_INTERNAL_SOURCE_BYTES {
            return Err(TerminalError::PayloadOversize);
        }
        if operation::digest(bytes) != sha256 {
            return Err(TerminalError::DigestMismatch);
        }
        let source: Self =
            serde_json::from_slice(bytes).map_err(|_| TerminalError::InvalidSource)?;
        source.validate()?;
        if source.to_bytes()?.as_slice() != bytes {
            return Err(TerminalError::NonCanonical);
        }
        Ok(source)
    }

    fn validate(&self) -> Result<(), TerminalError> {
        self.schedule
            .validate_internal_batch()
            .map_err(|_| TerminalError::InvalidSource)?;
        let Some(batch) = self.schedule.batch.as_ref() else {
            return Err(TerminalError::InvalidSource);
        };
        let member_count = batch.events.len() + 1;
        if self.v != 4
            || self.members.len() != member_count
            || member_count > crate::schedule::MAX_BATCH_EVENTS
            || self
                .members
                .iter()
                .all(|member| member.provenance.is_none())
        {
            return Err(TerminalError::InvalidSource);
        }

        let mut event_ids = std::collections::BTreeSet::new();
        let mut internal_ids = std::collections::BTreeSet::new();
        let mut events = Vec::with_capacity(member_count);
        events.push((&self.schedule.internal_event_id, &self.schedule.event));
        events.extend(
            batch
                .events
                .iter()
                .map(|item| (&item.internal_event_id, &item.event)),
        );
        for ((internal_event_id, event), member) in events.into_iter().zip(&self.members) {
            if !internal_ids.insert(internal_event_id.as_str())
                || !event_ids.insert(event.id.as_str())
                || member.event_json.is_some() != member.provenance.is_some()
            {
                return Err(TerminalError::InvalidSource);
            }
            match (&member.event_json, &member.provenance) {
                (Some(event_json), Some(provenance)) => {
                    let internal = InternalSourceV2 {
                        v: 2,
                        identity: self.schedule.identity.clone(),
                        internal_event_id: internal_event_id.clone(),
                        function: self.schedule.function.clone(),
                        event_json: event_json.clone(),
                        received_at_ms: self.schedule.received_at_ms,
                        scheduled_at_ms: self.schedule.scheduled_at_ms,
                        provenance: provenance.clone(),
                    };
                    internal.validate()?;
                    let delivered = ProjectionEventV1::from_json(&internal.event_json)?;
                    // The retained delivery event is Go Event.Map's view.
                    // Compare the entire mapped ScheduleEvent so version,
                    // user, and session metadata stay bound along with the
                    // fields below. Event.Map intentionally maps a nil Go
                    // user to `{}`, which is the exact representation already
                    // used in ScheduleSourceV1.
                    let mapped_json = delivered.map_json()?;
                    let mapped: ScheduleEvent = serde_json::from_str(&mapped_json)
                        .map_err(|_| TerminalError::InvalidSource)?;
                    if delivered.name != "inngest/deferred.schedule" || mapped != *event {
                        return Err(TerminalError::InvalidSource);
                    }
                }
                (None, None) => {
                    // Private metadata may only enter through a separately
                    // proven generated event. The public V1 validator already
                    // rejects this field; enforce the same rule for unproven
                    // members in the V4 mixed-batch envelope.
                    if event.name == "inngest/deferred.schedule"
                        || event.data.get("_inngest").is_some()
                    {
                        return Err(TerminalError::InvalidSource);
                    }
                }
                _ => return Err(TerminalError::InvalidSource),
            }
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DeferredEventMetadataV1 {
    fn_slug: String,
    parent_app_id: String,
    parent_defer_span: DeferredSpanReferenceV1,
    parent_fn_id: String,
    parent_fn_slug: String,
    parent_run_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DeferredSpanReferenceV1 {
    tp: String,
    #[serde(default)]
    ts: Option<String>,
    #[serde(default)]
    dstp: Option<String>,
    #[serde(default)]
    dsts: Option<String>,
    #[serde(default)]
    dsid: Option<String>,
}

fn deferred_span_parent(reference: &DeferredSpanReferenceV1) -> bool {
    fn parts(value: &str) -> Option<(&str, &str)> {
        let value = value.strip_prefix("00-")?;
        let (trace_id, tail) = value.split_once('-')?;
        let (span_id, flags) = tail.split_once('-')?;
        let lower_hex = |value: &str| {
            value
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        };
        (trace_id.len() == 32
            && span_id.len() == 16
            && flags == "00"
            && lower_hex(trace_id)
            && lower_hex(span_id)
            && trace_id.bytes().any(|byte| byte != b'0')
            && span_id.bytes().any(|byte| byte != b'0'))
        .then_some((trace_id, span_id))
    }

    let Some((trace_id, defer_span_id)) = parts(&reference.tp) else {
        return false;
    };
    let Some(root_parent) = reference.dstp.as_deref().and_then(parts) else {
        return false;
    };
    let Some(dynamic_span_id) = reference.dsid.as_deref() else {
        return false;
    };
    reference.ts.as_ref().is_none_or(|value| value.len() <= 512)
        && reference
            .dsts
            .as_ref()
            .is_none_or(|value| value.len() <= 512)
        && root_parent.0 == trace_id
        && root_parent.1 != defer_span_id
        && dynamic_span_id == defer_span_id
}

impl InternalSourceV2 {
    pub fn to_bytes(&self) -> Result<Vec<u8>, TerminalError> {
        self.validate()?;
        let bytes = serde_json::to_vec(self).map_err(|_| TerminalError::InvalidSource)?;
        if bytes.len() > MAX_INTERNAL_SOURCE_BYTES {
            return Err(TerminalError::PayloadOversize);
        }
        Ok(bytes)
    }
    pub fn from_bytes(bytes: &[u8], sha256: &str) -> Result<Self, TerminalError> {
        if bytes.len() > MAX_INTERNAL_SOURCE_BYTES {
            return Err(TerminalError::PayloadOversize);
        }
        if operation::digest(bytes) != sha256 {
            return Err(TerminalError::DigestMismatch);
        }
        let s: Self = serde_json::from_slice(bytes).map_err(|_| TerminalError::InvalidSource)?;
        if s.to_bytes() != Ok(bytes.to_vec()) {
            return Err(TerminalError::NonCanonical);
        }
        Ok(s)
    }
    fn validate(&self) -> Result<(), TerminalError> {
        let p = &self.provenance;
        if p.v != 1 {
            return Err(TerminalError::InvalidSource);
        }
        validate_internal_source_data(
            InternalSourceData {
                v: self.v,
                identity: &self.identity,
                internal_event_id: &self.internal_event_id,
                function: &self.function,
                event_json: &self.event_json,
                received_at_ms: self.received_at_ms,
                scheduled_at_ms: self.scheduled_at_ms,
            },
            InternalProvenanceData {
                v: p.v,
                parent_run_id: &p.parent_run_id,
                parent_outbox_id: p.parent_outbox_id,
                parent_source_sha256: &p.parent_source_sha256,
                parent_schedule_sha256: &p.parent_schedule_sha256,
                terminal_sha256: &p.terminal_sha256,
                status: p.status,
                generated_index: u16::from(p.generated_index),
                event_rowid: p.event_rowid,
                external_event_id: &p.external_event_id,
                internal_event_id: &p.internal_event_id,
            },
        )
    }
}

pub(super) struct InternalSourceData<'a> {
    pub v: u32,
    pub identity: &'a RunIdentity,
    pub internal_event_id: &'a str,
    pub function: &'a ScheduleFunction,
    pub event_json: &'a str,
    pub received_at_ms: i64,
    pub scheduled_at_ms: i64,
}

pub(super) struct InternalProvenanceData<'a> {
    pub v: u32,
    pub parent_run_id: &'a str,
    pub parent_outbox_id: i64,
    pub parent_source_sha256: &'a str,
    pub parent_schedule_sha256: &'a str,
    pub terminal_sha256: &'a str,
    pub status: TerminalStatus,
    pub generated_index: u16,
    pub event_rowid: i64,
    pub external_event_id: &'a str,
    pub internal_event_id: &'a str,
}

pub(super) fn validate_internal_source_data(
    source: InternalSourceData<'_>,
    provenance: InternalProvenanceData<'_>,
) -> Result<(), TerminalError> {
    let event = projection::parse_value(source.event_json)?;
    let e = ProjectionEventV1::from_json(source.event_json)?;
    let data = e
        .data
        .as_ref()
        .and_then(Value::as_object)
        .ok_or(TerminalError::InvalidSource)?;
    let is_deferred = e.name == "inngest/deferred.schedule";
    let index = usize::from(provenance.generated_index);
    let name = if is_deferred {
        let generated_limit = match provenance.v {
            1 => MAX_TERMINAL_GENERATED_EVENTS,
            2 => provenance_codec::MAX_COMPACT_PARENT_GENERATED_EVENTS,
            _ => return Err(TerminalError::InvalidSource),
        };
        if index >= generated_limit {
            return Err(TerminalError::InvalidSource);
        }
        "inngest/deferred.schedule"
    } else {
        match provenance.v {
            1 => match index {
                0 => "inngest/function.finished",
                1 => provenance
                    .status
                    .lifecycle_event()
                    .ok_or(TerminalError::InvalidSource)?,
                _ => return Err(TerminalError::InvalidSource),
            },
            2 => {
                let lifecycle_limit = match provenance.status {
                    TerminalStatus::Completed => crate::schedule::MAX_BATCH_EVENTS,
                    TerminalStatus::Failed | TerminalStatus::Cancelled => {
                        crate::schedule::MAX_BATCH_EVENTS * 2
                    }
                };
                if index >= lifecycle_limit {
                    return Err(TerminalError::InvalidSource);
                }
                if provenance.status == TerminalStatus::Completed || index % 2 == 0 {
                    "inngest/function.finished"
                } else {
                    provenance
                        .status
                        .lifecycle_event()
                        .ok_or(TerminalError::InvalidSource)?
                }
            }
            _ => return Err(TerminalError::InvalidSource),
        }
    };
    if source.v != 2
        || !crate::schedule::PRIORITY_FACTOR_RANGE.contains(&source.function.priority())
        || !projection::valid_run(provenance.parent_run_id)
        || !(1..=MAX_EXACT).contains(&provenance.parent_outbox_id)
        || !(1..=MAX_EXACT).contains(&provenance.event_rowid)
        || [
            provenance.parent_source_sha256,
            provenance.parent_schedule_sha256,
            provenance.terminal_sha256,
        ]
        .iter()
        .any(|v| !hex_sha(v))
        || source.internal_event_id != provenance.internal_event_id
        || !projection::valid_run(provenance.internal_event_id)
        || provenance.internal_event_id == provenance.parent_run_id
        || source.identity.run_id == provenance.parent_run_id
        || !projection::valid_run(provenance.external_event_id)
        || e.id != provenance.external_event_id
        || e.name != name
        || (!is_deferred
            && e.name != "inngest/function.finished"
            && e.id != provenance.parent_run_id)
        || (!is_deferred
            && e.name == "inngest/function.finished"
            && (e.id == provenance.parent_run_id || crate::enqueue::ulid_time(&e.id) != Some(e.ts)))
        || !valid_ms(e.ts)
        || source.received_at_ms < e.ts
        || (if is_deferred {
            event.as_object().is_none_or(|o| {
                (o.len() != 4 && o.len() != 5)
                    || !["id", "name", "data", "ts"]
                        .iter()
                        .all(|key| o.contains_key(*key))
                    || o.keys()
                        .any(|key| !["id", "name", "data", "ts", "meta"].contains(&key.as_str()))
                    || !e.v.is_empty()
                    || e.user.is_some()
                    || e.meta.propagated_sessions.is_some()
            }) || !valid_deferred_metadata(data, provenance.parent_run_id)
        } else {
            event.as_object().is_none_or(|o| {
                o.len() != 4
                    || !["id", "name", "data", "ts"]
                        .iter()
                        .all(|key| o.contains_key(*key))
            }) || data.get("run_id") != Some(&json!(provenance.parent_run_id))
                || data.get("_inngest") != Some(&json!({"status":provenance.status.as_str()}))
                || !data
                    .get("function_id")
                    .and_then(Value::as_str)
                    .is_some_and(|value| !value.is_empty() && value.len() <= 1024)
                || !data.get("event").is_some_and(Value::is_object)
                || !data
                    .get("events")
                    .and_then(Value::as_array)
                    .is_some_and(|value| match provenance.v {
                        1 => value.len() == 1 && value[0].is_object(),
                        2 => {
                            !value.is_empty()
                                && value.len() <= crate::schedule::MAX_BATCH_EVENTS
                                && value.iter().all(Value::is_object)
                        }
                        _ => false,
                    })
                || data.keys().any(|key| {
                    ![
                        "run_id",
                        "function_id",
                        "event",
                        "events",
                        "result",
                        "error",
                        "correlation_id",
                        "_inngest",
                    ]
                    .contains(&key.as_str())
                })
        })
    {
        return Err(TerminalError::InvalidSource);
    }
    if is_deferred {
        let mut expected = format!(
            "{{\"id\":{},\"name\":{},\"data\":{},\"ts\":{}",
            projection::encode(&json!(e.id))?,
            projection::encode(&json!(e.name))?,
            projection::encode(&json!(data))?,
            e.ts
        );
        if let Some(sessions) = e.meta.sessions.as_ref() {
            expected.push_str(",\"meta\":");
            expected.push_str(&projection::encode(&json!({"sessions": sessions}))?);
        }
        expected.push('}');
        if expected != source.event_json {
            return Err(TerminalError::NonCanonical);
        }
    } else {
        // Receiver-normalized reflection retains nil/empty source facts that
        // Event.Map fills or omits differently. Reconstruct once, then validate
        // each projection independently rather than copying either subtree.
        let events = data["events"]
            .as_array()
            .ok_or(TerminalError::InvalidSource)?;
        let mapped_event = projection::encode(&data["event"])?;
        let (input_index, triggering) = if provenance.v == 1 {
            (
                0,
                ProjectionEventV1::from_json(&projection::encode(&events[0])?)
                    .map_err(|_| TerminalError::InvalidSource)?,
            )
        } else {
            let mut selected = None;
            let mut lifecycle_names = vec!["inngest/function.finished"];
            if let Some(name) = provenance.status.lifecycle_event() {
                lifecycle_names.push(name);
            }
            let mut generated_index = 0_usize;
            for (input_index, event) in events.iter().enumerate() {
                let candidate = ProjectionEventV1::from_json(&projection::encode(event)?)
                    .map_err(|_| TerminalError::InvalidSource)?;
                if matches!(
                    candidate.name.as_str(),
                    "inngest/function.finished" | "inngest/function.failed"
                ) || (input_index > 0 && projection::invoke_correlation_id(&candidate).is_none())
                {
                    continue;
                }
                for lifecycle_name in &lifecycle_names {
                    if generated_index == index {
                        if candidate.map_json()? != mapped_event || e.name != *lifecycle_name {
                            return Err(TerminalError::InvalidSource);
                        }
                        selected = Some((input_index, candidate));
                        break;
                    }
                    generated_index += 1;
                }
                if selected.is_some() {
                    break;
                }
            }
            selected.ok_or(TerminalError::InvalidSource)?
        };
        let reflected_event = triggering.reflection_json()?;
        let reflection_matches = events.get(input_index).is_some_and(|event| {
            projection::encode(event).is_ok_and(|value| value == reflected_event)
        });
        if matches!(
            triggering.name.as_str(),
            "inngest/function.finished" | "inngest/function.failed"
        ) || data.get("correlation_id").and_then(Value::as_str)
            != projection::invoke_correlation_id(&triggering)
            || mapped_event != triggering.map_json()?
            || !reflection_matches
        {
            return Err(TerminalError::InvalidSource);
        }
        // Compare the actual Go Event declaration order; Value map order differs.
        let expected = format!(
            "{{\"id\":{},\"name\":{},\"data\":{},\"ts\":{}}}",
            projection::encode(&json!(e.id))?,
            projection::encode(&json!(e.name))?,
            projection::encode(&json!(data))?,
            e.ts
        );
        if expected != source.event_json {
            return Err(TerminalError::NonCanonical);
        }
    }
    // Reuse existing common identity/function/time validation with a small
    // public surrogate; original trusted event is validated separately above.
    // This does not admit or rewrite an internal event through public intake.
    ScheduleSourceV1 {
        v: 1,
        identity: source.identity.clone(),
        internal_event_id: source.internal_event_id.to_owned(),
        function: source.function.clone(),
        event: ScheduleEvent {
            id: e.id,
            name: "terminal/data-validation".into(),
            data: json!({}),
            ts: e.ts,
            v: None,
            user: json!({}),
            meta: None,
        },
        constraints: None,
        received_at_ms: source.received_at_ms,
        scheduled_at_ms: source.scheduled_at_ms,
        batch: None,
    }
    .to_bytes()
    .map_err(|_| TerminalError::InvalidSource)?;
    Ok(())
}

fn valid_deferred_metadata(data: &serde_json::Map<String, Value>, parent_run_id: &str) -> bool {
    let Some(raw) = data.get("_inngest").cloned() else {
        return false;
    };
    let Ok(metadata) = serde_json::from_value::<DeferredEventMetadataV1>(raw) else {
        return false;
    };
    let uuid = |value: &str| {
        Uuid::parse_str(value).is_ok_and(|parsed| parsed.to_string() == value && !parsed.is_nil())
    };
    !metadata.fn_slug.is_empty()
        && metadata.fn_slug.len() <= 1024
        && uuid(&metadata.parent_app_id)
        && uuid(&metadata.parent_fn_id)
        && !metadata.parent_fn_slug.is_empty()
        && metadata.parent_fn_slug.len() <= 1024
        && metadata.parent_run_id == parent_run_id
        && deferred_span_parent(&metadata.parent_defer_span)
}
fn hex_sha(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
fn valid_ms(ms: i64) -> bool {
    (315_532_800_000..=4_102_444_800_000).contains(&ms)
}
// A deliberately narrow RFC3339 UTC millisecond profile; no timezone normalization.
fn utc_matches(text: &str, ms: i64) -> bool {
    if !valid_ms(ms) || text.len() != 24 {
        return false;
    }
    let b = text.as_bytes();
    if [b[4], b[7], b[10], b[13], b[16], b[19], b[23]] != [b'-', b'-', b'T', b':', b':', b'.', b'Z']
    {
        return false;
    }
    let num = |a: usize, z: usize| {
        text.get(a..z)
            .filter(|s| s.bytes().all(|b| b.is_ascii_digit()))
            .and_then(|s| s.parse::<i64>().ok())
    };
    let Some([y, m, d, h, n, s, milli]) = (|| {
        Some([
            num(0, 4)?,
            num(5, 7)?,
            num(8, 10)?,
            num(11, 13)?,
            num(14, 16)?,
            num(17, 19)?,
            num(20, 23)?,
        ])
    })() else {
        return false;
    };
    let leap = |y: i64| y % 4 == 0 && (y % 100 != 0 || y % 400 == 0);
    if !(1980..=2100).contains(&y) || !(1..=12).contains(&m) || h > 23 || n > 59 || s > 59 {
        return false;
    }
    let months = [
        31,
        if leap(y) { 29 } else { 28 },
        31,
        30,
        31,
        30,
        31,
        31,
        30,
        31,
        30,
        31,
    ];
    if !(1..=months[m as usize - 1]).contains(&d) {
        return false;
    }
    let days = (1970..y)
        .map(|v| if leap(v) { 366 } else { 365 })
        .sum::<i64>()
        + months[..m as usize - 1].iter().sum::<i64>()
        + d
        - 1;
    ((days * 86400 + h * 3600 + n * 60 + s) * 1000 + milli) == ms
}
