//! Read-only version dispatch for terminal receipts. This module does not
//! construct or write V2 payloads; it lets recovery/validation code recognize
//! both canonical formats and expand one generated event at a time.
use super::{
    CompactGeneratedEventV2, CompactProjectionV2, GeneratedEventV1, MAX_TERMINAL_BYTES,
    MAX_TERMINAL_HISTORY_RESULT_BYTES, ProjectionEventV1, TerminalBinding, TerminalError,
    TerminalErrorDataV1, TerminalErrorEncodingV1, TerminalHistoryResultV1, TerminalOutputV1,
    TerminalPayload, TerminalStatus,
};
use crate::{
    operation,
    schedule::{ScheduleBatch, ScheduleEvent, ScheduleSource},
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug)]
enum PayloadViewInner {
    V1(TerminalPayload),
    V2 {
        payload: CompactTerminalPayloadV2,
        bytes: Vec<u8>,
        digest: String,
    },
}

/// A validated, read-only view over a canonical terminal receipt. V1 replay
/// uses the existing byte-for-byte reconstruction path. V2 stores a compact
/// projection and materializes individual generated events on demand.
#[derive(Clone, Debug)]
pub struct TerminalPayloadView {
    inner: PayloadViewInner,
}

/// A single expanded event exposed by a validated terminal view. Its u16 index
/// covers the V2 batch fanout (up to 2,020 events) while preserving V1 event
/// bytes and values.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TerminalGeneratedEventView {
    pub generated_index: u16,
    pub external_id: String,
    pub internal_id: String,
    pub publication_json: String,
    pub delivery_event_json: String,
    pub sql_data_json: String,
    pub sql_user_json: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CompactTerminalPayloadV2 {
    pub v: u32,
    pub source: crate::operation::SourceFacts,
    pub metadata_identifier: String,
    pub status: TerminalStatus,
    pub completed_step_count: u32,
    pub finished_at_ms: i64,
    pub finished_at: String,
    pub output: TerminalOutputV1,
    pub error_json: Option<String>,
    pub finish_output: String,
    pub compact_projection: CompactProjectionV2,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub attempt: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_result: Option<TerminalHistoryResultV1>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_encoding: Option<TerminalErrorEncodingV1>,
}

#[derive(Deserialize)]
struct VersionProbe {
    v: u32,
}

impl TerminalPayloadView {
    /// Validate a receipt using the caller's already-authenticated schedule
    /// binding. The version probe does not retain or rewrite the input bytes.
    pub fn from_bytes(
        bytes: &[u8],
        expected_digest: &str,
        binding: &TerminalBinding,
    ) -> Result<Self, TerminalError> {
        if bytes.len() > MAX_TERMINAL_BYTES {
            return Err(TerminalError::PayloadOversize);
        }
        if operation::digest(bytes) != expected_digest {
            return Err(TerminalError::DigestMismatch);
        }
        let version: VersionProbe =
            serde_json::from_slice(bytes).map_err(|_| TerminalError::InvalidData)?;
        match version.v {
            1 => Ok(Self {
                inner: PayloadViewInner::V1(TerminalPayload::from_bytes(
                    bytes,
                    expected_digest,
                    binding,
                )?),
            }),
            2 => {
                let payload: CompactTerminalPayloadV2 =
                    serde_json::from_slice(bytes).map_err(|_| TerminalError::InvalidData)?;
                validate_v2(&payload, binding)?;
                let canonical =
                    serde_json::to_vec(&payload).map_err(|_| TerminalError::InvalidData)?;
                if canonical.as_slice() != bytes {
                    return Err(TerminalError::NonCanonical);
                }
                Ok(Self {
                    inner: PayloadViewInner::V2 {
                        payload,
                        bytes: bytes.to_vec(),
                        digest: expected_digest.to_owned(),
                    },
                })
            }
            _ => Err(TerminalError::InvalidData),
        }
    }

    pub fn version(&self) -> u32 {
        match &self.inner {
            PayloadViewInner::V1(_) => 1,
            PayloadViewInner::V2 { .. } => 2,
        }
    }

    pub fn as_bytes(&self) -> &[u8] {
        match &self.inner {
            PayloadViewInner::V1(payload) => payload.as_bytes(),
            PayloadViewInner::V2 { bytes, .. } => bytes,
        }
    }

    pub fn digest(&self) -> &str {
        match &self.inner {
            PayloadViewInner::V1(payload) => payload.digest(),
            PayloadViewInner::V2 { digest, .. } => digest,
        }
    }

    pub fn source(&self) -> &crate::operation::SourceFacts {
        match &self.inner {
            PayloadViewInner::V1(payload) => &payload.payload().source,
            PayloadViewInner::V2 { payload, .. } => &payload.source,
        }
    }

    pub fn metadata_identifier(&self) -> &str {
        match &self.inner {
            PayloadViewInner::V1(payload) => &payload.payload().metadata_identifier,
            PayloadViewInner::V2 { payload, .. } => &payload.metadata_identifier,
        }
    }

    pub fn status(&self) -> TerminalStatus {
        match &self.inner {
            PayloadViewInner::V1(payload) => payload.payload().status,
            PayloadViewInner::V2 { payload, .. } => payload.status,
        }
    }

    pub fn finished_at_ms(&self) -> i64 {
        match &self.inner {
            PayloadViewInner::V1(payload) => payload.payload().finished_at_ms,
            PayloadViewInner::V2 { payload, .. } => payload.finished_at_ms,
        }
    }

    pub fn finished_at(&self) -> &str {
        match &self.inner {
            PayloadViewInner::V1(payload) => &payload.payload().finished_at,
            PayloadViewInner::V2 { payload, .. } => &payload.finished_at,
        }
    }

    pub fn completed_step_count(&self) -> u32 {
        match &self.inner {
            PayloadViewInner::V1(payload) => payload.payload().completed_step_count,
            PayloadViewInner::V2 { payload, .. } => payload.completed_step_count,
        }
    }

    pub fn output(&self) -> &TerminalOutputV1 {
        match &self.inner {
            PayloadViewInner::V1(payload) => &payload.payload().output,
            PayloadViewInner::V2 { payload, .. } => &payload.output,
        }
    }

    pub fn error_json(&self) -> Option<&str> {
        match &self.inner {
            PayloadViewInner::V1(payload) => payload.payload().error_json.as_deref(),
            PayloadViewInner::V2 { payload, .. } => payload.error_json.as_deref(),
        }
    }

    pub fn finish_output(&self) -> &str {
        match &self.inner {
            PayloadViewInner::V1(payload) => &payload.payload().finish_output,
            PayloadViewInner::V2 { payload, .. } => &payload.finish_output,
        }
    }

    pub fn attempt(&self) -> i64 {
        match &self.inner {
            PayloadViewInner::V1(payload) => payload.payload().attempt,
            PayloadViewInner::V2 { payload, .. } => payload.attempt,
        }
    }

    pub fn group_id(&self) -> Option<&str> {
        match &self.inner {
            PayloadViewInner::V1(payload) => payload.payload().group_id.as_deref(),
            PayloadViewInner::V2 { payload, .. } => payload.group_id.as_deref(),
        }
    }

    pub fn history_result(&self) -> Option<&TerminalHistoryResultV1> {
        match &self.inner {
            PayloadViewInner::V1(payload) => payload.payload().history_result.as_ref(),
            PayloadViewInner::V2 { payload, .. } => payload.history_result.as_ref(),
        }
    }

    pub fn error_encoding(&self) -> Option<TerminalErrorEncodingV1> {
        match &self.inner {
            PayloadViewInner::V1(payload) => payload.payload().error_encoding,
            PayloadViewInner::V2 { payload, .. } => payload.error_encoding,
        }
    }

    pub fn generated_count(&self) -> usize {
        match &self.inner {
            PayloadViewInner::V1(payload) => payload.payload().all_generated_events().count(),
            PayloadViewInner::V2 { payload, .. } => payload.compact_projection.generated_count(),
        }
    }

    /// Materialize only the requested event. Returned event strings are owned
    /// by the caller, so async persistence can retain one event at a time.
    pub fn generated_at(
        &self,
        index: u16,
    ) -> Result<Option<TerminalGeneratedEventView>, TerminalError> {
        match &self.inner {
            PayloadViewInner::V1(payload) => Ok(payload
                .payload()
                .all_generated_events()
                .nth(usize::from(index))
                .map(generated_event_to_view)),
            PayloadViewInner::V2 { payload, .. } => {
                if usize::from(index) >= payload.compact_projection.generated_count() {
                    return Ok(None);
                }
                payload
                    .compact_projection
                    .generated_at_validated(index)?
                    .map(compact_event_to_view)
                    .transpose()
            }
        }
    }
}

fn generated_event_to_view(event: &GeneratedEventV1) -> TerminalGeneratedEventView {
    TerminalGeneratedEventView {
        generated_index: u16::from(event.generated_index),
        external_id: event.external_id.clone(),
        internal_id: event.internal_id.clone(),
        publication_json: event.publication_json.clone(),
        delivery_event_json: event.delivery_event_json.clone(),
        sql_data_json: event.sql_data_json.clone(),
        sql_user_json: event.sql_user_json.clone(),
    }
}

fn validate_v2(
    payload: &CompactTerminalPayloadV2,
    binding: &TerminalBinding,
) -> Result<(), TerminalError> {
    let compact = &payload.compact_projection;
    compact.validate_for_payload()?;
    if payload.v != 2
        || payload.completed_step_count != 0
        || payload.source != binding.facts
        || payload.metadata_identifier != binding.metadata_identifier
        || payload.finished_at_ms < binding.scheduled_at_ms
        || !super::utc_matches(&payload.finished_at, payload.finished_at_ms)
        || payload.attempt < 0
        || payload.group_id.as_deref().is_some_and(|group_id| {
            uuid::Uuid::parse_str(group_id).map_or(true, |parsed| parsed.to_string() != group_id)
        })
        || payload.history_result.as_ref().is_some_and(|result| {
            payload.status != TerminalStatus::Completed
                || serde_json::to_vec(result).map_or(true, |bytes| {
                    bytes.len() > MAX_TERMINAL_HISTORY_RESULT_BYTES
                })
        })
        || compact.status != payload.status
        || compact.finished_at_ms != payload.finished_at_ms
        || compact.function_slug != binding.slug
        || compact.parent_run_id != binding.identity.run_id
        || compact.output != payload.output
        || compact.error_json != payload.error_json
        || compact.finish_output()? != payload.finish_output
    {
        return Err(TerminalError::InvalidSource);
    }
    if let Some(encoding) = payload.error_encoding {
        let raw = payload
            .error_json
            .as_deref()
            .ok_or(TerminalError::UnsupportedRepresentation)?;
        let typed = TerminalErrorDataV1::reload(encoding, raw)?;
        if typed.publication_json() != raw {
            return Err(TerminalError::NonCanonical);
        }
    }

    let source = ScheduleSource::from_bytes(binding.facts.source_payload.as_bytes())
        .map_err(|_| TerminalError::InvalidSource)?;
    let source_events = source_projection_events(&source)?;
    if source_events != compact.input_events {
        return Err(TerminalError::InvalidIdentity);
    }
    Ok(())
}

fn source_projection_events(
    source: &ScheduleSource,
) -> Result<Vec<ProjectionEventV1>, TerminalError> {
    match source {
        ScheduleSource::PublicV1(source) => {
            schedule_projection_events(&source.event, source.batch.as_ref())
        }
        ScheduleSource::InternalV2(source) => {
            Ok(vec![ProjectionEventV1::from_json(&source.event_json)?])
        }
        ScheduleSource::RerunV3(source) => {
            schedule_projection_events(&source.schedule.event, source.schedule.batch.as_ref())
        }
        ScheduleSource::InternalBatchV4(source) => {
            schedule_projection_events(&source.schedule.event, source.schedule.batch.as_ref())
        }
    }
}

fn schedule_projection_events(
    primary: &ScheduleEvent,
    batch: Option<&ScheduleBatch>,
) -> Result<Vec<ProjectionEventV1>, TerminalError> {
    let mut events = Vec::with_capacity(batch.map_or(1, |batch| batch.events.len() + 1));
    for event in std::iter::once(primary).chain(
        batch
            .into_iter()
            .flat_map(|batch| batch.events.iter().map(|item| &item.event)),
    ) {
        let raw = serde_json::to_string(event).map_err(|_| TerminalError::InvalidSource)?;
        events.push(ProjectionEventV1::from_json(&raw)?);
    }
    Ok(events)
}

fn compact_event_to_view(
    event: CompactGeneratedEventV2,
) -> Result<TerminalGeneratedEventView, TerminalError> {
    Ok(TerminalGeneratedEventView {
        generated_index: event.generated_index,
        external_id: event.external_id,
        internal_id: event.internal_id,
        publication_json: event.publication_json,
        delivery_event_json: event.delivery_event_json,
        sql_data_json: event.sql_data_json,
        sql_user_json: event.sql_user_json,
    })
}

fn is_zero_i64(value: &i64) -> bool {
    *value == 0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        operation,
        terminal::{CompactGeneratedRefV2, CompactLifecycleKindV2, TerminalInputV1},
    };
    use serde_json::Value;

    fn binding() -> TerminalBinding {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/terminal-v1/binding.json"
        ))
        .unwrap();
        TerminalBinding::from_data(
            serde_json::from_value(fixture["source"].clone()).unwrap(),
            fixture["metadata_identifier"].as_str().unwrap().to_owned(),
        )
        .unwrap()
    }

    fn v1_terminal(binding: &TerminalBinding) -> TerminalPayload {
        TerminalPayload::new(
            binding,
            TerminalInputV1 {
                status: TerminalStatus::Completed,
                finished_at_ms: 1_700_000_001_000,
                finished_at: "2023-11-14T22:13:21.000Z".into(),
                output: TerminalOutputV1::Text("done".into()),
                error_json: None,
                pinned_ids: vec![super::super::PinnedEventIdentityV1 {
                    external_id: "01HF7YATZ8000000000000001A".into(),
                    internal_id: "01HF7YATZ8000000000000001B".into(),
                }],
                attempt: 0,
                group_id: None,
                history_result: None,
            },
        )
        .unwrap()
    }

    fn v2_wire(binding: &TerminalBinding) -> CompactTerminalPayloadV2 {
        let legacy = v1_terminal(binding);
        let old = legacy.payload();
        let lifecycle = old
            .generated_events
            .iter()
            .map(|event| {
                let name: Value = serde_json::from_str(&event.delivery_event_json).unwrap();
                CompactGeneratedRefV2 {
                    input_index: 0,
                    kind: match name["name"].as_str().unwrap() {
                        "inngest/function.finished" => CompactLifecycleKindV2::Finished,
                        "inngest/function.failed" => CompactLifecycleKindV2::Failed,
                        "inngest/function.cancelled" => CompactLifecycleKindV2::Cancelled,
                        _ => panic!("unexpected lifecycle event"),
                    },
                    external_id: event.external_id.clone(),
                    internal_id: event.internal_id.clone(),
                }
            })
            .collect();
        let source = ScheduleSource::from_bytes(binding.facts.source_payload.as_bytes()).unwrap();
        let input_events = source_projection_events(&source).unwrap();
        CompactTerminalPayloadV2 {
            v: 2,
            source: old.source.clone(),
            metadata_identifier: old.metadata_identifier.clone(),
            status: old.status,
            completed_step_count: old.completed_step_count,
            finished_at_ms: old.finished_at_ms,
            finished_at: old.finished_at.clone(),
            output: old.output.clone(),
            error_json: old.error_json.clone(),
            finish_output: old.finish_output.clone(),
            compact_projection: CompactProjectionV2::new(
                old.status,
                old.finished_at_ms,
                binding.slug.clone(),
                binding.identity.run_id.clone(),
                input_events,
                old.output.clone(),
                old.error_json.clone(),
                lifecycle,
                vec![],
            )
            .unwrap(),
            attempt: old.attempt,
            group_id: old.group_id.clone(),
            history_result: old.history_result.clone(),
            error_encoding: old.error_encoding,
        }
    }

    fn encoded(payload: &CompactTerminalPayloadV2) -> (Vec<u8>, String) {
        let bytes = serde_json::to_vec(payload).unwrap();
        let digest = operation::digest(&bytes);
        (bytes, digest)
    }

    #[test]
    fn v1_view_keeps_exact_bytes_and_returns_the_existing_event() {
        let binding = binding();
        let payload = v1_terminal(&binding);
        let view = TerminalPayloadView::from_bytes(payload.as_bytes(), payload.digest(), &binding)
            .unwrap();
        assert_eq!(view.version(), 1);
        assert_eq!(view.as_bytes(), payload.as_bytes());
        assert_eq!(view.digest(), payload.digest());
        assert_eq!(view.generated_count(), 1);
        assert_eq!(
            view.generated_at(0).unwrap(),
            Some(generated_event_to_view(
                &payload.payload().generated_events[0]
            ))
        );
        assert_eq!(view.generated_at(1).unwrap(), None);
    }

    #[test]
    fn v2_view_validates_header_identity_and_expands_one_event() {
        let binding = binding();
        let legacy = v1_terminal(&binding);
        let wire = v2_wire(&binding);
        let (bytes, digest) = encoded(&wire);
        let view = TerminalPayloadView::from_bytes(&bytes, &digest, &binding).unwrap();
        assert_eq!(view.version(), 2);
        assert_eq!(view.source(), &binding.facts);
        assert_eq!(view.metadata_identifier(), binding.metadata_identifier);
        assert_eq!(view.status(), legacy.payload().status);
        assert_eq!(view.finished_at_ms(), legacy.payload().finished_at_ms);
        assert_eq!(view.finished_at(), legacy.payload().finished_at);
        assert_eq!(view.output(), &legacy.payload().output);
        assert_eq!(view.error_json(), legacy.payload().error_json.as_deref());
        assert_eq!(view.finish_output(), legacy.payload().finish_output);
        assert_eq!(view.generated_count(), 1);
        assert_eq!(
            view.generated_at(0).unwrap(),
            Some(generated_event_to_view(
                &legacy.payload().generated_events[0]
            ))
        );
        assert_eq!(view.generated_at(1).unwrap(), None);
    }

    #[test]
    fn v2_rejects_outer_and_compact_header_or_source_mismatches() {
        let binding = binding();
        let original = v2_wire(&binding);

        let mut status = original.clone();
        status.status = TerminalStatus::Failed;
        let (bytes, digest) = encoded(&status);
        assert!(TerminalPayloadView::from_bytes(&bytes, &digest, &binding).is_err());

        let mut finished_at = original.clone();
        finished_at.finished_at_ms += 1;
        let (bytes, digest) = encoded(&finished_at);
        assert!(TerminalPayloadView::from_bytes(&bytes, &digest, &binding).is_err());

        let mut parent = original.clone();
        parent.compact_projection.parent_run_id = "01HF7YAT000000000000000003".into();
        let (bytes, digest) = encoded(&parent);
        assert!(TerminalPayloadView::from_bytes(&bytes, &digest, &binding).is_err());

        let mut function = original.clone();
        function.compact_projection.function_slug = "other/function".into();
        let (bytes, digest) = encoded(&function);
        assert!(TerminalPayloadView::from_bytes(&bytes, &digest, &binding).is_err());

        let mut metadata = original.clone();
        metadata.metadata_identifier.push('x');
        let (bytes, digest) = encoded(&metadata);
        assert!(TerminalPayloadView::from_bytes(&bytes, &digest, &binding).is_err());

        let mut source = original;
        source.source.run_id[15] ^= 1;
        let (bytes, digest) = encoded(&source);
        assert!(TerminalPayloadView::from_bytes(&bytes, &digest, &binding).is_err());
    }

    #[test]
    fn v2_rejects_compact_input_that_does_not_match_bound_source() {
        let binding = binding();
        let mut wire = v2_wire(&binding);
        wire.compact_projection.input_events[0].data = Some(serde_json::json!({"changed":true}));
        let (bytes, digest) = encoded(&wire);
        assert!(TerminalPayloadView::from_bytes(&bytes, &digest, &binding).is_err());
    }
}
