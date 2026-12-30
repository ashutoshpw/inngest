//! Versioned terminal receipt data. The opt-in compact V2 constructor remains
//! separate from lifecycle authority and service routing.
use super::compact_projection::CompactGeneratedCursor;
use super::{
    CompactGeneratedEventV2, CompactGeneratedRefV2, CompactProjectionV2, CompactProjectionV2Input,
    CompactTerminalInputV2, GeneratedEventV1, MAX_TERMINAL_BYTES,
    MAX_TERMINAL_HISTORY_RESULT_BYTES, ProjectionEventV1, TerminalBinding, TerminalError,
    TerminalErrorDataV1, TerminalErrorEncodingV1, TerminalHistoryResultV1, TerminalOutputV1,
    TerminalPayload, TerminalStatus,
};
use crate::{
    operation::{self, OperationKind, StorageEnvelopeV1},
    schedule::{ScheduleBatch, ScheduleEvent, ScheduleSource, VersionedScheduleSource},
};
use serde::{Deserialize, Serialize};
use std::io::{self, Write};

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

enum TerminalGeneratedEventCursorInner<'a> {
    V1 {
        payload: &'a TerminalPayload,
        next_index: usize,
    },
    V2(CompactGeneratedCursor<'a>),
}

/// A fallible pull iterator over generated events from one validated terminal
/// payload view. It holds no expanded event batch and keeps that payload bound
/// for its entire lifetime, so callers can persist one event at a time.
pub struct TerminalGeneratedEventCursor<'a> {
    inner: TerminalGeneratedEventCursorInner<'a>,
}

impl Iterator for TerminalGeneratedEventCursor<'_> {
    type Item = Result<TerminalGeneratedEventView, TerminalError>;

    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.inner {
            TerminalGeneratedEventCursorInner::V1 {
                payload,
                next_index,
            } => {
                let payload = payload.payload();
                let event = payload.generated_events.get(*next_index).or_else(|| {
                    payload
                        .deferred_events
                        .get(*next_index - payload.generated_events.len())
                })?;
                *next_index += 1;
                Some(Ok(generated_event_to_view(event)))
            }
            TerminalGeneratedEventCursorInner::V2(cursor) => cursor
                .next()
                .map(|event| event.and_then(compact_event_to_view)),
        }
    }
}

impl std::iter::FusedIterator for TerminalGeneratedEventCursor<'_> {}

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
    /// Build the first compact terminal receipt directly from an authenticated
    /// source binding and compact projection inputs. This is an opt-in data
    /// codec; it does not activate a writer or select service routing.
    pub fn new_compact_v2(
        binding: &TerminalBinding,
        input: CompactTerminalInputV2,
    ) -> Result<Self, TerminalError> {
        Self::assemble_compact_v2(binding, input, None)
    }

    /// Typed-error variant of [`Self::new_compact_v2`].
    pub fn new_compact_v2_with_error_data(
        binding: &TerminalBinding,
        input: CompactTerminalInputV2,
        error: &TerminalErrorDataV1,
    ) -> Result<Self, TerminalError> {
        if input.error_json.is_some() {
            return Err(TerminalError::InvalidData);
        }
        super::error_data::binding_preflight(binding, &input.output)?;
        Self::assemble_compact_v2(binding, input, Some(error))
    }

    fn assemble_compact_v2(
        binding: &TerminalBinding,
        input: CompactTerminalInputV2,
        error: Option<&TerminalErrorDataV1>,
    ) -> Result<Self, TerminalError> {
        if input.finished_at_ms < binding.scheduled_at_ms
            || !super::utc_matches(&input.finished_at, input.finished_at_ms)
            || input.attempt < 0
            || input.group_id.as_deref().is_some_and(|group_id| {
                uuid::Uuid::parse_str(group_id)
                    .map_or(true, |parsed| parsed.to_string() != group_id)
            })
            || input.history_result.as_ref().is_some_and(|result| {
                input.status != TerminalStatus::Completed
                    || serde_json::to_vec(result).map_or(true, |bytes| {
                        bytes.len() > MAX_TERMINAL_HISTORY_RESULT_BYTES
                    })
            })
        {
            return Err(TerminalError::InvalidData);
        }

        let error_json = error
            .map(|value| value.publication_json().to_owned())
            .or(input.error_json);
        let source = ScheduleSource::from_bytes_versioned(binding.facts.source_payload.as_bytes())
            .map_err(|_| TerminalError::InvalidSource)?;
        let input_events = versioned_source_projection_events(&source)?;
        let expected = super::compact_projection::expected_lifecycle(&input_events, input.status);
        if input.lifecycle_ids.len() != expected.len() {
            return Err(TerminalError::InvalidIdentity);
        }
        let lifecycle = expected
            .into_iter()
            .zip(input.lifecycle_ids)
            .map(|((input_index, kind), identity)| {
                Ok(CompactGeneratedRefV2 {
                    input_index: u16::try_from(input_index)
                        .map_err(|_| TerminalError::InvalidIdentity)?,
                    kind,
                    external_id: identity.external_id,
                    internal_id: identity.internal_id,
                })
            })
            .collect::<Result<Vec<_>, TerminalError>>()?;
        let compact_projection = CompactProjectionV2::new(CompactProjectionV2Input {
            status: input.status,
            finished_at_ms: input.finished_at_ms,
            function_slug: binding.slug.clone(),
            parent_run_id: binding.identity.run_id.clone(),
            input_events,
            output: input.output.clone(),
            error_json: error_json.clone(),
            lifecycle,
            deferred_events: input.deferred_events,
        })?;
        let payload = CompactTerminalPayloadV2 {
            v: 2,
            source: binding.facts.clone(),
            metadata_identifier: binding.metadata_identifier.clone(),
            status: input.status,
            completed_step_count: 0,
            finished_at_ms: input.finished_at_ms,
            finished_at: input.finished_at,
            output: input.output,
            error_json,
            finish_output: compact_projection.finish_output()?,
            compact_projection,
            attempt: input.attempt,
            group_id: input.group_id,
            history_result: input.history_result,
            error_encoding: error.map(TerminalErrorDataV1::encoding),
        };
        let bytes = super::compact_projection::serialize_capped(&payload, MAX_TERMINAL_BYTES)?;
        let digest = operation::digest(&bytes);
        Self::from_bytes(&bytes, &digest, binding)
    }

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

    /// Validate the complete nested terminal operation, including JSON string
    /// escaping in the envelope, against the native operation byte limit.
    pub fn check_operation_budget(
        &self,
        envelope: &StorageEnvelopeV1,
    ) -> Result<usize, TerminalError> {
        if let PayloadViewInner::V1(payload) = &self.inner {
            return payload.check_operation_budget(envelope);
        }
        if envelope.kind != OperationKind::TerminalIntent
            || envelope.source != *self.source()
            || envelope.semantic.mutation.as_bytes() != self.as_bytes()
        {
            return Err(TerminalError::InvalidData);
        }
        let mut writer = OperationBudgetWriter {
            bytes: 0,
            oversized: false,
        };
        if serde_json::to_writer(&mut writer, envelope).is_err() {
            return Err(if writer.oversized {
                TerminalError::OperationOversize
            } else {
                TerminalError::InvalidData
            });
        }
        Ok(writer.bytes)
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

    /// Create a fallible pull iterator over generated events. V1 entries are
    /// returned through the original decoded event records; V2 prepares its
    /// shared reflection array once and expands each event on demand.
    pub fn generated_cursor(&self) -> Result<TerminalGeneratedEventCursor<'_>, TerminalError> {
        let inner = match &self.inner {
            PayloadViewInner::V1(payload) => TerminalGeneratedEventCursorInner::V1 {
                payload,
                next_index: 0,
            },
            PayloadViewInner::V2 { payload, .. } => TerminalGeneratedEventCursorInner::V2(
                payload.compact_projection.generated_cursor_internal()?,
            ),
        };
        Ok(TerminalGeneratedEventCursor { inner })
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

    let source = ScheduleSource::from_bytes_versioned(binding.facts.source_payload.as_bytes())
        .map_err(|_| TerminalError::InvalidSource)?;
    let source_events = versioned_source_projection_events(&source)?;
    if source_events != compact.input_events {
        return Err(TerminalError::InvalidIdentity);
    }
    // Validate every event's materialized Go wire size while holding only one
    // generated event at a time. Receipt construction and replay stay compact.
    for event in compact.generated_cursor_internal()? {
        event?;
    }
    Ok(())
}

fn versioned_source_projection_events(
    source: &VersionedScheduleSource,
) -> Result<Vec<ProjectionEventV1>, TerminalError> {
    if let Some(raw) = source.internal_event_json() {
        return Ok(vec![ProjectionEventV1::from_json(raw)?]);
    }
    let primary = source.event().map_err(|_| TerminalError::InvalidSource)?;
    schedule_projection_events(&primary, source.batch())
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

struct OperationBudgetWriter {
    bytes: usize,
    oversized: bool,
}

impl Write for OperationBudgetWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self
            .bytes
            .checked_add(bytes.len())
            .is_none_or(|next| next > operation::MAX_OPERATION_BYTES)
        {
            self.oversized = true;
            return Err(io::Error::other(
                "terminal operation exceeds its byte limit",
            ));
        }
        self.bytes += bytes.len();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        operation,
        terminal::{
            CompactDeferredEventV2, CompactGeneratedRefV2, CompactLifecycleKindV2,
            CompactTerminalInputV2, PinnedEventIdentityV1, TerminalInputV1,
        },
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
        let source =
            ScheduleSource::from_bytes_versioned(binding.facts.source_payload.as_bytes()).unwrap();
        let input_events = versioned_source_projection_events(&source).unwrap();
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
            compact_projection: CompactProjectionV2::new(CompactProjectionV2Input {
                status: old.status,
                finished_at_ms: old.finished_at_ms,
                function_slug: binding.slug.clone(),
                parent_run_id: binding.identity.run_id.clone(),
                input_events,
                output: old.output.clone(),
                error_json: old.error_json.clone(),
                lifecycle,
                deferred_events: vec![],
            })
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

    fn scheduled_batch_binding(
        total_events: usize,
        padding_bytes: usize,
    ) -> (TerminalBinding, Vec<ProjectionEventV1>) {
        assert!(total_events > 0);
        let fixture: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/terminal-v1/binding.json"
        ))
        .unwrap();
        let base_facts: crate::operation::SourceFacts =
            serde_json::from_value(fixture["source"].clone()).unwrap();
        let source = ScheduleSource::from_bytes(base_facts.source_payload.as_bytes()).unwrap();
        let ScheduleSource::PublicV1(mut source) = source else {
            panic!("expected a public scheduled source");
        };
        let scheduled_at_ms = source.scheduled_at_ms;
        source.event.id = "scheduled-batch-event-0000".into();
        source.event.name = "test/batched".into();
        source.event.data = serde_json::json!({
            "index": 0,
            "padding": "x".repeat(padding_bytes),
        });
        source.event.ts = scheduled_at_ms - 1;
        source.event.v = Some("input-v1".into());
        source.event.meta = Some(serde_json::json!({
            "sessions": {"source": "primary-session"}
        }));
        let batch_id = ulid::Ulid::from_parts(scheduled_at_ms as u64, 900).to_string();
        let events = (1..total_events)
            .map(|index| crate::schedule::ScheduleBatchEvent {
                internal_event_id: ulid::Ulid::from_parts(
                    scheduled_at_ms as u64,
                    1_000 + index as u128,
                )
                .to_string(),
                event: crate::schedule::ScheduleEvent {
                    id: format!("scheduled-batch-event-{index:04}"),
                    name: crate::schedule::INVOKE_EVENT_NAME.into(),
                    data: serde_json::json!({
                        "_inngest": {"correlation_id": format!("corr-{index}")},
                        "index": index,
                        "padding": "x".repeat(padding_bytes),
                    }),
                    ts: scheduled_at_ms - 1,
                    v: Some("input-v1".into()),
                    user: serde_json::json!({}),
                    meta: Some(serde_json::json!({
                        "sessions": {"source": format!("session-{index}")}
                    })),
                },
            })
            .collect();
        source.batch = Some(ScheduleBatch {
            id: batch_id,
            events,
        });
        let source_bytes = source.to_bytes().unwrap();
        let source_payload = String::from_utf8(source_bytes.clone()).unwrap();
        let prepared = crate::schedule::prepare(&source, scheduled_at_ms).unwrap();
        let facts = crate::operation::SourceFacts {
            authority: crate::operation::SourceAuthority::Schedule { outbox_id: 1 },
            run_id: crate::operation::run_bytes(&source.identity.run_id).unwrap(),
            source_sha256: operation::digest(&source_bytes),
            schedule_sha256: "b".repeat(64),
            source_payload,
        };
        let binding = TerminalBinding::from_data(facts, prepared.metadata()["id"].clone())
            .expect("prepared schedule metadata binds its source and member IDs");
        let versioned = ScheduleSource::from_bytes_versioned(&source_bytes).unwrap();
        let input_events = versioned_source_projection_events(&versioned).unwrap();
        assert_eq!(input_events.len(), total_events);
        (binding, input_events)
    }

    fn lifecycle_ids(
        events: &[ProjectionEventV1],
        status: TerminalStatus,
        finished_at_ms: i64,
    ) -> Vec<PinnedEventIdentityV1> {
        let expected = super::super::compact_projection::expected_lifecycle(events, status);
        expected
            .iter()
            .enumerate()
            .map(|(ordinal, (_, kind))| PinnedEventIdentityV1 {
                external_id: if *kind == CompactLifecycleKindV2::Finished {
                    ulid::Ulid::from_parts(finished_at_ms as u64, 10_000 + ordinal as u128)
                        .to_string()
                } else {
                    "01HF7YAT000000000000000001".into()
                },
                internal_id: ulid::Ulid::from_parts(
                    finished_at_ms as u64,
                    20_000 + ordinal as u128,
                )
                .to_string(),
            })
            .collect()
    }

    fn compact_deferred(timestamp_ms: i64, ordinal: u128) -> CompactDeferredEventV2 {
        let external_id = ulid::Ulid::from_parts(timestamp_ms as u64, 30_000 + ordinal).to_string();
        let internal_id = ulid::Ulid::from_parts(timestamp_ms as u64, 40_000 + ordinal).to_string();
        let delivery_event_json = format!(
            "{{\"id\":{},\"name\":\"inngest/deferred.schedule\",\"data\":{{}},\"ts\":{timestamp_ms}}}",
            serde_json::to_string(&external_id).unwrap(),
        );
        let publication_json = format!(
            "{{\"internal_id\":{},\"account_id\":\"00000000-0000-0000-0000-000000000000\",\"workspace_id\":\"00000000-0000-0000-0000-000000000000\",\"event\":{delivery_event_json}}}",
            serde_json::to_string(&internal_id).unwrap(),
        );
        CompactDeferredEventV2 {
            external_id,
            internal_id,
            publication_json,
            delivery_event_json,
            sql_data_json: "{}".into(),
            sql_user_json: "null".into(),
        }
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
        let expected = generated_event_to_view(&payload.payload().generated_events[0]);
        let mut cursor = view.generated_cursor().unwrap();
        assert_eq!(cursor.next().unwrap().unwrap(), expected);
        assert!(cursor.next().is_none());
        assert_eq!(view.as_bytes(), payload.as_bytes());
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
        let expected = generated_event_to_view(&legacy.payload().generated_events[0]);
        let mut cursor = view.generated_cursor().unwrap();
        assert_eq!(cursor.next().unwrap().unwrap(), expected);
        assert!(cursor.next().is_none());
    }

    #[test]
    fn compact_v2_constructor_builds_canonical_scheduled_batch_without_expansion() {
        let finished_at_ms = 1_700_000_001_000_i64;
        let (binding, input_events) = scheduled_batch_binding(130, 0);
        let ids = lifecycle_ids(&input_events, TerminalStatus::Failed, finished_at_ms);
        let deferred_events = vec![
            compact_deferred(finished_at_ms, 0),
            compact_deferred(finished_at_ms, 1),
        ];
        let view = TerminalPayloadView::new_compact_v2(
            &binding,
            CompactTerminalInputV2 {
                status: TerminalStatus::Failed,
                finished_at_ms,
                finished_at: "2023-11-14T22:13:21.000Z".into(),
                output: TerminalOutputV1::Text("done".into()),
                error_json: None,
                lifecycle_ids: ids,
                deferred_events: deferred_events.clone(),
                attempt: 2,
                group_id: None,
                history_result: None,
            },
        )
        .unwrap();

        let PayloadViewInner::V2 {
            payload,
            bytes,
            digest,
        } = &view.inner
        else {
            panic!("compact constructor returned a V1 payload");
        };
        let canonical = serde_json::to_vec(payload).unwrap();
        assert_eq!(view.version(), 2);
        assert_eq!(
            bytes, &canonical,
            "constructor bytes are canonical serde bytes"
        );
        assert_eq!(view.as_bytes(), canonical);
        assert_eq!(view.digest(), operation::digest(&canonical));
        assert_eq!(view.digest(), digest);
        assert_eq!(view.status(), TerminalStatus::Failed);
        assert_eq!(view.attempt(), 2);
        assert_eq!(view.generated_count(), 262);
        assert_eq!(payload.compact_projection.input_events, input_events);
        assert_eq!(payload.compact_projection.deferred_events, deferred_events);
        assert_eq!(
            payload.compact_projection.lifecycle.len(),
            input_events.len() * 2,
            "one finished and one failed reference per ordinary batch input"
        );

        let round_trip = TerminalPayloadView::from_bytes(&canonical, digest, &binding).unwrap();
        assert_eq!(round_trip.as_bytes(), canonical);
        assert_eq!(round_trip.digest(), digest);
        assert_eq!(round_trip.generated_count(), 262);

        let at_255 = round_trip.generated_at(255).unwrap().unwrap();
        let at_256 = round_trip.generated_at(256).unwrap().unwrap();
        let event_255: Value = serde_json::from_str(&at_255.delivery_event_json).unwrap();
        let event_256: Value = serde_json::from_str(&at_256.delivery_event_json).unwrap();
        assert_eq!(event_255["name"], "inngest/function.failed");
        assert_eq!(event_255["data"]["event"]["id"], input_events[127].id);
        assert_eq!(event_256["name"], "inngest/function.finished");
        assert_eq!(event_256["data"]["event"]["id"], input_events[128].id);
        assert!(event_256.get("v").is_none());
        assert!(
            serde_json::from_str::<Value>(&at_256.publication_json).unwrap()["event"]
                .get("v")
                .is_none()
        );
        assert_eq!(
            event_256["data"]["events"][0]["meta"]["sessions"]["source"], "primary-session",
            "bound input sessions stay in Go reflection data"
        );
        assert_eq!(event_256["data"]["events"][128]["v"], "input-v1");
        assert_eq!(
            event_256["data"]["events"][128]["meta"]["sessions"]["source"],
            "session-128"
        );

        let first_defer = round_trip.generated_at(260).unwrap().unwrap();
        let last_defer = round_trip.generated_at(261).unwrap().unwrap();
        assert_eq!(first_defer.generated_index, 260);
        assert_eq!(last_defer.generated_index, 261);
        assert_eq!(
            serde_json::from_str::<Value>(&first_defer.delivery_event_json).unwrap()["name"],
            "inngest/deferred.schedule"
        );
        assert_eq!(
            first_defer.external_id,
            payload.compact_projection.deferred_events[0].external_id
        );

        let mut tampered: Value = serde_json::from_slice(&canonical).unwrap();
        tampered["compact_projection"]["lifecycle"][0]["input_index"] = 1.into();
        let tampered = serde_json::to_vec(&tampered).unwrap();
        assert!(
            TerminalPayloadView::from_bytes(&tampered, &operation::digest(&tampered), &binding,)
                .is_err()
        );
        assert_eq!(
            TerminalPayloadView::from_bytes(&canonical, &"0".repeat(64), &binding).unwrap_err(),
            TerminalError::DigestMismatch
        );
        let noncanonical = [canonical.as_slice(), b" "].concat();
        assert_eq!(
            TerminalPayloadView::from_bytes(
                &noncanonical,
                &operation::digest(&noncanonical),
                &binding,
            )
            .unwrap_err(),
            TerminalError::NonCanonical
        );

        let mut short_ids = lifecycle_ids(&input_events, TerminalStatus::Failed, finished_at_ms);
        short_ids.pop();
        assert_eq!(
            TerminalPayloadView::new_compact_v2(
                &binding,
                CompactTerminalInputV2 {
                    status: TerminalStatus::Failed,
                    finished_at_ms,
                    finished_at: "2023-11-14T22:13:21.000Z".into(),
                    output: TerminalOutputV1::Absent,
                    error_json: None,
                    lifecycle_ids: short_ids,
                    deferred_events: vec![],
                    attempt: 0,
                    group_id: None,
                    history_result: None,
                },
            )
            .unwrap_err(),
            TerminalError::InvalidIdentity
        );
    }

    #[test]
    fn compact_v2_constructor_keeps_projection_and_terminal_bounds() {
        let finished_at_ms = 1_700_000_001_000_i64;
        let (large_binding, large_events) = scheduled_batch_binding(18, 5_800);
        let oversized_basis = TerminalPayloadView::new_compact_v2(
            &large_binding,
            CompactTerminalInputV2 {
                status: TerminalStatus::Completed,
                finished_at_ms,
                finished_at: "2023-11-14T22:13:21.000Z".into(),
                output: TerminalOutputV1::Absent,
                error_json: None,
                lifecycle_ids: lifecycle_ids(
                    &large_events,
                    TerminalStatus::Completed,
                    finished_at_ms,
                ),
                deferred_events: vec![],
                attempt: 0,
                group_id: None,
                history_result: None,
            },
        );
        assert_eq!(oversized_basis.unwrap_err(), TerminalError::PayloadOversize);

        let (binding, events) = scheduled_batch_binding(1, 0);
        let too_many_defers = (0..21)
            .map(|index| compact_deferred(finished_at_ms, index))
            .collect::<Vec<_>>();
        let too_many = TerminalPayloadView::new_compact_v2(
            &binding,
            CompactTerminalInputV2 {
                status: TerminalStatus::Completed,
                finished_at_ms,
                finished_at: "2023-11-14T22:13:21.000Z".into(),
                output: TerminalOutputV1::Absent,
                error_json: None,
                lifecycle_ids: lifecycle_ids(&events, TerminalStatus::Completed, finished_at_ms),
                deferred_events: too_many_defers,
                attempt: 0,
                group_id: None,
                history_result: None,
            },
        );
        assert_eq!(too_many.unwrap_err(), TerminalError::InvalidData);

        let mut oversized_output = CompactTerminalInputV2 {
            status: TerminalStatus::Completed,
            finished_at_ms,
            finished_at: "2023-11-14T22:13:21.000Z".into(),
            output: TerminalOutputV1::Text("x".repeat(super::super::MAX_FINISH_BYTES + 1)),
            error_json: None,
            lifecycle_ids: lifecycle_ids(&events, TerminalStatus::Completed, finished_at_ms),
            deferred_events: vec![],
            attempt: 0,
            group_id: None,
            history_result: None,
        };
        assert_eq!(
            TerminalPayloadView::new_compact_v2(&binding, oversized_output.clone()).unwrap_err(),
            TerminalError::FinishOversize
        );
        oversized_output.finished_at_ms -= 1;
        assert_eq!(
            TerminalPayloadView::new_compact_v2(&binding, oversized_output).unwrap_err(),
            TerminalError::InvalidData,
            "finish time remains bound to the scheduled source"
        );
    }

    #[test]
    fn v2_operation_budget_counts_the_complete_nested_wire() {
        let finished_at_ms = 1_700_000_001_000_i64;
        let (binding, events) = scheduled_batch_binding(1, 0);
        let view = TerminalPayloadView::new_compact_v2(
            &binding,
            CompactTerminalInputV2 {
                status: TerminalStatus::Completed,
                finished_at_ms,
                finished_at: "2023-11-14T22:13:21.000Z".into(),
                output: TerminalOutputV1::Absent,
                error_json: None,
                lifecycle_ids: lifecycle_ids(&events, TerminalStatus::Completed, finished_at_ms),
                deferred_events: vec![],
                attempt: 0,
                group_id: None,
                history_result: None,
            },
        )
        .unwrap();
        let mut envelope: StorageEnvelopeV1 = serde_json::from_str(include_str!(
            "../../tests/fixtures/operation-storage-v1.json"
        ))
        .unwrap();
        envelope.kind = OperationKind::TerminalIntent;
        envelope.source = view.source().clone();
        envelope.semantic.mutation = String::from_utf8(view.as_bytes().to_vec()).unwrap();
        envelope.prestate = "\"\"".into();
        let initial_size = view.check_operation_budget(&envelope).unwrap();
        envelope.prestate = format!(
            "\"{}\"",
            "x".repeat(operation::MAX_OPERATION_BYTES - initial_size)
        );
        assert_eq!(
            view.check_operation_budget(&envelope).unwrap(),
            operation::MAX_OPERATION_BYTES
        );
        envelope.prestate.insert(1, 'x');
        assert_eq!(
            view.check_operation_budget(&envelope).unwrap_err(),
            TerminalError::OperationOversize
        );
        envelope.semantic.mutation.push(' ');
        assert_eq!(
            view.check_operation_budget(&envelope).unwrap_err(),
            TerminalError::InvalidData
        );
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

    fn deferred_json(
        external_id: &str,
        parent_run_id: &str,
        timestamp_ms: i64,
        ordinal: u32,
    ) -> String {
        let span = format!("{ordinal:016x}");
        let trace = format!("{:032x}", ordinal);
        let data = serde_json::json!({
            "_inngest": {
                "fn_slug": "test/function",
                "parent_app_id": "00000000-0000-4000-c000-000000000000",
                "parent_defer_span": {
                    "tp": format!("00-{trace}-{span}-00"),
                    "dsid": span,
                    "dstp": format!("00-{trace}-{:016x}-00", ordinal + 1),
                },
                "parent_fn_id": "00000000-0000-0000-0000-000000000001",
                "parent_fn_slug": "test/function",
                "parent_run_id": parent_run_id,
            }
        });
        format!(
            r#"{{"id":{},"name":"inngest/deferred.schedule","data":{},"ts":{timestamp_ms}}}"#,
            serde_json::to_string(external_id).unwrap(),
            serde_json::to_string(&data).unwrap(),
        )
    }

    fn source_facts_and_binding(
        source_bytes: Vec<u8>,
        identity: &crate::RunIdentity,
        function: &crate::schedule::ScheduleFunction,
        internal_event_id: &str,
        event_ids: Vec<String>,
        effective_event_id: &str,
    ) -> (crate::operation::SourceFacts, TerminalBinding) {
        let source_payload = String::from_utf8(source_bytes.clone()).unwrap();
        let facts = crate::operation::SourceFacts {
            authority: crate::operation::SourceAuthority::Schedule { outbox_id: 1 },
            run_id: crate::operation::run_bytes(&identity.run_id).unwrap(),
            source_sha256: operation::digest(&source_bytes),
            schedule_sha256: "b".repeat(64),
            source_payload,
        };
        let metadata_identifier = serde_json::json!({
            "runID": identity.run_id,
            "wID": identity.function_id,
            "wv": function.version,
            "evtID": internal_event_id,
            "eventIDs": event_ids,
            "key": format!(
                "{}-{}",
                crate::enqueue::hash_id(&identity.function_id),
                crate::enqueue::hash_id(effective_event_id),
            ),
            "aID": identity.account_id,
            "wsID": identity.env_id,
            "appID": identity.app_id,
            "pf": function.priority(),
        })
        .to_string();
        let binding = TerminalBinding::from_data(facts.clone(), metadata_identifier).unwrap();
        (facts, binding)
    }

    fn compact_receipt(
        binding: &TerminalBinding,
        input_events: Vec<ProjectionEventV1>,
    ) -> CompactTerminalPayloadV2 {
        let finished_at_ms = 1_700_000_002_000_i64;
        let lifecycle = input_events
            .first()
            .map(|_| {
                vec![CompactGeneratedRefV2 {
                    input_index: 0,
                    kind: CompactLifecycleKindV2::Finished,
                    external_id: ulid::Ulid::from_parts(finished_at_ms as u64, 100).to_string(),
                    internal_id: ulid::Ulid::from_parts(finished_at_ms as u64, 200).to_string(),
                }]
            })
            .unwrap_or_default();
        let compact = CompactProjectionV2::new(CompactProjectionV2Input {
            status: TerminalStatus::Completed,
            finished_at_ms,
            function_slug: binding.slug.clone(),
            parent_run_id: binding.identity.run_id.clone(),
            input_events,
            output: TerminalOutputV1::Absent,
            error_json: None,
            lifecycle,
            deferred_events: vec![],
        })
        .unwrap();
        let finish_output = compact.finish_output().unwrap();
        CompactTerminalPayloadV2 {
            v: 2,
            source: binding.facts.clone(),
            metadata_identifier: binding.metadata_identifier.clone(),
            status: TerminalStatus::Completed,
            completed_step_count: 0,
            finished_at_ms,
            finished_at: "2023-11-14T22:13:22.000Z".into(),
            output: TerminalOutputV1::Absent,
            error_json: None,
            finish_output,
            compact_projection: compact,
            attempt: 0,
            group_id: None,
            history_result: None,
            error_encoding: None,
        }
    }

    fn compact_single_versioned_binding() -> (TerminalBinding, Vec<ProjectionEventV1>) {
        let mut legacy: crate::terminal::InternalSourceV2 = serde_json::from_str(include_str!(
            "../../tests/fixtures/terminal-v1/internal-source-v2.json"
        ))
        .unwrap();
        let parent_run_id = legacy.provenance.parent_run_id.clone();
        legacy.event_json = deferred_json(
            &legacy.provenance.external_event_id,
            &parent_run_id,
            legacy.received_at_ms,
            1,
        );
        legacy.provenance.status = TerminalStatus::Completed;
        legacy.provenance.generated_index = 2;
        let mut source = crate::terminal::InternalSourceVersionedV2::from_legacy(legacy);
        let crate::terminal::TerminalProvenanceWire::V1(provenance) = source.provenance.clone()
        else {
            panic!("expected legacy V1 provenance before compacting");
        };
        source.provenance = crate::terminal::TerminalProvenanceWire::V2(
            crate::terminal::TerminalProvenanceV2::from_v1_for_compact_parent(&provenance),
        );
        let source_bytes = source.to_bytes().unwrap();
        let source = crate::schedule::VersionedScheduleSource::from_bytes(&source_bytes).unwrap();
        let events = versioned_source_projection_events(&source).unwrap();
        let batch = source.batch();
        let event_ids =
            crate::schedule::source_internal_event_ids(source.internal_event_id(), batch);
        let effective_event_id = events[0].id.clone();
        let (_, binding) = source_facts_and_binding(
            source_bytes,
            source.identity(),
            source.function(),
            source.internal_event_id(),
            event_ids,
            &effective_event_id,
        );
        (binding, events)
    }

    fn compact_mixed_v4_versioned_binding() -> (TerminalBinding, Vec<ProjectionEventV1>) {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/terminal-v1/binding.json"
        ))
        .unwrap();
        let facts: crate::operation::SourceFacts =
            serde_json::from_value(fixture["source"].clone()).unwrap();
        let mut schedule =
            crate::schedule::ScheduleSourceV1::from_bytes(facts.source_payload.as_bytes()).unwrap();
        schedule.identity.run_id = "01HF7YATZ8000000000000001Z".into();
        schedule.received_at_ms = 1_700_000_001_000;
        schedule.scheduled_at_ms = 1_700_000_001_000;

        let mut batch_events = Vec::new();
        let mut members = vec![crate::terminal::InternalBatchMemberV1 {
            event_json: None,
            provenance: None,
        }];
        for (index, (external_id, internal_id)) in [
            ("01HF7YATZ8000000000000001A", "01HF7YATZ8000000000000001B"),
            ("01HF7YATZ8000000000000001C", "01HF7YATZ8000000000000001E"),
        ]
        .into_iter()
        .enumerate()
        {
            let raw = deferred_json(
                external_id,
                "01HF7YAT000000000000000001",
                schedule.received_at_ms,
                u32::try_from(index + 1).unwrap(),
            );
            let event = ProjectionEventV1::from_json(&raw).unwrap();
            batch_events.push(crate::schedule::ScheduleBatchEvent {
                internal_event_id: internal_id.into(),
                event: crate::schedule::ScheduleEvent {
                    id: event.id.clone(),
                    name: event.name.clone(),
                    data: event.data.clone().unwrap(),
                    ts: event.ts,
                    v: None,
                    user: serde_json::json!({}),
                    meta: None,
                },
            });
            members.push(crate::terminal::InternalBatchMemberV1 {
                event_json: Some(raw),
                provenance: Some(crate::terminal::TerminalProvenanceV1 {
                    v: 1,
                    parent_run_id: "01HF7YAT000000000000000001".into(),
                    parent_outbox_id: 1,
                    parent_source_sha256: "a".repeat(64),
                    parent_schedule_sha256: "b".repeat(64),
                    terminal_sha256: "c".repeat(64),
                    status: TerminalStatus::Completed,
                    generated_index: u8::try_from(index + 2).unwrap(),
                    event_rowid: i64::try_from(index + 1).unwrap(),
                    external_event_id: external_id.into(),
                    internal_event_id: internal_id.into(),
                }),
            });
        }
        schedule.batch = Some(crate::schedule::ScheduleBatch {
            id: "01HF7YATZ8000000000000001Y".into(),
            events: batch_events,
        });
        let legacy = crate::terminal::InternalScheduleBatchV4 {
            v: 4,
            schedule,
            members,
        };
        let mut versioned = crate::terminal::InternalScheduleBatchVersionedV4::from_legacy(legacy);
        let Some(crate::terminal::TerminalProvenanceWire::V1(old)) =
            versioned.members[2].provenance.clone()
        else {
            panic!("expected legacy V1 provenance before mixing");
        };
        let mut compact = crate::terminal::TerminalProvenanceV2::from_v1_for_compact_parent(&old);
        compact.generated_index = 3;
        versioned.members[2].provenance =
            Some(crate::terminal::TerminalProvenanceWire::V2(compact));
        let source_bytes = versioned.to_bytes().unwrap();
        let source = crate::schedule::VersionedScheduleSource::from_bytes(&source_bytes).unwrap();
        let events = versioned_source_projection_events(&source).unwrap();
        let event_ids =
            crate::schedule::source_internal_event_ids(source.internal_event_id(), source.batch());
        let effective_event_id = source.batch().unwrap().id.clone();
        let (_, binding) = source_facts_and_binding(
            source_bytes,
            source.identity(),
            source.function(),
            source.internal_event_id(),
            event_ids,
            &effective_event_id,
        );
        (binding, events)
    }

    fn assert_v2_receipt_cursor(
        receipt_binding: &TerminalBinding,
        input_events: Vec<ProjectionEventV1>,
    ) {
        let expected_input_ids = input_events
            .iter()
            .map(|event| event.id.clone())
            .collect::<Vec<_>>();
        let payload = compact_receipt(receipt_binding, input_events);
        let (bytes, digest) = encoded(&payload);
        let view = TerminalPayloadView::from_bytes(&bytes, &digest, receipt_binding).unwrap();
        assert_eq!(view.version(), 2);
        assert_eq!(view.as_bytes(), bytes);
        assert_eq!(view.digest(), digest);

        let expected = (0..view.generated_count())
            .map(|index| {
                view.generated_at(u16::try_from(index).unwrap())
                    .unwrap()
                    .unwrap()
            })
            .collect::<Vec<_>>();
        let actual = view
            .generated_cursor()
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(actual, expected);
        let generated: Value = serde_json::from_str(&actual[0].delivery_event_json).unwrap();
        assert_eq!(
            generated["data"]["event"]["id"].as_str().unwrap(),
            expected_input_ids[0]
        );
        let actual_input_ids = generated["data"]["events"]
            .as_array()
            .unwrap()
            .iter()
            .map(|event| event["id"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>();
        assert_eq!(actual_input_ids, expected_input_ids);

        let wrong_binding = binding();
        assert!(TerminalPayloadView::from_bytes(&bytes, &digest, &wrong_binding).is_err());
    }

    #[test]
    fn v2_receipt_cursor_accepts_compact_single_versioned_source_and_rejects_wrong_binding() {
        let (binding, events) = compact_single_versioned_binding();
        assert_v2_receipt_cursor(&binding, events);
    }

    #[test]
    fn v2_receipt_cursor_accepts_mixed_v4_versioned_source_and_rejects_wrong_binding() {
        let (binding, events) = compact_mixed_v4_versioned_binding();
        assert_v2_receipt_cursor(&binding, events);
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
