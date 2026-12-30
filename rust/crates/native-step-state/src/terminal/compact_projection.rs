//! Inactive compact finalization projection codec. It records a shared input
//! basis once and expands one Go-compatible lifecycle event at a time.
use super::{
    MAX_EVENT_BYTES, MAX_TERMINAL_BYTES, ProjectionEventV1, TerminalError, TerminalOutputV1,
    TerminalStatus, projection,
};
use crate::{operation, run_state, schedule};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::io::{self, Write};

/// Local direct scheduling admits at most 1,000 batch members. Go can emit one
/// finished event per eligible input and one additional failed/cancelled event
/// for each eligible input, followed by up to twenty deferred events.
pub const MAX_COMPACT_FINALIZE_EVENTS: usize =
    schedule::MAX_BATCH_EVENTS * 2 + run_state::MAX_DEFERS_PER_RUN;
/// Same cumulative batch admission bound used by `inngest-service::batch`.
/// Keeping it here prevents an inactive V2 codec from accepting a basis that
/// the current Rust scheduler cannot admit.
pub const MAX_COMPACT_INPUT_BYTES: usize = 96 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CompactLifecycleKindV2 {
    Finished,
    Failed,
    Cancelled,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompactGeneratedRefV2 {
    pub input_index: u16,
    pub kind: CompactLifecycleKindV2,
    pub external_id: String,
    pub internal_id: String,
}

/// A deferred event is stored once in its existing canonical projection shape.
/// Its generated index is derived after lifecycle references during expansion.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompactDeferredEventV2 {
    pub external_id: String,
    pub internal_id: String,
    pub publication_json: String,
    pub delivery_event_json: String,
    pub sql_data_json: String,
    pub sql_user_json: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompactGeneratedEventV2 {
    pub generated_index: u16,
    pub input_index: Option<u16>,
    pub external_id: String,
    pub internal_id: String,
    pub publication_json: String,
    pub delivery_event_json: String,
    pub sql_data_json: String,
    pub sql_user_json: String,
}

/// V2 keeps the shared event batch and common response data once, then stores
/// only ordered input/kind/identity references for the Go lifecycle fanout.
/// This type is intentionally not wired into the terminal authority path yet.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompactProjectionV2 {
    pub v: u32,
    pub status: TerminalStatus,
    pub finished_at_ms: i64,
    pub function_slug: String,
    pub parent_run_id: String,
    pub input_events: Vec<ProjectionEventV1>,
    pub output: TerminalOutputV1,
    pub error_json: Option<String>,
    pub lifecycle: Vec<CompactGeneratedRefV2>,
    pub deferred_events: Vec<CompactDeferredEventV2>,
}

/// Input values for a compact projection. Keeping the constructor input in a
/// named type makes the shared projection basis explicit at call sites.
#[derive(Clone, Debug, PartialEq)]
pub struct CompactProjectionV2Input {
    pub status: TerminalStatus,
    pub finished_at_ms: i64,
    pub function_slug: String,
    pub parent_run_id: String,
    pub input_events: Vec<ProjectionEventV1>,
    pub output: TerminalOutputV1,
    pub error_json: Option<String>,
    pub lifecycle: Vec<CompactGeneratedRefV2>,
    pub deferred_events: Vec<CompactDeferredEventV2>,
}

impl CompactProjectionV2 {
    pub fn new(input: CompactProjectionV2Input) -> Result<Self, TerminalError> {
        let value = Self {
            v: 2,
            status: input.status,
            finished_at_ms: input.finished_at_ms,
            function_slug: input.function_slug,
            parent_run_id: input.parent_run_id,
            input_events: input.input_events,
            output: input.output,
            error_json: input.error_json,
            lifecycle: input.lifecycle,
            deferred_events: input.deferred_events,
        };
        value.validate()?;
        Ok(value)
    }

    pub fn finish_output(&self) -> Result<String, TerminalError> {
        self.validate()?;
        Ok(projection::output(&self.output)?.0)
    }

    pub fn as_bytes(&self) -> Result<Vec<u8>, TerminalError> {
        self.validate()?;
        serialize_capped(self, MAX_TERMINAL_BYTES)
    }

    pub fn digest(&self) -> Result<String, TerminalError> {
        Ok(operation::digest(&self.as_bytes()?))
    }

    pub fn from_bytes(bytes: &[u8], expected_digest: &str) -> Result<Self, TerminalError> {
        if bytes.len() > MAX_TERMINAL_BYTES {
            return Err(TerminalError::PayloadOversize);
        }
        if operation::digest(bytes) != expected_digest {
            return Err(TerminalError::DigestMismatch);
        }
        let value: Self = serde_json::from_slice(bytes).map_err(|_| TerminalError::InvalidData)?;
        value.validate()?;
        if !is_canonical_bytes(&value, bytes)? {
            return Err(TerminalError::NonCanonical);
        }
        Ok(value)
    }

    /// Expand in Go order without retaining the whole fanout in memory.
    pub fn for_each_generated(
        &self,
        mut emit: impl FnMut(CompactGeneratedEventV2) -> Result<(), TerminalError>,
    ) -> Result<(), TerminalError> {
        for event in self.generated_cursor()? {
            emit(event?)?;
        }
        Ok(())
    }

    /// Create a fallible pull cursor over the ordered lifecycle-then-deferred
    /// stream. The shared Go reflection array is encoded once and held by the
    /// cursor; each call to `next` materializes at most one generated event.
    pub fn generated_cursor(
        &self,
    ) -> Result<
        impl Iterator<Item = Result<CompactGeneratedEventV2, TerminalError>> + '_,
        TerminalError,
    > {
        self.generated_cursor_internal()
    }

    pub(super) fn generated_cursor_internal(
        &self,
    ) -> Result<CompactGeneratedCursor<'_>, TerminalError> {
        self.generated_cursor_with_reflection(ProjectionEventV1::reflection_json)
    }

    fn generated_cursor_with_reflection(
        &self,
        mut reflect: impl FnMut(&ProjectionEventV1) -> Result<String, TerminalError>,
    ) -> Result<CompactGeneratedCursor<'_>, TerminalError> {
        self.validate()?;
        let (finish_output, result_json) = projection::output(&self.output)?;
        if finish_output.len() > super::MAX_FINISH_BYTES {
            return Err(TerminalError::FinishOversize);
        }
        let error_json = validate_error_json(self.error_json.as_deref())?;
        let reflected_input_events_json = reflection_events_json(&self.input_events, &mut reflect)?;
        Ok(CompactGeneratedCursor {
            projection: self,
            next_index: 0,
            failed: false,
            reflected_input_events_json,
            result_json,
            error_json,
        })
    }

    /// Number of events in the ordered lifecycle-then-deferred stream.
    pub fn generated_count(&self) -> usize {
        self.lifecycle.len() + self.deferred_events.len()
    }

    /// Materialize one event after validating the complete compact projection.
    /// This is the lazy access path for receipt readers; callers need not retain
    /// a vector containing every expanded lifecycle event.
    pub fn generated_at(
        &self,
        index: usize,
    ) -> Result<Option<CompactGeneratedEventV2>, TerminalError> {
        self.validate()?;
        if index >= self.generated_count() {
            return Ok(None);
        }
        self.generated_at_validated(
            u16::try_from(index).map_err(|_| TerminalError::InvalidIdentity)?,
        )
    }

    pub(crate) fn validate_for_payload(&self) -> Result<(), TerminalError> {
        self.validate()
    }

    /// The containing terminal payload validates this projection once, then
    /// uses this helper for indexed reads without rescanning the event basis.
    pub(crate) fn generated_at_validated(
        &self,
        index: u16,
    ) -> Result<Option<CompactGeneratedEventV2>, TerminalError> {
        let index = usize::from(index);
        if index < self.lifecycle.len() {
            return self
                .materialize_lifecycle(index as u16, &self.lifecycle[index])
                .map(Some);
        }
        let deferred_index = index.saturating_sub(self.lifecycle.len());
        let Some(deferred) = self.deferred_events.get(deferred_index) else {
            return Ok(None);
        };
        Ok(Some(CompactGeneratedEventV2 {
            generated_index: u16::try_from(index).map_err(|_| TerminalError::InvalidIdentity)?,
            input_index: None,
            external_id: deferred.external_id.clone(),
            internal_id: deferred.internal_id.clone(),
            publication_json: deferred.publication_json.clone(),
            delivery_event_json: deferred.delivery_event_json.clone(),
            sql_data_json: deferred.sql_data_json.clone(),
            sql_user_json: deferred.sql_user_json.clone(),
        }))
    }

    fn materialize_lifecycle(
        &self,
        generated_index: u16,
        reference: &CompactGeneratedRefV2,
    ) -> Result<CompactGeneratedEventV2, TerminalError> {
        let (finish_output, result_json) = projection::output(&self.output)?;
        if finish_output.len() > super::MAX_FINISH_BYTES {
            return Err(TerminalError::FinishOversize);
        }
        let error_json = validate_error_json(self.error_json.as_deref())?;
        let reflected_input_events_json =
            reflection_events_json(&self.input_events, ProjectionEventV1::reflection_json)?;
        self.materialize_lifecycle_prepared(
            generated_index,
            reference,
            &reflected_input_events_json,
            result_json.as_deref(),
            error_json.as_deref(),
        )
    }

    fn materialize_lifecycle_prepared(
        &self,
        generated_index: u16,
        reference: &CompactGeneratedRefV2,
        reflected_input_events_json: &str,
        result_json: Option<&str>,
        error_json: Option<&str>,
    ) -> Result<CompactGeneratedEventV2, TerminalError> {
        let event = &self.input_events[usize::from(reference.input_index)];
        let name = match reference.kind {
            CompactLifecycleKindV2::Finished => "inngest/function.finished",
            CompactLifecycleKindV2::Failed => "inngest/function.failed",
            CompactLifecycleKindV2::Cancelled => "inngest/function.cancelled",
        };
        let mut data = BTreeMap::from([
            (
                "_inngest",
                format!(
                    "{{\"status\":{}}}",
                    projection::quote(self.status.as_str())?
                ),
            ),
            ("event", event.map_json()?),
            ("events", reflected_input_events_json.to_owned()),
            ("function_id", projection::quote(&self.function_slug)?),
            ("run_id", projection::quote(&self.parent_run_id)?),
        ]);
        if let Some(correlation_id) = projection::invoke_correlation_id(event) {
            data.insert("correlation_id", projection::quote(correlation_id)?);
        }
        if let Some(result) = result_json {
            data.insert("result", result.to_owned());
        }
        if let Some(error) = error_json {
            data.insert("error", error.to_owned());
        }
        let data = projection::object(data);
        let event_json = format!(
            "{{\"id\":{},\"name\":{},\"data\":{},\"ts\":{}}}",
            projection::quote(&reference.external_id)?,
            projection::quote(name)?,
            data,
            self.finished_at_ms
        );
        let publication_json = format!(
            "{{\"internal_id\":{},\"account_id\":\"00000000-0000-0000-0000-000000000000\",\"workspace_id\":\"00000000-0000-0000-0000-000000000000\",\"event\":{event_json}}}",
            projection::quote(&reference.internal_id)?
        );
        if publication_json.len() > MAX_EVENT_BYTES {
            return Err(TerminalError::EventOversize);
        }
        let data_value: Value =
            serde_json::from_str(&data).map_err(|_| TerminalError::UnsupportedRepresentation)?;
        let sql_data_json = projection::encode(&data_value)?;
        let delivery_event_json = format!(
            "{{\"id\":{},\"name\":{},\"data\":{},\"ts\":{}}}",
            projection::quote(&reference.external_id)?,
            projection::quote(name)?,
            sql_data_json,
            self.finished_at_ms
        );
        if delivery_event_json.len() > MAX_EVENT_BYTES {
            return Err(TerminalError::EventOversize);
        }
        Ok(CompactGeneratedEventV2 {
            generated_index,
            input_index: Some(reference.input_index),
            external_id: reference.external_id.clone(),
            internal_id: reference.internal_id.clone(),
            publication_json,
            delivery_event_json,
            sql_data_json,
            sql_user_json: "null".into(),
        })
    }

    fn validate(&self) -> Result<(), TerminalError> {
        if self.v != 2
            || !super::valid_ms(self.finished_at_ms)
            || self.function_slug.is_empty()
            || self.function_slug.len() > 1024
            || !projection::valid_run(&self.parent_run_id)
            || self.input_events.len() > schedule::MAX_BATCH_EVENTS
            || self.deferred_events.len() > run_state::MAX_DEFERS_PER_RUN
            || self.lifecycle.len() + self.deferred_events.len() > MAX_COMPACT_FINALIZE_EVENTS
        {
            return Err(TerminalError::InvalidData);
        }
        let mut batch_bytes = 0_usize;
        for event in &self.input_events {
            event.validate()?;
            let (rust_bytes, go_bytes, mapped_bytes) = projection_event_map_sizes(event)?;
            batch_bytes = batch_bytes
                .checked_add(
                    rust_bytes
                        .max(go_bytes)
                        .max(mapped_bytes)
                        .saturating_add(128),
                )
                .ok_or(TerminalError::PayloadOversize)?;
            if batch_bytes > MAX_COMPACT_INPUT_BYTES {
                return Err(TerminalError::PayloadOversize);
            }
            let mapped = event.map_json()?;
            debug_assert_eq!(mapped.len(), mapped_bytes);
        }
        match &self.output {
            TerminalOutputV1::Text(text) if text.len() > super::MAX_FINISH_BYTES => {
                return Err(TerminalError::FinishOversize);
            }
            TerminalOutputV1::Object(raw) if raw.len() > MAX_EVENT_BYTES => {
                return Err(TerminalError::EventOversize);
            }
            _ => {}
        }
        let (finish_output, _) = projection::output(&self.output)?;
        if finish_output.len() > super::MAX_FINISH_BYTES {
            return Err(TerminalError::FinishOversize);
        }
        validate_error_json(self.error_json.as_deref())?;
        let expected = expected_lifecycle(&self.input_events, self.status);
        if expected.len() != self.lifecycle.len() {
            return Err(TerminalError::InvalidIdentity);
        }
        let mut internal_ids = std::collections::BTreeSet::<String>::new();
        let mut external_ids = std::collections::BTreeSet::<String>::new();
        for (reference, (input_index, kind)) in self.lifecycle.iter().zip(expected) {
            if usize::from(reference.input_index) != input_index || reference.kind != kind {
                return Err(TerminalError::InvalidIdentity);
            }
            if !projection::valid_run(&reference.external_id)
                || !projection::valid_run(&reference.internal_id)
                || reference.internal_id == self.parent_run_id
                || !internal_ids.insert(reference.internal_id.clone())
            {
                return Err(TerminalError::InvalidIdentity);
            }
            match reference.kind {
                CompactLifecycleKindV2::Finished => {
                    // Go creates a fresh external ID for every finished row.
                    // Failed/cancelled rows intentionally share the parent ID.
                    if reference.external_id == self.parent_run_id
                        || crate::enqueue::ulid_time(&reference.external_id)
                            != Some(self.finished_at_ms)
                        || !external_ids.insert(reference.external_id.clone())
                    {
                        return Err(TerminalError::InvalidIdentity);
                    }
                }
                CompactLifecycleKindV2::Failed | CompactLifecycleKindV2::Cancelled => {
                    if reference.external_id != self.parent_run_id {
                        return Err(TerminalError::InvalidIdentity);
                    }
                }
            }
        }
        for deferred in &self.deferred_events {
            validate_deferred(
                deferred,
                &self.parent_run_id,
                &mut external_ids,
                &mut internal_ids,
            )?;
        }
        Ok(())
    }
}

/// A bounded pull iterator. It keeps only the compact projection, its one
/// shared reflection array, and one event while `next` is running.
#[derive(Debug)]
pub(crate) struct CompactGeneratedCursor<'a> {
    projection: &'a CompactProjectionV2,
    next_index: usize,
    failed: bool,
    reflected_input_events_json: String,
    result_json: Option<String>,
    error_json: Option<String>,
}

impl Iterator for CompactGeneratedCursor<'_> {
    type Item = Result<CompactGeneratedEventV2, TerminalError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed || self.next_index >= self.projection.generated_count() {
            return None;
        }

        let generated_index = match u16::try_from(self.next_index) {
            Ok(index) => index,
            Err(_) => {
                self.failed = true;
                return Some(Err(TerminalError::InvalidIdentity));
            }
        };
        let result = if usize::from(generated_index) < self.projection.lifecycle.len() {
            self.projection.materialize_lifecycle_prepared(
                generated_index,
                &self.projection.lifecycle[usize::from(generated_index)],
                &self.reflected_input_events_json,
                self.result_json.as_deref(),
                self.error_json.as_deref(),
            )
        } else {
            self.projection
                .generated_at_validated(generated_index)
                .and_then(|event| event.ok_or(TerminalError::InvalidIdentity))
        };

        match result {
            Ok(event) => {
                self.next_index += 1;
                Some(Ok(event))
            }
            Err(error) => {
                self.failed = true;
                Some(Err(error))
            }
        }
    }
}

impl std::iter::FusedIterator for CompactGeneratedCursor<'_> {}

fn reflection_events_json(
    input_events: &[ProjectionEventV1],
    mut reflect: impl FnMut(&ProjectionEventV1) -> Result<String, TerminalError>,
) -> Result<String, TerminalError> {
    let mut json = String::new();
    json.push('[');
    for (index, event) in input_events.iter().enumerate() {
        if index != 0 {
            json.push(',');
        }
        json.push_str(&reflect(event)?);
    }
    json.push(']');
    Ok(json)
}

pub(super) fn expected_lifecycle(
    events: &[ProjectionEventV1],
    status: TerminalStatus,
) -> Vec<(usize, CompactLifecycleKindV2)> {
    let mut expected = Vec::new();
    for (index, event) in events.iter().enumerate() {
        if matches!(
            event.name.as_str(),
            "inngest/function.finished" | "inngest/function.failed"
        ) || (index > 0 && projection::invoke_correlation_id(event).is_none())
        {
            continue;
        }
        expected.push((index, CompactLifecycleKindV2::Finished));
        match status {
            TerminalStatus::Completed => {}
            TerminalStatus::Failed => expected.push((index, CompactLifecycleKindV2::Failed)),
            TerminalStatus::Cancelled => expected.push((index, CompactLifecycleKindV2::Cancelled)),
        }
    }
    expected
}

fn validate_error_json(raw: Option<&str>) -> Result<Option<String>, TerminalError> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    if raw.len() > super::MAX_FINISH_BYTES {
        return Err(TerminalError::FinishOversize);
    }
    let value = projection::parse_value(raw)?;
    if !value.as_object().is_some_and(|object| {
        !object.is_empty() && object.len() <= 16 && object.values().all(Value::is_string)
    }) {
        return Err(TerminalError::UnsupportedRepresentation);
    }
    let canonical = projection::encode(&value)?;
    if canonical != raw {
        return Err(TerminalError::NonCanonical);
    }
    Ok(Some(canonical))
}

fn projection_event_map_sizes(
    event: &ProjectionEventV1,
) -> Result<(usize, usize, usize), TerminalError> {
    let data = event.data.as_ref();
    let user = event.user.as_ref();
    let mut rust = EventMapLength::new();
    let mut go = EventMapLength::new();
    let mut mapped = EventMapLength::new();
    rust.insert("data", value_json_len_or_empty(data, false)?)?;
    go.insert("data", value_json_len_or_empty(data, true)?)?;
    mapped.insert("data", value_json_len_or_empty(data, true)?)?;
    let rust_id_len = json_string_len(&event.id, false)?;
    let go_id_len = json_string_len(&event.id, true)?;
    rust.insert("id", rust_id_len)?;
    go.insert("id", go_id_len)?;
    mapped.insert("id", go_id_len)?;
    let rust_name_len = json_string_len(&event.name, false)?;
    let go_name_len = json_string_len(&event.name, true)?;
    rust.insert("name", rust_name_len)?;
    go.insert("name", go_name_len)?;
    mapped.insert("name", go_name_len)?;
    let rust_timestamp = event.ts.to_string().len();
    rust.insert("ts", rust_timestamp)?;
    mapped.insert("ts", rust_timestamp)?;
    let go_timestamp = serde_json::Number::from_f64(event.ts as f64)
        .map(Value::Number)
        .ok_or(TerminalError::InvalidData)?;
    let mut timestamp_nodes = 32;
    go.insert(
        "ts",
        value_json_len(&go_timestamp, true, 0, &mut timestamp_nodes)?,
    )?;
    rust.insert("user", value_json_len_or_empty(user, false)?)?;
    go.insert("user", value_json_len_or_empty(user, true)?)?;
    mapped.insert("user", value_json_len_or_empty(user, true)?)?;
    if !event.v.is_empty() {
        rust.insert("v", json_string_len(&event.v, false)?)?;
        let version_len = json_string_len(&event.v, true)?;
        go.insert("v", version_len)?;
        mapped.insert("v", version_len)?;
    }
    if let Some(sessions) = &event.meta.sessions {
        let mut rust_nodes = 32;
        let mut go_nodes = 32;
        let sessions_len = value_json_len(sessions, false, 0, &mut rust_nodes)?;
        let go_sessions_len = value_json_len(sessions, true, 0, &mut go_nodes)?;
        let key_len = json_string_len("sessions", false)?;
        let go_key_len = json_string_len("sessions", true)?;
        rust.insert("meta", 2 + key_len + 1 + sessions_len)?;
        go.insert("meta", 2 + go_key_len + 1 + go_sessions_len)?;
        mapped.insert("meta", 2 + go_key_len + 1 + go_sessions_len)?;
    }
    Ok((rust.finish()?, go.finish()?, mapped.finish()?))
}

struct EventMapLength {
    bytes: usize,
    fields: usize,
}

impl EventMapLength {
    fn new() -> Self {
        Self {
            bytes: 2,
            fields: 0,
        }
    }

    fn insert(&mut self, key: &str, value_bytes: usize) -> Result<(), TerminalError> {
        let key_bytes = json_string_len(key, false)?;
        if self.fields != 0 {
            self.bytes = self
                .bytes
                .checked_add(1)
                .ok_or(TerminalError::PayloadOversize)?;
        }
        self.bytes = self
            .bytes
            .checked_add(key_bytes)
            .and_then(|bytes| bytes.checked_add(1))
            .and_then(|bytes| bytes.checked_add(value_bytes))
            .ok_or(TerminalError::PayloadOversize)?;
        self.fields += 1;
        Ok(())
    }

    fn finish(self) -> Result<usize, TerminalError> {
        Ok(self.bytes)
    }
}

fn value_json_len_or_empty(value: Option<&Value>, go: bool) -> Result<usize, TerminalError> {
    match value {
        Some(value) => {
            let mut nodes = 32768;
            value_json_len(value, go, 0, &mut nodes)
        }
        None => Ok(2),
    }
}

fn value_json_len(
    value: &Value,
    go: bool,
    depth: usize,
    nodes: &mut usize,
) -> Result<usize, TerminalError> {
    if depth > 64 || *nodes == 0 {
        return Err(TerminalError::UnsupportedRepresentation);
    }
    *nodes -= 1;
    match value {
        Value::Null => Ok(4),
        Value::Bool(false) => Ok(5),
        Value::Bool(true) => Ok(4),
        Value::Number(_) if go => crate::go_json::go_json(value)
            .map(|encoded| encoded.len())
            .map_err(|_| TerminalError::UnsupportedRepresentation),
        Value::Number(number) => Ok(number.to_string().len()),
        Value::String(value) => json_string_len(value, go),
        Value::Array(values) => {
            let mut bytes = 2_usize;
            for (index, child) in values.iter().enumerate() {
                if index != 0 {
                    bytes = bytes.checked_add(1).ok_or(TerminalError::PayloadOversize)?;
                }
                bytes = bytes
                    .checked_add(value_json_len(child, go, depth + 1, nodes)?)
                    .ok_or(TerminalError::PayloadOversize)?;
            }
            Ok(bytes)
        }
        Value::Object(values) => {
            let mut bytes = 2_usize;
            for (index, (key, child)) in values.iter().enumerate() {
                if index != 0 {
                    bytes = bytes.checked_add(1).ok_or(TerminalError::PayloadOversize)?;
                }
                let key_bytes = json_string_len(key, go)?;
                let child_bytes = value_json_len(child, go, depth + 1, nodes)?;
                bytes = bytes
                    .checked_add(key_bytes)
                    .and_then(|bytes| bytes.checked_add(1))
                    .and_then(|bytes| bytes.checked_add(child_bytes))
                    .ok_or(TerminalError::PayloadOversize)?;
            }
            Ok(bytes)
        }
    }
}

fn json_string_len(value: &str, go: bool) -> Result<usize, TerminalError> {
    let mut bytes = 2_usize;
    for character in value.chars() {
        let add = match character {
            '"' | '\\' | '\u{08}' | '\t' | '\n' | '\u{0c}' | '\r' => 2,
            '\u{00}'..='\u{1f}' => 6,
            '<' | '>' | '&' if go => 6,
            '\u{2028}' | '\u{2029}' if go => 6,
            _ => character.len_utf8(),
        };
        bytes = bytes
            .checked_add(add)
            .ok_or(TerminalError::PayloadOversize)?;
    }
    Ok(bytes)
}

fn validate_deferred(
    event: &CompactDeferredEventV2,
    parent_run_id: &str,
    external_ids: &mut std::collections::BTreeSet<String>,
    internal_ids: &mut std::collections::BTreeSet<String>,
) -> Result<(), TerminalError> {
    // Go derives this ULID from (parent run ID, defer hashed ID), but the
    // compact projection intentionally carries neither defer state nor the
    // hashed ID. Check ULID shape here without guessing the derivation.
    if !projection::valid_run(&event.external_id)
        || !projection::valid_run(&event.internal_id)
        || event.internal_id == parent_run_id
        || event.external_id == parent_run_id
        || !external_ids.insert(event.external_id.clone())
        || !internal_ids.insert(event.internal_id.clone())
        || event.publication_json.len() > MAX_EVENT_BYTES
        || event.delivery_event_json.len() > MAX_EVENT_BYTES
        || event.sql_data_json.len() > MAX_EVENT_BYTES
        || event.sql_user_json.len() > MAX_EVENT_BYTES
    {
        return Err(TerminalError::InvalidIdentity);
    }
    let publication: Value = serde_json::from_str(&event.publication_json)
        .map_err(|_| TerminalError::UnsupportedRepresentation)?;
    let delivery: Value = serde_json::from_str(&event.delivery_event_json)
        .map_err(|_| TerminalError::UnsupportedRepresentation)?;
    let sql_data: Value = serde_json::from_str(&event.sql_data_json)
        .map_err(|_| TerminalError::UnsupportedRepresentation)?;
    let sql_user: Value = serde_json::from_str(&event.sql_user_json)
        .map_err(|_| TerminalError::UnsupportedRepresentation)?;
    let projected_event = ProjectionEventV1::from_json(&event.delivery_event_json)?;
    let mut go_event_map: Value = serde_json::from_str(&projected_event.map_json()?)
        .map_err(|_| TerminalError::UnsupportedRepresentation)?;
    // Go Event.Map inserts an empty user map for nil users; the serialized
    // event envelope omits that empty value, while the SQL user column is null.
    if go_event_map
        .get("user")
        .is_some_and(|user| user.as_object().is_some_and(serde_json::Map::is_empty))
    {
        go_event_map.as_object_mut().unwrap().remove("user");
    }
    let canonical_delivery = canonical_event_json(&delivery)?;
    let expected_publication = format!(
        "{{\"internal_id\":{},\"account_id\":\"00000000-0000-0000-0000-000000000000\",\"workspace_id\":\"00000000-0000-0000-0000-000000000000\",\"event\":{}}}",
        projection::quote(&event.internal_id)?,
        event.delivery_event_json
    );
    if publication
        .as_object()
        .is_none_or(|object| object.len() != 4)
        || publication.get("internal_id").and_then(Value::as_str)
            != Some(event.internal_id.as_str())
        || publication.get("account_id").and_then(Value::as_str)
            != Some("00000000-0000-0000-0000-000000000000")
        || publication.get("workspace_id").and_then(Value::as_str)
            != Some("00000000-0000-0000-0000-000000000000")
        || publication.get("event") != Some(&delivery)
        || delivery.get("id").and_then(Value::as_str) != Some(event.external_id.as_str())
        || delivery.get("name").and_then(Value::as_str) != Some("inngest/deferred.schedule")
        || delivery
            .get("ts")
            .and_then(Value::as_i64)
            .is_none_or(|ts| !super::valid_ms(ts))
        || !delivery.get("data").is_some_and(Value::is_object)
        || delivery.get("data") != Some(&sql_data)
        || go_event_map != delivery
        || !sql_user.is_null()
        || delivery.get("user").is_some_and(|user| !user.is_null())
        || projection::encode(&sql_data)? != event.sql_data_json
        || projection::encode(&sql_user)? != event.sql_user_json
        || canonical_delivery != event.delivery_event_json
        || expected_publication != event.publication_json
    {
        return Err(TerminalError::InvalidIdentity);
    }
    Ok(())
}

pub(super) fn serialize_capped<T: Serialize>(
    value: &T,
    max_bytes: usize,
) -> Result<Vec<u8>, TerminalError> {
    let mut writer = CappedWriter {
        bytes: Vec::new(),
        max_bytes,
        overflowed: false,
    };
    if serde_json::to_writer(&mut writer, value).is_err() {
        return Err(if writer.overflowed {
            TerminalError::PayloadOversize
        } else {
            TerminalError::InvalidData
        });
    }
    Ok(writer.bytes)
}

fn is_canonical_bytes<T: Serialize>(value: &T, expected: &[u8]) -> Result<bool, TerminalError> {
    let mut writer = CompareWriter {
        expected,
        offset: 0,
        matches: true,
    };
    if serde_json::to_writer(&mut writer, value).is_err() {
        return Err(TerminalError::InvalidData);
    }
    Ok(writer.matches && writer.offset == expected.len())
}

struct CappedWriter {
    bytes: Vec<u8>,
    max_bytes: usize,
    overflowed: bool,
}

impl Write for CappedWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let Some(next_len) = self.bytes.len().checked_add(bytes.len()) else {
            self.overflowed = true;
            return Err(io::Error::other("encoded terminal exceeds its byte limit"));
        };
        if next_len > self.max_bytes {
            self.overflowed = true;
            return Err(io::Error::other("encoded terminal exceeds its byte limit"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct CompareWriter<'a> {
    expected: &'a [u8],
    offset: usize,
    matches: bool,
}

impl Write for CompareWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let Some(end) = self.offset.checked_add(bytes.len()) else {
            self.matches = false;
            return Ok(bytes.len());
        };
        if self.expected.get(self.offset..end) != Some(bytes) {
            self.matches = false;
        }
        self.offset = end;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn canonical_event_json(event: &Value) -> Result<String, TerminalError> {
    // Terminal lifecycle and deferred producers never set Event.V. The shared
    // ProjectionEventV1 parser accepts it for ordinary input events, but a
    // generated terminal event must retain the producer's narrower shape.
    if event.get("v").is_some() {
        return Err(TerminalError::InvalidData);
    }
    let id = event
        .get("id")
        .and_then(Value::as_str)
        .ok_or(TerminalError::InvalidData)?;
    let name = event
        .get("name")
        .and_then(Value::as_str)
        .ok_or(TerminalError::InvalidData)?;
    let data = event.get("data").ok_or(TerminalError::InvalidData)?;
    let ts = event
        .get("ts")
        .and_then(Value::as_i64)
        .ok_or(TerminalError::InvalidData)?;
    let mut out = format!(
        "{{\"id\":{},\"name\":{},\"data\":{},\"ts\":{}",
        projection::quote(id)?,
        projection::quote(name)?,
        projection::encode(data)?,
        ts
    );
    if let Some(meta) = event.get("meta")
        && meta.as_object().is_some_and(|fields| !fields.is_empty())
    {
        out.push_str(&format!(",\"meta\":{}", projection::encode(meta)?));
    }
    if let Some(user) = event.get("user")
        && user.as_object().is_some_and(|fields| !fields.is_empty())
    {
        out.push_str(&format!(",\"user\":{}", projection::encode(user)?));
    }
    out.push('}');
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::{projection_event_map_sizes, serialize_capped};
    use crate::terminal::ProjectionEventV1;
    use serde_json::json;
    use std::cell::Cell;
    use ulid::Ulid;

    #[test]
    fn capped_encoder_stops_before_writing_past_limit() {
        let value = json!({"value": "abcdef"});
        let exact = serde_json::to_vec(&value).unwrap();
        assert_eq!(serialize_capped(&value, exact.len()).unwrap(), exact);
        assert!(serialize_capped(&value, exact.len() - 1).is_err());

        let terminal_overflow = "x".repeat(super::MAX_TERMINAL_BYTES);
        assert_eq!(
            serialize_capped(&terminal_overflow, super::MAX_TERMINAL_BYTES).unwrap_err(),
            super::TerminalError::PayloadOversize,
            "the serialized receipt cap includes the outer JSON string quotes"
        );
    }

    #[test]
    fn event_map_preflight_matches_both_admission_encoders() {
        let event = ProjectionEventV1::from_json(
            r#"{"id":"id<&\u2028","name":"test/event","data":{"control":"\u0001","number":1.25,"nested":[true,null],"special":"\u2028>&"},"ts":1700000000000,"v":"v1","meta":{"sessions":{"key":"value"}},"user":{"id":"user"}}"#,
        )
        .unwrap();
        let mapped = event.map_json().unwrap();
        let value: serde_json::Value = serde_json::from_str(&mapped).unwrap();
        let go_bytes = crate::go_json::go_json(&value).unwrap().len();
        let mut rust_map = serde_json::Map::new();
        rust_map.insert("data".into(), event.data.clone().unwrap());
        rust_map.insert("id".into(), json!(event.id.clone()));
        rust_map.insert("name".into(), json!(event.name.clone()));
        rust_map.insert("ts".into(), json!(event.ts));
        rust_map.insert("user".into(), event.user.clone().unwrap());
        rust_map.insert("v".into(), json!(event.v.clone()));
        rust_map.insert(
            "meta".into(),
            json!({"sessions": event.meta.sessions.clone().unwrap()}),
        );
        let rust_bytes = serde_json::to_vec(&serde_json::Value::Object(rust_map))
            .unwrap()
            .len();
        assert_eq!(
            projection_event_map_sizes(&event).unwrap(),
            (rust_bytes, go_bytes, mapped.len())
        );

        let finished_at_ms = 1_700_000_000_000_i64;
        let compact = super::CompactProjectionV2::new(super::CompactProjectionV2Input {
            status: super::TerminalStatus::Completed,
            finished_at_ms,
            function_slug: "test/function".into(),
            parent_run_id: Ulid::from_parts(finished_at_ms as u64 - 1, 1).to_string(),
            input_events: vec![event],
            output: super::TerminalOutputV1::Absent,
            error_json: None,
            lifecycle: vec![super::CompactGeneratedRefV2 {
                input_index: 0,
                kind: super::CompactLifecycleKindV2::Finished,
                external_id: Ulid::from_parts(finished_at_ms as u64, 2).to_string(),
                internal_id: Ulid::from_parts(finished_at_ms as u64, 3).to_string(),
            }],
            deferred_events: vec![],
        })
        .unwrap();
        assert!(!compact.as_bytes().unwrap().is_empty());
    }

    #[test]
    fn generated_cursor_builds_the_shared_reflection_list_once_per_stream() {
        let finished_at_ms = 1_700_000_000_000_i64;
        let input_events = (0..3)
            .map(|index| {
                let raw = serde_json::to_string(&json!({
                    "id": format!("input-{index}"),
                    "name": "test/input",
                    "data": {"payload": index},
                    "ts": finished_at_ms - 1,
                }))
                .unwrap();
                ProjectionEventV1::from_json(&raw).unwrap()
            })
            .collect::<Vec<_>>();
        let compact = super::CompactProjectionV2::new(super::CompactProjectionV2Input {
            status: super::TerminalStatus::Completed,
            finished_at_ms,
            function_slug: "test/function".into(),
            parent_run_id: Ulid::from_parts(finished_at_ms as u64 - 1, 1).to_string(),
            input_events,
            output: super::TerminalOutputV1::Absent,
            error_json: None,
            lifecycle: vec![super::CompactGeneratedRefV2 {
                input_index: 0,
                kind: super::CompactLifecycleKindV2::Finished,
                external_id: Ulid::from_parts(finished_at_ms as u64, 2).to_string(),
                internal_id: Ulid::from_parts(finished_at_ms as u64, 3).to_string(),
            }],
            deferred_events: vec![],
        })
        .unwrap();

        let reflection_calls = Cell::new(0);
        let mut cursor = compact
            .generated_cursor_with_reflection(|event| {
                reflection_calls.set(reflection_calls.get() + 1);
                event.reflection_json()
            })
            .unwrap();
        assert_eq!(reflection_calls.get(), compact.input_events.len());
        assert!(cursor.next().unwrap().is_ok());
        assert!(cursor.next().is_none());
        assert_eq!(reflection_calls.get(), compact.input_events.len());
    }
}
