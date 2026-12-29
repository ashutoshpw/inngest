//! Pure Go finalize/reflection/publication/receiver projections. No lifecycle authority.
use super::{
    MAX_EVENT_BYTES, MAX_FINISH_BYTES, TerminalError, TerminalOutputV1, TerminalStatus, valid_ms,
};
use crate::{go_json::go_json, json, operation};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json as value};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectionMetaV1 {
    #[serde(default)]
    pub sessions: Option<Value>,
    #[serde(default)]
    pub propagated_sessions: Option<Value>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectionEventV1 {
    #[serde(default)]
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub data: Option<Value>,
    #[serde(default)]
    pub ts: i64,
    #[serde(default)]
    pub v: String,
    #[serde(default)]
    pub meta: ProjectionMetaV1,
    #[serde(default)]
    pub user: Option<Value>,
}
impl ProjectionEventV1 {
    pub fn from_json(raw: &str) -> Result<Self, TerminalError> {
        let v = parse_finish_value(raw)?;
        // Go keeps null session tombstones as hidden nonzero reflection state.
        // Tombstones and the propagated layer are consumed at intake.
        if v.get("meta").is_some_and(|m| {
            m.is_null()
                || m.as_object().is_none()
                || m.as_object()
                    .is_some_and(|o| o.values().any(Value::is_null))
        }) {
            return Err(TerminalError::UnsupportedRepresentation);
        }
        let mut e: Self =
            serde_json::from_value(v).map_err(|_| TerminalError::UnsupportedRepresentation)?;
        // Actual EventMeta manual-session parser collapses an empty map to nil.
        if e.meta
            .sessions
            .as_ref()
            .is_some_and(|v| v.as_object().is_some_and(|o| o.is_empty()))
        {
            e.meta.sessions = None;
        }
        e.validate()?;
        Ok(e)
    }
    pub(super) fn validate(&self) -> Result<(), TerminalError> {
        if self.name.is_empty()
            || self.name.len() > 1024
            || self.name.contains('\0')
            || self.id.len() > 65536
            || self.v.len() > 1024
            || (self.ts != 0 && !valid_ms(self.ts))
        {
            return Err(TerminalError::InvalidData);
        }
        for v in [&self.data, &self.user].into_iter().flatten() {
            if !v.is_object() || !profile(v, 0, &mut 32768, 65536) {
                return Err(TerminalError::UnsupportedRepresentation);
            }
        }
        if self.meta.sessions.as_ref().is_some_and(|v| {
            !v.as_object()
                .is_some_and(|o| o.values().all(Value::is_string))
        }) || self
            .meta
            .propagated_sessions
            .as_ref()
            .is_some_and(|v| !v.as_object().is_some_and(|o| o.is_empty()))
        {
            return Err(TerminalError::UnsupportedRepresentation);
        }
        Ok(())
    }
    pub fn map_json(&self) -> Result<String, TerminalError> {
        self.validate()?;
        let mut m = BTreeMap::from([
            ("data", encode(self.data.as_ref().unwrap_or(&value!({})))?),
            ("id", quote(&self.id)?),
            ("name", quote(&self.name)?),
            ("ts", self.ts.to_string()),
            ("user", encode(self.user.as_ref().unwrap_or(&value!({})))?),
        ]);
        if !self.v.is_empty() {
            m.insert("v", quote(&self.v)?);
        }
        // Go Event.Map has only the merged sessions of meta.
        if let Some(sessions) = &self.meta.sessions {
            m.insert(
                "meta",
                object(BTreeMap::from([("sessions", encode(sessions)?)])),
            );
        }
        Ok(object(m))
    }
    pub fn reflection_json(&self) -> Result<String, TerminalError> {
        self.validate()?;
        let mut m = BTreeMap::from([
            ("data", encode(self.data.as_ref().unwrap_or(&Value::Null))?),
            ("name", quote(&self.name)?),
        ]);
        if !self.id.is_empty() {
            m.insert("id", quote(&self.id)?);
        }
        if self.ts != 0 {
            m.insert("ts", self.ts.to_string());
        }
        if !self.v.is_empty() {
            m.insert("v", quote(&self.v)?);
        }
        // fatih/structs uses DeepEqual to nil, not len(map)==0.
        if let Some(user) = &self.user {
            m.insert("user", encode(user)?);
        }
        let mut meta = BTreeMap::new();
        if let Some(v) = &self.meta.sessions {
            meta.insert("sessions", encode(v)?);
        }
        if let Some(v) = &self.meta.propagated_sessions {
            meta.insert("propagated_sessions", encode(v)?);
        }
        if !meta.is_empty() {
            m.insert("meta", object(meta));
        }
        Ok(object(m))
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PinnedEventIdentityV1 {
    pub external_id: String,
    pub internal_id: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GeneratedEventV1 {
    pub generated_index: u8,
    pub external_id: String,
    pub internal_id: String,
    pub publication_json: String,
    pub delivery_event_json: String,
    pub sql_data_json: String,
    pub sql_user_json: String,
}
#[derive(Clone, Debug)]
pub struct ProjectionInputV1 {
    pub event: ProjectionEventV1,
    pub function_slug: String,
    pub parent_run_id: String,
    pub status: TerminalStatus,
    pub finished_at_ms: i64,
    pub output: TerminalOutputV1,
    pub error_json: Option<String>,
    pub pinned_ids: Vec<PinnedEventIdentityV1>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TerminalProjection {
    pub finish_output: String,
    pub generated_events: Vec<GeneratedEventV1>,
}
pub fn project(input: &ProjectionInputV1) -> Result<TerminalProjection, TerminalError> {
    project_prepared(input, None)
}
pub fn project_with_error_data(
    input: &ProjectionInputV1,
    error: &super::TerminalErrorDataV1,
) -> Result<TerminalProjection, TerminalError> {
    if input.error_json.is_some() {
        return Err(TerminalError::InvalidData);
    }
    super::error_data::projection_preflight(input)?;
    project_prepared(input, Some(error))
}
fn project_prepared(
    input: &ProjectionInputV1,
    prepared: Option<&super::TerminalErrorDataV1>,
) -> Result<TerminalProjection, TerminalError> {
    input.event.validate()?;
    if input.function_slug.is_empty()
        || input.function_slug.len() > 1024
        || !valid_run(&input.parent_run_id)
        || !valid_ms(input.finished_at_ms)
    {
        return Err(TerminalError::InvalidData);
    }
    let (finish, result) = output(&input.output)?;
    if finish.len() > MAX_FINISH_BYTES {
        return Err(TerminalError::FinishOversize);
    }
    let suppressed = matches!(
        input.event.name.as_str(),
        "inngest/function.finished" | "inngest/function.failed"
    );
    let count = if suppressed {
        0
    } else if input.status.lifecycle_event().is_some() {
        2
    } else {
        1
    };
    if input.pinned_ids.len() != count {
        return Err(TerminalError::InvalidIdentity);
    }
    if suppressed {
        return Ok(TerminalProjection {
            finish_output: finish,
            generated_events: vec![],
        });
    }
    let error = if let Some(e) = prepared {
        Some(e.publication_json().to_owned())
    } else {
        match &input.error_json {
            Some(raw) => {
                let v = parse_value(raw)?;
                if !v.as_object().is_some_and(|o| {
                    !o.is_empty() && o.len() <= 16 && o.values().all(Value::is_string)
                }) {
                    return Err(TerminalError::UnsupportedRepresentation);
                }
                let encoded = encode(&v)?;
                if &encoded != raw {
                    return Err(TerminalError::NonCanonical);
                }
                Some(encoded)
            }
            None => None,
        }
    };
    let mut data = BTreeMap::from([
        (
            "_inngest",
            format!("{{\"status\":{}}}", quote(input.status.as_str())?),
        ),
        ("event", input.event.map_json()?),
        ("events", format!("[{}]", input.event.reflection_json()?)),
        ("function_id", quote(&input.function_slug)?),
        ("run_id", quote(&input.parent_run_id)?),
    ]);
    // Go finalizeEvents: the run's event carries an invoke correlation ID
    // (executor correlationID) when step.invoke started it; function.finished
    // repeats it so the invoking run's pause matches.
    if let Some(id) = invoke_correlation_id(&input.event) {
        data.insert("correlation_id", quote(id)?);
    }
    if let Some(result) = result {
        data.insert("result", result);
    }
    if let Some(error) = error {
        data.insert("error", error);
    }
    let data = object(data);
    let mut generated = Vec::new();
    let mut ids = std::collections::BTreeSet::new();
    for (index, pin) in input.pinned_ids.iter().enumerate() {
        if !valid_run(&pin.external_id)
            || !valid_run(&pin.internal_id)
            || pin.internal_id == input.parent_run_id
            || !ids.insert(&pin.internal_id)
            || (index == 0
                && (pin.external_id == input.parent_run_id
                    || crate::enqueue::ulid_time(&pin.external_id) != Some(input.finished_at_ms)))
            || (index == 1 && pin.external_id != input.parent_run_id)
        {
            return Err(TerminalError::InvalidIdentity);
        }
        // Go finalizeEvents: function.finished, then function.cancelled or
        // function.failed for those statuses.
        let name = if index == 0 {
            "inngest/function.finished"
        } else {
            input
                .status
                .lifecycle_event()
                .ok_or(TerminalError::InvalidIdentity)?
        };
        let event = format!(
            "{{\"id\":{},\"name\":{},\"data\":{},\"ts\":{}}}",
            quote(&pin.external_id)?,
            quote(name)?,
            data,
            input.finished_at_ms
        );
        let publication = format!(
            "{{\"internal_id\":{},\"account_id\":\"00000000-0000-0000-0000-000000000000\",\"workspace_id\":\"00000000-0000-0000-0000-000000000000\",\"event\":{event}}}",
            quote(&pin.internal_id)?
        );
        if publication.len() > MAX_EVENT_BYTES {
            return Err(TerminalError::EventOversize);
        }
        // The receiving Go Event decodes all data numbers to float64. Raw finish
        // spelling and publication RawMessage must survive until this boundary.
        let decoded = parse_finish_value(&event).map_err(|_| TerminalError::DeliveryBlocked)?;
        let sql_data = encode(&decoded["data"])?;
        let delivery = format!(
            "{{\"id\":{},\"name\":{},\"data\":{},\"ts\":{}}}",
            quote(&pin.external_id)?,
            quote(name)?,
            sql_data,
            input.finished_at_ms
        );
        if delivery.len() > MAX_EVENT_BYTES {
            return Err(TerminalError::EventOversize);
        }
        generated.push(GeneratedEventV1 {
            generated_index: index as u8,
            external_id: pin.external_id.clone(),
            internal_id: pin.internal_id.clone(),
            publication_json: publication,
            delivery_event_json: delivery,
            sql_data_json: sql_data,
            sql_user_json: "null".into(),
        });
    }
    Ok(TerminalProjection {
        finish_output: finish,
        generated_events: generated,
    })
}
/// Go executor.correlationID: `data._inngest.correlation_id` when it is a string.
pub(crate) fn invoke_correlation_id(event: &ProjectionEventV1) -> Option<&str> {
    event
        .data
        .as_ref()?
        .get("_inngest")?
        .get("correlation_id")?
        .as_str()
}
pub(super) fn output(out: &TerminalOutputV1) -> Result<(String, Option<String>), TerminalError> {
    Ok(match out {
        TerminalOutputV1::Absent => ("{}".into(), None),
        TerminalOutputV1::Empty => ("null".into(), None),
        TerminalOutputV1::Text(s) => (s.clone(), Some(quote(s)?)),
        TerminalOutputV1::Object(raw) => {
            let v = parse_finish_value(raw)?;
            if !v.is_object() || encode(&v)? != *raw {
                return Err(TerminalError::NonCanonical);
            }
            (raw.clone(), Some(raw.clone()))
        }
        TerminalOutputV1::RawJson(raw) => {
            if raw.len() > MAX_FINISH_BYTES {
                return Err(TerminalError::FinishOversize);
            }
            let compact = json::compact_bounded(raw.as_bytes(), MAX_FINISH_BYTES)
                .map_err(|_| TerminalError::InvalidData)?;
            if compact.oversized {
                return Err(TerminalError::FinishOversize);
            }
            let raw = String::from_utf8(compact.bytes)
                .map_err(|_| TerminalError::UnsupportedRepresentation)?;
            (raw.clone(), Some(raw))
        }
    })
}
pub(super) fn parse_value(raw: &str) -> Result<Value, TerminalError> {
    parse_value_with_string_limit(raw, 65536)
}
fn parse_finish_value(raw: &str) -> Result<Value, TerminalError> {
    parse_value_with_string_limit(raw, MAX_FINISH_BYTES)
}
fn parse_value_with_string_limit(raw: &str, max_string: usize) -> Result<Value, TerminalError> {
    if raw.len() > MAX_EVENT_BYTES {
        return Err(TerminalError::EventOversize);
    }
    if json::end(raw.as_bytes(), 0).map_err(|_| TerminalError::InvalidData)? != raw.len() {
        return Err(TerminalError::InvalidData);
    }
    let v: Value =
        serde_json::from_str(raw).map_err(|_| TerminalError::UnsupportedRepresentation)?;
    if !profile(&v, 0, &mut 32768, max_string) {
        return Err(TerminalError::UnsupportedRepresentation);
    }
    Ok(v)
}
fn profile(v: &Value, depth: usize, nodes: &mut usize, max_string: usize) -> bool {
    if depth > 64 || *nodes == 0 {
        return false;
    }
    *nodes -= 1;
    match v {
        Value::Array(a) => a.iter().all(|v| profile(v, depth + 1, nodes, max_string)),
        Value::Object(o) => o
            .iter()
            .all(|(k, v)| k.len() <= max_string && profile(v, depth + 1, nodes, max_string)),
        Value::Number(n) => n.as_f64().is_some_and(f64::is_finite),
        Value::String(s) => s.len() <= max_string,
        _ => true,
    }
}
pub(super) fn encode(v: &Value) -> Result<String, TerminalError> {
    go_json(v).map_err(|_| TerminalError::UnsupportedRepresentation)
}
pub(super) fn quote(s: &str) -> Result<String, TerminalError> {
    encode(&Value::String(s.into()))
}
pub(super) fn object(m: BTreeMap<&str, String>) -> String {
    format!(
        "{{{}}}",
        m.into_iter()
            .map(|(k, v)| format!("\"{k}\":{v}"))
            .collect::<Vec<_>>()
            .join(",")
    )
}
pub(super) fn valid_run(s: &str) -> bool {
    operation::run_bytes(s).is_some_and(|b| b != [0; 16])
}
