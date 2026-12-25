//! One event API event: Go `event.Event` JSON decoding (`pkg/event/event.go`,
//! `sessions.go`) and `event.NormalizeInbound` (`inbound.go`).

use std::{collections::BTreeMap, fmt};

use serde::de::{Deserializer as _, MapAccess, Visitor};
use serde_json::{Map, Value, value::RawValue};

use crate::intake::{EventInput, IntakeError, error, normalize_go_numbers};

/// Go `consts.MaxEventSessions`, `MaxEventSessionKeyLength` and
/// `MaxEventSessionIDLength`.
const MAX_SESSIONS: usize = 5;
const MAX_SESSION_KEY_BYTES: usize = 128;
const MAX_SESSION_ID_BYTES: usize = 512;
/// Go `consts.InternalNamePrefix`.
const INTERNAL_PREFIX: &str = "inngest/";
/// 1980-01-01 and 2100-01-01 in Unix milliseconds (Go `Event.Validate`).
const TIMESTAMPS: std::ops::RangeInclusive<i64> = 315_532_800_000..=4_102_444_800_000;

/// Go `event.Sessions`: session key to session ID.
pub(crate) type Sessions = BTreeMap<String, String>;

/// A decoded event before normalization.
#[derive(Default)]
pub(crate) struct Decoded {
    id: String,
    name: String,
    data: Option<Map<String, Value>>,
    timestamp_ms: i64,
    version: String,
    meta: Meta,
    user: Option<Map<String, Value>>,
}

/// Go `event.EventMeta`, with its two unmerged layers.
#[derive(Default)]
struct Meta {
    sessions: Sessions,
    propagated: Sessions,
    /// Manual keys set to null: RFC 7386 tombstones.
    tombstones: Vec<String>,
    /// The manual `sessions` field was null: inherit nothing.
    clear_propagated: bool,
}

/// The members of a JSON object in order, repeated keys included, so that each
/// is applied as Go's decoder applies it.
pub(crate) fn members(raw: &str, target: &str) -> Result<Vec<(String, Box<RawValue>)>, String> {
    struct Members;
    impl<'de> Visitor<'de> for Members {
        type Value = Vec<(String, Box<RawValue>)>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("an object")
        }

        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            let mut members = Vec::new();
            while let Some(member) = map.next_entry()? {
                members.push(member);
            }
            Ok(members)
        }
    }

    if !raw.starts_with('{') {
        return Err(type_error(raw, "value", target));
    }
    let mut deserializer = serde_json::Deserializer::from_str(raw);
    let members = deserializer
        .deserialize_map(Members)
        .map_err(|error| error.to_string())?;
    deserializer.end().map_err(|error| error.to_string())?;
    Ok(members)
}

/// Go `json.UnmarshalTypeError`.
pub(crate) fn type_error(raw: &str, place: &str, target: &str) -> String {
    let kind = match raw.bytes().next() {
        Some(b'{') => "object",
        Some(b'[') => "array",
        Some(b'"') => "string",
        Some(b't' | b'f') => "bool",
        _ => "number",
    };
    format!("json: cannot unmarshal {kind} into Go {place} of type {target}")
}

fn field<T: serde::de::DeserializeOwned>(raw: &str, name: &str, target: &str) -> Result<T, String> {
    serde_json::from_str(raw)
        .map_err(|_| type_error(raw, &format!("struct field raw.{name}"), target))
}

// All event field tags are ASCII. For an ASCII target, Go's encoding/json
// foldName (unicode.SimpleFold) adds only long-s and Kelvin sign to ASCII
// case folding; Unicode lowercasing would admit other, unrelated spellings.
pub(crate) fn go_field_matches(field: &str, ascii_tag: &str) -> bool {
    field
        .chars()
        .map(|character| match character {
            'ſ' => 'S',
            'K' => 'K',
            other => other.to_ascii_uppercase(),
        })
        .eq(ascii_tag
            .chars()
            .map(|character| character.to_ascii_uppercase()))
}

/// Go `json.Unmarshal` into an `Event`. An error here ends the whole request.
pub(crate) fn decode(item: &[u8]) -> Result<Decoded, String> {
    let raw: &RawValue = serde_json::from_slice(item).map_err(|error| error.to_string())?;
    let raw = raw.get();
    let mut event = Decoded::default();
    if raw == "null" {
        return Ok(event);
    }
    for (key, value) in members(raw, "event.raw")? {
        let is = |tag| go_field_matches(&key, tag);
        let value = value.get();
        let null = value == "null";
        if is("data") || is("user") {
            let name = if is("data") { "data" } else { "user" };
            let target = if is("data") {
                &mut event.data
            } else {
                &mut event.user
            };
            if null {
                *target = None;
            } else {
                // A repeated map field merges into the map decoded before it.
                let members: Map<String, Value> = field(value, name, "map[string]interface {}")?;
                target.get_or_insert_default().extend(members);
            }
        } else if is("meta") {
            event.meta = if null {
                Meta::default()
            } else {
                decode_meta(value)?
            };
        } else if null {
            // Null leaves a string or number field as it was.
        } else if is("id") {
            event.id = field(value, "id", "string")?;
        } else if is("name") {
            event.name = field(value, "name", "string")?;
        } else if is("ts") {
            event.timestamp_ms = field(value, "ts", "int64")?;
        } else if is("v") {
            event.version = field(value, "v", "string")?;
        }
    }
    Ok(event)
}

/// Go `EventMeta.UnmarshalJSON`.
fn decode_meta(raw: &str) -> Result<Meta, String> {
    let mut meta = Meta::default();
    let mut manual = None;
    for (key, value) in members(raw, "struct { sessions; propagated_sessions }")? {
        if go_field_matches(&key, "sessions") {
            manual = Some(value);
        } else if go_field_matches(&key, "propagated_sessions") {
            meta.propagated = match value.get() {
                "null" => Sessions::new(),
                value => session_entries(value, "string or number")?.0,
            };
        }
    }
    match manual.as_deref().map(RawValue::get) {
        None => {}
        Some("null") => meta.clear_propagated = true,
        Some(value) => {
            (meta.sessions, meta.tombstones) = session_entries(value, "string, number, or null")?;
        }
    }
    Ok(meta)
}

/// The entries of one session layer and its null keys, which only the manual
/// layer (`allowed` names null) may have. A number ID keeps its spelling.
fn session_entries(raw: &str, allowed: &str) -> Result<(Sessions, Vec<String>), String> {
    let entries: BTreeMap<_, _> = members(raw, "event.Sessions")?.into_iter().collect();
    let mut sessions = Sessions::new();
    let mut nulls = Vec::new();
    for (name, value) in entries {
        let value = value.get();
        match value.bytes().next() {
            Some(b'"') => {
                let id = serde_json::from_str(value).map_err(|error| error.to_string())?;
                sessions.insert(name, id);
            }
            Some(b'-' | b'0'..=b'9') => {
                sessions.insert(name, value.to_owned());
            }
            _ if value == "null" && allowed.ends_with("null") => nulls.push(name),
            _ => return Err(format!("event session {name:?} must be a {allowed}")),
        }
    }
    Ok((sessions, nulls))
}

/// Go `EventMeta.ResolveSessions`: the manual layer wins; propagated sessions
/// fill the remaining slots in key order.
fn resolve_sessions(meta: Meta) -> Sessions {
    let mut sessions = meta.sessions;
    let mut propagated = meta.propagated;
    if meta.clear_propagated {
        propagated.clear();
    }
    for key in &meta.tombstones {
        propagated.remove(key);
    }
    for (key, id) in propagated {
        if sessions.len() >= MAX_SESSIONS {
            break;
        }
        sessions.entry(key).or_insert(id);
    }
    sessions
}

/// Go `Sessions.Validate`.
fn validate_sessions(sessions: &Sessions) -> Result<(), String> {
    if sessions.len() > MAX_SESSIONS {
        return Err(format!(
            "event sessions can include at most {MAX_SESSIONS} entries"
        ));
    }
    for (name, id) in sessions {
        if name.is_empty() {
            return Err("event session keys cannot be empty".into());
        }
        if name.len() > MAX_SESSION_KEY_BYTES {
            return Err(format!(
                "event session key {name:?} exceeds {MAX_SESSION_KEY_BYTES} bytes"
            ));
        }
        if id.is_empty() {
            return Err(format!("event session {name:?} cannot have an empty ID"));
        }
        if id.len() > MAX_SESSION_ID_BYTES {
            return Err(format!(
                "event session {name:?} exceeds {MAX_SESSION_ID_BYTES} bytes"
            ));
        }
    }
    Ok(())
}

/// Go `Event.IsInternal`: `strings.ToLower` has the reserved prefix.
fn is_internal(name: &str) -> bool {
    name.chars()
        .take(INTERNAL_PREFIX.len())
        // Go unicode.ToLower maps U+0130 to ASCII i (CaseRanges delta -199).
        // It is the only non-ASCII source for this prefix's characters.
        .map(|character| match character {
            'İ' => 'i',
            other => other.to_ascii_lowercase(),
        })
        .eq(INTERNAL_PREFIX.chars())
}

/// Go `event.NormalizeInbound`: 400 for a reserved name, else 406. A zero
/// timestamp stays zero; intake sets the receipt time.
pub(crate) fn normalize(event: Decoded) -> Result<EventInput, IntakeError> {
    if is_internal(&event.name) {
        return Err(error(
            400,
            format!("event name is reserved for internal use: {}", event.name),
        ));
    }
    let mut data = event.data.unwrap_or_default();
    data.remove("_inngest");
    let mut data = Value::Object(data);
    let mut user = Value::Object(event.user.unwrap_or_default());
    // Go decodes Event.Data and Event.User into map[string]any, so every JSON
    // number becomes float64 before the event is stored.
    normalize_go_numbers(&mut data);
    normalize_go_numbers(&mut user);
    let sessions = resolve_sessions(event.meta);

    let invalid = |message: &str| error(406, message.to_owned());
    if event.name.is_empty() {
        return Err(invalid("event name is empty"));
    }
    if event.name.contains('\0') {
        return Err(invalid("event name contains a NUL character"));
    }
    if event.timestamp_ms != 0 && event.timestamp_ms < *TIMESTAMPS.start() {
        return Err(invalid("timestamp is before Jan 1, 1980"));
    }
    if event.timestamp_ms > *TIMESTAMPS.end() {
        return Err(invalid("timestamp is after Jan 1, 2100"));
    }
    validate_sessions(&sessions).map_err(|message| error(406, message))?;

    Ok(EventInput {
        external_id: event.id,
        name: event.name,
        data,
        user,
        version: Some(event.version).filter(|version| !version.is_empty()),
        timestamp_ms: event.timestamp_ms,
        sessions,
    })
}

#[cfg(test)]
mod tests;
