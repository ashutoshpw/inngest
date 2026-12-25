//! Go `encoding/json` decoding of `sdk.RegisterRequest` into canonical JSON:
//! field names match in any case, members apply in input order (a repeated
//! object merges, anything else replaces), unknown fields are ignored, `null`
//! leaves a value field alone and clears a pointer, slice or map, and any type
//! mismatch refuses the request. The custom `UnmarshalJSON` methods of
//! `ConcurrencyLimits`, `Throttle`, `strduration.Duration` and the enums are
//! applied here too, so validation sees what Go's structs would hold.
use crate::inbound::{go_field_matches, members, type_error};
use serde::de::DeserializeOwned;
use serde_json::{Map, Value, json, value::RawValue};

/// A field's Go type.
#[derive(Clone, Copy)]
pub(super) enum Kind {
    /// `string`.
    Str,
    /// `*string`.
    OptStr,
    /// `int`.
    Int,
    /// `uint`.
    Uint,
    /// `*int`.
    OptInt,
    /// A struct value: `null` changes nothing.
    Struct(Fields),
    /// A pointer to a struct.
    OptStruct(Fields),
    /// A slice of structs.
    Slice(Fields),
    /// `map[string]T` for a struct `T`.
    MapOf(Fields),
    /// `map[string]any`.
    AnyMap,
    /// `[]inngest.Trigger`: two embedded pointer structs.
    Triggers,
    Concurrency,
    Throttle,
    /// `enums.ConcurrencyScope`.
    Scope,
    /// `enums.SingletonMode`.
    Mode,
    /// `strduration.Duration`, in nanoseconds.
    Duration,
    /// `*sdk.FeatureObservations`, kept as sent.
    Observations,
}

pub(super) type Fields = &'static [(&'static str, Kind)];

fn scalar<T: DeserializeOwned>(raw: &str, name: &str, target: &str) -> Result<T, String> {
    serde_json::from_str(raw).map_err(|_| type_error(raw, &format!("struct field .{name}"), target))
}

/// Decodes one object into `target`, as Go decodes into an existing struct.
pub(super) fn object(
    raw: &str,
    fields: Fields,
    target: &mut Map<String, Value>,
) -> Result<(), String> {
    for (key, value) in members(raw, "struct")? {
        if let Some((name, kind)) = fields.iter().find(|(name, _)| go_field_matches(&key, name)) {
            field(value.get(), name, *kind, target)?;
        }
    }
    Ok(())
}

fn map_target<'a>(target: &'a mut Map<String, Value>, name: &str) -> &'a mut Map<String, Value> {
    let slot = target.entry(name).or_insert_with(|| json!({}));
    if !slot.is_object() {
        *slot = json!({});
    }
    slot.as_object_mut().expect("just made an object")
}

fn items(raw: &str) -> Result<Vec<Box<RawValue>>, String> {
    if !raw.starts_with('[') {
        return Err(type_error(raw, "value", "slice"));
    }
    serde_json::from_str(raw).map_err(|error| error.to_string())
}

/// A slice of structs; a `null` element is the zero struct.
fn structs(raw: &str, fields: Fields) -> Result<Vec<Value>, String> {
    items(raw)?
        .iter()
        .map(|item| {
            let mut element = Map::new();
            if item.get() != "null" {
                object(item.get(), fields, &mut element)?;
            }
            Ok(Value::Object(element))
        })
        .collect()
}

fn field(raw: &str, name: &str, kind: Kind, target: &mut Map<String, Value>) -> Result<(), String> {
    if raw == "null" {
        match kind {
            Kind::Str | Kind::Int | Kind::Uint | Kind::Struct(_) => {}
            Kind::Scope => return Err("ConcurrencyScope should be a string, got null".into()),
            Kind::Mode => return Err("SingletonMode should be a string, got null".into()),
            _ => {
                target.remove(name);
            }
        }
        return Ok(());
    }
    let value = match kind {
        Kind::Str | Kind::OptStr => json!(scalar::<String>(raw, name, "string")?),
        Kind::Int | Kind::OptInt => json!(scalar::<i64>(raw, name, "int")?),
        Kind::Uint => json!(scalar::<u64>(raw, name, "uint")?),
        Kind::Struct(fields) | Kind::OptStruct(fields) => {
            return object(raw, fields, map_target(target, name));
        }
        Kind::Slice(fields) => Value::Array(structs(raw, fields)?),
        Kind::MapOf(fields) => {
            let entries = members(raw, "map")?;
            let map = map_target(target, name);
            // Each map value is decoded into a fresh struct.
            for (key, value) in entries {
                let mut element = Map::new();
                if value.get() != "null" {
                    object(value.get(), fields, &mut element)?;
                }
                map.insert(key, Value::Object(element));
            }
            return Ok(());
        }
        Kind::AnyMap => {
            let entries: Map<String, Value> = scalar(raw, name, "map[string]interface {}")?;
            map_target(target, name).extend(entries);
            return Ok(());
        }
        Kind::Triggers => Value::Array(triggers(raw)?),
        Kind::Concurrency => match concurrency(raw)? {
            Some(value) => value,
            None => {
                target.remove(name);
                return Ok(());
            }
        },
        Kind::Throttle => throttle(raw)?,
        Kind::Scope => {
            let scope = scalar::<String>(raw, name, "ConcurrencyScope")?.to_lowercase();
            if !["fn", "env", "account"].contains(&scope.as_str()) {
                return Err(format!(
                    "{scope} does not belong to ConcurrencyScope values"
                ));
            }
            json!(scope)
        }
        Kind::Mode => {
            let mode = scalar::<String>(raw, name, "SingletonMode")?.to_lowercase();
            if !["skip", "cancel"].contains(&mode.as_str()) {
                return Err(format!("{mode} does not belong to SingletonMode values"));
            }
            json!(mode)
        }
        Kind::Duration => json!(duration(raw)?),
        Kind::Observations => {
            if !raw.starts_with('{') {
                return Err(type_error(
                    raw,
                    "struct field .featureObservations",
                    "object",
                ));
            }
            scalar(raw, name, "FeatureObservations")?
        }
    };
    target.insert(name.to_owned(), value);
    Ok(())
}

/// Go `inngest.Trigger`: `event`/`expression` allocate the event trigger and
/// `cron`/`jitter` the cron trigger, even when null.
fn triggers(raw: &str) -> Result<Vec<Value>, String> {
    const FIELDS: Fields = &[
        ("event", Kind::Str),
        ("expression", Kind::OptStr),
        ("cron", Kind::Str),
        ("jitter", Kind::OptStr),
    ];
    items(raw)?
        .iter()
        .map(|item| {
            let mut trigger = Map::new();
            if item.get() == "null" {
                return Ok(Value::Object(trigger));
            }
            let (mut event, mut cron) = (false, false);
            for (key, value) in members(item.get(), "Trigger")? {
                let Some((name, kind)) =
                    FIELDS.iter().find(|(name, _)| go_field_matches(&key, name))
                else {
                    continue;
                };
                event |= matches!(*name, "event" | "expression");
                cron |= matches!(*name, "cron" | "jitter");
                field(value.get(), name, *kind, &mut trigger)?;
            }
            for (name, allocated) in [("event", event), ("cron", cron)] {
                if allocated {
                    trigger.entry(name).or_insert_with(|| json!(""));
                }
            }
            Ok(Value::Object(trigger))
        })
        .collect()
}

const STEP_LIMIT: Fields = &[
    ("limit", Kind::Int),
    ("key", Kind::OptStr),
    ("scope", Kind::Scope),
    ("hash", Kind::Str),
];

const FN_LIMIT: Fields = &[
    ("limit", Kind::Int),
    ("scope", Kind::Str),
    ("key", Kind::OptStr),
    ("id", Kind::Str),
];

/// Go `ConcurrencyLimits.UnmarshalJSON`: the `{fn, step}` form, one limit, a
/// list of limits or a number. Anything else is no limit at all. Returns the
/// step limits as a list, or `{fn, step}` when semaphores are declared.
fn concurrency(raw: &str) -> Result<Option<Value>, String> {
    const BOTH: Fields = &[
        ("fn", Kind::Slice(FN_LIMIT)),
        ("step", Kind::Slice(STEP_LIMIT)),
    ];
    Ok(match raw.bytes().next() {
        Some(b'{') => {
            let mut both = Map::new();
            let empty = |name: &str, both: &Map<String, Value>| {
                both.get(name)
                    .and_then(Value::as_array)
                    .is_none_or(Vec::is_empty)
            };
            if object(raw, BOTH, &mut both).is_ok() && !(empty("fn", &both) && empty("step", &both))
            {
                Some(if empty("fn", &both) {
                    both.remove("step").unwrap_or_default()
                } else {
                    Value::Object(both)
                })
            } else {
                let mut limit = Map::new();
                object(raw, STEP_LIMIT, &mut limit)?;
                Some(json!([limit]))
            }
        }
        Some(b'[') => Some(Value::Array(structs(raw, STEP_LIMIT)?)),
        _ => raw
            .parse::<i64>()
            .ok()
            .map(|limit| json!([{ "limit": limit }])),
    })
}

/// Go `Throttle.UnmarshalJSON`: the period must parse, a zero limit is one.
fn throttle(raw: &str) -> Result<Value, String> {
    const FIELDS: Fields = &[
        ("limit", Kind::Uint),
        ("period", Kind::Str),
        ("burst", Kind::Uint),
        ("key", Kind::OptStr),
    ];
    let mut throttle = Map::new();
    object(raw, FIELDS, &mut throttle)?;
    let period = throttle
        .get("period")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    if sdk_transport::sleep::parse_duration_ns(&period).is_none() {
        return Err(format!("time: invalid duration {period:?}"));
    }
    let limit = throttle.get("limit").and_then(Value::as_u64).unwrap_or(0);
    let burst = throttle.get("burst").and_then(Value::as_u64).unwrap_or(0);
    throttle.insert("limit".into(), json!(limit.max(1)));
    throttle.insert("burst".into(), json!(burst));
    Ok(Value::Object(throttle))
}

/// Go `strduration.Duration.UnmarshalJSON`: a string or a number of
/// nanoseconds.
fn duration(raw: &str) -> Result<i64, String> {
    if raw.starts_with(|c: char| c.is_ascii_digit() || c == '-') {
        return serde_json::from_str::<f64>(raw)
            .map(|nanoseconds| nanoseconds as i64)
            .map_err(|error| error.to_string());
    }
    let text: String = scalar(raw, "duration", "string")?;
    if text.trim().is_empty() {
        return Ok(0);
    }
    sdk_transport::sleep::parse_duration_ns(&text)
        .and_then(|nanoseconds| i64::try_from(nanoseconds).ok())
        .ok_or_else(|| format!("time: invalid duration {text:?}"))
}
