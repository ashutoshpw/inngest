// Go owner: pkg/execution/driver (Request.MarshalV1).
use serde::Serialize;
use serde_json::{Map, Number, Value};
use std::collections::BTreeMap;

const START_REQUEST_VERSION: i64 = -1;
pub const MAX_SDK_REQUEST_BODY_SIZE: usize = 1024 * 1024;

#[derive(Clone, Copy)]
pub struct InitialRequest<'a> {
    pub account_id: &'a str,
    pub function_id: &'a str,
    pub run_id: &'a str,
    pub environment: &'a str,
    pub step_id: &'a str,
    pub attempt: u32,
    pub max_attempts: u32,
    pub queue_item_id: &'a str,
    pub job_id: Option<&'a str>,
    pub request_id: Option<&'a str>,
    pub generation_id: Option<u64>,
    pub event_json: &'a [u8],
    /// The events after the first of a batched run (`events[1..]`).
    pub later_events_json: &'a [Vec<u8>],
}

/// The source values needed to marshal a replay request from the fenced run
/// snapshot. The caller supplies persisted facts, never prebuilt SDK bytes.
#[derive(Clone, Copy)]
pub struct ReplayRequest<'a> {
    pub account_id: &'a str,
    pub function_id: &'a str,
    pub run_id: &'a str,
    pub environment: &'a str,
    pub step_id: &'a str,
    pub max_attempts: u32,
    pub queue_item_id: &'a str,
    pub job_id: Option<&'a str>,
    pub request_id: Option<&'a str>,
    pub generation_id: Option<u64>,
    pub events_json: &'a [Vec<u8>],
    pub steps_json: &'a BTreeMap<String, Vec<u8>>,
    pub stack: &'a [String],
    pub stack_index: usize,
    pub attempt: u32,
    pub request_version: i64,
    pub disable_immediate_execution: bool,
    pub state_size: usize,
}

#[derive(Serialize)]
struct RequestBody {
    ctx: RequestContext,
    defers: BTreeMap<String, bool>,
    event: Value,
    events: Vec<Value>,
    steps: BTreeMap<String, Value>,
    use_api: bool,
    version: i64,
}

#[derive(Serialize)]
struct RequestContext {
    attempt: u32,
    disable_immediate_execution: bool,
    env: String,
    fn_id: String,
    max_attempts: u32,
    qi_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    request_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    generation_id: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    job_id: Option<String>,
    run_id: String,
    stack: FunctionStack,
    step_id: String,
    use_api: bool,
}

#[derive(Serialize)]
struct FunctionStack {
    current: usize,
    stack: Vec<String>,
}

pub fn initial_request_body(input: InitialRequest<'_>) -> Result<Vec<u8>, &'static str> {
    if input.account_id.is_empty()
        || input.function_id.is_empty()
        || input.run_id.is_empty()
        || input.environment.is_empty()
        || input.step_id.is_empty()
        || input.queue_item_id.is_empty()
        || input.max_attempts == 0
        || input.generation_id == Some(0)
    {
        return Err("invalid initial SDK request fields");
    }

    check_source_budget(
        input
            .later_events_json
            .iter()
            .try_fold(input.event_json.len(), |sum, raw| {
                sum.checked_add(raw.len())
            })
            .ok_or("SDK source exceeds inline limit")?,
        &[
            input.account_id,
            input.function_id,
            input.run_id,
            input.environment,
            input.step_id,
            input.queue_item_id,
            input.job_id.unwrap_or_default(),
            input.request_id.unwrap_or_default(),
        ],
    )?;
    let mut event: Value =
        serde_json::from_slice(input.event_json).map_err(|_| "invalid stored event JSON")?;
    normalize_event(&mut event)?;
    convert_numbers_to_go_float64(&mut event)?;
    let mut events = vec![event.clone()];
    for raw in input.later_events_json {
        let mut later: Value =
            serde_json::from_slice(raw).map_err(|_| "invalid stored event JSON")?;
        normalize_event(&mut later)?;
        convert_numbers_to_go_float64(&mut later)?;
        events.push(later);
    }
    let body = RequestBody {
        event,
        events,
        steps: BTreeMap::new(),
        use_api: false,
        version: START_REQUEST_VERSION,
        defers: BTreeMap::new(),
        ctx: RequestContext {
            attempt: input.attempt,
            disable_immediate_execution: false,
            env: input.environment.to_owned(),
            fn_id: input.function_id.to_owned(),
            max_attempts: input.max_attempts,
            qi_id: input.queue_item_id.to_owned(),
            request_id: input
                .request_id
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            generation_id: input.generation_id,
            job_id: input.job_id.filter(|s| !s.is_empty()).map(str::to_owned),
            run_id: input.run_id.to_owned(),
            stack: FunctionStack {
                current: 0,
                stack: Vec::new(),
            },
            step_id: input.step_id.to_owned(),
            use_api: false,
        },
    };
    canonical_body(&body)
}

pub fn replay_request_body(input: ReplayRequest<'_>) -> Result<Vec<u8>, &'static str> {
    if input.account_id.is_empty()
        || input.function_id.is_empty()
        || input.run_id.is_empty()
        || input.environment.is_empty()
        || input.step_id.is_empty()
        || input.queue_item_id.is_empty()
        || input.max_attempts == 0
        || input.generation_id == Some(0)
        || input.events_json.is_empty()
        || input.stack_index > input.stack.len()
    {
        return Err("invalid replay SDK request fields");
    }

    if input.state_size > MAX_SDK_REQUEST_BODY_SIZE {
        return Err("SDK state API is unsupported in the inline profile");
    }
    let raw_size = input
        .events_json
        .iter()
        .map(|e| e.len().saturating_add(1))
        .chain(
            input
                .steps_json
                .iter()
                .map(|(k, v)| k.len().saturating_add(v.len()).saturating_add(1)),
        )
        .chain(input.stack.iter().map(|s| s.len().saturating_add(1)))
        .try_fold(0usize, |sum, size| sum.checked_add(size))
        .ok_or("SDK source exceeds inline limit")?;
    check_source_budget(
        raw_size,
        &[
            input.account_id,
            input.function_id,
            input.run_id,
            input.environment,
            input.step_id,
            input.queue_item_id,
            input.job_id.unwrap_or_default(),
            input.request_id.unwrap_or_default(),
        ],
    )?;
    let mut events = Vec::with_capacity(input.events_json.len());
    for raw in input.events_json {
        let mut event: Value =
            serde_json::from_slice(raw).map_err(|_| "invalid stored event JSON")?;
        normalize_event(&mut event)?;
        convert_numbers_to_go_float64(&mut event)?;
        events.push(event);
    }
    let event = events
        .first()
        .cloned()
        .ok_or("replay SDK request requires a primary event")?;

    // Go trusts the persisted stack as the set of completed actions. Missing
    // stack values are unrecoverable; extra outputs are included only when
    // they are saved step inputs, matching MarshalV1's race workaround.
    let mut steps = BTreeMap::new();
    {
        let mut remaining = input.steps_json.clone();
        for step_id in input.stack {
            let raw = remaining
                .remove(step_id)
                .ok_or("run state and stack do not match")?;
            steps.insert(step_id.clone(), decode_step_value(&raw)?);
        }
        for (step_id, raw) in remaining {
            if raw.starts_with(br#"{"input""#) {
                steps.insert(step_id, decode_step_value(&raw)?);
            }
        }
    }

    let body = RequestBody {
        ctx: RequestContext {
            attempt: input.attempt,
            disable_immediate_execution: input.disable_immediate_execution,
            env: input.environment.to_owned(),
            fn_id: input.function_id.to_owned(),
            max_attempts: input.max_attempts,
            qi_id: input.queue_item_id.to_owned(),
            request_id: input
                .request_id
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            generation_id: input.generation_id,
            job_id: input.job_id.filter(|s| !s.is_empty()).map(str::to_owned),
            run_id: input.run_id.to_owned(),
            stack: FunctionStack {
                current: input.stack_index,
                stack: input.stack.to_vec(),
            },
            step_id: input.step_id.to_owned(),
            use_api: false,
        },
        defers: BTreeMap::new(),
        events,
        event,
        steps,
        use_api: false,
        version: input.request_version,
    };
    canonical_body(&body)
}

fn check_source_budget(raw_size: usize, fields: &[&str]) -> Result<(), &'static str> {
    let size = fields
        .iter()
        .try_fold(raw_size, |sum, s| sum.checked_add(s.len()));
    if size.is_none_or(|size| size > MAX_SDK_REQUEST_BODY_SIZE) {
        return Err("SDK source exceeds inline limit");
    }
    Ok(())
}

fn normalize_event(event: &mut Value) -> Result<(), &'static str> {
    let object = event
        .as_object_mut()
        .ok_or("stored SDK event must be an object")?;
    if object.get("user").is_none_or(Value::is_null) {
        object.insert("user".to_owned(), Value::Object(Map::new()));
    }
    Ok(())
}

fn decode_step_value(raw: &[u8]) -> Result<Value, &'static str> {
    let mut value: Value = serde_json::from_slice::<UniqueValue>(raw)
        .map_err(|_| "invalid or duplicate-key stored SDK step JSON")?
        .0;
    convert_numbers_to_go_float64(&mut value)?;
    Ok(value)
}

fn canonical_body(body: &RequestBody) -> Result<Vec<u8>, &'static str> {
    let bytes = serde_jcs::to_vec(body).map_err(|_| "could not canonicalize SDK request")?;
    if bytes.len() > MAX_SDK_REQUEST_BODY_SIZE {
        return Err("SDK request exceeds inline limit; state API is unsupported");
    }
    Ok(bytes)
}

fn convert_numbers_to_go_float64(value: &mut Value) -> Result<(), &'static str> {
    match value {
        Value::Number(number) => {
            let value = number
                .as_f64()
                .and_then(Number::from_f64)
                .ok_or("event number is outside Go JSON float64 range")?;
            *number = value;
        }
        Value::Array(values) => {
            for value in values {
                convert_numbers_to_go_float64(value)?;
            }
        }
        Value::Object(values) => {
            for value in values.values_mut() {
                convert_numbers_to_go_float64(value)?;
            }
        }
        Value::Null | Value::Bool(_) | Value::String(_) => {}
    }
    Ok(())
}

// Go retains steps as RawMessage until JCS, which rejects duplicate keys.
// Events instead pass through map[string]any and keep Go's last-key-wins rule.
struct UniqueValue(Value);

impl<'de> serde::Deserialize<'de> for UniqueValue {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = UniqueValue;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("JSON without duplicate object keys")
            }
            fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
                Ok(UniqueValue(Value::Null))
            }
            fn visit_bool<E: serde::de::Error>(self, v: bool) -> Result<Self::Value, E> {
                Ok(UniqueValue(Value::Bool(v)))
            }
            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(UniqueValue(Value::String(v.to_owned())))
            }
            fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<Self::Value, E> {
                Ok(UniqueValue(Value::Number(v.into())))
            }
            fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<Self::Value, E> {
                Ok(UniqueValue(Value::Number(v.into())))
            }
            fn visit_f64<E: serde::de::Error>(self, v: f64) -> Result<Self::Value, E> {
                Number::from_f64(v)
                    .map(|n| UniqueValue(Value::Number(n)))
                    .ok_or_else(|| E::custom("nonfinite number"))
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<Self::Value, A::Error> {
                let mut values = Vec::new();
                while let Some(UniqueValue(value)) = seq.next_element()? {
                    values.push(value);
                }
                Ok(UniqueValue(Value::Array(values)))
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut values = Map::new();
                while let Some((key, UniqueValue(value))) =
                    map.next_entry::<String, UniqueValue>()?
                {
                    if values.insert(key, value).is_some() {
                        return Err(serde::de::Error::custom("duplicate key"));
                    }
                }
                Ok(UniqueValue(Value::Object(values)))
            }
        }
        deserializer.deserialize_any(Visitor)
    }
}
