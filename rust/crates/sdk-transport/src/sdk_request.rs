// Go owner: pkg/execution/driver (Request.MarshalV1).
use serde::Serialize;
use serde_json::{Map, Number, Value};
use std::collections::BTreeMap;

const START_REQUEST_VERSION: i64 = -1;
/// Go: consts.MaxSDKRequestBodySize. Larger requests are sent with `use_api`,
/// and the SDK fetches the events and steps from the API.
pub const MAX_SDK_REQUEST_BODY_SIZE: usize = 4 * 1024 * 1024;
/// Go MarshalV1: run state above this size is never put in the request.
const MAX_INLINE_STATE_SIZE: usize = MAX_SDK_REQUEST_BODY_SIZE - 1024;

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
    /// Registered deferred runs by hashed ID; `true` while the run is not yet
    /// enqueued, so the SDK may still abort it (Go SDKDeferEntry).
    pub defers: &'a BTreeMap<String, bool>,
}

#[derive(Serialize)]
struct RequestBody {
    ctx: RequestContext,
    defers: BTreeMap<String, DeferEntry>,
    event: Value,
    events: Vec<Value>,
    steps: BTreeMap<String, Value>,
    use_api: bool,
    version: i64,
}

#[derive(Serialize)]
struct DeferEntry {
    abortable: bool,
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
    initial_request_body_with_state(input, &BTreeMap::new(), &[], 0)
}

/// Marshal the first request while retaining state that was prepopulated by a
/// fromStep rerun. Go's initial request still uses version -1, but includes
/// memoized steps and stack entries created before the queue item was emitted.
pub fn initial_request_body_with_state(
    input: InitialRequest<'_>,
    steps_json: &BTreeMap<String, Vec<u8>>,
    stack: &[String],
    state_size: usize,
) -> Result<Vec<u8>, &'static str> {
    initial_request_body_with_state_and_defers(
        input,
        steps_json,
        stack,
        state_size,
        &BTreeMap::new(),
    )
}

/// Marshal the first request with prepopulated state and registered defers.
/// Direct starts normally have no defer state, but a replay-style first
/// request can carry defers that were persisted before its queue item was
/// handed out.
pub fn initial_request_body_with_state_and_defers(
    input: InitialRequest<'_>,
    steps_json: &BTreeMap<String, Vec<u8>>,
    stack: &[String],
    state_size: usize,
    defers: &BTreeMap<String, bool>,
) -> Result<Vec<u8>, &'static str> {
    let events_json: Vec<Vec<u8>> = std::iter::once(input.event_json.to_vec())
        .chain(input.later_events_json.iter().cloned())
        .collect();
    replay_request_body(ReplayRequest {
        account_id: input.account_id,
        function_id: input.function_id,
        run_id: input.run_id,
        environment: input.environment,
        step_id: input.step_id,
        max_attempts: input.max_attempts,
        queue_item_id: input.queue_item_id,
        job_id: input.job_id,
        request_id: input.request_id,
        generation_id: input.generation_id,
        events_json: &events_json,
        steps_json,
        stack,
        stack_index: 0,
        attempt: input.attempt,
        request_version: START_REQUEST_VERSION,
        disable_immediate_execution: false,
        state_size,
        defers,
    })
}

/// Go driver.MarshalV1: the canonical (JCS) body of one SDK request. The
/// environment name is empty in Go's HTTP driver.
pub fn replay_request_body(input: ReplayRequest<'_>) -> Result<Vec<u8>, &'static str> {
    if input.account_id.is_empty()
        || input.function_id.is_empty()
        || input.run_id.is_empty()
        || input.queue_item_id.is_empty()
        || input.max_attempts == 0
        || input.generation_id == Some(0)
        || input.events_json.is_empty()
        || input.stack_index > input.stack.len()
    {
        return Err("invalid replay SDK request fields");
    }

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
    let mut raw_steps: BTreeMap<&str, &[u8]> = BTreeMap::new();
    let use_api = input.state_size > MAX_INLINE_STATE_SIZE;
    if !use_api {
        for step_id in input.stack {
            let raw = input
                .steps_json
                .get(step_id)
                .ok_or("run state and stack do not match")?;
            raw_steps.insert(step_id, raw);
        }
        for (step_id, raw) in input.steps_json {
            if raw.starts_with(br#"{"input""#) {
                raw_steps.insert(step_id, raw);
            }
        }
    }
    let mut steps = BTreeMap::new();
    for (step_id, raw) in &raw_steps {
        steps.insert((*step_id).to_owned(), decode_step_value(raw)?);
    }

    let mut body = RequestBody {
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
            use_api,
        },
        defers: input
            .defers
            .iter()
            .map(|(id, &abortable)| (id.clone(), DeferEntry { abortable }))
            .collect(),
        events,
        event,
        steps: BTreeMap::new(),
        use_api,
        version: input.request_version,
    };

    // Go measures its json.Marshal output, before canonicalization. That keeps
    // step data as stored and escapes HTML characters, so measure the same.
    let mut size = go_json_len(&canonical_body(&body)?);
    for (i, (step_id, raw)) in raw_steps.iter().enumerate() {
        let key = serde_json::to_vec(step_id).map_err(|_| "could not encode SDK step ID")?;
        size += usize::from(i > 0) + go_json_len(&key) + 1 + go_json_len(raw);
    }
    if size > MAX_SDK_REQUEST_BODY_SIZE {
        // The first event stays; the SDK fetches the rest.
        body.events = Vec::new();
        body.use_api = true;
        body.ctx.use_api = true;
    } else {
        body.steps = steps;
    }
    canonical_body(&body)
}

/// The length Go's encoding/json gives this valid JSON: insignificant
/// whitespace removed, and `<`, `>`, `&`, U+2028 and U+2029 in strings written
/// as six-byte escapes.
fn go_json_len(json: &[u8]) -> usize {
    let (mut len, mut in_string, mut escaped) = (0, false, false);
    for (i, &byte) in json.iter().enumerate() {
        if !in_string {
            if matches!(byte, b' ' | b'\t' | b'\r' | b'\n') {
                continue;
            }
            in_string = byte == b'"';
        } else if escaped {
            escaped = false;
        } else {
            match byte {
                b'\\' => escaped = true,
                b'"' => in_string = false,
                b'<' | b'>' | b'&' => len += 5,
                0xe2 if matches!(json.get(i + 1..i + 3), Some([0x80, 0xa8 | 0xa9])) => len += 3,
                _ => {}
            }
        }
        len += 1;
    }
    len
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
    serde_jcs::to_vec(body).map_err(|_| "could not canonicalize SDK request")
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
