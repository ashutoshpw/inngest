//! SDK registration: Go `sdk.FromReadCloser` (decoding and URL
//! normalization), `SDKFunction.Function` and `inngest.Function.Validate`, as
//! `registration.ProcessFunctions` runs them.
mod decode;
mod slug;

use crate::expression::{self, Expression};
use crate::go_url::{Url, normalize_app_url};
use crate::{batch, cron, debounce, flow};
use decode::{Fields, Kind};
use serde_json::{Map, Value, json, value::RawValue};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use uuid::Uuid;

/// Go consts.MaxRetries, MaxTriggers, MaxCancellations.
const MAX_RETRIES: i64 = 20;
const MAX_TRIGGERS: usize = 10;
const MAX_CANCELLATIONS: usize = 5;
/// Go inngest.MaxEventNameLength, in bytes.
const MAX_EVENT_NAME_LENGTH: usize = 255;

/// Why a request is refused before anything is synced.
#[derive(Debug)]
pub(crate) enum Rejection {
    /// Go `sdk.FromReadCloser` failed.
    Decode(String),
    AppIdRequired,
}

#[derive(Debug)]
pub(crate) struct ParsedRegistration {
    pub(crate) app_name: String,
    pub(crate) sdk_language: String,
    pub(crate) sdk_version: String,
    pub(crate) framework: Option<String>,
    pub(crate) url: String,
    pub(crate) app_version: Option<String>,
    pub(crate) method: &'static str,
    pub(crate) metadata: Option<String>,
    pub(crate) checksum: String,
    /// The validated functions, or every failure found (Go
    /// `syscode.DataMultiErr`). The app is synced either way.
    pub(crate) functions: Result<Vec<ParsedFunction>, Vec<String>>,
}

/// One validated function: Go `inngest.Function` as it is stored.
#[derive(Clone, Debug)]
pub(crate) struct ParsedFunction {
    pub(crate) slug: String,
    pub(crate) name: String,
    /// Go `Function.DeterministicUUID`: the ID of a function not yet stored.
    pub(crate) id: String,
    /// The stored config without `id` and `fv`.
    config: Map<String, Value>,
}

impl ParsedFunction {
    pub(crate) fn config(&self, id: &str, version: i64) -> String {
        let mut config = self.config.clone();
        config.insert("id".to_owned(), json!(id));
        config.insert("fv".to_owned(), json!(version));
        Value::Object(config).to_string()
    }
}

const RUNTIME_STEP: Fields = &[
    ("id", Kind::Str),
    ("name", Kind::Str),
    ("runtime", Kind::AnyMap),
    ("retries", Kind::OptStruct(&[("attempts", Kind::Int)])),
];

const FUNCTION: Fields = &[
    ("name", Kind::Str),
    ("id", Kind::Str),
    ("triggers", Kind::Triggers),
    ("concurrency", Kind::Concurrency),
    (
        "checkpoint",
        Kind::OptStruct(&[
            ("batch_steps", Kind::Int),
            ("batch_interval", Kind::Duration),
            ("max_runtime", Kind::Duration),
        ]),
    ),
    ("priority", Kind::OptStruct(&[("run", Kind::OptStr)])),
    ("batchEvents", Kind::AnyMap),
    ("idempotency", Kind::OptStr),
    (
        "rateLimit",
        Kind::OptStruct(&[
            ("limit", Kind::Uint),
            ("period", Kind::Str),
            ("key", Kind::OptStr),
        ]),
    ),
    ("throttle", Kind::Throttle),
    ("retries", Kind::OptInt),
    (
        "debounce",
        Kind::OptStruct(&[
            ("key", Kind::OptStr),
            ("period", Kind::Str),
            ("timeout", Kind::OptStr),
        ]),
    ),
    (
        "timeouts",
        Kind::OptStruct(&[("start", Kind::OptStr), ("finish", Kind::OptStr)]),
    ),
    (
        "cancel",
        Kind::Slice(&[
            ("event", Kind::Str),
            ("timeout", Kind::OptStr),
            ("if", Kind::OptStr),
        ]),
    ),
    (
        "singleton",
        Kind::OptStruct(&[("key", Kind::OptStr), ("mode", Kind::Mode)]),
    ),
    ("steps", Kind::MapOf(RUNTIME_STEP)),
];

const REQUEST: Fields = &[
    ("v", Kind::Str),
    ("url", Kind::Str),
    ("deployType", Kind::Str),
    ("sdk", Kind::Str),
    ("framework", Kind::Str),
    ("appName", Kind::Str),
    ("appVersion", Kind::Str),
    ("functions", Kind::Slice(FUNCTION)),
    (
        "headers",
        Kind::Struct(&[("env", Kind::Str), ("platform", Kind::Str)]),
    ),
    ("idempotencyKey", Kind::Str),
    ("featureObservations", Kind::Observations),
    (
        "capabilities",
        Kind::Struct(&[
            ("in_band_sync", Kind::Str),
            ("trust_probe", Kind::Str),
            ("connect", Kind::Str),
        ]),
    ),
];

fn text<'a>(object: &'a Map<String, Value>, field: &str) -> &'a str {
    object
        .get(field)
        .and_then(Value::as_str)
        .unwrap_or_default()
}

/// Decodes and validates a registration request body.
pub(crate) fn parse(body: &[u8]) -> Result<ParsedRegistration, Rejection> {
    parse_with_mode(body, false)
}

/// Direct mode can enforce the new function-scoped semaphore shape. The
/// legacy parser remains byte-for-byte on its existing step-concurrency path.
pub(crate) fn parse_direct(body: &[u8]) -> Result<ParsedRegistration, Rejection> {
    parse_with_mode(body, true)
}

fn parse_with_mode(body: &[u8], direct: bool) -> Result<ParsedRegistration, Rejection> {
    // As Go's decoder, only the first JSON value of the body is read.
    let invalid = Rejection::Decode;
    let raw: Box<RawValue> = serde_json::Deserializer::from_slice(body)
        .into_iter()
        .next()
        .ok_or_else(|| invalid("EOF".to_owned()))?
        .map_err(|error| invalid(error.to_string()))?;
    let mut request = Map::new();
    if raw.get() != "null" {
        decode::object(raw.get(), REQUEST, &mut request).map_err(invalid)?;
    }

    let app_name = text(&request, "appName");
    if app_name.is_empty() {
        return Err(Rejection::AppIdRequired);
    }
    let url = match text(&request, "url") {
        "" => String::new(),
        url => normalize_app_url(url),
    };
    let mut sdk = text(&request, "sdk").split(':');
    let sdk_language = sdk.next().unwrap_or_default().to_owned();
    let sdk_version = sdk.next().unwrap_or_default().to_owned();

    let mut errors = Vec::new();
    let mut functions = Vec::new();
    let mut slugs = HashSet::new();
    for function in request
        .get("functions")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_object)
    {
        match parse_function(function, direct) {
            Ok(function) => {
                // Go's unique (app, slug) index refuses the second one.
                if !slugs.insert(function.slug.clone()) {
                    errors.push(format!("function {} is defined twice", function.slug));
                }
                functions.push(function);
            }
            Err(found) => errors.extend(found),
        }
    }
    let functions = if errors.is_empty() {
        Ok(functions)
    } else {
        Err(errors)
    };

    let checksum = checksum(&request, &url);
    // Go `FeatureObservations.HasAny`, in either protojson spelling.
    let metadata = request
        .get("featureObservations")
        .filter(|value| {
            [
                "aiMetadataExtraction",
                "ai_metadata_extraction",
                "extendedTraces",
                "extended_traces",
                "sendEvents",
                "send_events",
            ]
            .iter()
            .any(|field| value.get(field).is_some_and(|value| !value.is_null()))
        })
        .map(|value| json!({ "featureObservations": value.to_string() }).to_string());
    let connect = request
        .get("capabilities")
        .and_then(|capabilities| capabilities.get("connect"))
        .and_then(Value::as_str)
        == Some("v1")
        && text(&request, "deployType") == "connect";
    let optional = |field| Some(text(&request, field).to_owned()).filter(|v| !v.is_empty());

    Ok(ParsedRegistration {
        app_name: app_name.to_owned(),
        sdk_language,
        sdk_version,
        framework: optional("framework"),
        url,
        app_version: optional("appVersion"),
        method: if connect { "connect" } else { "serve" },
        metadata,
        checksum,
        functions,
    })
}

/// Go `RegisterRequest.Checksum`: a digest of the decoded and normalized
/// request without the feature observations. Only known fields count, as in
/// Go's re-encoded struct; the bytes, and so the digest, differ from Go's.
fn checksum(request: &Map<String, Value>, url: &str) -> String {
    let mut request = request.clone();
    // `sdk.FromReadCloser` replaces the body's headers.
    request.remove("headers");
    request.remove("featureObservations");
    request.insert("url".to_owned(), json!(url));
    let functions = request.get_mut("functions").and_then(Value::as_array_mut);
    for function in functions.into_iter().flatten() {
        let steps = function.get_mut("steps").and_then(Value::as_object_mut);
        for step in steps.into_iter().flat_map(|steps| steps.values_mut()) {
            if let Some(url) = step.pointer_mut("/runtime/url")
                && let Some(normalized) = url.as_str().map(normalize_app_url)
            {
                *url = json!(normalized);
            }
        }
    }
    // serde_json keeps object keys sorted.
    Sha256::digest(Value::Object(request).to_string().as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// Go `NewEventBatchConfig`: the `batchEvents` map re-encoded (keys sorted,
/// numbers as floats) and decoded into `EventBatchConfig`.
fn batch_config(conf: &Value) -> Result<Value, String> {
    const BATCH: Fields = &[
        ("key", Kind::OptStr),
        ("maxSize", Kind::Int),
        ("timeout", Kind::Str),
        ("if", Kind::OptStr),
    ];
    let mut entries = conf.clone();
    for value in entries.as_object_mut().into_iter().flatten().map(|e| e.1) {
        // Go holds every number as a float64, so `2.0` is the integer 2.
        if let Some(float) = value.as_f64()
            && value.is_f64()
            && float.fract() == 0.0
            && float.abs() < 9.0e18
        {
            *value = json!(float as i64);
        }
    }
    let mut config = Map::new();
    decode::object(&entries.to_string(), BATCH, &mut config)
        .map_err(|error| format!("failed to decode batch config: {error}"))?;
    let timeout = text(&config, "timeout");
    if batch::go_duration_ns(timeout).is_none() {
        return Err(format!(
            "failed to parse time duration: time: invalid duration {timeout:?}"
        ));
    }
    Ok(Value::Object(config))
}

/// Go `SDKFunction.Function` then `Function.Validate`.
fn parse_function(
    function: &Map<String, Value>,
    direct: bool,
) -> Result<ParsedFunction, Vec<String>> {
    let name = text(function, "name");
    let slug = match text(function, "id") {
        "" => slug::make(name),
        id => id.to_owned(),
    };
    let batch_events = function
        .get("batchEvents")
        .map(batch_config)
        .transpose()
        .map_err(|error| vec![error])?;

    let function_retries = function.get("retries").and_then(Value::as_i64);
    let mut steps = Vec::new();
    for step in function
        .get("steps")
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
        .filter_map(|(_, step)| step.as_object())
    {
        let url = step
            .get("runtime")
            .and_then(|runtime| runtime.get("url"))
            .and_then(Value::as_str)
            .ok_or_else(|| vec![format!("No SDK URL provided for function '{name}'")])?;
        let retries = step
            .get("retries")
            .map(|retries| retries.get("attempts").and_then(Value::as_i64).unwrap_or(0))
            .or(function_retries)
            .map(|attempts| attempts.min(MAX_RETRIES));
        let mut stored = Map::new();
        stored.insert("id".to_owned(), json!(text(step, "id")));
        stored.insert("name".to_owned(), json!(text(step, "name")));
        stored.insert("uri".to_owned(), json!(normalize_app_url(url)));
        if let Some(retries) = retries {
            stored.insert("retries".to_owned(), json!(retries));
        }
        steps.push(stored);
    }

    let mut errors: Vec<String> = Vec::new();
    let mut config = Map::new();
    config.insert("name".to_owned(), json!(name));
    config.insert("slug".to_owned(), json!(slug));
    if name.is_empty() {
        errors.push("A function name is required".to_owned());
    }
    let mut keep = |field: &str, parsed: Result<Option<Value>, &'static str>| match parsed {
        Ok(Some(value)) => {
            config.insert(field.to_owned(), value);
        }
        Ok(None) => {}
        Err(error) => errors.push(error.to_owned()),
    };
    keep(
        "concurrency",
        if direct {
            crate::direct_fn_concurrency::parse_registration_concurrency(
                function.get("concurrency"),
            )
        } else {
            flow::parse_concurrency(function.get("concurrency"))
        },
    );
    keep("batchEvents", batch::parse(batch_events.as_ref()));
    let priority = flow::parse_priority(function.get("priority"));
    let has_priority = matches!(priority, Ok(Some(_)));
    keep("priority", priority);
    let (debounce, debounce_errors) = match debounce::parse(function.get("debounce")) {
        Ok(value) => (Ok(value), Vec::new()),
        Err(found) => (Ok(None), found),
    };
    keep("debounce", debounce);
    // Go SDKFunction.Function: `idempotency` replaces the rate limit.
    let idempotency = function
        .get("idempotency")
        .map(|key| json!({ "limit": 1, "period": "24h0m0s", "key": key }));
    keep(
        "rateLimit",
        flow::parse_rate_limit(idempotency.as_ref().or(function.get("rateLimit"))),
    );

    let triggers = function
        .get("triggers")
        .cloned()
        .unwrap_or_else(|| json!([]));
    errors.extend(debounce_errors.into_iter().map(str::to_owned));
    validate_triggers(&triggers, &mut errors);
    config.insert("triggers".to_owned(), triggers);

    if batch_events.is_some() {
        let cancels = function
            .get("cancel")
            .and_then(Value::as_array)
            .is_some_and(|cancel| !cancel.is_empty());
        for (present, message) in [
            (cancels, "Batching and cancellation are mutually exclusive"),
            (
                function.contains_key("debounce"),
                "Batching and debouncing are mutually exclusive",
            ),
            (
                function.contains_key("singleton"),
                "Batching and singletons are mutually exclusive",
            ),
            (
                has_priority,
                "A function cannot specify Priority.Run and Batch together",
            ),
        ] {
            if present {
                errors.push(message.to_owned());
            }
        }
    }

    for step in &steps {
        if text(step, "name").is_empty() {
            errors.push("All steps must have a name".to_owned());
        }
        match Url::parse(text(step, "uri")) {
            None => errors.push("Steps must have a valid URI".to_owned()),
            Some(url) if !matches!(url.scheme.as_str(), "http" | "https" | "ws" | "wss") => {
                errors.push(format!("Non-supported step schema: {}", url.scheme));
            }
            Some(_) => {}
        }
    }
    if steps.len() != 1 {
        errors.push("Functions must contain one step".to_owned());
    }

    if let Some(cancel) = function.get("cancel").and_then(Value::as_array)
        && !cancel.is_empty()
    {
        // Go validates only the expression; the event name and timeout are
        // taken as sent.
        for expression in cancel.iter().filter_map(|c| c.get("if")?.as_str()) {
            if expression::validate(expression, Some(&expression::Policy::RESTRICTIVE)).is_err() {
                errors.push("Cancellation expression is invalid".to_owned());
            }
        }
        if cancel.len() > MAX_CANCELLATIONS {
            errors.push(format!(
                "This function exceeds the max number of cancellation events: {MAX_CANCELLATIONS}"
            ));
        }
        let mut cancel = cancel.clone();
        for entry in cancel.iter_mut().filter_map(Value::as_object_mut) {
            entry.entry("event").or_insert_with(|| json!(""));
        }
        config.insert("cancel".to_owned(), Value::Array(cancel));
    }

    for field in ["throttle", "timeouts", "checkpoint"] {
        if let Some(value) = function
            .get(field)
            .filter(|value| value.as_object().is_some_and(|object| !object.is_empty()))
        {
            let value = checkpoint_strings(field, value);
            if value.as_object().is_some_and(|object| !object.is_empty()) {
                config.insert(field.to_owned(), value);
            }
        }
    }
    if let Some(singleton) = function.get("singleton") {
        let mut singleton = singleton.clone();
        if singleton.get("mode").is_none() {
            singleton["mode"] = json!("skip");
        }
        // Go never checks the key: one that cannot be evaluated is ignored
        // when a run would start.
        config.insert("singleton".to_owned(), singleton);
    }

    if !errors.is_empty() {
        return Err(errors);
    }
    let step = steps.pop().expect("validated one step");
    // Go `DeterministicUUID`: the name and the step URI as net/url prints it.
    // The Go comment says "V3", but `uuid.NewSHA1` produces version 5.
    let uri = Url::parse(text(&step, "uri")).map(|url| url.serialize());
    let id = Uuid::new_v5(
        &Uuid::NAMESPACE_OID,
        format!("{name}{}", uri.unwrap_or_default()).as_bytes(),
    )
    .to_string();
    config.insert("steps".to_owned(), json!([step]));
    Ok(ParsedFunction {
        slug,
        name: name.to_owned(),
        id,
        config,
    })
}

/// Go stores checkpoint durations as `str2duration` strings and omits zeros.
fn checkpoint_strings(field: &str, value: &Value) -> Value {
    if field != "checkpoint" {
        return value.clone();
    }
    let mut checkpoint = Map::new();
    for (name, number) in value.as_object().into_iter().flatten() {
        match number.as_i64() {
            Some(0) | None => {}
            Some(number) if name == "batch_steps" => {
                checkpoint.insert(name.clone(), json!(number));
            }
            Some(nanoseconds) => {
                checkpoint.insert(name.clone(), json!(duration_string(nanoseconds)));
            }
        }
    }
    Value::Object(checkpoint)
}

/// Go `str2duration.String` for a non-zero duration: weeks down to
/// nanoseconds, zero units omitted.
fn duration_string(nanoseconds: i64) -> String {
    let mut rest = nanoseconds.unsigned_abs();
    let mut output = if nanoseconds < 0 { "-" } else { "" }.to_owned();
    for (size, unit) in [
        (604_800_000_000_000, "w"),
        (86_400_000_000_000, "d"),
        (3_600_000_000_000, "h"),
        (60_000_000_000, "m"),
        (1_000_000_000, "s"),
        (1_000_000, "ms"),
        (1_000, "us"),
        (1, "ns"),
    ] {
        let count = rest / size;
        rest %= size;
        if count > 0 {
            output.push_str(&format!("{count}{unit}"));
        }
    }
    output
}

/// Go `MultipleTriggers.Validate` and `Trigger.Validate`. A function without
/// triggers is valid: it can only be invoked.
fn validate_triggers(triggers: &Value, errors: &mut Vec<String>) {
    let triggers = triggers.as_array().map_or(&[][..], Vec::as_slice);
    if triggers.len() > MAX_TRIGGERS {
        errors.push(format!(
            "This function exceeds the max number of triggers: {MAX_TRIGGERS}"
        ));
    }
    let (mut seen, mut crons) = (HashSet::new(), HashSet::new());
    for trigger in triggers.iter().filter_map(Value::as_object) {
        let event = trigger.get("event").and_then(Value::as_str);
        let schedule = trigger.get("cron").and_then(Value::as_str);
        let label = match (event, schedule) {
            (Some(event), _) => format!("event: {event}"),
            (None, Some(schedule)) => format!("cron: {schedule}"),
            (None, None) => "Unknown".to_owned(),
        };
        // Go hashes the whole trigger.
        if !seen.insert(Value::Object(trigger.clone()).to_string()) {
            errors.push(format!("duplicate trigger {label}"));
        }
        if let Some(schedule) = schedule
            && !crons.insert(schedule)
        {
            errors.push(format!("duplicate cron expression: {schedule}"));
        }
        match (event, schedule) {
            (None, None) => {
                errors.push("A trigger must supply an event name or a cron schedule".to_owned());
            }
            (Some(_), Some(_)) => {
                errors.push("A trigger cannot have both an event and a cron trigger".to_owned());
            }
            (Some(""), None) => {
                errors.push("An event trigger must specify an event name".to_owned());
            }
            (Some(event), None) => {
                if let Some(text) = trigger.get("expression").and_then(Value::as_str)
                    && Expression::parse(text)
                        .and_then(|_| expression::validate(text, None))
                        .is_err()
                {
                    errors.push(format!("invalid trigger expression on '{event}'"));
                }
            }
            (None, Some(_)) => {
                if let Err(error) = cron::validate_trigger(trigger) {
                    errors.push(error.to_owned());
                }
            }
        }
        if event.is_some_and(|event| event.len() > MAX_EVENT_NAME_LENGTH) {
            errors.push(format!(
                "event name is too long. maximum length is {MAX_EVENT_NAME_LENGTH} characters"
            ));
        }
    }
}

#[cfg(test)]
mod tests;
