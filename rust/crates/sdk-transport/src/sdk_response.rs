//! Pure, inactive M2 response boundary. No checkpoint, queue or terminal effects.
// Go owners: httpdriver/{parse,httpdriver}.go and state/{opcode,driver_response}.go.
use crate::sdk_http::{MAX_SDK_RESPONSE_BODY_SIZE, SdkHttpResponse};
use crate::sleep::SleepError;
use serde::{Deserialize, Serialize};
use serde_json::{Value, value::RawValue};
use std::collections::BTreeMap;

/// Go `consts.MaxStepOutputSize`.
pub const MAX_M2_OUTPUT_SIZE: usize = 4 * 1024 * 1024;
/// Largest admitted parallel batch (Go: consts.DefaultMaxStepLimit, 1000).
pub const MAX_PARALLEL_OPS: usize = 1_000;

#[derive(Debug)]
pub struct DecodedSdkResponse {
    /// Exact transport facts, including negotiated rv, parsed RetryAt, its raw
    /// header, NoRetry and original body. Never recompute RetryAt on replay.
    pub source: SdkHttpResponse,
    pub disposition: SdkDisposition,
    /// Go lazy defers, retained in their relative wire order and separated
    /// from host operations so they can be applied before RunComplete.
    pub lazy_ops: Vec<GeneratorOpcode>,
}

#[derive(Debug)]
pub enum SdkDisposition {
    StepRun(GeneratorOpcode),
    StepError(GeneratorOpcode),
    StepFailed(GeneratorOpcode),
    /// step.sleep / step.sleepUntil. The duration was validated at decode;
    /// callers compute the wake time with `GeneratorOpcode::sleep_duration`.
    Sleep(GeneratorOpcode),
    /// step.waitForEvent. Options were validated at decode; callers read them
    /// with `GeneratorOpcode::wait_for_event`.
    WaitForEvent(GeneratorOpcode),
    /// step.invoke. Options were validated at decode; callers read them with
    /// `GeneratorOpcode::invoke_function`.
    InvokeFunction(GeneratorOpcode),
    /// step.waitForSignal. Options were validated at decode; callers read them
    /// with `GeneratorOpcode::wait_for_signal`.
    WaitForSignal(GeneratorOpcode),
    /// A parallel batch (e.g. Promise.all), or a single StepPlanned. Every op
    /// is StepPlanned, Sleep, WaitForEvent, WaitForSignal or InvokeFunction;
    /// direct checkpoint decoding may also include DiscoveryRequest.
    Parallel(Vec<GeneratorOpcode>),
    RunComplete(ParsedOutput),
}

#[derive(Debug, Clone)]
pub struct GeneratorOpcode {
    pub op: String,
    pub id: String,
    pub name: String,
    pub display_name: Option<String>,
    /// Raw JSON tokens; absent and explicit null remain distinguishable.
    pub data: Option<Box<RawValue>>,
    pub opts: Option<Box<RawValue>>,
    pub error: Option<UserError>,
    /// Original opcode, including timing/userland/unknown fields.
    pub raw: Box<RawValue>,
}

/// Field order and omitempty match Go's UserError. Raw data/cause never pass
/// through Value, which would round numbers or discard duplicate fields.
#[derive(Debug, Clone, Serialize)]
pub struct UserError {
    pub name: String,
    pub message: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub stack: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Box<RawValue>>,
    #[serde(rename = "noRetry", skip_serializing_if = "is_false")]
    pub no_retry: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cause: Option<Box<RawValue>>,
}
fn is_false(value: &bool) -> bool {
    !value
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StepErrorAction {
    RetryCurrent,
    /// The future worker converts StepError to StepFailed, then saves the
    /// error and enqueues edge-error discovery. This is not function failure.
    DiscoverError,
}
impl GeneratorOpcode {
    /// Go `GeneratorOpcode.Output`: the bytes stored as the step's state, an
    /// error wrapped as `{"error":..}` and a StepRun result as `{"data":..}`.
    pub fn output(&self) -> Vec<u8> {
        opcode_output(self)
    }

    /// Classify using the real queue attempt/effective max attempts. No effect
    /// recipe, IDs, timestamps or caller-provided outcome is accepted here.
    pub fn step_error_action(&self, attempt: u32, max_attempts: u32) -> Option<StepErrorAction> {
        match self.op.as_str() {
            "StepFailed" => Some(StepErrorAction::DiscoverError),
            "StepError" => Some(
                if self.error.as_ref()?.no_retry || attempt.saturating_add(1) >= max_attempts {
                    StepErrorAction::DiscoverError
                } else {
                    StepErrorAction::RetryCurrent
                },
            ),
            _ => None,
        }
    }
}

/// Go ParseResponse's dynamic representation matters: raw arrays/scalars do
/// not undergo the object path's float64 conversion. Text retains its quotes
/// if the bytes themselves are a JSON string only when represented as RawJson.
#[derive(Debug, PartialEq, Eq)]
pub enum ParsedOutput {
    Empty,
    Object(Vec<u8>),
    RawJson(Vec<u8>),
    Text(String),
}
impl ParsedOutput {
    /// Equivalent to json.Marshal(ParseResponse(body)), not a terminal receipt
    /// or trace/history wrapper. Empty and raw null both marshal as null but
    /// remain distinct representations for the terminal owner.
    pub fn json(&self) -> Vec<u8> {
        match self {
            Self::Empty => b"null".to_vec(),
            Self::Object(json) => json.clone(),
            Self::RawJson(raw) => compact_go_json(raw),
            Self::Text(text) => go_string_json(text),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SdkResponseError {
    NotSdk,
    HttpStatus(u16),
    NoRetry,
    RetryAt,
    InvalidGenerator,
    /// A Sleep opcode whose duration Go's SleepDuration rejects.
    InvalidSleep,
    /// A WaitForEvent opcode whose options Go's WaitForEventOpts rejects.
    InvalidWaitForEvent,
    /// A WaitForSignal opcode whose options Go's SignalOpts or Expires rejects.
    InvalidWaitForSignal,
    /// An InvokeFunction opcode whose options Go's InvokeFunctionOpts or
    /// Expires rejects.
    InvalidInvokeFunction,
    MissingStepError,
    UnsupportedOpcode(String),
    UnsupportedParallel,
    UnsupportedMetadata,
    UnsupportedRunType,
    /// Go's ordered duplicate-field merging and invalid Unicode are not
    /// qualified in M2. Refuse rather than silently changing source facts.
    UnsupportedJsonRepresentation,
    ProfileSizeLimit,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureClass {
    Request,
    UnsupportedProfile,
    /// Preserve admitted source/results for the worker's infrastructure BLOCKED
    /// path; do not turn an unrepresentable result into a user failure.
    Unrepresentable,
}
#[derive(Debug)]
pub struct SdkResponseFailure {
    pub source: Box<SdkHttpResponse>,
    pub error: SdkResponseError,
    /// Request/function error output, if decoding reached that boundary.
    pub output: Option<ParsedOutput>,
}
impl SdkResponseFailure {
    pub fn class(&self) -> FailureClass {
        match self.error {
            SdkResponseError::NotSdk
            | SdkResponseError::HttpStatus(_)
            | SdkResponseError::NoRetry
            | SdkResponseError::RetryAt
            | SdkResponseError::InvalidGenerator
            | SdkResponseError::InvalidSleep
            | SdkResponseError::InvalidWaitForEvent
            | SdkResponseError::InvalidWaitForSignal
            | SdkResponseError::InvalidInvokeFunction
            | SdkResponseError::MissingStepError => FailureClass::Request,
            SdkResponseError::UnsupportedJsonRepresentation
            | SdkResponseError::ProfileSizeLimit => FailureClass::Unrepresentable,
            _ => FailureClass::UnsupportedProfile,
        }
    }
    pub fn retryable(&self) -> bool {
        self.class() == FailureClass::Request && !self.source.no_retry
    }
}

/// Input is the normalized HTTP transport response (201 framing belongs to
/// sdk_http). Protocol failures consume request retries; recognized operations
/// outside the admitted M2 profile are explicit unsupported-profile failures.
/// No request-version allowlist is invented: preserve actual negotiation.
pub fn decode(response: SdkHttpResponse) -> Result<DecodedSdkResponse, SdkResponseFailure> {
    decode_inner(response, false)
}

/// Direct worker response decoding admits the SDK's asynchronous checkpoint
/// yield opcode and checkpoint-fallback result batches. Legacy owned-SDK
/// decoding keeps its existing unsupported-op behavior until it has an
/// equivalent durable checkpoint path.
pub fn decode_direct(response: SdkHttpResponse) -> Result<DecodedSdkResponse, SdkResponseFailure> {
    decode_inner(response, true)
}

fn decode_inner(
    response: SdkHttpResponse,
    allow_direct_checkpoint_ops: bool,
) -> Result<DecodedSdkResponse, SdkResponseFailure> {
    let mut output = None;
    let mut lazy_ops = Vec::new();
    let result = (|| {
        if response.body.len() > MAX_SDK_RESPONSE_BODY_SIZE {
            return Err(SdkResponseError::ProfileSizeLimit);
        }
        if std::str::from_utf8(&response.body).is_err() {
            return Err(SdkResponseError::UnsupportedJsonRepresentation);
        }
        if response.status == 206 {
            // Go validates every opcode before execution, including a later
            // malformed member of an otherwise unsupported parallel batch.
            let mut ops = parse_generator(&response.body, response.no_retry)?;
            if !response.is_sdk {
                return Err(SdkResponseError::NotSdk);
            }
            if ops.len() > MAX_PARALLEL_OPS {
                return Err(SdkResponseError::ProfileSizeLimit);
            }
            // The owned-SDK profile has no lazy-op handoff yet. Keep its old
            // fail-closed behavior until that caller consumes `lazy_ops` too.
            if !allow_direct_checkpoint_ops
                && let Some(op) = ops
                    .iter()
                    .find(|op| matches!(op.op.as_str(), "DeferAdd" | "DeferAbort"))
            {
                return Err(SdkResponseError::UnsupportedOpcode(op.op.clone()));
            }
            let mut host_ops = Vec::with_capacity(ops.len());
            for op in ops.drain(..) {
                if matches!(op.op.as_str(), "DeferAdd" | "DeferAbort") {
                    lazy_ops.push(op);
                } else {
                    host_ops.push(op);
                }
            }
            if host_ops.is_empty() {
                // A lazy-only response is admitted. The executor performs the
                // same defensive discovery fallback as Go after saving it.
                return Ok(SdkDisposition::Parallel(Vec::new()));
            }
            if host_ops.len() > 1 || host_ops[0].op == "StepPlanned" {
                return decode_parallel(host_ops, allow_direct_checkpoint_ops);
            }
            let op = host_ops.remove(0);
            // TS SDK 4.x reports the function result as a RunComplete opcode in
            // a 206 body. Go executor.handleGeneratorFunctionFinished finalizes
            // the run with the opcode data as the function output.
            if op.op == "RunComplete" {
                admit_ordinary(&op, false)?;
                let data = op.data.as_ref().map_or("null", |raw| raw.get());
                if data.len() > MAX_M2_OUTPUT_SIZE {
                    return Err(SdkResponseError::ProfileSizeLimit);
                }
                return Ok(SdkDisposition::RunComplete(if data == "null" {
                    ParsedOutput::Empty
                } else {
                    ParsedOutput::RawJson(data.as_bytes().to_vec())
                }));
            }
            if op.op == "DiscoveryRequest" && allow_direct_checkpoint_ops {
                admit_ordinary(&op, true)?;
                return Ok(SdkDisposition::Parallel(vec![op]));
            }
            let direct_step = allow_direct_checkpoint_ops && op.op == "Step";
            let direct_gateway =
                allow_direct_checkpoint_ops && matches!(op.op.as_str(), "Gateway" | "AIGateway");
            if !direct_step
                && !direct_gateway
                && !matches!(
                    op.op.as_str(),
                    "StepRun"
                        | "StepError"
                        | "StepFailed"
                        | "Sleep"
                        | "WaitForEvent"
                        | "WaitForSignal"
                        | "InvokeFunction"
                )
            {
                return Err(SdkResponseError::UnsupportedOpcode(op.op));
            }
            admit_step_with_profile(&op, allow_direct_checkpoint_ops)?;
            if direct_gateway {
                return Ok(SdkDisposition::Parallel(vec![op]));
            }
            return Ok(match op.op.as_str() {
                "Sleep" => SdkDisposition::Sleep(op),
                "WaitForEvent" => SdkDisposition::WaitForEvent(op),
                "WaitForSignal" => SdkDisposition::WaitForSignal(op),
                "InvokeFunction" => SdkDisposition::InvokeFunction(op),
                // Go routes OpcodeStep and OpcodeStepRun through the same
                // completed-step handler. The legacy decoder keeps rejecting
                // OpcodeStep until it has the direct response path.
                "Step" | "StepRun" => SdkDisposition::StepRun(op),
                "StepError" => SdkDisposition::StepError(op),
                _ => SdkDisposition::StepFailed(op),
            });
        }
        output = Some(parse_response(&response.body)?);
        if !(200..300).contains(&response.status) {
            if !response.is_sdk {
                output = Some(fatal_upstream(&response));
            }
            return Err(SdkResponseError::HttpStatus(response.status));
        }
        if !response.is_sdk {
            return Err(SdkResponseError::NotSdk);
        }
        if response.no_retry {
            return Err(SdkResponseError::NoRetry);
        }
        // HandleHttpResponse wraps even a nil error when RetryAt is present.
        // Generator responses returned earlier and do not take this branch.
        if response.retry_at_ms.is_some() {
            return Err(SdkResponseError::RetryAt);
        }
        if output.as_ref().expect("parsed output").json().len() > MAX_M2_OUTPUT_SIZE {
            return Err(SdkResponseError::ProfileSizeLimit);
        }
        Ok(SdkDisposition::RunComplete(
            output.take().expect("parsed output"),
        ))
    })();
    match result {
        Ok(disposition) => Ok(DecodedSdkResponse {
            source: response,
            disposition,
            lazy_ops,
        }),
        Err(error) => Err(SdkResponseFailure {
            source: Box::new(response),
            error,
            output,
        }),
    }
}

type Fields = BTreeMap<String, Box<RawValue>>;

// Schema keys are decoded as bytes first: Go replaces lone UTF-16 surrogates,
// whereas serde String rejects them. Both those keys and non-ASCII aliases
// belong to the unqualified profile, not the request retry path. The complete
// JSON syntax is validated before this visitor, including escape syntax.
struct SchemaKey(String);
impl<'de> Deserialize<'de> for SchemaKey {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = SchemaKey;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("an ASCII schema key")
            }
            fn visit_bytes<E: serde::de::Error>(self, bytes: &[u8]) -> Result<Self::Value, E> {
                if !bytes.is_ascii() {
                    return Err(E::custom("unqualified Unicode field"));
                }
                Ok(SchemaKey(
                    String::from_utf8(bytes.to_ascii_lowercase()).expect("ASCII"),
                ))
            }
        }
        d.deserialize_bytes(Visitor)
    }
}

// Only call on syntactically validated JSON. Count all containers, including
// unknown/raw fields and outer opcode arrays, without recursion or decoding
// payloads. Go encoding/json uses 10000; serde's Value limit is not Go's limit.
fn within_go_depth(raw: &[u8]) -> bool {
    let (mut depth, mut string, mut escaped) = (0usize, false, false);
    for &byte in raw {
        if escaped {
            escaped = false;
        } else if string && byte == b'\\' {
            escaped = true;
        } else if byte == b'"' {
            string = !string;
        } else if !string {
            match byte {
                b'{' | b'[' => {
                    depth += 1;
                    if depth > 10000 {
                        return false;
                    }
                }
                b'}' | b']' => depth -= 1,
                _ => {}
            }
        }
    }
    true
}

// Unlike Value, this retains each raw payload. Reject duplicate/case-folded
// envelope fields; Go merges repeated struct objects in source order.
fn fields(raw: &RawValue) -> Result<Fields, SdkResponseError> {
    struct UniqueFields(Fields);
    impl<'de> Deserialize<'de> for UniqueFields {
        fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            struct Visitor;
            impl<'de> serde::de::Visitor<'de> for Visitor {
                type Value = UniqueFields;
                fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    f.write_str("an object with unique fields")
                }
                fn visit_map<A: serde::de::MapAccess<'de>>(
                    self,
                    mut a: A,
                ) -> Result<Self::Value, A::Error> {
                    let mut values = Fields::new();
                    while let Some((key, value)) = a.next_entry::<SchemaKey, Box<RawValue>>()? {
                        if values.insert(key.0, value).is_some() {
                            return Err(serde::de::Error::custom("ordered duplicate field"));
                        }
                    }
                    Ok(UniqueFields(values))
                }
            }
            d.deserialize_map(Visitor)
        }
    }
    serde_json::from_str::<UniqueFields>(raw.get())
        .map(|f| f.0)
        .map_err(|e| {
            if e.to_string().contains("ordered duplicate field")
                || e.to_string().contains("unqualified Unicode field")
            {
                SdkResponseError::UnsupportedJsonRepresentation
            } else {
                SdkResponseError::InvalidGenerator
            }
        })
}
fn generator_error(error: serde_json::Error) -> SdkResponseError {
    let message = error.to_string();
    if message.contains("surrogate")
        || message.contains("hex escape")
        || message.contains("unicode code point")
    {
        SdkResponseError::UnsupportedJsonRepresentation
    } else {
        SdkResponseError::InvalidGenerator
    }
}
fn string_field(fields: &Fields, name: &str) -> Result<String, SdkResponseError> {
    match fields.get(name).filter(|v| v.get() != "null") {
        None => Ok(String::new()),
        Some(raw) => serde_json::from_str(raw.get()).map_err(generator_error),
    }
}
fn parse_error(raw: &RawValue, no_retry: Option<bool>) -> Result<UserError, SdkResponseError> {
    let mut f = fields(raw)?;
    let wire_no_retry = f
        .get("noretry")
        .filter(|v| v.get() != "null")
        .map(|v| serde_json::from_str::<bool>(v.get()).map_err(generator_error))
        .transpose()?
        .unwrap_or(false);
    Ok(UserError {
        name: string_field(&f, "name")?,
        message: string_field(&f, "message")?,
        stack: string_field(&f, "stack")?,
        data: f.remove("data"),
        no_retry: no_retry.unwrap_or(wire_no_retry),
        cause: f.remove("cause"),
    })
}
fn parse_generator(body: &[u8], no_retry: bool) -> Result<Vec<GeneratorOpcode>, SdkResponseError> {
    // Go bytes.TrimSpace includes Unicode whitespace and ASCII form feed/VT.
    let body = std::str::from_utf8(body)
        .map_err(|_| SdkResponseError::UnsupportedJsonRepresentation)?
        .trim()
        .as_bytes();
    // RawValue validates escape/JSON syntax without converting strings or
    // payload numbers. Invalid syntax is always a Go request/parser failure.
    let raw: Box<RawValue> =
        serde_json::from_slice(body).map_err(|_| SdkResponseError::InvalidGenerator)?;
    if !within_go_depth(body) {
        return Err(SdkResponseError::InvalidGenerator);
    }
    let mut raw_ops: Vec<Box<RawValue>> = match raw.get().as_bytes().first() {
        Some(b'{') => vec![raw],
        Some(b'[') => serde_json::from_str(raw.get()).map_err(generator_error)?,
        _ => return Err(SdkResponseError::InvalidGenerator),
    };
    if raw_ops.is_empty() {
        raw_ops.push(RawValue::from_string("{}".into()).expect("literal"));
    }
    let mut ops = Vec::new();
    for raw in raw_ops {
        let mut f = fields(&raw)?;
        let op = match f.get("op") {
            None => "None".to_owned(),
            Some(v) => {
                let value: String = serde_json::from_str(v.get()).map_err(generator_error)?;
                [
                    "None",
                    "Step",
                    "StepRun",
                    "StepError",
                    "StepPlanned",
                    "Sleep",
                    "WaitForEvent",
                    "InvokeFunction",
                    "AIGateway",
                    "Gateway",
                    "WaitForSignal",
                    "RunComplete",
                    "StepFailed",
                    "SyncRunComplete",
                    "DiscoveryRequest",
                    "DeferAdd",
                    "DeferAbort",
                ]
                .into_iter()
                .find(|op| op.eq_ignore_ascii_case(&value))
                .ok_or(SdkResponseError::InvalidGenerator)?
                .to_owned()
            }
        };
        // Validate Go struct field types even on operations M2 will reject.
        for (field, members) in [("timing", &["a", "b"][..]), ("userland", &["index"][..])] {
            if let Some(v) = f.get(field).filter(|v| v.get() != "null") {
                let nested = fields(v)?;
                for member in members {
                    if let Some(v) = nested.get(*member).filter(|v| v.get() != "null") {
                        serde_json::from_str::<i64>(v.get()).map_err(generator_error)?;
                    }
                }
                if field == "userland" {
                    string_field(&nested, "id")?;
                }
            }
        }
        if let Some(v) = f.get("metadata").filter(|v| v.get() != "null") {
            let updates: Vec<Box<RawValue>> =
                serde_json::from_str(v.get()).map_err(generator_error)?;
            for update in updates {
                if update.get() == "null" {
                    continue;
                }
                let update = fields(&update)?;
                string_field(&update, "kind")?;
                for (field, values) in [
                    (
                        "scope",
                        &[
                            "unknown",
                            "run",
                            "step",
                            "step_attempt",
                            "extended_trace",
                            "request",
                        ][..],
                    ),
                    ("op", &["merge", "set", "delete", "add"][..]),
                ] {
                    if let Some(v) = update.get(field) {
                        let value: String =
                            serde_json::from_str(v.get()).map_err(generator_error)?;
                        if !values.iter().any(|v| v.eq_ignore_ascii_case(&value)) {
                            return Err(SdkResponseError::InvalidGenerator);
                        }
                    }
                }
                if let Some(values) = update.get("values").filter(|v| v.get() != "null") {
                    fields(values)?;
                }
            }
        }
        if let Some(v) = f.get("opts") {
            // Go's interface{} decode rejects overflow even though data remains raw.
            serde_json::from_str::<Value>(v.get()).map_err(|e| {
                if e.to_string().contains("recursion limit") {
                    SdkResponseError::UnsupportedJsonRepresentation
                } else {
                    generator_error(e)
                }
            })?;
        }
        let error = f
            .get("error")
            .filter(|v| v.get() != "null")
            .map(|raw| parse_error(raw, (op == "StepError").then_some(no_retry)))
            .transpose()?;
        let opcode = GeneratorOpcode {
            op,
            id: string_field(&f, "id")?,
            name: string_field(&f, "name")?,
            display_name: f
                .get("displayname")
                .filter(|v| v.get() != "null")
                .map(|v| serde_json::from_str(v.get()).map_err(generator_error))
                .transpose()?,
            data: f.remove("data"),
            opts: f.remove("opts"),
            error,
            raw,
        };
        // Go Validate limits are 4MiB. The HTTP source cap already bounds
        // input; enforce output after escaping too, before M2 profile admission.
        if opcode_output(&opcode).len() > 4 * 1024 * 1024 {
            return Err(SdkResponseError::ProfileSizeLimit);
        }
        ops.push(opcode);
    }
    // Go requires StepError.Error after validating all array entries.
    if ops
        .iter()
        .any(|op| op.op == "StepError" && op.error.is_none())
    {
        return Err(SdkResponseError::MissingStepError);
    }
    Ok(ops)
}
fn admit_ordinary(
    op: &GeneratorOpcode,
    allow_direct_parallel_race: bool,
) -> Result<(), SdkResponseError> {
    let f = fields(&op.raw)?;
    if let Some(metadata) = f.get("metadata").filter(|v| v.get() != "null")
        && !serde_json::from_str::<Vec<Box<RawValue>>>(metadata.get())
            .map_err(generator_error)?
            .is_empty()
    {
        return Err(SdkResponseError::UnsupportedMetadata);
    }
    // All root kinds can contain maps, including opts arrays. Keep this
    // profile guard after parsing every opcode; raw Data/Error data stay raw.
    if let Some(opts) = &op.opts {
        unique_json(opts.get().as_bytes())?;
    }
    if let Some(opts) = op.opts.as_ref().filter(|v| v.get().starts_with('{')) {
        let opts = fields(opts)?;
        // "wait" is the default discovery gate. Direct mode implements Go's
        // race semantics: each branch completion gets its own discovery item.
        if !allow_direct_parallel_race
            && opts
                .get("parallelmode")
                .and_then(|v| serde_json::from_str::<String>(v.get()).ok())
                .is_some_and(|v| v.eq_ignore_ascii_case("race"))
        {
            return Err(SdkResponseError::UnsupportedParallel);
        }
        if opts
            .get("type")
            .and_then(|v| serde_json::from_str::<String>(v.get()).ok())
            .is_some_and(|v| !v.is_empty() && v != "step.run" && v != "step.sendSignal")
        {
            // Go uses the run type only for Insights step typing. The SDK runs
            // `step.sendSignal` itself (via POST /v1/signals), so it is a plain
            // planned step to the executor; other types stay unverified.
            return Err(SdkResponseError::UnsupportedRunType);
        }
    }
    Ok(())
}
fn admit_step_with_profile(
    op: &GeneratorOpcode,
    allow_direct_parallel_race: bool,
) -> Result<(), SdkResponseError> {
    admit_ordinary(op, allow_direct_parallel_race)?;
    let now_ms = || {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as i64)
    };
    match op.op.as_str() {
        // Go handleGeneratorSleep fails the request on a bad duration. A sleep
        // that is too long is admitted: the executor fails the run for it.
        "Sleep" => match op.sleep_duration(now_ms()) {
            Ok(_) | Err(SleepError::TooLong(_)) => {}
            Err(_) => return Err(SdkResponseError::InvalidSleep),
        },
        // Go handleGeneratorWaitForEvent returns an error (the request is
        // retried) when the opts or timeout do not parse. A timeout beyond a
        // year is admitted so the executor can fail the run with Go's
        // InngestErrTimeoutTooLong, like Sleep does for its own long timeout.
        "WaitForEvent" => match op.wait_for_event(now_ms()) {
            Ok(_) | Err(crate::wait_for_event::WaitForEventError::TimeoutTooLong(_)) => {}
            Err(_) => return Err(SdkResponseError::InvalidWaitForEvent),
        },
        // Go handleGeneratorWaitForSignal returns an error (the request is
        // retried) when the opts or timeout do not parse or the signal is empty.
        "WaitForSignal" => {
            op.wait_for_signal(now_ms())
                .map_err(|_| SdkResponseError::InvalidWaitForSignal)?;
        }
        // Go handleGeneratorInvokeFunction returns an error (the request is
        // retried) when the opts or timeout do not parse.
        "InvokeFunction" => {
            op.invoke_function(now_ms()).map_err(|error| match error {
                crate::invoke::InvokeFunctionError::UnsupportedMeta => {
                    SdkResponseError::UnsupportedMetadata
                }
                _ => SdkResponseError::InvalidInvokeFunction,
            })?;
        }
        _ => {
            if opcode_output(op).len() > MAX_M2_OUTPUT_SIZE {
                return Err(SdkResponseError::ProfileSizeLimit);
            }
        }
    }
    Ok(())
}
/// Go HandleGeneratorResponse's multi-opcode case. The legacy profile admits
/// planned steps, sleeps, waits and invokes. Direct decoding also admits race
/// mode and checkpoint discovery/results. Repeated, byte-identical StepPlanned
/// opcodes are safe in direct mode because every plan uses the same durable
/// run/step queue ID; other same-ID shapes remain ambiguous and fail closed.
fn decode_parallel(
    ops: Vec<GeneratorOpcode>,
    allow_direct_checkpoint_ops: bool,
) -> Result<SdkDisposition, SdkResponseError> {
    if ops.len() > MAX_PARALLEL_OPS {
        return Err(SdkResponseError::ProfileSizeLimit);
    }
    let mut ids = std::collections::BTreeMap::<&str, &GeneratorOpcode>::new();
    for op in &ops {
        let standard_parallel_op = matches!(
            op.op.as_str(),
            "StepPlanned"
                | "Sleep"
                | "WaitForEvent"
                | "WaitForSignal"
                | "InvokeFunction"
                | "DiscoveryRequest"
        );
        let direct_gateway =
            allow_direct_checkpoint_ops && matches!(op.op.as_str(), "Gateway" | "AIGateway");
        let direct_checkpoint_result = allow_direct_checkpoint_ops
            && matches!(
                op.op.as_str(),
                "Step" | "StepRun" | "StepError" | "StepFailed"
            );
        if !standard_parallel_op && !direct_checkpoint_result && !direct_gateway {
            return Err(SdkResponseError::UnsupportedParallel);
        }
        if op.id.is_empty() && op.op != "DiscoveryRequest" {
            return Err(SdkResponseError::UnsupportedParallel);
        }
        if let Some(previous) = ids.get(op.id.as_str()) {
            let identical_direct_plan = allow_direct_checkpoint_ops
                && !op.id.is_empty()
                && previous.op == "StepPlanned"
                && op.op == "StepPlanned"
                && previous.raw.get() == op.raw.get();
            if !identical_direct_plan {
                return Err(SdkResponseError::UnsupportedParallel);
            }
        } else if !op.id.is_empty() {
            ids.insert(op.id.as_str(), op);
        }
        if op.op == "DiscoveryRequest" && !allow_direct_checkpoint_ops {
            return Err(SdkResponseError::UnsupportedParallel);
        }
        admit_step_with_profile(op, allow_direct_checkpoint_ops)?;
    }
    Ok(SdkDisposition::Parallel(ops))
}
fn opcode_output(op: &GeneratorOpcode) -> Vec<u8> {
    match op.op.as_str() {
        "StepError" | "StepFailed" => {
            let error =
                compact_go_json(&serde_json::to_vec(&op.error).expect("raw JSON and strings"));
            [b"{\"error\":".as_slice(), &error, b"}"].concat()
        }
        "Step" | "StepRun" => {
            let data = op
                .data
                .as_ref()
                .map_or(b"null".as_slice(), |v| v.get().as_bytes());
            [b"{\"data\":".as_slice(), &compact_go_json(data), b"}"].concat()
        }
        _ => op
            .data
            .as_ref()
            .map_or_else(Vec::new, |v| v.get().as_bytes().to_vec()),
    }
}

fn parse_response(raw: &[u8]) -> Result<ParsedOutput, SdkResponseError> {
    if raw.is_empty() {
        return Ok(ParsedOutput::Empty);
    }
    if raw.first() == Some(&b'{')
        && let Some(output) = parse_object(raw)?
    {
        return Ok(output);
    }
    if raw.len() >= 4 && raw.starts_with(b"\"{") && raw.ends_with(b"}\"") {
        match serde_json::from_slice::<String>(raw) {
            Ok(text) => {
                if let Some(output) = parse_object(text.as_bytes())? {
                    return Ok(output);
                }
            }
            Err(_) if serde_json::from_slice::<Box<RawValue>>(raw).is_ok() => {
                return Err(SdkResponseError::UnsupportedJsonRepresentation);
            }
            Err(_) => {}
        }
    }
    // RawValue validates without imposing a float64 range on raw JSON numbers.
    if serde_json::from_slice::<Box<RawValue>>(raw).is_ok() {
        // fastjson can accept a raw value which Go json.Marshal rejects.
        // Preserve that result for BLOCKED handling instead of publishing an
        // encoding Go cannot produce. This checks the standalone result only;
        // a later owner's enclosing serialization needs its own validation.
        if !within_go_depth(raw) {
            return Err(SdkResponseError::UnsupportedJsonRepresentation);
        }
        return Ok(ParsedOutput::RawJson(raw.to_vec()));
    }
    Ok(ParsedOutput::Text(
        String::from_utf8_lossy(raw).into_owned(),
    ))
}
// Duplicate output/opts objects remain an explicitly unqualified M2 shape.
// Unlike opcode envelope fields, map keys are case-sensitive in Go.
fn unique_json(raw: &[u8]) -> Result<(), SdkResponseError> {
    let raw: Box<RawValue> = serde_json::from_slice(raw).map_err(generator_error)?;
    if raw.get().starts_with('{') {
        let pairs: JsonPairs = serde_json::from_str(raw.get())
            .map_err(|_| SdkResponseError::UnsupportedJsonRepresentation)?;
        let mut keys = std::collections::BTreeSet::new();
        for (key, value) in pairs.0 {
            if !keys.insert(key) {
                return Err(SdkResponseError::UnsupportedJsonRepresentation);
            }
            unique_json(value.get().as_bytes())?;
        }
    } else if raw.get().starts_with('[') {
        let values: Vec<Box<RawValue>> = serde_json::from_str(raw.get())
            .map_err(|_| SdkResponseError::UnsupportedJsonRepresentation)?;
        for value in values {
            unique_json(value.get().as_bytes())?;
        }
    }
    Ok(())
}
struct JsonPairs(Vec<(String, Box<RawValue>)>);
impl<'de> Deserialize<'de> for JsonPairs {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = JsonPairs;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("object")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut pairs = Vec::new();
                while let Some(pair) = map.next_entry()? {
                    pairs.push(pair);
                }
                Ok(JsonPairs(pairs))
            }
        }
        d.deserialize_map(Visitor)
    }
}
fn parse_object(raw: &[u8]) -> Result<Option<ParsedOutput>, SdkResponseError> {
    match serde_json::from_slice::<Value>(raw) {
        Ok(value) if value.is_object() => {
            unique_json(raw)?;
            object_output(value).map(Some)
        }
        // Go's map decode also fails on float64 overflow, then falls back to
        // raw JSON. Other valid JSON that Value cannot represent (Unicode or
        // depth) must not silently switch the map path into RawMessage.
        Err(e)
            if !e.to_string().starts_with("number out of range")
                && serde_json::from_slice::<Box<RawValue>>(raw).is_ok() =>
        {
            Err(SdkResponseError::UnsupportedJsonRepresentation)
        }
        _ => Ok(None),
    }
}
fn object_output(value: Value) -> Result<ParsedOutput, SdkResponseError> {
    // Go maps sort by UTF-8 string order, not JCS UTF-16 order.
    let bytes = encode_object(&value)?;
    Ok(ParsedOutput::Object(bytes))
}
fn encode_object(value: &Value) -> Result<Vec<u8>, SdkResponseError> {
    Ok(match value {
        Value::Number(n) => {
            let number = n
                .as_f64()
                .ok_or(SdkResponseError::UnsupportedJsonRepresentation)?;
            if number == 0.0 && number.is_sign_negative() {
                b"-0".to_vec()
            } else {
                serde_jcs::to_vec(&number)
                    .map_err(|_| SdkResponseError::UnsupportedJsonRepresentation)?
            }
        }
        Value::Array(values) => {
            let mut out = b"[".to_vec();
            for (i, v) in values.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                out.extend(encode_object(v)?);
            }
            out.push(b']');
            out
        }
        Value::Object(values) => {
            let mut out = b"{".to_vec();
            for (i, (key, value)) in values.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                out.extend(go_string_json(key));
                out.push(b':');
                out.extend(encode_object(value)?);
            }
            out.push(b'}');
            out
        }
        _ => compact_go_json(&serde_json::to_vec(value).expect("non-number JSON")),
    })
}
fn go_string_json(text: &str) -> Vec<u8> {
    compact_go_json(&serde_json::to_vec(text).expect("string JSON"))
}
// encoding/json compacts RawMessage without decoding its tokens, including
// number spellings, duplicate data keys and existing escape spellings.
fn compact_go_json(raw: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(raw.len());
    let (mut string, mut escaped, mut i) = (false, false, 0);
    while i < raw.len() {
        let b = raw[i];
        if escaped {
            out.push(b);
            escaped = false;
        } else if b == b'\\' && string {
            out.push(b);
            escaped = true;
        } else if b == b'"' {
            string = !string;
            out.push(b);
        } else if string && matches!(b, b'<' | b'>' | b'&') {
            out.extend_from_slice(match b {
                b'<' => br"\u003c",
                b'>' => br"\u003e",
                _ => br"\u0026",
            });
        } else if string
            && raw
                .get(i..i + 3)
                .is_some_and(|v| v == [0xe2, 0x80, 0xa8] || v == [0xe2, 0x80, 0xa9])
        {
            out.extend_from_slice(if raw[i + 2] == 0xa8 {
                br"\u2028"
            } else {
                br"\u2029"
            });
            i += 2;
        } else if string || !b.is_ascii_whitespace() {
            out.push(b);
        }
        i += 1;
    }
    out
}
// Go's encoding/json replaces each invalid UTF-8 byte with the JSON escape
// \ufffd. Rust's lossy String groups incomplete sequences into one replacement.
// Byte chunks keep truncation semantics without altering valid literal U+FFFD.
fn go_bytes_string_json(bytes: &[u8]) -> Vec<u8> {
    let mut out = vec![b'"'];
    for chunk in bytes.utf8_chunks() {
        let valid = go_string_json(chunk.valid());
        out.extend_from_slice(&valid[1..valid.len() - 1]);
        for _ in chunk.invalid() {
            out.extend_from_slice(br"\ufffd");
        }
    }
    out.push(b'"');
    out
}
fn fatal_upstream(source: &SdkHttpResponse) -> ParsedOutput {
    let message = go_string_json(&format!(
        "Your server returned HTTP {} before the SDK responded.",
        source.status
    ));
    let mut stack = "No step output was produced before the request failed — this can mean a proxy or load balancer in front of your app returned an error, or your app was unable to respond.".as_bytes().to_vec();
    if !source.body.is_empty() {
        stack.extend_from_slice(
            format!(
                "\n\nUpstream response ({}):\n",
                source
                    .content_type
                    .as_deref()
                    .filter(|v| !v.is_empty())
                    .unwrap_or("unknown content-type"),
            )
            .as_bytes(),
        );
        stack.extend_from_slice(&source.body[..source.body.len().min(8192)]);
        if source.body.len() > 8192 {
            stack.extend_from_slice("\n… (truncated)".as_bytes());
        }
    }
    ParsedOutput::RawJson(
        [
            b"{\"error\":".as_slice(),
            &message,
            b",\"name\":\"Server returned a fatal error\",\"message\":",
            &message,
            b",\"stack\":",
            &go_bytes_string_json(&stack),
            b"}",
        ]
        .concat(),
    )
}
