// Source baseline: inngest PR22, Git a22468200, src/lib.rs; source notices retained.
//! Internal, synchronous native-owner experiment. No worker, Go callbacks or
//! production selector. See the task's native-save and native-enqueue references.
mod cjson;
pub mod continuation;
mod enqueue;
pub mod error_continuation;
pub mod finalizing;
mod go_json;
mod json;
pub mod operation;
pub mod operation_inspect;
pub mod queue;
pub mod queue_consumer;
pub mod queue_item;
pub mod queue_partition;
pub mod queue_store;
#[cfg(feature = "test-helper")]
pub mod response;
pub mod retry;
pub mod run_state;
mod runtime;
pub mod schedule;
pub mod schedule_inspect;
pub mod terminal;
pub mod terminal_effect;
pub use enqueue::{DiscoveryConfig, EnqueueRequest, QueueConfig, QueueMode};
pub use runtime::{
    CallContext, EnqueueClass, EnqueueOutcome, ErrorClass, Runtime, SaveOutcome, StoreConfig,
    WriteStatus,
};
use serde::{Deserialize, Serialize};

pub const SAVE_LUA: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/saveResponse.lua"));
pub const ENQUEUE_LUA: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/enqueue.lua"));

/// SHA-1 of an embedded script, as Redis keys it for EVALSHA.
fn script_sha1(script: &[u8]) -> String {
    sha1_smol::Sha1::from(script).digest().to_string()
}

pub fn save_sha1() -> &'static str {
    static SHA: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| script_sha1(SAVE_LUA));
    &SHA
}

pub fn enqueue_sha1() -> &'static str {
    static SHA: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| script_sha1(ENQUEUE_LUA));
    &SHA
}
pub const MAX_STEP_OUTPUT: usize = 4 * 1024 * 1024;
pub const DEFAULT_MAX_STATE: usize = 32 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PreparationError {
    InvalidJson,
    Ineligible,
    ErrStepOutputTooLarge,
    ErrStateOverflowed { limit: usize },
    InvalidConfiguration,
}

impl PreparationError {
    pub fn class(&self) -> &'static str {
        match self {
            Self::InvalidJson => "InvalidJson",
            Self::Ineligible => "Ineligible",
            Self::ErrStepOutputTooLarge => "ErrStepOutputTooLarge",
            Self::ErrStateOverflowed { .. } => "ErrStateOverflowed",
            Self::InvalidConfiguration => "InvalidConfiguration",
        }
    }
    /// Go's observable standard-error value, without claiming sentinel identity
    /// or reconstructing a Go error chain across the process boundary.
    pub fn standard_error(&self) -> Option<StandardError> {
        let Self::ErrStateOverflowed { limit } = self else {
            return None;
        };
        let name = "InngestErrStateOverflowed";
        let message = format!("The function run exceeded the state size limit of {limit} bytes.");
        Some(StandardError {
            name,
            error: format!("{name}: {message}"),
            message,
        })
    }
}
impl Serialize for PreparationError {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.class())
    }
}
#[derive(Debug, Serialize)]
pub struct StandardError {
    pub error: String,
    pub name: &'static str,
    pub message: String,
}
impl std::fmt::Display for PreparationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(standard) = self.standard_error() {
            return f.write_str(&standard.error);
        }
        f.write_str(match self {
            Self::ErrStepOutputTooLarge => "step output size is greater than the limit",
            _ => self.class(),
        })
    }
}
impl std::error::Error for PreparationError {}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct RunIdentity {
    pub run_id: String,
    pub function_id: String,
    pub account_id: String,
    pub env_id: String,
    pub app_id: String,
}
impl RunIdentity {
    fn valid(&self) -> bool {
        fn uuid(s: &str) -> bool {
            s.len() == 36
                && s.bytes().enumerate().all(|(i, c)| {
                    if [8, 13, 18, 23].contains(&i) {
                        c == b'-'
                    } else {
                        c.is_ascii_digit() || (b'a'..=b'f').contains(&c)
                    }
                })
        }
        self.run_id.len() == 26
            && self.run_id.as_bytes()[0] <= b'7'
            && self
                .run_id
                .bytes()
                .all(|c| b"0123456789ABCDEFGHJKMNPQRSTVWXYZ".contains(&c))
            && [
                &self.function_id,
                &self.account_id,
                &self.env_id,
                &self.app_id,
            ]
            .into_iter()
            .all(|s| uuid(s))
    }
}
#[derive(Clone, Copy, Deserialize)]
pub enum Layout {
    AlwaysShard,
    NeverShard,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct StateConfig {
    pub prefix: String,
    pub layout: Layout,
    pub identity: RunIdentity,
}
impl StateConfig {
    pub fn keys(&self) -> Result<[String; 5], PreparationError> {
        if self.prefix.is_empty() || self.prefix.contains(['{', '}']) || !self.identity.valid() {
            return Err(PreparationError::InvalidConfiguration);
        }
        let run = &self.identity.run_id;
        let function = &self.identity.function_id;
        let tag = match self.layout {
            Layout::AlwaysShard => format!("{{{}:{run}}}", self.prefix),
            Layout::NeverShard => format!("{{{}}}", self.prefix),
        };
        Ok([
            format!("{tag}:actions:{function}:{run}"),
            format!("{tag}:metadata:{run}"),
            format!("{tag}:stack:{run}"),
            format!("{tag}:inputs:{function}:{run}"),
            format!("{tag}:pending:{function}:{run}"),
        ])
    }
}

/// Explicit host admission, not a claim that native tracing or AI metadata is
/// implemented. Only isolated runs whose trace owner is disabled are eligible.
#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct PreparationConfig {
    pub request_version: u8,
    pub force_step_plan: bool,
    pub trace_disabled: bool,
    pub has_ai: bool,
    pub sdk_metadata: Vec<serde_json::Value>,
    pub experiments: Vec<serde_json::Value>,
    pub loaded_state_bytes: usize,
    /// None mirrors an absent Go stateSizeLimit callback; Some(0) uses default.
    pub state_limit: Option<usize>,
}

pub struct PreparedStep {
    step_id: String,
    output: Vec<u8>,
}
impl PreparedStep {
    pub fn step_id(&self) -> &str {
        &self.step_id
    }
    pub fn output(&self) -> &[u8] {
        &self.output
    }
}

pub fn prepare_response(
    raw: &[u8],
    config: &PreparationConfig,
) -> Result<PreparedStep, PreparationError> {
    if config.request_version != 2
        || config.force_step_plan
        || !config.trace_disabled
        || config.has_ai
        || !config.sdk_metadata.is_empty()
        || !config.experiments.is_empty()
    {
        return Err(PreparationError::Ineligible);
    }
    let (step_id, data) = json::response(raw)?;
    prepare_step_run_output(
        &step_id,
        data,
        StepOutputLimits {
            max_step_output_bytes: MAX_STEP_OUTPUT,
            loaded_state_bytes: config.loaded_state_bytes,
            state_limit: config.state_limit,
        },
    )
}

/// Output/state bounds read by the Rust owner. No callback, tracing decision or
/// request-version override is needed to encode GeneratorOpcode.Output bytes.
#[derive(Clone, Copy)]
pub struct StepOutputLimits {
    pub max_step_output_bytes: usize,
    pub loaded_state_bytes: usize,
    /// None omits the state limit; Some(0) uses the existing Go default.
    pub state_limit: Option<usize>,
}

/// Prepare the raw data of a decoded ordinary StepRun. Lifecycle/timing fields
/// stay with the response owner; this formatter does not claim those effects.
/// The legacy conservative AI-marker exclusion remains until its owner is ported.
pub fn prepare_step_run_output(
    step_id: &str,
    data: Option<&[u8]>,
    limits: StepOutputLimits,
) -> Result<PreparedStep, PreparationError> {
    if step_id.is_empty() {
        return Err(PreparationError::Ineligible);
    }
    if limits.max_step_output_bytes > MAX_STEP_OUTPUT {
        return Err(PreparationError::InvalidConfiguration);
    }
    let step_id = step_id.to_owned();
    // Reserve the envelope's nine bytes before compaction. JSON validation and
    // eligibility still run to completion; this bounds retained output only.
    let compact = json::compact_bounded(
        data.unwrap_or(b"null"),
        limits.max_step_output_bytes.saturating_sub(9),
    )?;
    // Preserve the conservative AI gate even when its marker follows the cap.
    if compact.has_ai {
        return Err(PreparationError::Ineligible);
    }
    if compact.oversized {
        return Err(PreparationError::ErrStepOutputTooLarge);
    }
    let mut output = Vec::with_capacity(compact.bytes.len() + 9);
    output.extend_from_slice(b"{\"data\":");
    output.extend_from_slice(&compact.bytes);
    output.push(b'}');
    // RawMessage can be valid at depth 10,000 while its data wrapper is not.
    // Refuse that representation before the checkpoint owner can persist it.
    if json::end(&output, 0)? != output.len() {
        return Err(PreparationError::InvalidJson);
    }
    if let Some(limit) = limits.state_limit {
        let limit = if limit == 0 { DEFAULT_MAX_STATE } else { limit };
        if limits
            .loaded_state_bytes
            .checked_add(output.len())
            .is_none_or(|size| size > limit)
        {
            return Err(PreparationError::ErrStateOverflowed { limit });
        }
    }
    Ok(PreparedStep { step_id, output })
}

/// SaveStep itself accepts opaque bytes, just like Go. Preparation is a distinct
/// owner. A positive adapter delta is supplied explicitly, never generated here.
pub struct SaveRequest {
    keys: [String; 5],
    step_id: Vec<u8>,
    output: Vec<u8>,
    metadata_delta: i64,
}
impl SaveRequest {
    pub fn new(
        config: &StateConfig,
        step_id: Vec<u8>,
        output: Vec<u8>,
        metadata_delta: i64,
    ) -> Result<Self, PreparationError> {
        Ok(Self {
            keys: config.keys()?,
            step_id,
            output,
            metadata_delta,
        })
    }
    pub fn prepared(config: &StateConfig, step: PreparedStep) -> Result<Self, PreparationError> {
        Self::new(config, step.step_id.into_bytes(), step.output, 0)
    }
}
