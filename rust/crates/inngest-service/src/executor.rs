//! Go's executor over Go's run state and queue: what one queue item does before
//! the SDK is called and after it answers, ported from
//! `pkg/execution/executor/{executor,util,force_step_plan}.go` (`Execute`,
//! `HandleGeneratorResponse`, `maybeEnqueueDiscoveryStep` and their job IDs).
//!
//! The direct request adapter uses this executor for validated SDK response
//! operations. It keeps SDK dispatch, cancellation and terminal ownership at
//! the adapter boundary; this module handles run-state effects and enqueues.
//! Legacy owned-SDK execution remains on its separate path.
//!
//! The direct wait and invoke paths have no SDK-call OpenTelemetry carrier, so
//! their pause metadata is null and invoke events omit Go's `tc` trace field.

use futures_util::StreamExt;
use native_step_state::pause_store::{Pause, PauseIdentifier, PauseStore, PauseStoreError};
use native_step_state::queue_consumer::{Retry, RunError};
use native_step_state::queue_item::{
    Edge, Item, KIND_EDGE, KIND_EDGE_ERROR, KIND_PAUSE, KIND_SLEEP, ParallelMode, PayloadEdge,
    PayloadPauseTimeout, hash_id,
};
use native_step_state::queue_store::{QueueError, QueueStore};
use native_step_state::run_state::{
    DeferStatus, Identifier, MetadataUpdate, REQUEST_VERSION_UNKNOWN, RunMetadata, RunStateError,
    RunStateStore, SavedDefer, SavedStep,
};
use redis::aio::ConnectionLike;
use sdk_transport::sdk_response::GeneratorOpcode;
use serde::Deserialize;
use serde_json::{Value, value::RawValue};
use std::{
    collections::HashMap,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use uuid::Uuid;
use xxhash_rust::xxh64::Xxh64;

pub mod direct_cancel;
pub mod gateway;
pub mod invoke_direct;

/// Go `inngest.TriggerName`.
const TRIGGER: &str = "$trigger";
/// Go `consts.DefaultRetryCount`.
const DEFAULT_MAX_ATTEMPTS: i64 = 4;
/// Go `consts.DefaultMaxStepLimit`.
pub(crate) const MAX_STEPS: usize = 1_000;
const MAX_PARALLEL_OPS_IN_FLIGHT: usize = 32;
/// Go `consts.DefaultMaxStateSizeLimit`.
const MAX_STATE_SIZE: usize = native_step_state::DEFAULT_MAX_STATE;
/// Go `consts.MaxStepOutputSize` (4 MiB), applied to wrapped direct resumes.
const MAX_RESUME_OUTPUT_SIZE: usize = 4 * 1024 * 1024;
/// Go `consts.MaxEventMetaSize` for deferred control metadata.
const MAX_DEFER_META_SIZE: usize = 32 * 1024;
/// Go `state.Pause.CreatedAfter` tolerates receipt/creation clock skew.
const PAUSE_CREATED_AFTER_GRACE_MS: i64 = 5_000;
/// Go `constraintapi.SemaphoreReleaseAuto`.
const SEMAPHORE_RELEASE_AUTO: i64 = 0;
/// Go `state.WrapInStandardError(ErrSignalConflict, "Error", ...)`.
const SIGNAL_CONFLICT_MESSAGE: &str = "Signal conflict; signal wait already exists for another run";
pub(crate) const STEP_ERROR_RETRY_REASON: &str = "handled step error";

#[cfg(feature = "postgres-history")]
/// PostgreSQL-authenticated WaitForEvent steps, grouped by the direct-owned
/// run whose account, function, and workspace must still match in Valkey.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OwnedWaitForEventRun {
    account_id: String,
    function_id: String,
    workspace_id: String,
    /// Pause expiry by `Pause.data_key` / `Pause.outgoing` step ID.
    step_expiries_ms: HashMap<String, i64>,
}

#[cfg(feature = "postgres-history")]
impl OwnedWaitForEventRun {
    pub(crate) fn new(account_id: String, function_id: String, workspace_id: String) -> Self {
        Self {
            account_id,
            function_id,
            workspace_id,
            step_expiries_ms: HashMap::new(),
        }
    }

    pub(crate) fn identity_matches(
        &self,
        account_id: &str,
        function_id: &str,
        workspace_id: &str,
    ) -> bool {
        self.account_id == account_id
            && self.function_id == function_id
            && self.workspace_id == workspace_id
    }

    pub(crate) fn add_step_expiry(&mut self, step_id: String, expires_ms: i64) {
        self.step_expiries_ms.insert(step_id, expires_ms);
    }
}

#[derive(Clone, Copy)]
enum EventPauseTarget<'a> {
    All,
    OwnedRuns(&'a HashMap<String, (String, String)>),
    #[cfg(feature = "postgres-history")]
    ExactWaitForEventSteps(&'a HashMap<String, OwnedWaitForEventRun>),
}

/// Go `runInstance`: what the SDK request and its response need.
#[derive(Debug)]
pub struct Run {
    pub metadata: RunMetadata,
    pub item: Item,
    pub edge: Edge,
    /// The position after `edge.outgoing` in the stack, 0 when absent.
    pub stack_index: usize,
    /// The triggering events, as stored.
    pub events: Vec<String>,
}

/// The parts of a `206` SDK response the executor reads.
#[derive(Debug, Clone, Copy)]
pub struct Reply<'a> {
    pub ops: &'a [GeneratorOpcode],
    pub request_version: i64,
    pub no_retry: bool,
    pub retry_at_ms: Option<i64>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Handled {
    Continued,
    /// Go `shouldFailEarly`: the caller must finalize the run as failed with
    /// this error (`finalize::Response::failed_early`).
    Failed {
        name: &'static str,
        message: String,
    },
    /// Go `WrappedStandardError`: preserve the error string and parser cause
    /// that are serialized into the function's terminal output.
    FailedStandard {
        error: String,
        name: &'static str,
        message: String,
        stack: String,
    },
}

/// Direct caller facts needed to trace only operations that actually finished
/// before a sibling failed or the queue cancellation signal won.
#[doc(hidden)]
pub struct ResponseHandling {
    pub result: Result<Handled, RunError>,
    pub accepted_op_indices: Vec<usize>,
    pub gateway_failures: Vec<GatewayOperationFailure>,
    pub(crate) scheduled_history_facts: Vec<(String, crate::history_store::HistoryFact)>,
}

#[doc(hidden)]
pub struct GatewayOperationFailure {
    pub op_index: usize,
    pub message: String,
    pub started_at_ms: i64,
    pub finished_at_ms: i64,
}

/// A durable defer write that the caller can project into its run trace.
/// `update_status` is true for DeferAbort, whose span already exists.
#[derive(Debug, Clone)]
pub struct DeferTraceFact {
    pub hashed_id: String,
    pub fn_slug: String,
    pub userland_id: String,
    pub status: DeferStatus,
    pub reject_reason: Option<&'static str>,
    pub update_status: bool,
    pub occurred_at_ms: i64,
}

/// Lazy-op errors are best-effort, as in Go: they are visible to the caller
/// for logging but do not turn an accepted SDK response into a retried call.
#[derive(Debug, Default)]
pub struct LazyOperationHandling {
    pub facts: Vec<DeferTraceFact>,
    pub failures: Vec<String>,
    /// Direct-only terminal/cancel fence rejected a mutation. The caller must
    /// stop this response path instead of entering finalization.
    pub fenced: bool,
}

#[derive(Debug)]
enum LazyOperationError {
    Fenced,
    Failed(String),
}
impl From<RunStateError> for LazyOperationError {
    fn from(error: RunStateError) -> Self {
        match error {
            RunStateError::Fenced => Self::Fenced,
            other => Self::Failed(other.to_string()),
        }
    }
}
impl LazyOperationError {
    fn message(&self) -> String {
        match self {
            Self::Fenced => RunStateError::Fenced.to_string(),
            Self::Failed(message) => message.clone(),
        }
    }
}

#[derive(Debug, Deserialize)]
struct DeferAddOptions {
    #[serde(default)]
    fn_slug: String,
    #[serde(default)]
    input: Option<Box<RawValue>>,
    #[serde(default)]
    meta: Option<Box<RawValue>>,
}

#[derive(Debug, Deserialize)]
struct DeferAbortOptions {
    #[serde(default)]
    target_hashed_id: String,
    #[serde(default)]
    fn_slug: String,
}

fn is_json_object(raw: &str) -> bool {
    serde_json::from_str::<Value>(raw).is_ok_and(|value| value.is_object())
}

fn userland_id(op: &GeneratorOpcode) -> String {
    serde_json::from_str::<Value>(op.raw.get())
        .ok()
        .and_then(|value| {
            value
                .get("userland")?
                .get("id")?
                .as_str()
                .map(str::to_owned)
        })
        .unwrap_or_default()
}

#[derive(Default)]
struct OperationCompletionReport {
    accepted_op_indices: Vec<usize>,
    gateway_failures: Vec<GatewayOperationFailure>,
    scheduled_history_facts: Vec<(String, crate::history_store::HistoryFact)>,
}

/// Why a response was not fully handled.
enum Abort {
    Fail {
        name: &'static str,
        message: String,
    },
    FailStandard {
        error: String,
        name: &'static str,
        message: String,
        stack: String,
    },
    GatewayRetry {
        error: RunError,
        started_at_ms: i64,
        finished_at_ms: i64,
    },
    Error(RunError),
}
impl From<RunStateError> for Abort {
    fn from(error: RunStateError) -> Self {
        Self::Error(failed(error))
    }
}
impl From<RunError> for Abort {
    fn from(error: RunError) -> Self {
        Self::Error(error)
    }
}

/// An error that is retried while attempts remain.
fn failed(error: impl std::fmt::Display) -> RunError {
    RunError::new(Retry::Attempts, error.to_string())
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_millis() as i64)
}

/// Go validates every WaitForEvent expression before it writes run state or a
/// pause. Policy violations only warn; compile failures fail the run early.
fn validate_wait_expressions(ops: &[GeneratorOpcode], run_id: &str) -> Result<(), Abort> {
    use crate::expression::{ExpressionError, Policy, validate};

    for op in ops.iter().filter(|op| op.op == "WaitForEvent") {
        // Read `if` without parsing timeout: Go validates the expression before
        // it parses Expires, so a compile error takes precedence over a long or
        // malformed timeout.
        let Some(expression) = op
            .opts
            .as_ref()
            .and_then(|opts| serde_json::from_str::<Value>(opts.get()).ok())
            .and_then(|opts| opts.get("if")?.as_str().map(str::to_owned))
            .filter(|expression| !expression.is_empty())
        else {
            continue;
        };
        match validate(&expression, Some(&Policy::RESTRICTIVE)) {
            Ok(()) => {}
            Err(error @ ExpressionError::Policy(_)) => eprintln!(
                "inngest-service: run {run_id}: waitForEvent If expression failed validation: {error}"
            ),
            Err(error @ ExpressionError::Compile(_)) => {
                let name = "InvalidExpression";
                let message = "Wait for event If expression failed to compile";
                eprintln!(
                    "inngest-service: run {run_id}: invalid waitForEvent expression: {error}"
                );
                return Err(Abort::FailStandard {
                    error: format!("{name}: {message}"),
                    name,
                    message: message.into(),
                    stack: crate::expression::go_compile_error_stack(&expression, &error),
                });
            }
            Err(error) => {
                let name = "InvalidExpression";
                let message = "Wait for event If expression is invalid";
                eprintln!(
                    "inngest-service: run {run_id}: invalid waitForEvent expression: {error}"
                );
                return Err(Abort::FailStandard {
                    error: format!("{name}: {message}"),
                    name,
                    message: message.into(),
                    stack: error.to_string(),
                });
            }
        }
    }
    Ok(())
}

/// Go `Metadata.IdempotencyKey`, the prefix of step job IDs.
fn job_prefix(identifier: &Identifier) -> String {
    let key = match identifier.key.as_str() {
        "" => &identifier.run_id,
        key => key,
    };
    format!("{}:{key}", identifier.function_id)
}

/// Go `computeParallelCoalesceKey`.
fn coalesce_key(run_id: &str, step_ids: &[&str]) -> String {
    let mut sorted = step_ids.to_vec();
    sorted.sort_unstable();
    let mut hash = Xxh64::new(0);
    hash.update(run_id.as_bytes());
    for id in sorted {
        hash.update(&[0]);
        hash.update(id.as_bytes());
    }
    format!("{:016x}", hash.digest())
}

/// Go `GeneratorOpcode.ParallelMode`.
fn parallel_mode(op: &GeneratorOpcode) -> ParallelMode {
    let mode = op
        .opts
        .as_ref()
        .and_then(|opts| serde_json::from_str::<Value>(opts.get()).ok())
        .and_then(|opts| Some(opts.get("parallelMode")?.as_str()?.to_ascii_lowercase()));
    match mode.as_deref() {
        Some("wait") => ParallelMode::Wait,
        Some("race") => ParallelMode::Race,
        _ => ParallelMode::None,
    }
}

/// Go `shouldEnqueueDiscovery`.
fn should_enqueue_discovery(has_pending: bool, mode: ParallelMode) -> bool {
    !has_pending || mode == ParallelMode::Race
}

/// Go `Item.GetMaxAttempts`.
fn max_attempts(item: &Item) -> i64 {
    item.max_attempts.unwrap_or(DEFAULT_MAX_ATTEMPTS)
}

fn parallel_mode_name(mode: ParallelMode) -> Option<&'static str> {
    match mode {
        ParallelMode::None => None,
        ParallelMode::Wait => Some("Wait"),
        ParallelMode::Race => Some("Race"),
    }
}

fn pause_parallel_mode(pause: &Pause) -> ParallelMode {
    match pause.parallel_mode.as_deref() {
        Some("Wait") | Some("wait") => ParallelMode::Wait,
        Some("Race") | Some("race") => ParallelMode::Race,
        _ => ParallelMode::None,
    }
}

fn v1_identifier(identifier: &Identifier) -> Identifier {
    let mut identifier = identifier.clone();
    identifier.key.clear();
    identifier.replay_id = None;
    identifier.event_id = identifier.event_ids.first().cloned().unwrap_or_default();
    identifier
}

#[derive(Clone)]
pub struct Executor<C> {
    pub state: RunStateStore<C>,
    pub queue: QueueStore<C>,
    pub pauses: PauseStore<C>,
}

impl<C> Executor<C>
where
    C: ConnectionLike + Clone + Send + Sync,
{
    /// Applies Go's lazy DeferAdd/DeferAbort operations sequentially before
    /// the host operations from the same SDK response. Storage failures are
    /// returned as loggable facts and do not replay the accepted SDK call.
    /// A lazy-only response asks for the Go defensive discovery fallback;
    /// callers processing RunComplete must pass `false`.
    pub async fn handle_lazy_ops(
        &self,
        run: &Run,
        lazy_ops: &[GeneratorOpcode],
        fallback_discovery: bool,
    ) -> LazyOperationHandling {
        let mut handling = LazyOperationHandling::default();
        for op in lazy_ops {
            match op.op.as_str() {
                "DeferAdd" => match self.defer_add_fact(run, op).await {
                    Ok(Some(fact)) => handling.facts.push(fact),
                    Ok(None) => {}
                    Err(error) => {
                        handling.fenced |= matches!(&error, LazyOperationError::Fenced);
                        handling.failures.push(error.message());
                    }
                },
                "DeferAbort" => match self.defer_abort_fact(run, op).await {
                    Ok(Some(fact)) => handling.facts.push(fact),
                    Ok(None) => {}
                    Err(error) => {
                        handling.fenced |= matches!(&error, LazyOperationError::Fenced);
                        handling.failures.push(error.message());
                    }
                },
                other => handling
                    .failures
                    .push(format!("unsupported lazy opcode: {other}")),
            }
        }
        if fallback_discovery
            && !lazy_ops.is_empty()
            && !handling.fenced
            && let Err(error) = self.restart_discovery(run).await
        {
            handling
                .failures
                .push(format!("lazy-op discovery fallback: {}", error.message));
        }
        handling
    }

    async fn defer_add_fact(
        &self,
        run: &Run,
        op: &GeneratorOpcode,
    ) -> Result<Option<DeferTraceFact>, LazyOperationError> {
        let Some(opts) = op.opts.as_ref() else {
            return Err(LazyOperationError::Failed(
                "DeferAdd options are missing".into(),
            ));
        };
        let options: DeferAddOptions = serde_json::from_str(opts.get()).map_err(|error| {
            LazyOperationError::Failed(format!("invalid DeferAdd options: {error}"))
        })?;
        let userland_id = userland_id(op);
        let invalid_reason = if options.fn_slug.is_empty() {
            Some(("invalid_opts", "function slug is required"))
        } else if options
            .input
            .as_ref()
            .is_none_or(|input| !is_json_object(input.get()))
        {
            Some(("invalid_input", "defer input must be a JSON object"))
        } else if options.input.as_ref().is_some_and(|input| {
            input.get().len() > native_step_state::run_state::MAX_DEFER_INPUT_SIZE
        }) {
            Some((
                "per_defer_size",
                "defer input exceeds the per-defer size limit",
            ))
        } else if options.meta.as_ref().is_some_and(|meta| {
            let trimmed = meta.get().trim();
            trimmed != "null" && !is_json_object(trimmed)
        }) {
            Some((
                "invalid_meta",
                "defer control metadata must be a JSON object",
            ))
        } else if options
            .meta
            .as_ref()
            .is_some_and(|meta| meta.get().len() > MAX_DEFER_META_SIZE)
        {
            Some(("meta_size", "defer control metadata exceeds the size limit"))
        } else {
            None
        };
        let state = &self.state;
        let function = &run.metadata.identifier.function_id;
        let run_id = &run.metadata.identifier.run_id;
        if let Some((reject_reason, _message)) = invalid_reason {
            let saved = state
                .save_rejected_defer(function, run_id, &op.id, &options.fn_slug)
                .await
                .map_err(LazyOperationError::from)?;
            if saved == SavedDefer::CountLimit {
                return Ok(None);
            }
            return Ok(Some(DeferTraceFact {
                hashed_id: op.id.clone(),
                fn_slug: options.fn_slug,
                userland_id,
                status: DeferStatus::Rejected,
                reject_reason: Some(reject_reason),
                update_status: false,
                occurred_at_ms: now_ms(),
            }));
        }
        let input = options
            .input
            .as_ref()
            .expect("validated input")
            .get()
            .as_bytes();
        let meta = options.meta.as_ref().map(|meta| meta.get().as_bytes());
        let saved = state
            .save_defer(
                function,
                run_id,
                &op.id,
                &options.fn_slug,
                DeferStatus::AfterRun,
                native_step_state::run_state::SaveDeferPayload {
                    input: Some(input),
                    meta,
                },
            )
            .await
            .map_err(LazyOperationError::from)?;
        let status = match saved {
            SavedDefer::CountLimit => return Ok(None),
            SavedDefer::AggregateRejected => DeferStatus::Rejected,
            SavedDefer::Written | SavedDefer::Existing => DeferStatus::AfterRun,
        };
        Ok(Some(DeferTraceFact {
            hashed_id: op.id.clone(),
            fn_slug: options.fn_slug,
            userland_id,
            status,
            reject_reason: (status == DeferStatus::Rejected).then_some("aggregate_size"),
            update_status: false,
            occurred_at_ms: now_ms(),
        }))
    }

    async fn defer_abort_fact(
        &self,
        run: &Run,
        op: &GeneratorOpcode,
    ) -> Result<Option<DeferTraceFact>, LazyOperationError> {
        let Some(opts) = op.opts.as_ref() else {
            return Err(LazyOperationError::Failed(
                "DeferAbort options are missing".into(),
            ));
        };
        let options: DeferAbortOptions = serde_json::from_str(opts.get()).map_err(|error| {
            LazyOperationError::Failed(format!("invalid DeferAbort options: {error}"))
        })?;
        if options.target_hashed_id.is_empty() {
            return Err(LazyOperationError::Failed(
                "DeferAbort target hashed ID is missing".into(),
            ));
        }
        let changed = self
            .state
            .abort_defer(
                &run.metadata.identifier.function_id,
                &run.metadata.identifier.run_id,
                &options.target_hashed_id,
            )
            .await
            .map_err(LazyOperationError::from)?;
        if !changed {
            return Err(LazyOperationError::Failed(
                "defer target was not found".into(),
            ));
        }
        Ok(Some(DeferTraceFact {
            hashed_id: options.target_hashed_id,
            fn_slug: options.fn_slug,
            userland_id: userland_id(op),
            status: DeferStatus::Aborted,
            reject_reason: None,
            update_status: true,
            occurred_at_ms: now_ms(),
        }))
    }

    /// Go `Execute` up to the SDK request, for start, edge, sleep and
    /// edge-error items. `step_id` and `step_attempts` are the function's step
    /// and its retries plus one. `None` means the item is done without a
    /// request: a sleep that ended while other parallel steps are pending.
    pub async fn prepare(
        &self,
        mut item: Item,
        step_id: &str,
        step_attempts: i64,
    ) -> Result<Option<Run>, RunError> {
        let payload = item
            .payload
            .as_ref()
            .ok_or_else(|| failed("queue item has no edge"))?;
        let mut edge = serde_json::from_str::<PayloadEdge>(payload.get())
            .map_err(failed)?
            .edge;
        let function = item.identifier.function_id.clone();
        let run_id = item.identifier.run_id.clone();

        // Saved on every attempt: a retry that skipped it could re-emit the same
        // sleep, deduplicated against this very item, leaving nothing queued.
        let sleep = item.kind == KIND_SLEEP;
        if sleep {
            let has_pending = match self
                .state
                .save_step(&function, &run_id, &edge.outgoing, b"null", 0)
                .await
            {
                Ok(SavedStep::New { has_pending } | SavedStep::Idempotent { has_pending }) => {
                    has_pending
                }
                Err(RunStateError::DuplicateResponse) => false,
                Err(error) => return Err(failed(error)),
            };
            if !should_enqueue_discovery(has_pending, item.parallel_mode) {
                return Ok(None);
            }
        }

        let mut metadata = self.state.load_metadata(&run_id).await.map_err(failed)?;
        if sleep {
            self.reset_force_step_plan(&metadata)
                .await
                .map_err(failed)?;
        }
        let stack_index = metadata
            .stack
            .iter()
            .position(|id| *id == edge.outgoing)
            .map_or(0, |position| position + 1);
        let events = self
            .state
            .load_events(&function, &run_id)
            .await
            .map_err(failed)?;
        if metadata.started_at_ms == 0 {
            metadata.started_at_ms = now_ms();
        }
        if edge.incoming == TRIGGER {
            edge.outgoing = TRIGGER.into();
            edge.incoming = step_id.into();
            item.max_attempts = Some(step_attempts);
            // An SDK that sees version 0 on the first request keeps it forever.
            if metadata.request_version == 0 {
                metadata.request_version = REQUEST_VERSION_UNKNOWN;
            }
            if item.attempt == 0 {
                // Go only reports a failure here.
                if let Err(error) = self
                    .state
                    .update_metadata(&run_id, unchanged(&metadata))
                    .await
                {
                    eprintln!("error updating metadata on function start: {error}");
                }
            }
        }
        Ok(Some(Run {
            metadata,
            item,
            edge,
            stack_index,
            events,
        }))
    }

    /// Go `HandleGeneratorResponse`: saves results and enqueues what follows.
    /// An `Err` goes back to the queue, which retries the item as it says.
    pub async fn handle_response(&self, run: &Run, reply: Reply<'_>) -> Result<Handled, RunError> {
        self.handle_response_with_invoke_publisher(run, reply, &MissingInvokePublisher)
            .await
    }

    /// Handles `step.invoke` with an explicit publisher. Direct callers can
    /// pair this with the SQLite publisher without routing the source pause
    /// through SQLite's native pause journal.
    pub async fn handle_response_with_invoke_publisher<P: invoke_direct::InvokePublisher>(
        &self,
        run: &Run,
        reply: Reply<'_>,
        publisher: &P,
    ) -> Result<Handled, RunError> {
        self.handle_response_with_gateways(
            run,
            reply,
            publisher,
            &gateway::UnavailableGatewayClient,
            std::future::pending(),
        )
        .await
    }

    /// Handles provider-backed Gateway operations through an explicit client.
    /// The caller also supplies queue cancellation; provider requests are
    /// dropped as soon as the lease or consumed cancellation is lost.
    pub async fn handle_response_with_gateways<
        P: invoke_direct::InvokePublisher,
        G: gateway::GatewayClient,
        F: std::future::Future<Output = ()> + Send,
    >(
        &self,
        run: &Run,
        reply: Reply<'_>,
        publisher: &P,
        gateway_client: &G,
        cancellation: F,
    ) -> Result<Handled, RunError> {
        self.handle_response_with_gateway_report(
            run,
            reply,
            publisher,
            gateway_client,
            cancellation,
        )
        .await
        .result
    }

    /// Like `handle_response_with_gateways`, with per-op completion facts for
    /// callers that persist traces after a mixed batch partially succeeds.
    #[doc(hidden)]
    pub async fn handle_response_with_gateway_report<
        P: invoke_direct::InvokePublisher,
        G: gateway::GatewayClient,
        F: std::future::Future<Output = ()> + Send,
    >(
        &self,
        run: &Run,
        reply: Reply<'_>,
        publisher: &P,
        gateway_client: &G,
        cancellation: F,
    ) -> ResponseHandling {
        let mut cancellation: std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> =
            Box::pin(cancellation);
        let mut operation_report = OperationCompletionReport::default();
        let handled = match self
            .handle_ops(
                run,
                reply,
                publisher,
                gateway_client,
                &mut cancellation,
                &mut operation_report,
            )
            .await
        {
            Ok(()) => Ok(Handled::Continued),
            Err(Abort::Fail { name, message }) => Ok(Handled::Failed { name, message }),
            Err(Abort::FailStandard {
                error,
                name,
                message,
                stack,
            }) => Ok(Handled::FailedStandard {
                error,
                name,
                message,
                stack,
            }),
            Err(Abort::GatewayRetry { error, .. } | Abort::Error(error)) => Err(error),
        };
        ResponseHandling {
            result: handled,
            accepted_op_indices: operation_report.accepted_op_indices,
            gateway_failures: operation_report.gateway_failures,
            scheduled_history_facts: operation_report.scheduled_history_facts,
        }
    }

    async fn handle_ops<P: invoke_direct::InvokePublisher, G: gateway::GatewayClient>(
        &self,
        run: &Run,
        reply: Reply<'_>,
        publisher: &P,
        gateway_client: &G,
        cancellation: &mut std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>>,
        operation_report: &mut OperationCompletionReport,
    ) -> Result<(), Abort> {
        let ops = reply.ops;
        // Checked before any write, so an unsupported batch changes nothing.
        if let Some(op) = ops.iter().find(|op| {
            !matches!(
                op.op.as_str(),
                "None"
                    | "Step"
                    | "StepRun"
                    | "StepError"
                    | "StepFailed"
                    | "StepPlanned"
                    | "Sleep"
                    | "WaitForEvent"
                    | "WaitForSignal"
                    | "InvokeFunction"
                    | "DiscoveryRequest"
                    | "Gateway"
                    | "AIGateway"
            )
        }) {
            return Err(failed(format!("unsupported opcode: {}", op.op)).into());
        }
        // A response of empty no-ops can neither advance nor complete the run.
        if !ops.is_empty() && ops.iter().all(|op| op.op == "None" && op.id.is_empty()) {
            return self.restart_discovery(run).await.map_err(Into::into);
        }

        if ops.len() > MAX_STEPS {
            return Err(Abort::Fail {
                name: "InngestErrFunctionOverflowed",
                message: format!("The function run exceeded the step limit of {MAX_STEPS} steps."),
            });
        }

        // Preflight all expressions before request-version metadata, pending
        // steps, interpolation or pause writes can change the run.
        validate_wait_expressions(ops, &run.metadata.identifier.run_id)?;
        self.preflight_signal_conflicts(run, ops).await?;
        if ops.iter().any(|op| op.op == "InvokeFunction") && !publisher.available() {
            return Err(RunError::new(
                Retry::Never,
                "step.invoke requires an explicit direct invoke publisher",
            )
            .into());
        }

        let metadata = &run.metadata;
        let run_id = &metadata.identifier.run_id;
        let parallel = ops.len() > 1;
        let unknown_version = metadata.request_version == REQUEST_VERSION_UNKNOWN;
        let force_step_plan = parallel && !metadata.force_step_plan;
        if unknown_version || force_step_plan {
            let update = MetadataUpdate {
                force_step_plan: metadata.force_step_plan || force_step_plan,
                request_version: reply.request_version,
                ..unchanged(metadata)
            };
            self.state.update_metadata(run_id, update).await?;
        }
        // The key lets every completion of this batch derive one discovery job
        // ID. It needs the pending set: without it each completion would enqueue
        // that job at once, and the first would run against incomplete state.
        let version = if unknown_version {
            reply.request_version
        } else {
            metadata.request_version
        };
        let mut coalesce = None;
        if parallel
            && version >= 2
            && ops.iter().any(|op| {
                matches!(
                    op.op.as_str(),
                    "StepPlanned"
                        | "Sleep"
                        | "WaitForEvent"
                        | "WaitForSignal"
                        | "InvokeFunction"
                        | "Gateway"
                        | "AIGateway"
                )
            })
        {
            let ids: Vec<&str> = ops.iter().map(|op| op.id.as_str()).collect();
            coalesce = Some(coalesce_key(run_id, &ids));
            let ids: Vec<String> = ids.into_iter().map(Into::into).collect();
            self.state
                .save_pending(&metadata.identifier.function_id, run_id, &ids)
                .await?;
        }

        // Go runs a batch concurrently and reports its first error. Keep a
        // local cap so one response cannot open hundreds of provider sockets.
        let mut first = None;
        let coalesce = coalesce.as_deref();
        let no_retry = reply.no_retry;
        let mut operations = futures_util::stream::iter(ops.iter().cloned().enumerate())
            .map(|(op_index, op)| async move {
                let result = self
                    .handle_op(run, &op, coalesce, publisher, gateway_client, no_retry)
                    .await;
                (op_index, result)
            })
            .buffer_unordered(MAX_PARALLEL_OPS_IN_FLIGHT);
        loop {
            let next = tokio::select! {
                biased;
                _ = cancellation.as_mut() => {
                    return Err(RunError::new(
                        Retry::Always,
                        gateway::DIRECT_GATEWAY_REQUEST_CANCELLED,
                    ).into());
                }
                result = operations.next() => result,
            };
            let Some((op_index, result)) = next else {
                break;
            };
            match result {
                Ok(scheduled_history) => {
                    operation_report.accepted_op_indices.push(op_index);
                    if let Some(scheduled_history) = scheduled_history {
                        operation_report
                            .scheduled_history_facts
                            .push(scheduled_history);
                    }
                }
                Err(Abort::GatewayRetry {
                    error,
                    started_at_ms,
                    finished_at_ms,
                }) => {
                    operation_report
                        .gateway_failures
                        .push(GatewayOperationFailure {
                            op_index,
                            message: error.message.clone(),
                            started_at_ms,
                            finished_at_ms,
                        });
                    first.get_or_insert(Abort::Error(error));
                }
                Err(error) => {
                    first.get_or_insert(error);
                }
            }
        }
        match first {
            // The SDK's retry preferences must not turn a system failure into
            // a permanent one.
            Some(Abort::Error(mut error)) if error.retry != Retry::Always => {
                if reply.no_retry {
                    error.retry = Retry::Never;
                } else if reply.retry_at_ms.is_some() {
                    error.retry_at_ms = reply.retry_at_ms;
                }
                Err(Abort::Error(error))
            }
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    async fn handle_op<G: gateway::GatewayClient>(
        &self,
        run: &Run,
        op: &GeneratorOpcode,
        coalesce: Option<&str>,
        publisher: &impl invoke_direct::InvokePublisher,
        gateway_client: &G,
        no_retry: bool,
    ) -> Result<Option<(String, crate::history_store::HistoryFact)>, Abort> {
        match op.op.as_str() {
            "Step" | "StepRun" => self.step(run, op).await.map(|()| None),
            "StepError" => self.step_error(run, op).await.map(|()| None),
            "StepFailed" => self.step_failed(run, op).await.map(|()| None),
            "StepPlanned" => self
                .step_planned(run, op, coalesce)
                .await
                .map_err(Into::into),
            "Sleep" => self.sleep(run, op).await.map(|()| None),
            "WaitForEvent" => self.wait_for_event(run, op, coalesce).await.map(|()| None),
            "WaitForSignal" => self.wait_for_signal(run, op, coalesce).await.map(|()| None),
            "InvokeFunction" => self
                .invoke_function(run, op, coalesce, publisher)
                .await
                .map(|()| None),
            // Go handleGeneratorDiscoveryRequest: schedule a fresh discovery
            // edge after an asynchronous checkpoint has persisted prior steps.
            "DiscoveryRequest" => {
                self.enqueue_discovery(
                    run,
                    &op.id,
                    parallel_mode(op),
                    false,
                    run.item.parallel_coalesce_key.as_deref(),
                )
                .await?;
                Ok(None)
            }
            "Gateway" => self
                .gateway_step(
                    run,
                    op,
                    gateway::GatewayKind::Gateway,
                    coalesce,
                    gateway_client,
                    no_retry,
                )
                .await
                .map(|()| None),
            "AIGateway" => self
                .gateway_step(
                    run,
                    op,
                    gateway::GatewayKind::AiGateway,
                    coalesce,
                    gateway_client,
                    no_retry,
                )
                .await
                .map(|()| None),
            // OpcodeNone ends this branch of a parallel run.
            _ => Ok(None),
        }
    }

    async fn gateway_step<G: gateway::GatewayClient>(
        &self,
        run: &Run,
        op: &GeneratorOpcode,
        kind: gateway::GatewayKind,
        coalesce: Option<&str>,
        gateway_client: &G,
        no_retry: bool,
    ) -> Result<(), Abort> {
        let request = gateway::request_from_opcode(op, kind).map_err(|error| {
            Abort::Error(failed(format!("error creating gateway request: {error}")))
        })?;
        let output_request_url = request.url.clone();
        let started_at_ms = now_ms();
        let result = gateway_client.send(request).await;
        let finished_at_ms = now_ms();
        let response = match result {
            Ok(response) => response,
            Err(error)
                if !no_retry && run.item.attempt.saturating_add(1) < max_attempts(&run.item) =>
            {
                return Err(Abort::GatewayRetry {
                    error: failed(error),
                    started_at_ms,
                    finished_at_ms,
                });
            }
            Err(error) => {
                let name = match kind {
                    gateway::GatewayKind::Gateway => "GatewayError",
                    gateway::GatewayKind::AiGateway => "AIGatewayError",
                };
                let prefix = match kind {
                    gateway::GatewayKind::Gateway => "Error making gateway request",
                    gateway::GatewayKind::AiGateway => "Error making AI request",
                };
                let message = format!("{prefix}: {error}");
                return self
                    .save_gateway_error(run, op, name, &message, None, coalesce)
                    .await;
            }
        };
        if kind == gateway::GatewayKind::AiGateway && response.status > 299 {
            if !no_retry && run.item.attempt.saturating_add(1) < max_attempts(&run.item) {
                return Err(Abort::GatewayRetry {
                    error: failed(format!("unsuccessful status code: {}", response.status)),
                    started_at_ms,
                    finished_at_ms,
                });
            }
            let message = format!(
                "Error making AI request: unsuccessful status code: {}",
                response.status
            );
            let response_body = if response.body.is_empty() {
                br#"{"error":"Error making AI request"}"#.to_vec()
            } else {
                response.body
            };
            return self
                .save_gateway_error(
                    run,
                    op,
                    "AIGatewayError",
                    &message,
                    Some(response_body),
                    coalesce,
                )
                .await;
        }

        let output = match kind {
            gateway::GatewayKind::Gateway => {
                gateway::gateway_response_output(&output_request_url, &response)
                    .map_err(|error| Abort::Error(failed(error)))?
            }
            gateway::GatewayKind::AiGateway => gateway::ai_gateway_response_output(&response.body)
                .map_err(|error| Abort::Error(failed(error)))?,
        };
        self.save_gateway_output(run, op, output, coalesce).await
    }

    async fn save_gateway_error(
        &self,
        run: &Run,
        op: &GeneratorOpcode,
        name: &str,
        message: &str,
        response_body: Option<Vec<u8>>,
        coalesce: Option<&str>,
    ) -> Result<(), Abort> {
        let output = gateway::gateway_error_output(name, message, response_body.as_deref())
            .map_err(|error| Abort::Error(failed(error)))?;
        self.save_gateway_output(run, op, output, coalesce).await
    }

    async fn save_gateway_output(
        &self,
        run: &Run,
        op: &GeneratorOpcode,
        output: Vec<u8>,
        coalesce: Option<&str>,
    ) -> Result<(), Abort> {
        let size = output
            .len()
            .saturating_add(usize::try_from(run.metadata.state_size).unwrap_or(usize::MAX));
        if size > MAX_STATE_SIZE {
            return Err(Abort::Fail {
                name: "InngestErrStateOverflowed",
                message: format!(
                    "The function run exceeded the state size limit of {MAX_STATE_SIZE} bytes."
                ),
            });
        }
        let identifier = &run.metadata.identifier;
        let has_pending = match self
            .state
            .save_step(
                &identifier.function_id,
                &identifier.run_id,
                &op.id,
                &output,
                0,
            )
            .await
        {
            Ok(SavedStep::New { has_pending } | SavedStep::Idempotent { has_pending }) => {
                has_pending
            }
            Err(RunStateError::DuplicateResponse) => false,
            Err(error) => return Err(error.into()),
        };
        self.enqueue_discovery(
            run,
            &op.id,
            parallel_mode(op),
            has_pending,
            coalesce.or(run.item.parallel_coalesce_key.as_deref()),
        )
        .await?;
        Ok(())
    }

    /// Catch signal conflicts before response metadata or pending steps are
    /// written. The pause save still arbitrates a race after this preflight.
    async fn preflight_signal_conflicts(
        &self,
        run: &Run,
        ops: &[GeneratorOpcode],
    ) -> Result<(), Abort> {
        let identifier = &run.metadata.identifier;
        for op in ops.iter().filter(|op| op.op == "WaitForSignal") {
            let Ok(wait) = op.wait_for_signal(now_ms()) else {
                continue;
            };
            if wait.replace_on_conflict {
                continue;
            }
            let pause_id = Uuid::new_v5(
                &Uuid::NAMESPACE_OID,
                format!("{}{}", identifier.run_id, op.id).as_bytes(),
            )
            .to_string();
            let existing = self
                .pauses
                .by_signal_id(&identifier.env_id, &wait.signal)
                .await
                .map_err(|error| {
                    retry_always_message(format!("error checking signal pause: {error}"))
                })?;
            if existing.is_some_and(|pause| pause.id != pause_id) {
                return Err(Abort::Fail {
                    name: "Error",
                    message: SIGNAL_CONFLICT_MESSAGE.into(),
                });
            }
        }
        Ok(())
    }

    /// Go `handleGeneratorStep`.
    async fn step(&self, run: &Run, op: &GeneratorOpcode) -> Result<(), Abort> {
        let output = op.output();
        let size = output.len() + usize::try_from(run.metadata.state_size).unwrap_or(0);
        if size > MAX_STATE_SIZE {
            return Err(Abort::Fail {
                name: "InngestErrStateOverflowed",
                message: format!(
                    "The function run exceeded the state size limit of {MAX_STATE_SIZE} bytes."
                ),
            });
        }
        let identifier = &run.metadata.identifier;
        let has_pending = match self
            .state
            .save_step(
                &identifier.function_id,
                &identifier.run_id,
                &op.id,
                &output,
                0,
            )
            .await
        {
            Ok(SavedStep::New { has_pending } | SavedStep::Idempotent { has_pending }) => {
                has_pending
            }
            // An earlier attempt can save and then fail to enqueue discovery, so
            // keep going; the job ID bounds duplicate work.
            Err(RunStateError::DuplicateResponse) => false,
            Err(error) => return Err(error.into()),
        };
        let coalesce = run.item.parallel_coalesce_key.as_deref();
        Ok(self
            .enqueue_discovery(run, &op.id, parallel_mode(op), has_pending, coalesce)
            .await?)
    }

    /// Go `handleStepError`: retried by the queue while attempts remain.
    async fn step_error(&self, run: &Run, op: &GeneratorOpcode) -> Result<(), Abort> {
        let error = op
            .error
            .as_ref()
            .ok_or_else(|| failed("no user error defined in OpcodeStepError"))?;
        if !error.no_retry && run.item.attempt + 1 < max_attempts(&run.item) {
            return Err(failed(STEP_ERROR_RETRY_REASON).into());
        }
        self.step_failed(run, op).await
    }

    /// Go `handleStepFailed`: saves the error and lets the SDK catch it.
    async fn step_failed(&self, run: &Run, op: &GeneratorOpcode) -> Result<(), Abort> {
        let identifier = &run.metadata.identifier;
        let has_pending = match self
            .state
            .save_step(
                &identifier.function_id,
                &identifier.run_id,
                &op.id,
                &op.output(),
                0,
            )
            .await?
        {
            SavedStep::New { has_pending } | SavedStep::Idempotent { has_pending } => has_pending,
        };
        if !should_enqueue_discovery(has_pending, run.item.parallel_mode) {
            return Ok(());
        }
        self.reset_force_step_plan(&run.metadata).await?;
        let item = Item {
            job_id: Some(format!("{}-{}-failure", job_prefix(identifier), op.id)),
            kind: KIND_EDGE_ERROR.into(),
            semaphores: step_semaphores(identifier),
            parallel_mode: parallel_mode(op),
            ..next_item(run, edge_from(run, &op.id))?
        };
        match self.queue.enqueue(item, now_ms(), now_ms(), None).await {
            Ok(_) | Err(QueueError::ItemExists { .. }) => Ok(()),
            Err(error) => Err(retry_always(error).into()),
        }
    }

    /// Go `handleGeneratorStepPlanned`.
    async fn step_planned(
        &self,
        run: &Run,
        op: &GeneratorOpcode,
        coalesce: Option<&str>,
    ) -> Result<Option<(String, crate::history_store::HistoryFact)>, RunError> {
        let edge = Edge {
            generator_step: op.id.clone(),
            generator_step_name: op.display_name.clone().unwrap_or_else(|| op.name.clone()),
            ..run.edge.clone()
        };
        let job_id = format!("{}-{}-plan", job_prefix(&run.metadata.identifier), op.id);
        let item = Item {
            job_id: Some(job_id.clone()),
            parallel_mode: parallel_mode(op),
            parallel_coalesce_key: coalesce.map(Into::into),
            ..next_item(run, edge)?
        };
        // Slightly in the past, so a fast step does not share its timestamp.
        let queued = match self.queue.enqueue(item, now_ms() - 1, now_ms(), None).await {
            Ok(queued) => queued,
            Err(QueueError::ItemExists { run_id, .. })
                if run_id.as_deref() == Some(run.metadata.identifier.run_id.as_str()) =>
            {
                self.queue
                    .load(&hash_id(&job_id))
                    .await
                    .map_err(retry_always)?
            }
            Err(error) => return Err(retry_always(error)),
        };
        let fact = match step_scheduled_history_fact(run, &queued, op) {
            Ok(fact) => fact,
            Err(error) => {
                eprintln!(
                    "inngest-service: run {} step {}: invalid StepScheduled history facts: {error}",
                    run.metadata.identifier.run_id, op.id
                );
                return Ok(None);
            }
        };
        Ok(Some((
            format!(
                "step-scheduled:{}:{}:{}:{}",
                run.metadata.identifier.run_id, queued.data.group_id, op.id, queued.data.attempt
            ),
            fact,
        )))
    }

    /// Go `handleGeneratorSleep`: the item that ends the sleep.
    async fn sleep(&self, run: &Run, op: &GeneratorOpcode) -> Result<(), Abort> {
        let now = now_ms();
        let duration: Duration =
            op.sleep_duration(now)
                .map_err(|error| match error.too_long_message() {
                    Some(message) => Abort::Fail {
                        name: "InngestErrTimeoutTooLong",
                        message,
                    },
                    None => Abort::Error(failed(format!("{error:?}"))),
                })?;
        let identifier = &run.metadata.identifier;
        let item = Item {
            job_id: Some(format!("{}-{}", job_prefix(identifier), op.id)),
            kind: KIND_SLEEP.into(),
            semaphores: step_semaphores(identifier),
            parallel_mode: parallel_mode(op),
            ..next_item(run, edge_from(run, &op.id))?
        };
        let until = now.saturating_add(i64::try_from(duration.as_millis()).unwrap_or(i64::MAX));
        Ok(self.enqueue_step(item, until).await?)
    }

    /// Go `handleGeneratorWaitForEvent`: persist the pause and enqueue its
    /// timeout item. The event-matching route remains outside this executor.
    async fn wait_for_event(
        &self,
        run: &Run,
        op: &GeneratorOpcode,
        coalesce: Option<&str>,
    ) -> Result<(), Abort> {
        let now = now_ms();
        let wait = op.wait_for_event(now).map_err(|error| match error {
            sdk_transport::wait_for_event::WaitForEventError::TimeoutTooLong(timeout) => {
                Abort::Fail {
                    name: "InngestErrTimeoutTooLong",
                    message: format!(
                        "The wait-for-event timeout {timeout:?} expires more than one year in the future; timeouts may last at most one year."
                    ),
                }
            }
            error => Abort::Error(failed(format!("{error:?}"))),
        })?;

        let expression = wait
            .expression
            .as_deref()
            .map(|expression| {
                let trigger = run
                    .events
                    .first()
                    .and_then(|event| crate::pause::trigger_event_map(event.as_bytes()));
                match trigger {
                    Some(trigger) => {
                        crate::expression::interpolate(expression, &trigger).map_err(|error| {
                            failed(format!(
                                "error interpolating wait for event expression: {error}"
                            ))
                        })
                    }
                    None => Err(failed(
                        "error interpolating wait for event expression: trigger event is missing",
                    )),
                }
            })
            .transpose()?;

        let identifier = &run.metadata.identifier;
        let pause_id = Uuid::new_v5(
            &Uuid::NAMESPACE_OID,
            format!("{}{}", identifier.run_id, op.id).as_bytes(),
        )
        .to_string();
        let mode = parallel_mode(op);
        let pause = Pause {
            id: pause_id.clone(),
            workspace_id: identifier.env_id.clone(),
            identifier: PauseIdentifier {
                run_id: identifier.run_id.clone(),
                function_id: identifier.function_id.clone(),
                account_id: identifier.account_id.clone(),
            },
            outgoing: op.id.clone(),
            incoming: run.edge.incoming.clone(),
            step_name: op.display_name.clone().unwrap_or_else(|| {
                if op.name.is_empty() {
                    op.id.clone()
                } else {
                    op.name.clone()
                }
            }),
            opcode: Some("WaitForEvent".into()),
            expires_ms: wait.expires_at_ms,
            event: Some(wait.event),
            expression,
            data_key: op.id.clone(),
            max_attempts: Some(max_attempts(&run.item)),
            group_id: run.item.group_id.clone(),
            // This direct route has no OTel carrier to copy from the SDK call.
            metadata: Value::Null,
            parallel_mode: parallel_mode_name(mode).map(Into::into),
            parallel_coalesce_key: coalesce.unwrap_or_default().into(),
            created_at: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true),
            ..Pause::default()
        };
        match self.pauses.save(pause.clone()).await {
            Ok(_) | Err(PauseStoreError::AlreadyExists) => {}
            Err(error) => {
                return Err(retry_always_message(format!("error saving pause: {error}")).into());
            }
        }

        let item = Item {
            job_id: Some(format!("{}-{}", job_prefix(identifier), op.id)),
            group_id: run.item.group_id.clone(),
            env_id: identifier.env_id.clone(),
            kind: KIND_PAUSE.into(),
            identifier: v1_identifier(identifier),
            priority_factor: run.item.priority_factor,
            concurrency_keys: run.item.concurrency_keys.clone(),
            parallel_mode: mode,
            payload: Some(
                serde_json::value::to_raw_value(&PayloadPauseTimeout { pause_id, pause })
                    .map_err(failed)?,
            ),
            ..Item::default()
        };
        match self
            .queue
            .enqueue(item, wait.expires_at_ms, now_ms(), None)
            .await
        {
            Ok(_) | Err(QueueError::ItemExists { .. }) => Ok(()),
            Err(error) => Err(retry_always(error).into()),
        }
    }

    /// Go `handleGeneratorWaitForSignal`: persist the signal pause and enqueue
    /// its timeout item. Signal replacement is atomic in `PauseStore::save`.
    async fn wait_for_signal(
        &self,
        run: &Run,
        op: &GeneratorOpcode,
        coalesce: Option<&str>,
    ) -> Result<(), Abort> {
        let wait = op.wait_for_signal(now_ms()).map_err(|error| {
            Abort::Error(failed(format!("unable to parse signal opts: {error:?}")))
        })?;
        let identifier = &run.metadata.identifier;
        let pause_id = Uuid::new_v5(
            &Uuid::NAMESPACE_OID,
            format!("{}{}", identifier.run_id, op.id).as_bytes(),
        )
        .to_string();
        let mode = parallel_mode(op);
        let pause = Pause {
            id: pause_id.clone(),
            workspace_id: identifier.env_id.clone(),
            identifier: PauseIdentifier {
                run_id: identifier.run_id.clone(),
                function_id: identifier.function_id.clone(),
                account_id: identifier.account_id.clone(),
            },
            outgoing: op.id.clone(),
            incoming: run.edge.incoming.clone(),
            step_name: op.display_name.clone().unwrap_or_else(|| {
                if op.name.is_empty() {
                    op.id.clone()
                } else {
                    op.name.clone()
                }
            }),
            opcode: Some("WaitForSignal".into()),
            expires_ms: wait.expires_at_ms,
            signal_id: Some(wait.signal),
            replace_signal_on_conflict: wait.replace_on_conflict,
            data_key: op.id.clone(),
            max_attempts: Some(max_attempts(&run.item)),
            group_id: run.item.group_id.clone(),
            // This direct route has no OTel carrier to copy from the SDK call.
            metadata: Value::Null,
            parallel_mode: parallel_mode_name(mode).map(Into::into),
            parallel_coalesce_key: coalesce.unwrap_or_default().into(),
            created_at: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true),
            ..Pause::default()
        };
        match self.pauses.save(pause.clone()).await {
            Ok(_) | Err(PauseStoreError::AlreadyExists) => {}
            Err(PauseStoreError::SignalConflict) => {
                return Err(Abort::Fail {
                    name: "Error",
                    message: SIGNAL_CONFLICT_MESSAGE.into(),
                });
            }
            Err(error) => {
                return Err(retry_always_message(format!("error saving pause: {error}")).into());
            }
        }

        let item = Item {
            job_id: Some(format!("{}-{}", job_prefix(identifier), op.id)),
            group_id: run.item.group_id.clone(),
            env_id: identifier.env_id.clone(),
            kind: KIND_PAUSE.into(),
            identifier: v1_identifier(identifier),
            priority_factor: run.item.priority_factor,
            concurrency_keys: run.item.concurrency_keys.clone(),
            parallel_mode: mode,
            payload: Some(
                serde_json::value::to_raw_value(&PayloadPauseTimeout { pause_id, pause })
                    .map_err(failed)?,
            ),
            ..Item::default()
        };
        match self
            .queue
            .enqueue(item, wait.expires_at_ms, now_ms(), None)
            .await
        {
            Ok(_) | Err(QueueError::ItemExists { .. }) => Ok(()),
            Err(error) => Err(retry_always(error).into()),
        }
    }

    /// Go `handleGeneratorInvokeFunction`: keep the invocation pause and
    /// timeout in the direct Valkey executor, then publish the child event
    /// through the caller-supplied durable adapter.
    async fn invoke_function(
        &self,
        run: &Run,
        op: &GeneratorOpcode,
        coalesce: Option<&str>,
        publisher: &impl invoke_direct::InvokePublisher,
    ) -> Result<(), Abort> {
        use invoke_direct::{InvokePublication, InvokePublishError};

        // A timeout or completion may have won while this opcode response was
        // being retried. Do not recreate the pause or republish after the step
        // output already exists.
        if self
            .state
            .load_steps(
                &run.metadata.identifier.function_id,
                &run.metadata.identifier.run_id,
            )
            .await
            .map_err(|error| {
                retry_always_message(format!("error checking existing invoke step: {error}"))
            })?
            .contains_key(&op.id)
        {
            return Ok(());
        }
        let invoke = op
            .invoke_function(now_ms())
            .map_err(|error| failed(format!("unable to parse invoke function opts: {error:?}")))?;
        let identifier = &run.metadata.identifier;
        let correlation_id = format!("{}.{}", identifier.run_id, op.id);
        let pause_id = Uuid::new_v5(
            &Uuid::NAMESPACE_OID,
            format!("{}{}", identifier.run_id, op.id).as_bytes(),
        )
        .to_string();
        let expression = format!(
            "async.data.correlation_id == {}",
            serde_json::to_string(&correlation_id).map_err(failed)?
        );
        let mode = parallel_mode(op);
        let pause = Pause {
            id: pause_id.clone(),
            workspace_id: identifier.env_id.clone(),
            identifier: PauseIdentifier {
                run_id: identifier.run_id.clone(),
                function_id: identifier.function_id.clone(),
                account_id: identifier.account_id.clone(),
            },
            outgoing: op.id.clone(),
            incoming: run.edge.incoming.clone(),
            step_name: op.display_name.clone().unwrap_or_else(|| {
                if op.name.is_empty() {
                    op.id.clone()
                } else {
                    op.name.clone()
                }
            }),
            opcode: Some("InvokeFunction".into()),
            expires_ms: invoke.expires_at_ms,
            event: Some(invoke_direct::FUNCTION_FINISHED.into()),
            expression: Some(expression),
            invoke_correlation_id: Some(correlation_id.clone()),
            invoke_target_fn_id: Some(invoke.function_id.clone()),
            data_key: op.id.clone(),
            max_attempts: Some(max_attempts(&run.item)),
            group_id: run.item.group_id.clone(),
            metadata: Value::Null,
            parallel_mode: parallel_mode_name(mode).map(Into::into),
            parallel_coalesce_key: coalesce.unwrap_or_default().into(),
            ..Pause::default()
        };
        match self.pauses.save(pause.clone()).await {
            Ok(_) | Err(PauseStoreError::AlreadyExists) => {}
            Err(error) => {
                return Err(
                    retry_always_message(format!("error saving invoke pause: {error}")).into(),
                );
            }
        }
        // The stored pause owns the first creation time and expiry. Retries
        // must reuse both so publication identity and timestamps stay stable.
        let pause = self
            .pauses
            .by_id(&pause_id)
            .await
            .map_err(|error| {
                retry_always_message(format!("error reading persisted invoke pause: {error}"))
            })?
            .ok_or_else(|| retry_always_message("persisted invoke pause is missing"))?;

        let timeout_item = Item {
            job_id: Some(format!("{}-{}", job_prefix(identifier), op.id)),
            group_id: pause.group_id.clone(),
            env_id: identifier.env_id.clone(),
            kind: KIND_PAUSE.into(),
            identifier: v1_identifier(identifier),
            priority_factor: run.item.priority_factor,
            concurrency_keys: run.item.concurrency_keys.clone(),
            parallel_mode: mode,
            payload: Some(
                serde_json::value::to_raw_value(&PayloadPauseTimeout {
                    pause_id: pause_id.clone(),
                    pause: pause.clone(),
                })
                .map_err(failed)?,
            ),
            ..Item::default()
        };
        match self
            .queue
            .enqueue(timeout_item, pause.expires_ms, now_ms(), None)
            .await
        {
            Ok(_) | Err(QueueError::ItemExists { .. }) => {}
            Err(error) => return Err(retry_always(error).into()),
        }

        let created_at_ms = chrono::DateTime::parse_from_rfc3339(&pause.created_at)
            .map_err(|error| {
                retry_always_message(format!("invalid invoke pause createdAt: {error}"))
            })?
            .timestamp_millis();
        let publication = InvokePublication {
            dedupe_key: pause.id.clone(),
            run_id: identifier.run_id.clone(),
            step_id: op.id.clone(),
            function_attempt: u32::try_from(run.item.attempt)
                .map_err(|_| failed("invoke function attempt is outside its supported range"))?,
            function_id: identifier.function_id.clone(),
            account_id: identifier.account_id.clone(),
            workspace_id: identifier.env_id.clone(),
            source_app_id: identifier.app_id.clone(),
            source_function_version: identifier.function_version,
            target_function_id: invoke.function_id,
            correlation_id,
            expires_at_ms: pause.expires_ms,
            group_id: pause.group_id.clone(),
            display_name: pause.step_name.clone(),
            payload: invoke.payload,
            receipt_at_ms: created_at_ms,
        };
        publisher
            .publish(&publication)
            .await
            .map_err(|error| match error {
                InvokePublishError::Unavailable(message)
                | InvokePublishError::Retryable(message) => Abort::Error(retry_always_message(
                    format!("error publishing invoke event: {message}"),
                )),
                InvokePublishError::Conflict(message) => Abort::Error(RunError::new(
                    Retry::Never,
                    format!("invoke publication conflict: {message}"),
                )),
            })?;
        Ok(())
    }

    /// Go `handlePauseTimeout` / `ResumePauseTimeout`. Event and signal waits
    /// save raw `null`; invoke waits save Go's standard timeout error. A
    /// duplicate with different completion data means the event path won,
    /// while an identical timeout retry still enqueues after a prior save.
    pub async fn handle_pause_timeout(&self, item: &Item) -> Result<(), RunError> {
        self.handle_pause_timeout_inner(item, false)
            .await
            .map(|_| ())
    }

    /// Direct timeout path. Invoke pauses stay durable until their trace update
    /// commits; the caller deletes them after confirming this timeout won.
    pub(crate) async fn handle_pause_timeout_retaining_invoke(
        &self,
        item: &Item,
    ) -> Result<bool, RunError> {
        self.handle_pause_timeout_inner(item, true).await
    }

    async fn handle_pause_timeout_inner(
        &self,
        item: &Item,
        retain_invoke_pause: bool,
    ) -> Result<bool, RunError> {
        if item.kind != KIND_PAUSE {
            return Err(failed(format!("not a pause timeout item: {}", item.kind)));
        }
        let payload = item
            .payload
            .as_ref()
            .ok_or_else(|| failed("pause timeout item has no payload"))?;
        let timeout: PayloadPauseTimeout = serde_json::from_str(payload.get()).map_err(failed)?;
        let pause = timeout.pause;
        if pause.id != timeout.pause_id || pause.identifier.run_id != item.identifier.run_id {
            return Err(failed(
                "pause timeout payload does not match its queue item",
            ));
        }
        if !matches!(
            pause.opcode.as_deref(),
            Some("WaitForEvent" | "WaitForSignal" | "InvokeFunction")
        ) {
            return Err(failed(format!(
                "unsupported pause timeout opcode: {:?}",
                pause.opcode
            )));
        }
        let metadata = self
            .state
            .load_metadata(&pause.identifier.run_id)
            .await
            .map_err(failed)?;
        let output = if pause.opcode.as_deref() == Some("InvokeFunction") {
            native_step_state::continuation::INVOKE_TIMEOUT_OUTPUT.as_bytes()
        } else {
            b"null"
        };
        let saved = self
            .state
            .save_step(
                &pause.identifier.function_id,
                &pause.identifier.run_id,
                &pause.data_key,
                output,
                0,
            )
            .await;
        let has_pending = match saved {
            Ok(SavedStep::New { has_pending } | SavedStep::Idempotent { has_pending }) => {
                has_pending
            }
            Err(RunStateError::DuplicateResponse) => return Ok(false),
            Err(error) => {
                return Err(retry_always_message(format!(
                    "error saving timeout step: {error}"
                )));
            }
        };

        let mode = pause_parallel_mode(&pause);
        let run_item = Item {
            kind: KIND_PAUSE.into(),
            identifier: metadata.identifier.clone(),
            priority_factor: metadata.identifier.priority_factor,
            concurrency_keys: metadata.identifier.concurrency_keys.clone(),
            max_attempts: pause.max_attempts,
            parallel_mode: mode,
            parallel_coalesce_key: (!pause.parallel_coalesce_key.is_empty())
                .then(|| pause.parallel_coalesce_key.clone()),
            ..Item::default()
        };
        let run = Run {
            metadata,
            item: run_item,
            edge: Edge {
                incoming: "step".into(),
                outgoing: pause.data_key.clone(),
                ..Edge::default()
            },
            stack_index: 0,
            events: Vec::new(),
        };
        self.enqueue_timeout_discovery(&run, &pause, mode, has_pending)
            .await?;
        if retain_invoke_pause && pause.opcode.as_deref() == Some("InvokeFunction") {
            return Ok(true);
        }
        match self.pauses.delete(&pause).await {
            Ok(()) | Err(PauseStoreError::NotInBuffer) => Ok(true),
            Err(error) => Err(retry_always_message(format!(
                "error deleting timed-out pause: {error}"
            ))),
        }
    }

    /// Go `HandlePauses` for ordinary WaitForEvent pauses. `incoming` is the
    /// normalized Event.Map; `received_at_ms` is the event's intake time, while
    /// `now_ms` controls expiry as Go's processing clock does.
    pub async fn handle_event(
        &self,
        workspace_id: &str,
        incoming: &Value,
        event_internal_id: &str,
        received_at_ms: i64,
        now_ms: i64,
    ) -> Result<usize, RunError> {
        self.handle_event_filtered(
            workspace_id,
            incoming,
            event_internal_id,
            received_at_ms,
            now_ms,
            EventPauseTarget::All,
        )
        .await
        .map(|resumed| resumed.len())
    }

    /// Direct durable-delivery adapter for event receipts. The caller passes
    /// only run IDs selected from the durable direct-owner table, so a replay
    /// cannot settle a pause owned by the legacy SQL matcher.
    pub async fn handle_event_for_owned_runs(
        &self,
        workspace_id: &str,
        incoming: &Value,
        event_internal_id: &str,
        received_at_ms: i64,
        now_ms: i64,
        owned_runs: &HashMap<String, (String, String)>,
    ) -> Result<Vec<Pause>, RunError> {
        self.handle_event_filtered(
            workspace_id,
            incoming,
            event_internal_id,
            received_at_ms,
            now_ms,
            EventPauseTarget::OwnedRuns(owned_runs),
        )
        .await
    }

    #[cfg(feature = "postgres-history")]
    async fn owned_wait_step_is_settled(
        &self,
        function_id: &str,
        run_id: &str,
        step_id: &str,
    ) -> Result<bool, RunError> {
        match self.state.load_metadata(run_id).await {
            Err(RunStateError::RunNotFound) => return Ok(true),
            Err(error) => return Err(failed(error)),
            Ok(_) => {}
        }
        self.state
            .load_step_outputs(function_id, run_id)
            .await
            .map(|steps| steps.contains_key(step_id))
            .map_err(failed)
    }

    /// PostgreSQL-only adapter for pauses authenticated by exact persisted step
    /// IDs. The older SQLite adapter remains run-scoped for compatibility.
    #[cfg(feature = "postgres-history")]
    pub(crate) async fn handle_event_for_owned_wait_for_event_steps(
        &self,
        workspace_id: &str,
        incoming: &Value,
        event_internal_id: &str,
        received_at_ms: i64,
        now_ms: i64,
        targets: &HashMap<String, OwnedWaitForEventRun>,
    ) -> Result<Vec<Pause>, RunError> {
        self.handle_event_filtered(
            workspace_id,
            incoming,
            event_internal_id,
            received_at_ms,
            now_ms,
            EventPauseTarget::ExactWaitForEventSteps(targets),
        )
        .await
    }

    async fn handle_event_filtered(
        &self,
        workspace_id: &str,
        incoming: &Value,
        event_internal_id: &str,
        received_at_ms: i64,
        now_ms: i64,
        target_filter: EventPauseTarget<'_>,
    ) -> Result<Vec<Pause>, RunError> {
        let Some(event_name) = incoming.get("name").and_then(Value::as_str) else {
            return Ok(Vec::new());
        };
        let output = serde_json::to_vec(incoming).map_err(failed)?;
        let pauses = self
            .pauses
            .by_event(workspace_id, event_name)
            .await
            .map_err(|error| {
                retry_always_message(format!("error loading event pauses: {error}"))
            })?;
        #[cfg(feature = "postgres-history")]
        let mut present_exact_steps = std::collections::HashSet::new();
        #[cfg(feature = "postgres-history")]
        if let EventPauseTarget::ExactWaitForEventSteps(targets) = target_filter {
            for pause in &pauses {
                if exact_pause_target_matches(pause, targets, now_ms) {
                    present_exact_steps
                        .insert((pause.identifier.run_id.clone(), pause.data_key.clone()));
                }
            }
            for (run_id, target) in targets {
                for (step_id, expires_ms) in &target.step_expiries_ms {
                    if present_exact_steps.contains(&(run_id.clone(), step_id.clone()))
                        || *expires_ms < now_ms
                        || self
                            .owned_wait_step_is_settled(&target.function_id, run_id, step_id)
                            .await?
                    {
                        continue;
                    }
                    return Err(retry_always_message(format!(
                        "resolved direct WaitForEvent pause {run_id}/{step_id} is missing from Valkey"
                    )));
                }
            }
        }

        let mut matching = Vec::new();

        for pause in pauses {
            // This route only resumes normal event waits. Cancellation,
            // invoke, signal, and timeout records may share the event index.
            if pause.workspace_id != workspace_id
                || match target_filter {
                    EventPauseTarget::All => false,
                    EventPauseTarget::OwnedRuns(runs) => runs
                        .get(&pause.identifier.run_id)
                        .is_none_or(|(account_id, function_id)| {
                            account_id != &pause.identifier.account_id
                                || function_id != &pause.identifier.function_id
                        }),
                    #[cfg(feature = "postgres-history")]
                    EventPauseTarget::ExactWaitForEventSteps(targets) => {
                        !exact_pause_target_matches(&pause, targets, now_ms)
                    }
                }
                || !event_pause_matches(
                    &pause,
                    workspace_id,
                    event_name,
                    event_internal_id,
                    incoming,
                    received_at_ms,
                    now_ms,
                )?
            {
                continue;
            }
            matching.push(pause);
        }

        let mut resumed = Vec::new();
        for pause in matching {
            let metadata = match self.state.load_metadata(&pause.identifier.run_id).await {
                Ok(metadata) => metadata,
                Err(RunStateError::RunNotFound) => continue,
                Err(error) => return Err(failed(error)),
            };
            #[cfg(feature = "postgres-history")]
            if let EventPauseTarget::ExactWaitForEventSteps(targets) = target_filter {
                let current = self.pauses.by_id(&pause.id).await.map_err(|error| {
                    retry_always_message(format!(
                        "error re-reading exact event pause before mutation: {error}"
                    ))
                })?;
                let Some(current) = current else {
                    if self
                        .owned_wait_step_is_settled(
                            &pause.identifier.function_id,
                            &pause.identifier.run_id,
                            &pause.data_key,
                        )
                        .await?
                    {
                        continue;
                    }
                    let expired = targets
                        .get(&pause.identifier.run_id)
                        .and_then(|target| target.step_expiries_ms.get(&pause.data_key))
                        .is_some_and(|expires_ms| *expires_ms < now_ms);
                    if expired {
                        continue;
                    }
                    return Err(retry_always_message(format!(
                        "exact direct WaitForEvent pause {}/{} disappeared before mutation",
                        pause.identifier.run_id, pause.data_key
                    )));
                };
                if current != pause {
                    if !event_pause_matches(
                        &current,
                        workspace_id,
                        event_name,
                        event_internal_id,
                        incoming,
                        received_at_ms,
                        now_ms,
                    )? {
                        continue;
                    }
                    return Err(retry_always_message(format!(
                        "exact direct WaitForEvent pause {}/{} changed while still eligible",
                        pause.identifier.run_id, pause.data_key
                    )));
                }
            }
            let saved = self
                .state
                .save_step(
                    &pause.identifier.function_id,
                    &pause.identifier.run_id,
                    &pause.data_key,
                    &output,
                    0,
                )
                .await;
            let has_pending = match saved {
                Ok(SavedStep::New { has_pending } | SavedStep::Idempotent { has_pending }) => {
                    has_pending
                }
                // A different event or the timeout won the SaveStep race.
                Err(RunStateError::DuplicateResponse | RunStateError::RunNotFound) => continue,
                Err(error) => {
                    return Err(retry_always_message(format!(
                        "error saving event wait step: {error}"
                    )));
                }
            };

            let mode = pause_parallel_mode(&pause);
            if should_enqueue_discovery(has_pending, mode) {
                self.enqueue_resume_discovery(&metadata, &pause, mode, now_ms)
                    .await?;
            }
            if matches!(target_filter, EventPauseTarget::All) {
                match self.pauses.delete(&pause).await {
                    Ok(()) | Err(PauseStoreError::NotInBuffer) => {}
                    Err(error) => {
                        return Err(retry_always_message(format!(
                            "error deleting event pause: {error}"
                        )));
                    }
                }
            }
            resumed.push(pause);
        }
        Ok(resumed)
    }

    /// Fetches one durable function.finished receipt and resumes its exact
    /// invoke pause. The bridge returns the stored event's receipt time so an
    /// old completion cannot predate the pause that is waiting for it.
    pub async fn handle_persisted_invoke_completion<B: invoke_direct::InvokeCompletionBridge>(
        &self,
        account_id: &str,
        workspace_id: &str,
        correlation_id: &str,
        bridge: &B,
        now_ms: i64,
    ) -> Result<Option<String>, RunError> {
        let completion = bridge
            .find_completion(account_id, workspace_id, correlation_id)
            .await
            .map_err(|error| {
                retry_always_message(format!("error reading invoke completion receipt: {error}"))
            })?;
        let Some(completion) = completion else {
            return Ok(None);
        };
        self.handle_invoke_completion(workspace_id, &completion, now_ms)
            .await
    }

    /// Go `HandleInvokeFinish` over one stored completion event. SaveStep and
    /// queue dedupe make delivery retry-safe; the pause is removed only after
    /// the continuation edge is durably enqueued.
    pub async fn handle_invoke_completion(
        &self,
        workspace_id: &str,
        completion: &invoke_direct::InvokeCompletion,
        now_ms: i64,
    ) -> Result<Option<String>, RunError> {
        let Some((pause, _output)) = self
            .prepare_invoke_completion(workspace_id, completion, now_ms, None)
            .await?
        else {
            return Ok(None);
        };
        match self.pauses.delete(&pause).await {
            Ok(()) | Err(PauseStoreError::NotInBuffer) => {}
            Err(error) => {
                return Err(retry_always_message(format!(
                    "error deleting completed invoke pause: {error}"
                )));
            }
        }
        Ok(Some(pause.identifier.run_id))
    }

    /// Direct delivery variant. It validates the exact owner identity and
    /// leaves the pause in place until the SQL trace transition commits.
    pub(crate) async fn handle_direct_invoke_completion(
        &self,
        run_id: &str,
        function_id: &str,
        account_id: &str,
        workspace_id: &str,
        completion: &invoke_direct::InvokeCompletion,
        now_ms: i64,
    ) -> Result<Option<(Pause, String)>, RunError> {
        self.prepare_invoke_completion(
            workspace_id,
            completion,
            now_ms,
            Some((run_id, function_id, account_id)),
        )
        .await
    }

    async fn prepare_invoke_completion(
        &self,
        workspace_id: &str,
        completion: &invoke_direct::InvokeCompletion,
        now_ms: i64,
        expected_identity: Option<(&str, &str, &str)>,
    ) -> Result<Option<(Pause, String)>, RunError> {
        let event_name = completion.event.get("name").and_then(Value::as_str);
        let correlation_id = completion
            .event
            .pointer("/data/correlation_id")
            .and_then(Value::as_str);
        if event_name != Some(invoke_direct::FUNCTION_FINISHED)
            || correlation_id.is_none_or(str::is_empty)
        {
            return Ok(None);
        }
        let correlation_id = correlation_id.expect("checked above");
        let Some(pause) = self
            .pauses
            .by_invoke_correlation_id(workspace_id, correlation_id)
            .await
            .map_err(|error| {
                retry_always_message(format!("error loading invoke pause: {error}"))
            })?
        else {
            return Ok(None);
        };
        if pause.workspace_id != workspace_id
            || pause.event.as_deref() != Some(invoke_direct::FUNCTION_FINISHED)
            || pause.opcode.as_deref() != Some("InvokeFunction")
            || pause.invoke_correlation_id.as_deref() != Some(correlation_id)
            || pause.cancel
            || pause.on_timeout
            || pause.signal_id.is_some()
        {
            return Ok(None);
        }
        if let Some((run_id, function_id, account_id)) = expected_identity
            && (pause.identifier.run_id != run_id
                || pause.identifier.function_id != function_id
                || pause.identifier.account_id != account_id
                || correlation_id != format!("{}.{}", run_id, pause.data_key))
        {
            return Ok(None);
        }
        let created_at_ms = chrono::DateTime::parse_from_rfc3339(&pause.created_at)
            .map_err(|error| {
                retry_always_message(format!("invalid invoke pause createdAt: {error}"))
            })?
            .timestamp_millis();
        if created_at_ms > completion.received_at_ms {
            return Ok(None);
        }
        if pause.expires_ms < now_ms {
            // Go retains an expired pause for its ten-minute timeout-cleanup
            // grace period and ignores failures from this opportunistic delete.
            if pause.expires_ms.saturating_add(10 * 60 * 1000) < now_ms {
                let _ = self.pauses.delete(&pause).await;
            }
            return Ok(None);
        }

        let output = crate::pause::resume_data("InvokeFunction", &completion.event);
        let output = serde_json::to_vec(&output).map_err(failed)?;
        let output_text = String::from_utf8(output.clone()).map_err(failed)?;
        let metadata = match self.state.load_metadata(&pause.identifier.run_id).await {
            Ok(metadata) => metadata,
            Err(RunStateError::RunNotFound) => return Ok(None),
            Err(error) => return Err(failed(error)),
        };
        let saved = self
            .state
            .save_step(
                &pause.identifier.function_id,
                &pause.identifier.run_id,
                &pause.data_key,
                &output,
                0,
            )
            .await;
        let has_pending = match saved {
            Ok(SavedStep::New { has_pending } | SavedStep::Idempotent { has_pending }) => {
                has_pending
            }
            Err(RunStateError::DuplicateResponse | RunStateError::RunNotFound) => {
                return Ok(None);
            }
            Err(error) => {
                return Err(retry_always_message(format!(
                    "error saving invoke completion step: {error}"
                )));
            }
        };
        let mode = pause_parallel_mode(&pause);
        if should_enqueue_discovery(has_pending, mode) {
            self.enqueue_resume_discovery(&metadata, &pause, mode, now_ms)
                .await?;
        }
        Ok(Some((pause, output_text)))
    }

    /// Go `ResumeSignal`: save the wrapped signal payload, wake the run, then
    /// remove the pause. A queue failure keeps the pause so a retried signal
    /// can complete the enqueue after the idempotent state write.
    pub async fn handle_signal(
        &self,
        workspace_id: &str,
        signal_id: &str,
        data: Option<&serde_json::value::RawValue>,
        now_ms: i64,
    ) -> Result<Option<String>, RunError> {
        if signal_id.is_empty() {
            return Err(failed("signal ID is empty"));
        }

        #[derive(serde::Serialize)]
        struct SignalStepReturn<'a> {
            signal: &'a str,
            data: &'a serde_json::value::RawValue,
        }
        #[derive(serde::Serialize)]
        struct Resumed<'a> {
            data: SignalStepReturn<'a>,
        }
        let null =
            serde_json::value::RawValue::from_string("null".into()).expect("null is valid JSON");
        let output = serde_json::to_vec(&Resumed {
            data: SignalStepReturn {
                signal: signal_id,
                data: data.unwrap_or(&null),
            },
        })
        .map_err(failed)?;
        if output.len() > MAX_RESUME_OUTPUT_SIZE {
            return Err(failed("signal output exceeds the step output size limit"));
        }
        let Some(pause) = self
            .pauses
            .by_signal_id(workspace_id, signal_id)
            .await
            .map_err(|error| {
                retry_always_message(format!("error loading signal pause: {error}"))
            })?
        else {
            return Ok(None);
        };
        self.handle_signal_pause_output(workspace_id, &pause, signal_id, &output, now_ms)
            .await
    }

    /// Applies a signal receipt to its exact stored Pause snapshot. Replaying
    /// the same output through SaveStep and queue keys makes crash recovery
    /// idempotent even if the first attempt deleted the Pause before its SQL
    /// receipt was completed.
    pub async fn handle_signal_pause_output(
        &self,
        workspace_id: &str,
        pause: &Pause,
        signal_id: &str,
        output: &[u8],
        now_ms: i64,
    ) -> Result<Option<String>, RunError> {
        if signal_id.is_empty() {
            return Err(failed("signal ID is empty"));
        }
        if output.len() > MAX_RESUME_OUTPUT_SIZE {
            return Err(failed("signal output exceeds the step output size limit"));
        }
        if pause.workspace_id != workspace_id
            || pause.signal_id.as_deref() != Some(signal_id)
            || pause.opcode.as_deref() != Some("WaitForSignal")
            || pause.cancel
            || pause.on_timeout
            || pause.event.is_some()
            || pause.invoke_correlation_id.is_some()
        {
            return Ok(None);
        }
        if pause.expires_ms < now_ms {
            // Go retains an expired pause for its ten-minute timeout cleanup
            // grace, and ignores deletion errors on this opportunistic path.
            if pause.expires_ms.saturating_add(10 * 60 * 1000) < now_ms {
                let _ = self.pauses.delete(pause).await;
            }
            return Ok(None);
        }

        let metadata = match self.state.load_metadata(&pause.identifier.run_id).await {
            Ok(metadata) => metadata,
            Err(RunStateError::RunNotFound) => return Ok(None),
            Err(error) => return Err(failed(error)),
        };
        let saved = self
            .state
            .save_step(
                &pause.identifier.function_id,
                &pause.identifier.run_id,
                &pause.data_key,
                output,
                0,
            )
            .await;
        let has_pending = match saved {
            Ok(SavedStep::New { has_pending } | SavedStep::Idempotent { has_pending }) => {
                has_pending
            }
            // A timeout or another signal delivery won the state arbitration.
            Err(RunStateError::DuplicateResponse | RunStateError::RunNotFound) => {
                return Ok(None);
            }
            Err(error) => {
                return Err(retry_always_message(format!(
                    "error saving signal wait step: {error}"
                )));
            }
        };

        let mode = pause_parallel_mode(pause);
        if should_enqueue_discovery(has_pending, mode) {
            self.enqueue_resume_discovery(&metadata, pause, mode, now_ms)
                .await?;
        }
        match self.pauses.delete(pause).await {
            Ok(()) | Err(PauseStoreError::NotInBuffer) => Ok(Some(pause.identifier.run_id.clone())),
            Err(error) => Err(retry_always_message(format!(
                "error deleting signal pause: {error}"
            ))),
        }
    }

    async fn enqueue_resume_discovery(
        &self,
        metadata: &RunMetadata,
        pause: &Pause,
        mode: ParallelMode,
        now_ms: i64,
    ) -> Result<(), RunError> {
        let run_item = Item {
            kind: KIND_PAUSE.into(),
            identifier: metadata.identifier.clone(),
            priority_factor: metadata.identifier.priority_factor,
            concurrency_keys: metadata.identifier.concurrency_keys.clone(),
            max_attempts: pause.max_attempts,
            parallel_mode: mode,
            parallel_coalesce_key: (!pause.parallel_coalesce_key.is_empty())
                .then(|| pause.parallel_coalesce_key.clone()),
            ..Item::default()
        };
        let run = Run {
            metadata: metadata.clone(),
            item: run_item,
            edge: Edge {
                incoming: pause.incoming.clone(),
                outgoing: pause.outgoing.clone(),
                ..Edge::default()
            },
            stack_index: 0,
            events: Vec::new(),
        };
        let identifier = &run.metadata.identifier;
        let job_id = if !pause.parallel_coalesce_key.is_empty() && mode != ParallelMode::Race {
            format!(
                "{}-{}-discover",
                identifier.run_id, pause.parallel_coalesce_key
            )
        } else {
            format!("{}-{}-event", job_prefix(identifier), pause.data_key)
        };
        let mut item = next_item(&run, run.edge.clone())?;
        item.job_id = Some(job_id);
        item.semaphores = step_semaphores(identifier);
        item.max_attempts = pause.max_attempts;
        self.reset_force_step_plan(&run.metadata)
            .await
            .map_err(|error| {
                retry_always_message(format!(
                    "error resetting force step plan after pause resume: {error}"
                ))
            })?;
        match self.queue.enqueue(item, now_ms, now_ms, None).await {
            Ok(_) | Err(QueueError::ItemExists { .. }) => Ok(()),
            Err(error) => Err(retry_always_message(format!(
                "error enqueueing after pause resume: {error}"
            ))),
        }
    }

    async fn enqueue_timeout_discovery(
        &self,
        run: &Run,
        pause: &Pause,
        mode: ParallelMode,
        has_pending: bool,
    ) -> Result<(), RunError> {
        if !should_enqueue_discovery(has_pending, mode) {
            return Ok(());
        }
        let identifier = &run.metadata.identifier;
        let job_id = if !pause.parallel_coalesce_key.is_empty() && mode != ParallelMode::Race {
            format!(
                "{}-{}-discover",
                identifier.run_id, pause.parallel_coalesce_key
            )
        } else {
            format!("{}-{}-timeout", job_prefix(identifier), pause.data_key)
        };
        let mut item = next_item(run, edge_from(run, &pause.data_key))?;
        item.job_id = Some(job_id);
        item.semaphores = step_semaphores(identifier);
        item.parallel_mode = ParallelMode::None;
        item.max_attempts = pause.max_attempts;
        self.reset_force_step_plan(&run.metadata)
            .await
            .map_err(|error| {
                retry_always_message(format!("error resetting force step plan: {error}"))
            })?;
        match self.queue.enqueue(item, now_ms(), now_ms(), None).await {
            Ok(_) | Err(QueueError::ItemExists { .. }) => Ok(()),
            Err(error) => Err(retry_always(error)),
        }
    }

    async fn enqueue_step(&self, item: Item, at_ms: i64) -> Result<(), RunError> {
        match self.queue.enqueue(item, at_ms, now_ms(), None).await {
            Ok(_) | Err(QueueError::ItemExists { .. }) => Ok(()),
            Err(error) => Err(failed(error)),
        }
    }

    /// Go `maybeEnqueueDiscoveryStep`: calls the SDK again after `outgoing`.
    async fn enqueue_discovery(
        &self,
        run: &Run,
        outgoing: &str,
        mode: ParallelMode,
        has_pending: bool,
        coalesce: Option<&str>,
    ) -> Result<(), RunError> {
        if !should_enqueue_discovery(has_pending, mode) {
            return Ok(());
        }
        let identifier = &run.metadata.identifier;
        // In race mode every completion discovers, so no coalescing.
        let job_id = match coalesce {
            Some(key) if !key.is_empty() && mode != ParallelMode::Race => {
                format!("{}-{key}-discover", identifier.run_id)
            }
            _ => format!("{}-{outgoing}", job_prefix(identifier)),
        };
        let item = Item {
            job_id: Some(job_id),
            semaphores: step_semaphores(identifier),
            parallel_mode: mode,
            ..next_item(run, edge_from(run, outgoing))?
        };
        self.reset_force_step_plan(&run.metadata)
            .await
            .map_err(failed)?;
        // The step is already saved, so a failure here is ours and must not use
        // up the function's retries, which would strand the run.
        match self.queue.enqueue(item, now_ms(), now_ms(), None).await {
            Ok(_) | Err(QueueError::ItemExists { .. }) => Ok(()),
            Err(error) => Err(retry_always(error)),
        }
    }

    /// Go `restartDiscovery`.
    async fn restart_discovery(&self, run: &Run) -> Result<(), RunError> {
        let run_id = &run.metadata.identifier.run_id;
        let outgoing = match self.state.load_stack(run_id).await {
            Ok(mut stack) => stack.pop(),
            Err(_) => None,
        }
        .unwrap_or_else(|| format!("redrive-{}", Uuid::new_v4()));
        let coalesce = run.item.parallel_coalesce_key.as_deref();
        self.enqueue_discovery(run, &outgoing, ParallelMode::None, false, coalesce)
            .await
    }

    /// Go `maybeResetForceStepPlan`: parallelism ended, so the SDK may run
    /// steps immediately again.
    async fn reset_force_step_plan(&self, metadata: &RunMetadata) -> Result<(), RunStateError> {
        if metadata.request_version < 2 || !metadata.force_step_plan {
            return Ok(());
        }
        let update = MetadataUpdate {
            force_step_plan: false,
            ..unchanged(metadata)
        };
        self.state
            .update_metadata(&metadata.identifier.run_id, update)
            .await
    }
}

struct MissingInvokePublisher;

impl invoke_direct::InvokePublisher for MissingInvokePublisher {
    fn available(&self) -> bool {
        false
    }

    async fn publish(
        &self,
        _publication: &invoke_direct::InvokePublication,
    ) -> Result<invoke_direct::InvokePublishOutcome, invoke_direct::InvokePublishError> {
        Err(invoke_direct::InvokePublishError::Unavailable(
            "no direct invoke publisher was supplied".into(),
        ))
    }
}

fn unchanged(metadata: &RunMetadata) -> MetadataUpdate {
    MetadataUpdate {
        force_step_plan: metadata.force_step_plan,
        request_version: metadata.request_version,
        started_at_ms: metadata.started_at_ms,
        has_ai: metadata.has_ai,
    }
}

fn retry_always(error: QueueError) -> RunError {
    retry_always_message(format!("error enqueueing discovery step: {error}"))
}

#[cfg(feature = "postgres-history")]
fn exact_pause_target_matches(
    pause: &Pause,
    targets: &HashMap<String, OwnedWaitForEventRun>,
    now_ms: i64,
) -> bool {
    targets.get(&pause.identifier.run_id).is_some_and(|target| {
        target.account_id == pause.identifier.account_id
            && target.function_id == pause.identifier.function_id
            && target.workspace_id == pause.workspace_id
            && pause.data_key == pause.outgoing
            && target
                .step_expiries_ms
                .get(&pause.data_key)
                .is_some_and(|expires_ms| *expires_ms >= now_ms)
    })
}

fn event_pause_matches(
    pause: &Pause,
    workspace_id: &str,
    event_name: &str,
    event_internal_id: &str,
    incoming: &Value,
    received_at_ms: i64,
    now_ms: i64,
) -> Result<bool, RunError> {
    // Cancellation, invoke, signal, and timeout records may share the event index.
    if pause.workspace_id != workspace_id
        || pause.event.as_deref() != Some(event_name)
        || pause.opcode.as_deref() != Some("WaitForEvent")
        || pause.cancel
        || pause.on_timeout
        || pause.invoke_correlation_id.is_some()
        || pause.signal_id.is_some()
        || pause
            .triggering_event_id
            .as_deref()
            .is_some_and(|id| id == event_internal_id)
    {
        return Ok(false);
    }
    let created_at_ms = chrono::DateTime::parse_from_rfc3339(&pause.created_at)
        .map_err(|error| retry_always_message(format!("invalid pause createdAt: {error}")))?
        .timestamp_millis();
    if created_at_ms > received_at_ms.saturating_add(PAUSE_CREATED_AFTER_GRACE_MS)
        || pause.expires_ms < now_ms
    {
        return Ok(false);
    }
    if let Some(expression) = pause.expression.as_deref().filter(|text| !text.is_empty()) {
        let result = crate::expression::Expression::parse(expression)
            .and_then(|parsed| parsed.matches(&Value::Null, incoming));
        match result {
            Ok(matched) => return Ok(matched),
            Err(error) => {
                eprintln!(
                    "inngest-service: run {} step {}: {error}",
                    pause.identifier.run_id, pause.data_key
                );
                return Ok(false);
            }
        }
    }
    Ok(true)
}

fn retry_always_message(message: impl Into<String>) -> RunError {
    RunError::new(Retry::Always, message)
}

/// The edge that calls the same function step again, after `outgoing`.
fn edge_from(run: &Run, outgoing: &str) -> Edge {
    Edge {
        incoming: run.edge.incoming.clone(),
        outgoing: outgoing.into(),
        ..Edge::default()
    }
}

/// Go `stepSemaphores`.
fn step_semaphores(identifier: &Identifier) -> Vec<native_step_state::run_state::Semaphore> {
    identifier
        .semaphores
        .iter()
        .filter(|semaphore| semaphore.release == SEMAPHORE_RELEASE_AUTO)
        .cloned()
        .collect()
}

/// A fresh `edge` item of this run. Its identifier is Go's `V1FromMetadata`,
/// which carries neither the idempotency key nor the replay ID.
fn next_item(run: &Run, edge: Edge) -> Result<Item, RunError> {
    let identifier = v1_identifier(&run.metadata.identifier);
    Ok(Item {
        group_id: Uuid::new_v4().to_string(),
        env_id: identifier.env_id.clone(),
        kind: KIND_EDGE.into(),
        identifier,
        priority_factor: run.item.priority_factor,
        concurrency_keys: run.item.concurrency_keys.clone(),
        max_attempts: Some(max_attempts(&run.item)),
        payload: Some(serde_json::value::to_raw_value(&PayloadEdge { edge }).map_err(failed)?),
        ..Item::default()
    })
}

fn step_scheduled_history_fact(
    run: &Run,
    queued: &native_step_state::queue_item::QueueItem,
    op: &GeneratorOpcode,
) -> Result<crate::history_store::HistoryFact, String> {
    if queued.data.kind != KIND_EDGE {
        return Err("enqueued step does not match the current run".to_owned());
    }
    if queued.data.identifier.run_id != run.metadata.identifier.run_id
        || queued.data.identifier.function_id != run.metadata.identifier.function_id
        || queued.data.identifier.function_version != run.metadata.identifier.function_version
        || queued.data.identifier.event_id != run.metadata.identifier.event_id
        || queued.data.identifier.account_id != run.metadata.identifier.account_id
        || queued.data.identifier.env_id != run.metadata.identifier.env_id
        || queued.data.identifier.app_id != run.metadata.identifier.app_id
        || queued
            .data
            .identifier
            .batch_id
            .as_ref()
            .is_some_and(|batch| run.metadata.identifier.batch_id.as_ref() != Some(batch))
    {
        return Err("enqueued step is bound to another run".to_owned());
    }
    let payload = queued
        .data
        .payload
        .as_ref()
        .ok_or_else(|| "enqueued step has no edge payload".to_owned())?;
    let payload: native_step_state::queue_item::PayloadEdge =
        serde_json::from_str(payload.get()).map_err(|error| error.to_string())?;
    if payload.edge.generator_step != op.id {
        return Err("enqueued step ID differs from StepPlanned".to_owned());
    }
    let mut fact = crate::history_store::fact_from_identifier(
        &run.metadata.identifier,
        queued.data.attempt,
        Some(&queued.data.group_id),
        crate::history_store::HistoryType::StepScheduled,
    )?;
    fact.step_name = Some(op.display_name.as_deref().unwrap_or(&op.name).to_owned());
    // Go's OnStepScheduled writes the queue edge's incoming ID; `gen` is a
    // separate field used to validate the StepPlanned opcode identity.
    fact.step_id = Some(payload.edge.incoming);
    Ok(fact)
}

#[cfg(test)]
mod tests {
    #[test]
    fn event_wait_creation_grace_uses_receipt_time_and_processing_expiry_clock() {
        let event_ts_ms = 12_345;
        let received_at_ms = 20_000;
        let processing_now_ms = 50_000;
        let incoming = serde_json::json!({
            "id": "generated-event",
            "name": "sample/generated",
            "ts": event_ts_ms,
            "data": {},
        });
        let mut pause = native_step_state::pause_store::Pause {
            workspace_id: "workspace".to_owned(),
            event: Some("sample/generated".to_owned()),
            opcode: Some("WaitForEvent".to_owned()),
            expires_ms: processing_now_ms + 1_000,
            ..Default::default()
        };
        let event_internal_id = "01JTEST00000000000000000000";

        for (created_at_ms, expected) in [
            (received_at_ms + 5_000, true),
            (received_at_ms + 5_001, false),
        ] {
            pause.created_at = chrono::DateTime::from_timestamp_millis(created_at_ms)
                .unwrap()
                .to_rfc3339();
            assert_eq!(
                super::event_pause_matches(
                    &pause,
                    "workspace",
                    "sample/generated",
                    event_internal_id,
                    &incoming,
                    received_at_ms,
                    processing_now_ms,
                )
                .unwrap(),
                expected,
                "pause created at {created_at_ms} with event ts {event_ts_ms}, receipt {received_at_ms}, and processing time {processing_now_ms}",
            );
        }
    }

    #[test]
    fn coalesce_key_is_gos_and_ignores_order() {
        // Recorded from Go's computeParallelCoalesceKey.
        for ids in [["a", "b"], ["b", "a"]] {
            let key = super::coalesce_key("01JTESTRUN0000000000000000", &ids);
            assert_eq!(key, "7cbf804eea09617b");
        }
    }
}
