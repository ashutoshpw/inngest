//! Inactive ownership → SDK HTTP slice. This module alone constructs permits
//! and proposals. Public observations, native data and decoded SDK opcodes are
//! never caller-supplied authority. No continuation/terminal writer lives here.
use super::*;
use crate::operation_store as store;
use operation::TrustedRunFacts;
use sdk_transport::{
    sdk_http::{
        AddressPolicy, CallBudget, InitialSdkCall, ReplaySdkCall, SdkHttpClient, SdkHttpError,
    },
    sdk_request::{InitialRequest, ReplayRequest},
    sdk_response::{self, DecodedSdkResponse, SdkResponseFailure},
};
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};

/// Go httpdriver: `MarshalV1(ctx, sl, s, step, idx, "", ...)`.
const GO_HTTP_DRIVER_ENV: &str = "";
/// Go: consts.MaxFunctionTimeout. Lease loss still ends the call sooner.
const HTTP_BUDGET: Duration = Duration::from_secs(2 * 60 * 60);
/// Go: exechttp.Transport TLSHandshakeTimeout; also bounds DNS and connect.
const CONNECT_BUDGET: Duration = Duration::from_secs(15);
const RENEW_INTERVAL: Duration = Duration::from_secs(8);
const OWNER_MARGIN_MS: i64 = 5000;
/// Go consts.DefaultMaxStateSizeLimit, plus the queue item and metadata read
/// with the state. `sdk_snapshot.lua` and native snapshot budgets share this.
const MAX_STATE: usize = native_step_state::operation::MAX_RAW_SNAPSHOT_BYTES;

/// Explicit local execution configuration. Construction starts no task. Keys
/// are private and never included in Debug/Display/errors or the sealed result.
pub struct SdkExecutionConfig {
    signing_key: Vec<u8>,
    address_policy: AddressPolicy,
}
impl SdkExecutionConfig {
    /// An empty key leaves requests unsigned, as Go's httpdriver does in a dev
    /// server.
    pub fn new(signing_key: &[u8], address_policy: AddressPolicy) -> Result<Self, OwnedSdkError> {
        if signing_key.len() > 4096 {
            return Err(OwnedSdkError::Configuration);
        }
        Ok(Self {
            signing_key: signing_key.to_vec(),
            address_policy,
        })
    }
}

/// A service-created proposal, not a terminal result or an effect receipt.
/// Only borrowing accessors are public; no deserializer or public constructor
/// can turn caller SDK data plus an observed tuple into commit authority.
/// Why a waitForEvent `if` expression cannot be stored.
#[derive(Debug)]
pub enum WaitExpressionError {
    /// Go: `InvalidExpression`, which fails the run at once.
    Invalid(String),
    /// Go: expressions.Interpolate failed; the request is retried.
    Interpolate(String),
}
pub struct OwnedSdkProposal {
    pub(super) response: DecodedSdkResponse,
    pub(super) owner: ObservedOwner,
    request_id: String,
    attempt: u32,
    max_attempts: u32,
    started_at_ms: i64,
    pub(super) _invocation: SdkInvocationGuard,
}
impl OwnedSdkProposal {
    pub(super) fn into_terminal_parts(
        self,
    ) -> (DecodedSdkResponse, ObservedOwner, SdkInvocationGuard) {
        (self.response, self.owner, self._invocation)
    }

    pub fn response(&self) -> &DecodedSdkResponse {
        &self.response
    }
    pub fn owner(&self) -> &ObservedOwner {
        &self.owner
    }
    pub fn request_id(&self) -> &str {
        &self.request_id
    }
    pub fn attempt(&self) -> u32 {
        self.attempt
    }
    pub fn max_attempts(&self) -> u32 {
        self.max_attempts
    }
}
/// Run authority kept after an SDK failure so the caller can finalize the run
/// (or retry it) instead of abandoning the lease. Not Clone; single use.
pub struct OwnedSdkAuthority {
    owner: ObservedOwner,
    invocation: SdkInvocationGuard,
}
impl OwnedSdkAuthority {
    pub(super) fn into_parts(self) -> (ObservedOwner, SdkInvocationGuard) {
        (self.owner, self.invocation)
    }
}
impl OwnedSdkProposal {
    /// Gives up the decoded response, keeping only the run authority.
    pub fn into_authority(self) -> (DecodedSdkResponse, OwnedSdkAuthority) {
        let (response, owner, invocation) = self.into_terminal_parts();
        (response, OwnedSdkAuthority { owner, invocation })
    }
}

/// A decoded request failure or unsupported opcode, with authority retained.
pub struct OwnedSdkFailure {
    pub failure: Box<SdkResponseFailure>,
    pub authority: OwnedSdkAuthority,
    pub attempt: u32,
    pub max_attempts: u32,
}

pub enum OwnedSdkOutcome {
    Response(Box<OwnedSdkProposal>),
    Failure(OwnedSdkFailure),
    LimitExceeded {
        authority: OwnedSdkAuthority,
        error: String,
        name: &'static str,
        message: String,
    },
    /// The claimed item is the due sleep / waitForEvent timeout of a parallel
    /// batch. There is no SDK call: its step completes with `null`.
    Held(OwnedHeldStep),
    /// A cancellation event matched the run (Go `pause.Cancel` ->
    /// executor.Cancel). There is no SDK call, or the response of the call
    /// that was in flight is discarded; the caller finalizes the run as
    /// cancelled with this authority.
    Cancelled(OwnedSdkAuthority),
}

pub struct OwnedHeldStep {
    pub step_id: String,
    request_version: i64,
    authority: OwnedSdkAuthority,
}

impl std::fmt::Debug for OwnedSdkProposal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OwnedSdkProposal")
            .field("run_id", &self.owner.run_id())
            .field("request_version", &self.response.source.request_version)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub enum OwnedSdkError {
    Configuration,
    Dispatch(DispatchError),
    Refused,
    StateProfile,
    AuthorityLost,
    Transport(SdkHttpError),
    /// Actual response/retry/opcode facts for the future D/blocked owner.
    /// This carries no commit-capable result or owner attestation.
    Request(Box<SdkResponseFailure>),
    /// Unsupported/unrepresentable source/result is infrastructure BLOCKED;
    /// no user retry or durable terminal projection is manufactured here.
    Blocked(Box<SdkResponseFailure>),
}
impl std::fmt::Display for OwnedSdkError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let code = match self {
            Self::Configuration => "configuration",
            Self::Dispatch(_) => "dispatch",
            Self::Refused => "refused",
            Self::StateProfile => "state profile",
            Self::AuthorityLost => "authority lost",
            Self::Transport(_) => "transport",
            Self::Request(_) => "request",
            Self::Blocked(_) => "blocked",
        };
        write!(f, "owned SDK {code}")
    }
}
impl std::error::Error for OwnedSdkError {}
impl From<DispatchError> for OwnedSdkError {
    fn from(error: DispatchError) -> Self {
        Self::Dispatch(error)
    }
}

// State keeps only Weak references. Exactly one non-Clone guard owns the
// strong reservation through preparation, HTTP and the sealed proposal.
pub(super) struct SdkInvocation;
pub(super) struct SdkInvocationGuard {
    pub(super) _reservation: Arc<SdkInvocation>,
    pub(super) closed: Arc<AtomicBool>,
    item: String,
    spent: SpentItems,
    reconciled: bool,
}
/// Queue items whose invocation was dropped without an accepted continuation
/// or terminal handoff. Their current lease never calls the SDK again; it
/// expires, scavenging requeues the item and a fresh claim clears the mark.
/// Go: a failed item is retried by the queue while other workers carry on,
/// so this is per item rather than closing the whole coordinator.
#[derive(Clone, Default)]
pub(super) struct SpentItems(Arc<std::sync::Mutex<HashSet<String>>>);
impl SpentItems {
    fn items(&self) -> std::sync::MutexGuard<'_, HashSet<String>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
    pub(super) fn release(&self, item: &str) {
        self.items().remove(item);
    }
}
impl SdkInvocationGuard {
    pub(super) fn consume_terminal(&mut self, _proof: &store::terminal_store::ConfirmedT2) {
        self.reconciled = true;
    }

    pub(super) fn consume_reconciled(&mut self, _proof: operation::ReconciledContinue) {
        self.reconciled = true;
    }
}
impl Drop for SdkInvocationGuard {
    fn drop(&mut self) {
        // This runs BEFORE fields/strong Arc drop. Putting this on the Arc's
        // inner value would allow weak.strong_count()==0 before the run is
        // marked. An abandoned proposal has no accepted continuation/terminal
        // handoff; an armed but unresolved operation stays in the SQL journal,
        // which every later unit scans before any native mutation.
        if !self.reconciled {
            self.spent.items().insert(std::mem::take(&mut self.item));
        }
    }
}

pub(super) struct HttpAuthority {
    pub(super) owner: ObservedOwner,
    cutoff: Instant,
    sampled_server_ms: i64,
    closed: Arc<AtomicBool>,
}
// Non-Clone, consumed before constructing/polling HTTP. The constructor is the
// closed coordinator's combined SQL+native admission path below.
struct HttpPermit {
    authority: HttpAuthority,
    facts: TrustedRunFacts,
    snapshot: SdkSnapshot,
    started_at_ms: i64,
}
struct SdkSnapshot {
    events: Vec<Vec<u8>>,
    actions: BTreeMap<String, Vec<u8>>,
    stack: Vec<String>,
    stack_index: usize,
    rv: i64,
    die: bool,
    state_size: usize,
    edge_step: String,
    /// `edge.outgoing`; a parallel plan keeps it on the items it creates.
    outgoing: String,
    /// Set when the item is a parked sleep / wait of a parallel batch.
    held: Option<String>,
    /// The queue item's group ID (Go runCtx.GroupID).
    group: String,
    attempt: u32,
    max_attempts: u32,
    generation: u64,
    job_id: String,
    saved_actions: HashSet<String>,
    reader_bytes: usize,
    item_bytes: usize,
    input_lengths: BTreeMap<String, usize>,
}

impl EffectDispatcher {
    /// Consume a real HTTP proposal through the journaled ordinary handoff.
    pub async fn continue_owned_sdk(
        &self,
        proposal: OwnedSdkProposal,
    ) -> Result<OperationDispatchResult, OwnedSdkError> {
        self.bounded_http(move |state| {
            Box::pin(async move {
                let OwnedSdkProposal {
                    response,
                    owner,
                    started_at_ms,
                    mut _invocation,
                    ..
                } = proposal;
                if !Arc::ptr_eq(&_invocation.closed, &state.policy.closed)
                    || !state
                        .sdk_invocations
                        .get(&owner.item_key())
                        .and_then(std::sync::Weak::upgrade)
                        .is_some_and(|reserved| Arc::ptr_eq(&reserved, &_invocation._reservation))
                {
                    return Err(DispatchError::Closed);
                }
                if let sdk_response::SdkDisposition::Parallel(ops) = &response.disposition {
                    return state
                        .continue_parallel(
                            ops,
                            response.source.request_version,
                            owner,
                            &mut _invocation,
                        )
                        .await;
                }
                // StepRun saves data; an exhausted StepError / StepFailed saves the
                // error (Go handleStepFailed) and enqueues an edge-error item.
                // Sleep saves null and enqueues the next edge at the wake time
                // (Go handleGeneratorSleep). WaitForEvent writes a pause, saves
                // null (the timeout result) and holds the next edge until the
                // timeout (Go handleGeneratorWaitForEvent; see pause.rs).
                // WaitForSignal does the same with a signal pause (Go
                // handleGeneratorWaitForSignal). InvokeFunction does the same with the invoke timeout error
                // and publishes the invocation event (Go
                // handleGeneratorInvokeFunction).
                let (opcode, is_error) = match &response.disposition {
                    sdk_response::SdkDisposition::StepRun(opcode)
                    | sdk_response::SdkDisposition::Sleep(opcode)
                    | sdk_response::SdkDisposition::WaitForEvent(opcode)
                    | sdk_response::SdkDisposition::WaitForSignal(opcode)
                    | sdk_response::SdkDisposition::InvokeFunction(opcode) => (opcode, false),
                    sdk_response::SdkDisposition::StepFailed(opcode)
                    | sdk_response::SdkDisposition::StepError(opcode) => (opcode, true),
                    _ => return Err(DispatchError::Invariant),
                };
                let authority = state.http_authority(owner).await?;
                let (facts, running) = state.http_facts(authority.owner.run_id()).await?;
                if !running {
                    return Err(DispatchError::Closed);
                }
                let snapshot = state.sdk_snapshot(&facts, &authority.owner).await?;
                let authority = state.http_authority(authority.owner).await?;
                let now_ms = system_now_ms();
                let sleep_until = match &response.disposition {
                    sdk_response::SdkDisposition::Sleep(opcode) => {
                        Some(sleep_wake_ms_at(opcode, now_ms)?)
                    }
                    _ => None,
                };
                let wait_for_event = match &response.disposition {
                    sdk_response::SdkDisposition::WaitForEvent(opcode) => Some(
                        opcode
                            .wait_for_event(now_ms)
                            .map_err(|_| DispatchError::Invariant)?,
                    ),
                    _ => None,
                };
                let wait_for_signal = match &response.disposition {
                    sdk_response::SdkDisposition::WaitForSignal(opcode) => Some(
                        opcode
                            .wait_for_signal(now_ms)
                            .map_err(|_| DispatchError::Invariant)?,
                    ),
                    _ => None,
                };
                let identity = facts.retained.source.identity();
                let trace_identity = crate::run_trace::RunIdentity {
                    run_id: identity.run_id.clone(),
                    account_id: identity.account_id.clone(),
                    workspace_id: identity.env_id.clone(),
                    app_id: identity.app_id.clone(),
                    function_id: identity.function_id.clone(),
                };
                let trace_name = opcode.display_name.as_deref().unwrap_or(&opcode.name);
                let trace_write = match &response.disposition {
                    sdk_response::SdkDisposition::StepRun(opcode) => {
                        crate::run_trace::record_step(
                            &state.pool,
                            &trace_identity,
                            &opcode.id,
                            trace_name,
                            snapshot.attempt,
                            started_at_ms,
                            now_ms,
                            opcode.data.as_ref().map(|data| data.get()),
                        )
                        .await
                    }
                    sdk_response::SdkDisposition::Sleep(opcode) => {
                        let Some(sleep_until_ms) = sleep_until else {
                            return Err(DispatchError::Invariant);
                        };
                        crate::run_trace::record_waiting_step(
                            &state.pool,
                            &trace_identity,
                            &opcode.id,
                            trace_name,
                            snapshot.attempt,
                            now_ms,
                            crate::run_trace::WaitingStep::Sleep {
                                sleep_until_ms,
                            },
                        )
                        .await
                    }
                    sdk_response::SdkDisposition::WaitForEvent(opcode) => {
                        let Some(wait) = wait_for_event.as_ref() else {
                            return Err(DispatchError::Invariant);
                        };
                        crate::run_trace::record_waiting_step(
                            &state.pool,
                            &trace_identity,
                            &opcode.id,
                            trace_name,
                            snapshot.attempt,
                            now_ms,
                            crate::run_trace::WaitingStep::WaitForEvent {
                                event_name: &wait.event,
                                expression: wait.expression.as_deref(),
                                timeout_ms: wait.expires_at_ms,
                            },
                        )
                        .await
                    }
                    sdk_response::SdkDisposition::WaitForSignal(opcode) => {
                        let Some(wait) = wait_for_signal.as_ref() else {
                            return Err(DispatchError::Invariant);
                        };
                        crate::run_trace::record_waiting_step(
                            &state.pool,
                            &trace_identity,
                            &opcode.id,
                            trace_name,
                            snapshot.attempt,
                            now_ms,
                            crate::run_trace::WaitingStep::WaitForSignal {
                                signal: &wait.signal,
                                timeout_ms: wait.expires_at_ms,
                            },
                        )
                        .await
                    }
                    _ => Ok(()),
                };
                if let Err(error) = trace_write {
                    eprintln!(
                        "inngest-service: run {} step {}: persist trace before continuation: {error}",
                        identity.run_id, opcode.id
                    );
                    return Err(DispatchError::Trace);
                }
                let hold_until = match &response.disposition {
                    sdk_response::SdkDisposition::WaitForEvent(opcode) => {
                        Some(
                            state
                                .create_pause(
                                    opcode,
                                    &facts,
                                    &snapshot,
                                    wait_for_event.clone().ok_or(DispatchError::Invariant)?,
                                )
                                .await?,
                        )
                    }
                    sdk_response::SdkDisposition::WaitForSignal(opcode) => {
                        Some(
                            state
                                .create_signal(
                                    opcode,
                                    &facts,
                                    &snapshot,
                                    wait_for_signal.clone().ok_or(DispatchError::Invariant)?,
                                )
                                .await?,
                        )
                    }
                    sdk_response::SdkDisposition::InvokeFunction(opcode) => {
                        Some(state.create_invoke(opcode, &facts, &snapshot).await?)
                    }
                    _ => None,
                };
                let invoke = matches!(
                    response.disposition,
                    sdk_response::SdkDisposition::InvokeFunction(_)
                );
                let raw_data = if sleep_until.is_some() || hold_until.is_some() {
                    Some(b"null".as_slice())
                } else {
                    opcode.data.as_deref().map(|v| v.get().as_bytes())
                };
                let raw_error = if is_error {
                    Some(serde_json::to_vec(&opcode.error).map_err(|_| DispatchError::Invariant)?)
                } else {
                    None
                };
                let prepared = if is_error {
                    state
                        .queue
                        .prepare_error_continue(
                            &authority.owner.native,
                            native_step_state::error_continuation::ErrorCheckpoint {
                                id: &opcode.id,
                                raw_error: raw_error.as_deref(),
                                negotiated_request_version: response.source.request_version,
                                metadata_delta: 0,
                            },
                        )
                        .await
                } else if let Some(hold_until_ms) = hold_until {
                    state
                        .queue
                        .prepare_hold_continue(
                            &authority.owner.native,
                            native_step_state::continuation::HoldStep {
                                id: &opcode.id,
                                hold_until_ms,
                                negotiated_request_version: response.source.request_version,
                                invoke,
                            },
                        )
                        .await
                } else if let Some(run_at_ms) = sleep_until {
                    state
                        .queue
                        .prepare_sleep_continue(
                            &authority.owner.native,
                            native_step_state::continuation::SleepStep {
                                id: &opcode.id,
                                run_at_ms,
                                negotiated_request_version: response.source.request_version,
                            },
                        )
                        .await
                } else {
                    state
                        .queue
                        .prepare_continue(
                            &authority.owner.native,
                            native_step_state::continuation::OrdinaryStepRun {
                                id: &opcode.id,
                                raw_data,
                                negotiated_request_version: response.source.request_version,
                                metadata_delta: 0,
                            },
                        )
                        .await
                };
                let prepared = state.preparation(prepared)?.ok_or(DispatchError::Closed)?;
                let successor_reader_size = state.successor_reader_size(&prepared).await?;
                let output = if invoke {
                    native_step_state::continuation::INVOKE_TIMEOUT_OUTPUT
                        .as_bytes()
                        .to_vec()
                } else if is_error {
                    native_step_state::error_continuation::prepare_output(
                        &opcode.id,
                        raw_error.as_deref(),
                    )
                    .map_err(|_| DispatchError::Invariant)?
                    .output()
                    .to_vec()
                } else {
                    native_step_state::prepare_step_run_output(
                        &opcode.id,
                        raw_data,
                        native_step_state::StepOutputLimits {
                            max_step_output_bytes:
                                native_step_state::continuation::MAX_ORDINARY_OUTPUT_BYTES,
                            loaded_state_bytes: 0,
                            state_limit: None,
                        },
                    )
                    .map_err(|_| DispatchError::Invariant)?
                    .output()
                    .to_vec()
                };
                validate_prospective_replay(
                    &snapshot,
                    &facts,
                    &opcode.id,
                    &output,
                    response.source.request_version,
                    &prepared,
                    successor_reader_size,
                )?;
                let result = state
                    .arm_continue(prepared, &facts, &mut _invocation)
                    .await?;
                if matches!(&result, OperationDispatchResult::Confirmed { .. }) {
                    if let sdk_response::SdkDisposition::StepRun(opcode) = &response.disposition
                        && let Err(error) = crate::run_trace::finish_step(
                            &state.pool,
                            &identity.run_id,
                            &opcode.id,
                            snapshot.attempt,
                            now_ms,
                        )
                        .await
                    {
                        eprintln!(
                            "inngest-service: run {} step {}: finish confirmed trace: {error}",
                            identity.run_id, opcode.id
                        );
                    }
                    let saved_step_ids = snapshot.actions.keys().cloned().collect::<Vec<_>>();
                    state
                        .finish_completed_sleep_spans(
                            &identity.run_id,
                            &saved_step_ids,
                            now_ms,
                        )
                        .await;
                    let waiting_step = match &response.disposition {
                        sdk_response::SdkDisposition::Sleep(opcode)
                        | sdk_response::SdkDisposition::WaitForEvent(opcode)
                        | sdk_response::SdkDisposition::WaitForSignal(opcode) => Some(&opcode.id),
                        _ => None,
                    };
                    if let Some(step_id) = waiting_step
                        && let Err(error) = crate::run_trace::mark_step_waiting(
                            &state.pool,
                            &identity.run_id,
                            step_id,
                            snapshot.attempt,
                        )
                        .await
                    {
                        eprintln!(
                            "inngest-service: run {} step {}: mark trace waiting: {error}",
                            identity.run_id, step_id
                        );
                    }
                }
                Ok(result)
            })
        })
        .await
        .map_err(OwnedSdkError::Dispatch)
    }
    /// Go handleGeneratorWaitForSignal: whether `signal` is still waited on by
    /// another run or step, so that this wait must fail the run
    /// (state.ErrSignalConflict). Checked before the opcode is handled.
    pub async fn signal_conflict(
        &self,
        run_id: &str,
        step_id: &str,
        signal: &str,
    ) -> Result<bool, OwnedSdkError> {
        let (run_id, step_id, signal) = (run_id.to_owned(), step_id.to_owned(), signal.to_owned());
        self.bounded(move |state| {
            Box::pin(async move {
                crate::pause::signal_conflicts(&state.pool, &run_id, &step_id, &signal)
                    .await
                    .map_err(|_| DispatchError::Store)
            })
        })
        .await
        .map_err(OwnedSdkError::Dispatch)
    }
    /// Go handleGeneratorWaitForEvent: validates the `if` expression (a
    /// policy violation only warns) and interpolates the run's trigger event
    /// into it. Checked before the opcode is handled.
    pub async fn check_wait_expression(
        &self,
        run_id: &str,
        expression: &str,
    ) -> Result<Option<WaitExpressionError>, OwnedSdkError> {
        use crate::expression::{ExpressionError, Policy, validate};
        match validate(expression, Some(&Policy::RESTRICTIVE)) {
            Ok(()) => {}
            Err(error @ ExpressionError::Policy(_)) => eprintln!(
                "inngest-service: run {run_id}: waitForEvent If expression failed validation: {error}"
            ),
            Err(error) => return Ok(Some(WaitExpressionError::Invalid(error.to_string()))),
        }
        let (run_id, expression) = (run_id.to_owned(), expression.to_owned());
        self.bounded(move |state| {
            Box::pin(async move {
                let (facts, _) = state.http_facts(&run_id).await?;
                let events: Vec<Box<serde_json::value::RawValue>> =
                    serde_json::from_str(facts.retained.witness.events())
                        .map_err(|_| DispatchError::Invariant)?;
                let event = events
                    .first()
                    .and_then(|event| crate::pause::trigger_event_map(event.get().as_bytes()))
                    .ok_or(DispatchError::Invariant)?;
                Ok(crate::expression::interpolate(&expression, &event)
                    .err()
                    .map(|error| WaitExpressionError::Interpolate(error.to_string())))
            })
        })
        .await
        .map_err(OwnedSdkError::Dispatch)
    }
    /// Go: executor.Execute on a due KindSleep item (SaveStep(null)) and
    /// ResumePauseTimeout, for a member of a parallel batch. The continuation
    /// only enqueues discovery when nothing else is pending.
    pub async fn continue_held_step(
        &self,
        held: OwnedHeldStep,
    ) -> Result<OperationDispatchResult, OwnedSdkError> {
        self.bounded_http(move |state| {
            Box::pin(async move {
                let OwnedHeldStep {
                    step_id,
                    request_version,
                    authority,
                } = held;
                let (owner, mut invocation) = authority.into_parts();
                if !Arc::ptr_eq(&invocation.closed, &state.policy.closed)
                    || !state
                        .sdk_invocations
                        .get(&owner.item_key())
                        .and_then(std::sync::Weak::upgrade)
                        .is_some_and(|r| Arc::ptr_eq(&r, &invocation._reservation))
                {
                    return Err(DispatchError::Closed);
                }
                let authority = state.http_authority(owner).await?;
                let (facts, running) = state.http_facts(authority.owner.run_id()).await?;
                if !running {
                    return Err(DispatchError::Closed);
                }
                let snapshot = state.sdk_snapshot(&facts, &authority.owner).await?;
                // A parked step.invoke times out with the invoke timeout error
                // (Go handlePauseTimeout -> SetInvokeTimeoutError).
                let invoke =
                    crate::pause::is_invoke(&state.pool, authority.owner.run_id(), &step_id)
                        .await
                        .map_err(|_| DispatchError::Store)?;
                let authority = state.http_authority(authority.owner).await?;
                let raw_data = Some(b"null".as_slice());
                let prepared = if invoke {
                    state
                        .queue
                        .prepare_invoke_timeout_continue(
                            &authority.owner.native,
                            &step_id,
                            request_version,
                        )
                        .await
                } else {
                    state
                        .queue
                        .prepare_continue(
                            &authority.owner.native,
                            native_step_state::continuation::OrdinaryStepRun {
                                id: &step_id,
                                raw_data,
                                negotiated_request_version: request_version,
                                metadata_delta: 0,
                            },
                        )
                        .await
                };
                let prepared = state.preparation(prepared)?.ok_or(DispatchError::Closed)?;
                let successor_reader_size = state.successor_reader_size(&prepared).await?;
                let output = if invoke {
                    native_step_state::continuation::INVOKE_TIMEOUT_OUTPUT
                        .as_bytes()
                        .to_vec()
                } else {
                    native_step_state::prepare_step_run_output(
                        &step_id,
                        raw_data,
                        native_step_state::StepOutputLimits {
                            max_step_output_bytes:
                                native_step_state::continuation::MAX_ORDINARY_OUTPUT_BYTES,
                            loaded_state_bytes: 0,
                            state_limit: None,
                        },
                    )
                    .map_err(|_| DispatchError::Invariant)?
                    .output()
                    .to_vec()
                };
                validate_prospective_replay(
                    &snapshot,
                    &facts,
                    &step_id,
                    &output,
                    request_version,
                    &prepared,
                    successor_reader_size,
                )?;
                let result = state
                    .arm_continue(prepared, &facts, &mut invocation)
                    .await?;
                if matches!(&result, OperationDispatchResult::Confirmed { .. })
                    && let Err(error) = crate::run_trace::finish_held_step(
                        &state.pool,
                        authority.owner.run_id(),
                        &step_id,
                        snapshot.attempt,
                        system_now_ms(),
                    )
                    .await
                {
                    eprintln!(
                        "inngest-service: run {} step {}: finish held trace: {error}",
                        authority.owner.run_id(),
                        step_id
                    );
                }
                Ok(result)
            })
        })
        .await
        .map_err(OwnedSdkError::Dispatch)
    }
    /// Go: queue process retry path (Requeue with attempt+1 at the backoff or
    /// Retry-After time). Requeues the SAME claimed item and releases its lease.
    pub async fn retry_owned_sdk(
        &self,
        authority: OwnedSdkAuthority,
        facts: native_step_state::retry::RetryFacts,
    ) -> Result<OperationDispatchResult, OwnedSdkError> {
        let (owner, mut invocation) = authority.into_parts();
        self.bounded_http(move |state| {
            Box::pin(async move {
                if !Arc::ptr_eq(&invocation.closed, &state.policy.closed)
                    || !state
                        .sdk_invocations
                        .get(&owner.item_key())
                        .and_then(std::sync::Weak::upgrade)
                        .is_some_and(|r| Arc::ptr_eq(&r, &invocation._reservation))
                {
                    return Err(DispatchError::Closed);
                }
                let authority = state.http_authority(owner).await?;
                let (run, running) = state.http_facts(authority.owner.run_id()).await?;
                if !running {
                    return Err(DispatchError::Closed);
                }
                let authority = state.http_authority(authority.owner).await?;
                let prepared = state
                    .queue
                    .prepare_retry(&authority.owner.native, facts)
                    .await;
                let prepared = state.preparation(prepared)?.ok_or(DispatchError::Closed)?;
                state.arm_retry(prepared, &run, &mut invocation).await
            })
        })
        .await
        .map_err(OwnedSdkError::Dispatch)
    }
    // Fence belongs INSIDE the shared mutex lifetime. Original A cancellation
    // remains inspectable; these HTTP units close on cancellation and on
    // connection/store failures before another handle can acquire State.
    // Refusals and invalid item data (Closed, Invariant) belong to their item:
    // its invocation is marked spent and other items keep executing. An armed
    // operation with an unknown native effect is shared-state uncertainty and
    // closes, whatever the unit returns.
    async fn bounded_http<T>(
        &self,
        action: impl for<'a> FnOnce(
            &'a mut State,
        ) -> Pin<
            Box<dyn Future<Output = Result<T, DispatchError>> + Send + 'a>,
        > + Send
        + 'static,
    ) -> Result<T, DispatchError> {
        self.bounded(move |state| {
            Box::pin(async move {
                let mut fence = CancellationFence::new(&state.policy.closed);
                let result = action(state).await;
                if !state.unresolved_arm
                    && !matches!(result, Err(DispatchError::Native | DispatchError::Store))
                {
                    fence.confirm();
                }
                result
            })
        })
        .await
    }
    /// Explicit one-item call, never a claimant loop. Mark-started and renew
    /// run through the existing original-snapshot journal coordinator.
    pub async fn execute_owned_sdk(
        &self,
        owner: &ObservedOwner,
        config: &SdkExecutionConfig,
    ) -> Result<OwnedSdkProposal, OwnedSdkError> {
        match self.execute_owned_sdk_outcome(owner, config).await? {
            OwnedSdkOutcome::Response(proposal) => Ok(*proposal),
            // This entry point only returns SDK responses.
            OwnedSdkOutcome::Held(_)
            | OwnedSdkOutcome::Cancelled(_)
            | OwnedSdkOutcome::LimitExceeded { .. } => Err(OwnedSdkError::Refused),
            // Dropping the authority marks the item spent for this lease.
            OwnedSdkOutcome::Failure(OwnedSdkFailure { failure, .. }) => {
                Err(match failure.class() {
                    sdk_response::FailureClass::Request => OwnedSdkError::Request(failure),
                    _ => OwnedSdkError::Blocked(failure),
                })
            }
        }
    }

    /// Like `execute_owned_sdk`, but a decoded SDK failure keeps the run
    /// authority so the worker can finalize it.
    pub async fn execute_owned_sdk_outcome(
        &self,
        owner: &ObservedOwner,
        config: &SdkExecutionConfig,
    ) -> Result<OwnedSdkOutcome, OwnedSdkError> {
        let owner = owner.clone();
        let started = self
            .bounded_http(move |state| {
                Box::pin(async move {
                    // Expected duplicate is confirmed non-error control flow:
                    // never close the active caller's/proposal's gate.
                    let Some(invocation) = state.reserve_sdk(&owner.item_key())? else {
                        return Ok(None);
                    };
                    let (_, running) = state.http_facts(owner.run_id()).await?;
                    let owner = if running {
                        owner
                    } else {
                        match state.owned_operation(&owner, true).await? {
                            OperationDispatchResult::Confirmed {
                                owner: Some(owner), ..
                            } => owner,
                            _ => return Err(DispatchError::Closed),
                        }
                    };
                    Ok(Some((owner, invocation)))
                })
            })
            .await?;
        let Some((owner, invocation)) = started else {
            return Err(OwnedSdkError::Refused);
        };
        let (permit, cancelled) = self
            .bounded_http(move |state| {
                Box::pin(async move {
                    let permit = state.http_permit(owner).await?;
                    let run_id = permit.authority.owner.run_id();
                    // Go runValidator: timeouts are judged before the call.
                    let cancelled = state.cancellation_requested(run_id).await?
                        || state.timeout_expired(run_id).await?;
                    Ok((permit, cancelled))
                })
            })
            .await?;
        let HttpPermit {
            mut authority,
            facts,
            snapshot,
            started_at_ms,
        } = permit;
        let function_id = &facts.retained.source.identity().function_id;
        let step_limit = self.run_limits.step_limit(function_id).await;
        if step_limit > 0 && snapshot.stack.len() as i64 >= step_limit {
            let message =
                format!("The function run exceeded the step limit of {step_limit} steps.");
            return Ok(OwnedSdkOutcome::LimitExceeded {
                authority: OwnedSdkAuthority {
                    owner: authority.owner,
                    invocation,
                },
                error: "function has too many steps".to_owned(),
                name: "InngestErrFunctionOverflowed",
                message,
            });
        }
        // Go executor.Cancel: a cancelled run makes no further SDK calls.
        if cancelled {
            return Ok(OwnedSdkOutcome::Cancelled(OwnedSdkAuthority {
                owner: authority.owner,
                invocation,
            }));
        }
        if let Some(step_id) = &snapshot.held {
            return Ok(OwnedSdkOutcome::Held(OwnedHeldStep {
                step_id: step_id.clone(),
                request_version: snapshot.rv,
                authority: OwnedSdkAuthority {
                    owner: authority.owner,
                    invocation,
                },
            }));
        }
        // The HTTP phase holds no State: dropping it (shutdown) or a failed
        // call only spends this item's invocation; the lease expires.
        let source = &facts.retained.source;
        let request_id = dispatch_request_id(
            authority.sampled_server_ms,
            &snapshot.job_id,
            snapshot.generation,
        )?;
        let client = SdkHttpClient::new(config.address_policy);
        let end = Instant::now() + HTTP_BUDGET;
        let budget = CallBudget::new(end, CONNECT_BUDGET).map_err(OwnedSdkError::Transport)?;
        // The transport itself bounds DNS, construction, connect, send and body
        // and drops its reqwest request/socket when this structured future drops.
        // Native fresh-store profile has no shard identifier; preserve its
        // absence in Go's job::shard QueueRef encoding. use_api remains false.
        use base64::Engine;
        let queue_item_id = base64::engine::general_purpose::STANDARD
            .encode(format!("{}::", authority.owner.native.item_id()));
        let http = async {
            if snapshot.rv == -1 {
                client
                    .execute_initial(
                        InitialSdkCall {
                            url: &source.function().step_uri,
                            signing_key: &config.signing_key,
                            edge_step_id: &snapshot.edge_step,
                            request: InitialRequest {
                                account_id: &source.identity().account_id,
                                function_id: &source.identity().function_id,
                                run_id: &source.identity().run_id,
                                environment: GO_HTTP_DRIVER_ENV,
                                step_id: &source.function().step_id,
                                attempt: snapshot.attempt,
                                max_attempts: snapshot.max_attempts,
                                queue_item_id: &queue_item_id,
                                job_id: Some(&snapshot.job_id),
                                request_id: Some(&request_id),
                                generation_id: Some(snapshot.generation),
                                event_json: &snapshot.events[0],
                                later_events_json: &snapshot.events[1..],
                            },
                        },
                        budget,
                        std::future::pending(),
                    )
                    .await
            } else {
                client
                    .execute_replay(
                        ReplaySdkCall {
                            url: &source.function().step_uri,
                            signing_key: &config.signing_key,
                            edge_step_id: &snapshot.edge_step,
                            request: ReplayRequest {
                                account_id: &source.identity().account_id,
                                function_id: &source.identity().function_id,
                                run_id: &source.identity().run_id,
                                environment: GO_HTTP_DRIVER_ENV,
                                step_id: &source.function().step_id,
                                max_attempts: snapshot.max_attempts,
                                queue_item_id: &queue_item_id,
                                job_id: Some(&snapshot.job_id),
                                request_id: Some(&request_id),
                                generation_id: Some(snapshot.generation),
                                events_json: &snapshot.events,
                                steps_json: &snapshot.actions,
                                stack: &snapshot.stack,
                                stack_index: snapshot.stack_index,
                                attempt: snapshot.attempt,
                                request_version: snapshot.rv,
                                disable_immediate_execution: snapshot.die,
                                state_size: snapshot.state_size,
                                defers: &BTreeMap::new(),
                            },
                        },
                        budget,
                        std::future::pending(),
                    )
                    .await
            }
        };
        tokio::pin!(http);
        type Renewal = Pin<Box<dyn Future<Output = Result<HttpAuthority, DispatchError>> + Send>>;
        let mut renewal: Option<Renewal> = None;
        let mut response = None;
        let mut next_renewal = Instant::now() + RENEW_INTERVAL;
        loop {
            if response.is_some() && renewal.is_none() {
                break;
            }
            tokio::select! {
                biased;
                _ = tokio::time::sleep_until(authority.cutoff.min(end)) => return Err(OwnedSdkError::AuthorityLost),
                _ = async {
                    while !authority.closed.load(Ordering::SeqCst) {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                } => return Err(OwnedSdkError::AuthorityLost),
                result = async { renewal.as_mut().expect("guarded renewal").await }, if renewal.is_some() => {
                    // No old tuple survives uncertain renewal. Even if the HTTP
                    // response arrived first, await this exact operation's SQL
                    // confirmation and fresh authorization before handoff.
                    authority = result?;
                    renewal = None;
                    next_renewal = Instant::now() + RENEW_INTERVAL;
                }
                // A failed call still waits for an in-flight renewal, so
                // that its journaled operation is never dropped mid-unit.
                result = &mut http, if response.is_none() => {
                    response = Some(result);
                }
                _ = tokio::time::sleep_until(next_renewal), if response.is_none() && renewal.is_none() => {
                    let dispatcher = self.clone();
                    let current = authority.owner.clone();
                    renewal = Some(Box::pin(async move {
                        dispatcher.bounded_http(move |state| Box::pin(async move {
                            let owner = match state.owned_operation(&current, false).await? {
                                OperationDispatchResult::Confirmed { owner: Some(owner), .. } => owner,
                                _ => return Err(DispatchError::Closed),
                            };
                            state.http_authority(owner).await
                        })).await
                    }));
                }
            }
        }
        let response = response
            .expect("completed HTTP")
            .map_err(OwnedSdkError::Transport)?;
        // Stop new renewals first, then fresh SQL/native authorization with the
        // latest confirmed tuple. No response is handed off through a closed gate.
        let current = authority.owner.clone();
        let cancelled;
        (authority, cancelled) = self
            .bounded_http(move |state| {
                Box::pin(async move {
                    let authority = state.http_authority(current).await?;
                    let cancelled = state
                        .cancellation_requested(authority.owner.run_id())
                        .await?;
                    Ok((authority, cancelled))
                })
            })
            .await?;
        if authority.closed.load(Ordering::SeqCst) || Instant::now() >= authority.cutoff {
            return Err(OwnedSdkError::AuthorityLost);
        }
        let authority = OwnedSdkAuthority {
            owner: authority.owner,
            invocation,
        };
        // Cancelled while the call was in flight: its result never reaches
        // run state (Go: the step's state write fails once the run is
        // cancelled), the run is finalized as cancelled instead.
        if cancelled {
            return Ok(OwnedSdkOutcome::Cancelled(authority));
        }
        let decoded = sdk_response::decode(response);
        Ok(match decoded {
            Ok(response) => {
                let function_id = facts.retained.source.identity().function_id.as_str();
                if let Some(state_size) = response_state_size(&snapshot, &response.disposition) {
                    let limit = self.run_limits.state_size_limit(function_id).await;
                    if state_size as i128 > limit as i128 {
                        let name = "InngestErrStateOverflowed";
                        let message = format!(
                            "The function run exceeded the state size limit of {limit} bytes."
                        );
                        return Ok(OwnedSdkOutcome::LimitExceeded {
                            authority,
                            error: format!("{name}: {message}"),
                            name,
                            message,
                        });
                    }
                }
                OwnedSdkOutcome::Response(Box::new(OwnedSdkProposal {
                    response,
                    owner: authority.owner,
                    request_id: request_id.clone(),
                    attempt: snapshot.attempt,
                    max_attempts: snapshot.max_attempts,
                    started_at_ms,
                    _invocation: authority.invocation,
                }))
            }
            Err(failure) => OwnedSdkOutcome::Failure(OwnedSdkFailure {
                failure: Box::new(failure),
                authority,
                attempt: snapshot.attempt,
                max_attempts: snapshot.max_attempts,
            }),
        })
    }
}

/// Go checkpoint.stepOutputSize counts only completed step outputs. Keep the
/// same accounting while replacing any previously stored step input bytes.
fn response_state_size(
    snapshot: &SdkSnapshot,
    disposition: &sdk_response::SdkDisposition,
) -> Option<usize> {
    let ops: Vec<&sdk_response::GeneratorOpcode> = match disposition {
        sdk_response::SdkDisposition::StepRun(opcode) => vec![opcode],
        sdk_response::SdkDisposition::Parallel(ops) => ops.iter().collect(),
        _ => return None,
    };
    let mut state_size = snapshot.state_size;
    let mut changed = false;
    for opcode in ops
        .into_iter()
        .filter(|opcode| matches!(opcode.op.as_str(), "Step" | "StepRun"))
    {
        if snapshot.saved_actions.contains(&opcode.id) {
            continue;
        }
        state_size = state_size
            .checked_add(opcode.output().len())?
            .checked_sub(snapshot.input_lengths.get(&opcode.id).copied().unwrap_or(0))?;
        changed = true;
    }
    changed.then_some(state_size)
}

impl State {
    /// Go: the run was cancelled by a matching `cancelOn` event.
    async fn cancellation_requested(&self, run_id: &str) -> Result<bool, DispatchError> {
        crate::pause::cancellation_requested(&self.pool, run_id)
            .await
            .map_err(|_| DispatchError::Store)
    }

    /// Go runValidator.checkStartTimeout / checkFinishTimeout.
    async fn timeout_expired(&self, run_id: &str) -> Result<bool, DispatchError> {
        crate::timeouts::expired_before_call(&self.pool, run_id, crate::pause::now_ms())
            .await
            .map_err(|_| DispatchError::Store)
    }

    fn reserve_sdk(&mut self, item: &str) -> Result<Option<SdkInvocationGuard>, DispatchError> {
        if self.policy.closed() {
            return Err(DispatchError::Closed);
        }
        self.sdk_invocations
            .retain(|_, reservation| reservation.strong_count() != 0);
        // One active invocation per queue ITEM (Go: each item is leased and
        // processed by one worker; items of one run, e.g. parallel steps, run
        // at the same time). Keyed by item so token/epoch rotation cannot
        // obtain a second reservation; a spent item waits for a fresh claim.
        if self.sdk_invocations.contains_key(item) || self.sdk_spent.items().contains(item) {
            return Ok(None);
        }
        let reservation = Arc::new(SdkInvocation);
        self.sdk_invocations
            .insert(item.to_owned(), Arc::downgrade(&reservation));
        Ok(Some(SdkInvocationGuard {
            _reservation: reservation,
            closed: self.policy.closed.clone(),
            item: item.to_owned(),
            spent: self.sdk_spent.clone(),
            reconciled: false,
        }))
    }
    /// Go: handleGeneratorWaitForEvent writes the pause; returns its expiry.
    async fn create_pause(
        &mut self,
        opcode: &sdk_response::GeneratorOpcode,
        facts: &TrustedRunFacts,
        snapshot: &SdkSnapshot,
        wait: sdk_transport::wait_for_event::WaitForEvent,
    ) -> Result<i64, DispatchError> {
        let identity = facts.retained.source.identity();
        let trigger_event = snapshot
            .events
            .first()
            .and_then(|event| std::str::from_utf8(event).ok())
            .ok_or(DispatchError::Invariant)?;
        // Go freezes the trigger event's values into the stored expression.
        // `check_wait_expression` has already refused what cannot be.
        let expression = match &wait.expression {
            Some(text) => Some(
                crate::pause::trigger_event_map(trigger_event.as_bytes())
                    .and_then(|event| crate::expression::interpolate(text, &event).ok())
                    .ok_or(DispatchError::Invariant)?,
            ),
            None => None,
        };
        crate::pause::create(
            &self.pool,
            &crate::pause::NewPause {
                run_id: &identity.run_id,
                step_id: &opcode.id,
                function_id: &identity.function_id,
                account_id: &identity.account_id,
                event_name: Some(&wait.event),
                expression: expression.as_deref(),
                trigger_event,
                expires_at_ms: wait.expires_at_ms,
                opcode: crate::pause::PauseOpcode::WaitForEvent,
                signal_id: None,
            },
        )
        .await
        .map_err(|_| DispatchError::Store)
    }

    /// Go: handleGeneratorWaitForSignal writes the pause; returns its expiry.
    /// A signal that another run still waits for is refused before this
    /// (`Dispatcher::signal_conflict`), so a conflict here is only a race.
    async fn create_signal(
        &mut self,
        opcode: &sdk_response::GeneratorOpcode,
        facts: &TrustedRunFacts,
        snapshot: &SdkSnapshot,
        wait: sdk_transport::wait_for_signal::WaitForSignal,
    ) -> Result<i64, DispatchError> {
        let identity = facts.retained.source.identity();
        let trigger_event = snapshot
            .events
            .first()
            .and_then(|event| std::str::from_utf8(event).ok())
            .ok_or(DispatchError::Invariant)?;
        let written = crate::pause::create_signal(
            &self.pool,
            &crate::pause::NewPause {
                run_id: &identity.run_id,
                step_id: &opcode.id,
                function_id: &identity.function_id,
                account_id: &identity.account_id,
                event_name: None,
                expression: None,
                trigger_event,
                expires_at_ms: wait.expires_at_ms,
                opcode: crate::pause::PauseOpcode::WaitForSignal,
                signal_id: Some(&wait.signal),
            },
            wait.replace_on_conflict,
        )
        .await
        .map_err(|_| DispatchError::Store)?;
        match written {
            crate::pause::SignalWrite::Written(expires_at_ms) => Ok(expires_at_ms),
            crate::pause::SignalWrite::Conflict => Err(DispatchError::Invariant),
        }
    }

    /// Go: handleGeneratorInvokeFunction. Writes the invoke pause (event
    /// `inngest/function.finished`, expression on the correlation ID
    /// `<run>.<step>`) and publishes `inngest/function.invoked` with the
    /// payload and `_inngest` metadata, which schedules the target function.
    /// Returns the pause expiry.
    async fn create_invoke(
        &mut self,
        opcode: &sdk_response::GeneratorOpcode,
        facts: &TrustedRunFacts,
        snapshot: &SdkSnapshot,
    ) -> Result<i64, DispatchError> {
        let invoke = opcode
            .invoke_function(system_now_ms())
            .map_err(|_| DispatchError::Invariant)?;
        let source = &facts.retained.source;
        let identity = source.identity();
        let trigger_event = snapshot
            .events
            .first()
            .and_then(|event| std::str::from_utf8(event).ok())
            .ok_or(DispatchError::Invariant)?;
        // consts.InvokeCorrelationId; Go quotes it with strconv.Quote.
        let correlation_id = format!("{}.{}", identity.run_id, opcode.id);
        let expression = format!(
            "async.data.correlation_id == {}",
            serde_json::to_string(&correlation_id).map_err(|_| DispatchError::Invariant)?
        );
        // Go event.InngestMetadata (NewInvocationEvent). No trace carrier.
        let metadata = serde_json::json!({
            "source_app_id": identity.app_id,
            "source_fn_id": identity.function_id,
            "source_fn_v": source.function().version,
            "fn_id": invoke.function_id,
            "correlation_id": correlation_id,
            "expire": invoke.expires_at_ms,
            "gid": snapshot.group,
            // GeneratorOpcode.UserDefinedName.
            "name": opcode.display_name.as_deref().unwrap_or(&opcode.name),
        });
        let request = crate::intake::InvokeRequest {
            pause: crate::pause::NewPause {
                run_id: &identity.run_id,
                step_id: &opcode.id,
                function_id: &identity.function_id,
                account_id: &identity.account_id,
                event_name: Some(crate::pause::FUNCTION_FINISHED),
                expression: Some(&expression),
                trigger_event,
                expires_at_ms: invoke.expires_at_ms,
                opcode: crate::pause::PauseOpcode::InvokeFunction,
                signal_id: None,
            },
            correlation_id: &correlation_id,
            target: &invoke.function_id,
            payload: &invoke.payload,
            metadata,
        };
        crate::intake::publish_invoke(&self.pool, &request)
            .await
            .map_err(|failed| {
                eprintln!(
                    "inngest-service: run {} step {}: invoke: {}",
                    identity.run_id, opcode.id, failed.message
                );
                DispatchError::Store
            })
    }

    /// Go: HandleGeneratorResponse for a batch: handleGeneratorStepPlanned,
    /// handleGeneratorSleep, handleGeneratorWaitForEvent,
    /// handleGeneratorWaitForSignal and handleGeneratorInvokeFunction each add
    /// one item.
    async fn continue_parallel(
        &mut self,
        ops: &[sdk_response::GeneratorOpcode],
        request_version: i64,
        owner: ObservedOwner,
        invocation: &mut SdkInvocationGuard,
    ) -> Result<OperationDispatchResult, DispatchError> {
        use native_step_state::continuation::{PlanBatch, PlanStep, PlanWake};
        enum PreparedWake {
            Run,
            Sleep(i64),
            WaitForEvent(sdk_transport::wait_for_event::WaitForEvent),
            WaitForSignal(sdk_transport::wait_for_signal::WaitForSignal),
            Invoke,
        }
        let authority = self.http_authority(owner).await?;
        let (facts, running) = self.http_facts(authority.owner.run_id()).await?;
        if !running {
            return Err(DispatchError::Closed);
        }
        let snapshot = self.sdk_snapshot(&facts, &authority.owner).await?;
        let started_at_ms = system_now_ms();
        let mut prepared_wakes = Vec::with_capacity(ops.len());
        for opcode in ops {
            prepared_wakes.push(match opcode.op.as_str() {
                "StepPlanned" => PreparedWake::Run,
                "Sleep" => PreparedWake::Sleep(sleep_wake_ms_at(opcode, started_at_ms)?),
                "WaitForEvent" => PreparedWake::WaitForEvent(
                    opcode
                        .wait_for_event(started_at_ms)
                        .map_err(|_| DispatchError::Invariant)?,
                ),
                "WaitForSignal" => PreparedWake::WaitForSignal(
                    opcode
                        .wait_for_signal(started_at_ms)
                        .map_err(|_| DispatchError::Invariant)?,
                ),
                "InvokeFunction" => PreparedWake::Invoke,
                _ => return Err(DispatchError::Invariant),
            });
        }
        let identity = facts.retained.source.identity();
        let trace_identity = crate::run_trace::RunIdentity {
            run_id: identity.run_id.clone(),
            account_id: identity.account_id.clone(),
            workspace_id: identity.env_id.clone(),
            app_id: identity.app_id.clone(),
            function_id: identity.function_id.clone(),
        };
        for (opcode, wake) in ops.iter().zip(&prepared_wakes) {
            let trace_name = opcode.display_name.as_deref().unwrap_or(&opcode.name);
            let waiting_step = match wake {
                PreparedWake::Sleep(sleep_until_ms) => Some(crate::run_trace::WaitingStep::Sleep {
                    sleep_until_ms: *sleep_until_ms,
                }),
                PreparedWake::WaitForEvent(wait) => {
                    Some(crate::run_trace::WaitingStep::WaitForEvent {
                        event_name: &wait.event,
                        expression: wait.expression.as_deref(),
                        timeout_ms: wait.expires_at_ms,
                    })
                }
                PreparedWake::WaitForSignal(wait) => {
                    Some(crate::run_trace::WaitingStep::WaitForSignal {
                        signal: &wait.signal,
                        timeout_ms: wait.expires_at_ms,
                    })
                }
                PreparedWake::Run | PreparedWake::Invoke => None,
            };
            if let Some(waiting_step) = waiting_step
                && let Err(error) = crate::run_trace::record_waiting_step(
                    &self.pool,
                    &trace_identity,
                    &opcode.id,
                    trace_name,
                    snapshot.attempt,
                    started_at_ms,
                    waiting_step,
                )
                .await
            {
                eprintln!(
                    "inngest-service: run {} step {}: persist trace before continuation: {error}",
                    identity.run_id, opcode.id
                );
                return Err(DispatchError::Trace);
            }
        }
        let mut steps = Vec::with_capacity(ops.len());
        for (opcode, prepared_wake) in ops.iter().zip(prepared_wakes) {
            let wake = match prepared_wake {
                PreparedWake::Run => PlanWake::Run,
                PreparedWake::Sleep(until) => PlanWake::SleepUntil(until),
                PreparedWake::WaitForEvent(wait) => {
                    PlanWake::WaitUntil(self.create_pause(opcode, &facts, &snapshot, wait).await?)
                }
                PreparedWake::WaitForSignal(wait) => {
                    PlanWake::WaitUntil(self.create_signal(opcode, &facts, &snapshot, wait).await?)
                }
                PreparedWake::Invoke => {
                    PlanWake::WaitUntil(self.create_invoke(opcode, &facts, &snapshot).await?)
                }
            };
            steps.push(PlanStep {
                id: &opcode.id,
                wake,
            });
        }
        let authority = self.http_authority(authority.owner).await?;
        let prepared = self
            .queue
            .prepare_plan_continue(
                &authority.owner.native,
                PlanBatch {
                    steps: &steps,
                    parent_outgoing: &snapshot.outgoing,
                    negotiated_request_version: request_version,
                },
            )
            .await;
        let prepared = self.preparation(prepared)?.ok_or(DispatchError::Closed)?;
        for opcode in ops.iter().filter(|opcode| opcode.op == "StepPlanned") {
            let trace_name = opcode.display_name.as_deref().unwrap_or(&opcode.name);
            if let Err(error) = crate::run_trace::record_step_planned(
                &self.pool,
                &trace_identity,
                &opcode.id,
                trace_name,
                started_at_ms,
            )
            .await
            {
                eprintln!(
                    "inngest-service: run {} step {}: persist planned trace before continuation: {error}",
                    identity.run_id, opcode.id
                );
                return Err(DispatchError::Trace);
            }
        }
        let result = self.arm_continue(prepared, &facts, invocation).await?;
        if matches!(&result, OperationDispatchResult::Confirmed { .. }) {
            for opcode in ops.iter().filter(|opcode| {
                matches!(
                    opcode.op.as_str(),
                    "Sleep" | "WaitForEvent" | "WaitForSignal"
                )
            }) {
                if let Err(error) = crate::run_trace::mark_step_waiting(
                    &self.pool,
                    &identity.run_id,
                    &opcode.id,
                    snapshot.attempt,
                )
                .await
                {
                    eprintln!(
                        "inngest-service: run {} step {}: mark trace waiting: {error}",
                        identity.run_id, opcode.id
                    );
                }
            }
        }
        Ok(result)
    }

    pub(super) async fn http_facts(
        &mut self,
        run: &str,
    ) -> Result<(TrustedRunFacts, bool), DispatchError> {
        let bytes = operation::run_bytes(run).ok_or(DispatchError::Invariant)?;
        let (retained, running) = self
            .policy
            .sql(store::retained_http_source(&self.pool, bytes))
            .await?
            .ok_or(DispatchError::Closed)?;
        let facts = self.trusted_from_retained(retained).await?;
        Ok((facts, running))
    }
    pub(super) async fn http_authority(
        &mut self,
        owner: ObservedOwner,
    ) -> Result<HttpAuthority, DispatchError> {
        let scan = self.scan().await?;
        if scan.waiting || scan.recovery.is_some() || scan.rows.iter().any(|row| row.absent) {
            return Err(DispatchError::Closed);
        }
        let (facts, running) = self.http_facts(owner.run_id()).await?;
        if !running {
            return Err(DispatchError::Closed);
        }
        // Anchor BEFORE TIME's round trip; round-trip latency can only shorten
        // authority. Historical operation receipts are never enough to get here.
        let sampled = Instant::now();
        let now = self.queue.server_time_ms().await.map_err(|_| {
            self.policy.close();
            DispatchError::Native
        })?;
        self.schedule_admission(&facts, now)?;
        let remaining = owner
            .state()
            .exp
            .saturating_sub(now)
            .saturating_sub(OWNER_MARGIN_MS);
        if remaining <= 0 {
            return Err(DispatchError::Closed);
        }
        let cutoff = sampled + Duration::from_millis(remaining as u64);
        self.budget_end = self.budget_end.min(cutoff);
        if !self
            .queue
            .authorize_http(&owner.native, &mut self.policy)
            .await
            .map_err(|_| {
                self.policy.close();
                DispatchError::Native
            })?
            || self.policy.closed()
            || Instant::now() >= cutoff
        {
            return Err(DispatchError::Closed);
        }
        Ok(HttpAuthority {
            owner,
            cutoff,
            sampled_server_ms: now,
            closed: self.policy.closed.clone(),
        })
    }

    /// Finish saved Sleep spans once their handler has started. The action map
    /// contains the null placeholder as soon as the timer is scheduled, so an
    /// unclaimed queue item must keep the span waiting. A valid lease proves a
    /// worker claimed the wake and started its handler.
    async fn finish_completed_sleep_spans(
        &mut self,
        run_id: &str,
        saved_step_ids: &[String],
        ended_at_ms: i64,
    ) {
        if saved_step_ids.is_empty() {
            return;
        }
        let unclaimed_sleep_steps = match self.sdk_state.as_mut() {
            Some(connection) => {
                match crate::sdk_api::unclaimed_sleep_steps_in(connection, run_id).await {
                    Ok(steps) => steps,
                    Err(error) => {
                        eprintln!(
                            "inngest-service: run {run_id}: read live sleep items for trace recovery: {error}"
                        );
                        return;
                    }
                }
            }
            None => {
                eprintln!(
                    "inngest-service: run {run_id}: Valkey reader unavailable for sleep trace recovery"
                );
                return;
            }
        };
        let completed_step_ids =
            crate::sdk_api::sleep_spans_ready_to_finish(saved_step_ids, &unclaimed_sleep_steps);
        if completed_step_ids.is_empty() {
            return;
        }
        if let Err(error) = crate::run_trace::finish_saved_sleep_steps(
            &self.pool,
            run_id,
            &completed_step_ids,
            ended_at_ms,
        )
        .await
        {
            eprintln!("inngest-service: run {run_id}: finish completed sleep trace spans: {error}");
        }
    }

    async fn http_permit(&mut self, owner: ObservedOwner) -> Result<HttpPermit, DispatchError> {
        let authority = self.http_authority(owner).await?;
        let (facts, _) = self.http_facts(authority.owner.run_id()).await?;
        let snapshot = self.sdk_snapshot(&facts, &authority.owner).await?;
        let identity = facts.retained.source.identity();
        let trace_identity = crate::run_trace::RunIdentity {
            run_id: identity.run_id.clone(),
            account_id: identity.account_id.clone(),
            workspace_id: identity.env_id.clone(),
            app_id: identity.app_id.clone(),
            function_id: identity.function_id.clone(),
        };
        let started_at_ms = self.time().await?;
        crate::run_trace::start_run(
            &self.pool,
            &trace_identity,
            facts.retained.source.scheduled_at_ms(),
            started_at_ms,
        )
        .await
        .map_err(|_| DispatchError::Trace)?;
        let saved_step_ids = snapshot.actions.keys().cloned().collect::<Vec<_>>();
        crate::run_trace::finish_saved_step_spans(&self.pool, &identity.run_id, &saved_step_ids)
            .await
            .map_err(|_| DispatchError::Trace)?;
        self.finish_completed_sleep_spans(&identity.run_id, &saved_step_ids, started_at_ms)
            .await;
        // All bounded data reads and validation share this mutex. Reauthorize
        // after loading, and reload SQL lifecycle/source under its own snapshot.
        let fresh = self.http_authority(authority.owner).await?;
        if Instant::now() >= fresh.cutoff {
            return Err(DispatchError::Closed);
        }
        Ok(HttpPermit {
            authority: fresh,
            facts,
            snapshot,
            started_at_ms,
        })
    }
    async fn sdk_snapshot(
        &mut self,
        facts: &TrustedRunFacts,
        owner: &ObservedOwner,
    ) -> Result<SdkSnapshot, DispatchError> {
        let mut connection = self.sdk_state.take().ok_or(DispatchError::Closed)?;
        let mut keys = facts.retained.witness.keys().to_vec();
        keys.push("{queue}:queue:item".into());
        let result = tokio::time::timeout(
            Duration::from_secs(1),
            redis::cmd("EVAL_RO")
                .arg(include_str!("sdk_snapshot.lua"))
                .arg(keys.len())
                .arg(&keys)
                .arg(owner.native.item_id())
                .query_async::<Vec<redis::Value>>(&mut connection),
        )
        .await;
        let raw = match result {
            Ok(Ok(raw)) => {
                self.sdk_state = Some(connection);
                raw
            }
            _ => {
                self.policy.close();
                return Err(DispatchError::Native);
            }
        };
        snapshot_from_redis(raw, facts, owner).inspect_err(|_| self.policy.close())
    }

    // Claim re-encodes the actual item with cjson and adds the lease. Measure
    // both generated and captured candidates with the server's own codec;
    // this read-only calculation grants no native or SQL authority.
    async fn successor_reader_size(
        &mut self,
        prepared: &native_step_state::queue::PreparedQueueOperation,
    ) -> Result<usize, DispatchError> {
        let e = prepared.stored().envelope();
        let generated = e
            .semantic
            .prepared_successor
            .as_deref()
            .ok_or(DispatchError::Invariant)?;
        let capture: Value =
            serde_json::from_str(&e.prestate).map_err(|_| DispatchError::Invariant)?;
        let prior = &capture[11]["successor"];
        let prior = if prior == false {
            ""
        } else {
            prior.as_str().ok_or(DispatchError::Invariant)?
        };
        let mut connection = self.sdk_state.take().ok_or(DispatchError::Closed)?;
        let result = tokio::time::timeout(Duration::from_secs(1), redis::cmd("EVAL_RO")
            .arg("local max=0; for _,raw in ipairs(ARGV) do if #raw>0 then local ok,v=pcall(cjson.decode,raw); if not ok or type(v)~='table' then return -1 end; v.leaseID=string.rep('0',26); local ok1,a=pcall(cjson.encode,v); v.pt=4102444800000; local ok2,b=pcall(cjson.encode,v); if not ok1 or not ok2 then return -1 end; max=math.max(max,#a,#b) end end; return max")
            .arg(0).arg(generated).arg(prior).query_async::<i64>(&mut connection)).await;
        match result {
            Ok(Ok(n)) if (1..=262_144).contains(&n) => {
                self.sdk_state = Some(connection);
                Ok(n as usize)
            }
            _ => {
                self.policy.close();
                Err(DispatchError::Invariant)
            }
        }
    }
}

fn snapshot_from_redis(
    raw: Vec<redis::Value>,
    facts: &TrustedRunFacts,
    owner: &ObservedOwner,
) -> Result<SdkSnapshot, DispatchError> {
    use redis::from_redis_value;
    if raw.len() != 7 {
        return Err(DispatchError::Invariant);
    }
    let events_raw: Vec<u8> =
        from_redis_value(raw[0].clone()).map_err(|_| DispatchError::Invariant)?;
    let metadata: BTreeMap<String, String> =
        from_redis_value(raw[1].clone()).map_err(|_| DispatchError::Invariant)?;
    let mut actions: BTreeMap<String, Vec<u8>> =
        from_redis_value(raw[2].clone()).map_err(|_| DispatchError::Invariant)?;
    let inputs: BTreeMap<String, Vec<u8>> =
        from_redis_value(raw[3].clone()).map_err(|_| DispatchError::Invariant)?;
    let stack: Vec<String> =
        from_redis_value(raw[4].clone()).map_err(|_| DispatchError::Invariant)?;
    let item_raw: Vec<u8> =
        from_redis_value(raw[5].clone()).map_err(|_| DispatchError::Invariant)?;
    let pending: Vec<String> =
        from_redis_value(raw[6].clone()).map_err(|_| DispatchError::Invariant)?;
    let invariant = || DispatchError::Invariant;
    // Mirror the snapshot reader's charged bytes, including input and metadata
    // hashes that are not all present in the downstream request body.
    let reader_bytes = metadata
        .iter()
        .map(|(k, v)| k.len() + v.len())
        .chain(actions.iter().map(|(k, v)| k.len() + v.len()))
        .chain(inputs.iter().map(|(k, v)| k.len() + v.len()))
        .chain(stack.iter().map(String::len))
        .chain(pending.iter().map(String::len))
        .try_fold(
            events_raw.len().saturating_add(item_raw.len()),
            usize::checked_add,
        )
        .ok_or_else(invariant)?;
    // Initial source bytes bind the actual retained event, rather than a newly
    // generated event. Full metadata identifier equality includes its key.
    if events_raw != facts.retained.witness.events().as_bytes()
        || metadata.get("id") != facts.retained.witness.metadata().get("id")
        || metadata.get("ctx") != facts.retained.witness.metadata().get("ctx")
        || metadata.get("status").map(String::as_str) != Some("5")
        || metadata.get("runType").map(String::as_str) != Some("")
        || metadata.get("hasAI").map(String::as_str) != Some("false")
        || canonical_i64(metadata.get("sat").ok_or_else(invariant)?)? <= 0
    {
        return Err(invariant());
    }
    let events: Vec<Box<serde_json::value::RawValue>> =
        serde_json::from_slice(&events_raw).map_err(|_| invariant())?;
    // A batched run has one event per batch event; they were bound above.
    if events.is_empty() {
        return Err(invariant());
    }
    let rv = canonical_i64(metadata.get("rv").ok_or_else(invariant)?)?;
    let die = match metadata.get("die").map(String::as_str) {
        Some("true" | "1") => true,
        Some("false" | "0") => false,
        _ => return Err(invariant()),
    };
    let state_size = usize::try_from(canonical_i64(
        metadata.get("state_size").ok_or_else(invariant)?,
    )?)
    .map_err(|_| invariant())?;
    if state_size > MAX_STATE {
        return Err(invariant());
    }
    let mut distinct = HashSet::new();
    if stack
        .iter()
        .any(|id| !distinct.insert(id) || !actions.contains_key(id))
    {
        return Err(invariant());
    }
    if canonical_i64(metadata.get("step_count").ok_or_else(invariant)?)? != stack.len() as i64 {
        return Err(invariant());
    }
    let saved_actions = actions.keys().cloned().collect();
    let input_lengths = inputs
        .iter()
        .map(|(id, value)| (id.clone(), value.len()))
        .collect();
    for (id, input) in inputs {
        actions.entry(id).or_insert_with(|| {
            let mut wrapper = b"{\"input\":".to_vec();
            wrapper.extend(input);
            wrapper.push(b'}');
            wrapper
        });
    }
    if rv < -1 || (rv == -1 && (!stack.is_empty() || !actions.is_empty() || die)) {
        return Err(invariant());
    }
    let item: Value = serde_json::from_slice(&item_raw).map_err(|_| invariant())?;
    let data = &item["data"];
    let source = &facts.retained.source;
    let initial_item: Value =
        serde_json::from_str(facts.retained.witness.queue_item()).map_err(|_| invariant())?;
    if item["id"].as_str() != Some(owner.native.item_id())
        || item["wfID"].as_str() != Some(source.identity().function_id.as_str())
        || item["wsID"].as_str() != Some(source.identity().env_id.as_str())
        || data["identifier"] != initial_item["data"]["identifier"]
        || data["wsID"] != initial_item["data"]["wsID"]
        || item["leaseID"].as_str() != Some(owner.state().lease.as_str())
    {
        return Err(invariant());
    }
    let generation = item["genID"]
        .as_u64()
        .filter(|n| (1..=i32::MAX as u64).contains(n))
        .ok_or_else(invariant)?;
    let attempt = data["atts"]
        .as_u64()
        .and_then(|v| u32::try_from(v).ok())
        .ok_or_else(invariant)?;
    let incoming = data["payload"]["edge"]["incoming"]
        .as_str()
        .ok_or_else(invariant)?;
    // Go: Edge.IncomingGeneratorStep, set on a planned step's item.
    let generator = data["payload"]["edge"]
        .get("gen")
        .and_then(Value::as_str)
        .unwrap_or("");
    let (edge_step, max_attempts) = match (data["kind"].as_str(), incoming) {
        // A requeued start item (Go: executor Execute rewrites the edge to the
        // step on retry) keeps kind "start" with attempt > 0; a StepError retry
        // has already negotiated a request version (rv >= 0).
        (Some("start"), "$trigger") if rv == -1 && attempt == 0 => (
            source.function().step_id.clone(),
            source
                .function()
                .retries
                .checked_add(1)
                .ok_or_else(invariant)?,
        ),
        (Some("start"), step) if attempt > 0 && step == source.function().step_id => (
            source.function().step_id.clone(),
            source
                .function()
                .retries
                .checked_add(1)
                .ok_or_else(invariant)?,
        ),
        // Go: edge-error items replay the saved step error to the SDK.
        (Some("edge" | "edge-error"), step) if step == source.function().step_id && rv >= 0 => {
            let max = data["maxAtts"]
                .as_u64()
                .and_then(|v| u32::try_from(v).ok())
                .filter(|n| *n > 0)
                .ok_or_else(invariant)?;
            (
                if generator.is_empty() {
                    step.to_owned()
                } else {
                    generator.to_owned()
                },
                max,
            )
        }
        _ => return Err(invariant()),
    };
    // executor.go:2193: the pointer is the position AFTER edge.Outgoing.
    // It is derived from the real stored stack, never a caller-supplied index.
    let outgoing = data["payload"]["edge"]["outgoing"]
        .as_str()
        .ok_or_else(invariant)?;
    let stack_index = stack
        .iter()
        .position(|id| id == outgoing)
        .map_or(0, |n| n + 1);
    // While steps are pending the only items are planned steps (edge.gen) and
    // the parked sleep / wait edges (edge.outgoing = their step).
    let held = (!pending.is_empty() && generator.is_empty()).then(|| outgoing.to_owned());
    if held.is_some() && (data["kind"] != "edge" || rv < 2) {
        return Err(invariant());
    }
    // Current item identity comes from the native-authorized owner tuple.
    // The surrounding authorization checks its actual lineage before and after
    // this bounded data read.
    if owner.native.item_id() != owner.state().cur {
        return Err(invariant());
    }
    let job_id = owner.native.item_id().to_owned();
    Ok(SdkSnapshot {
        events: events
            .into_iter()
            .map(|raw| raw.get().as_bytes().to_vec())
            .collect(),
        actions,
        stack,
        stack_index,
        rv,
        die,
        state_size,
        edge_step,
        outgoing: outgoing.to_owned(),
        held,
        group: data["groupID"].as_str().unwrap_or_default().to_owned(),
        attempt,
        max_attempts,
        generation,
        job_id,
        saved_actions,
        reader_bytes,
        item_bytes: item_raw.len(),
        input_lengths,
    })
}

fn validate_prospective_replay(
    snapshot: &SdkSnapshot,
    facts: &TrustedRunFacts,
    id: &str,
    output: &[u8],
    rv: i64,
    prepared: &native_step_state::queue::PreparedQueueOperation,
    successor_reader_size: usize,
) -> Result<(), DispatchError> {
    if !(-1..=i32::MAX as i64).contains(&rv) {
        return Err(DispatchError::Invariant);
    }
    let mut actions = snapshot.actions.clone();
    let mut stack = snapshot.stack.clone();
    if !snapshot.saved_actions.contains(id) {
        actions.insert(id.to_owned(), output.to_vec());
        stack.push(id.to_owned());
    }
    if actions.len() > native_step_state::MAX_STEP_COUNT
        || stack.len() > native_step_state::MAX_STEP_COUNT
    {
        return Err(DispatchError::Invariant);
    }
    let envelope = prepared.stored().envelope();
    let successor = envelope
        .semantic
        .prepared_successor
        .as_ref()
        .ok_or(DispatchError::Invariant)?;
    let successor_item: Value =
        serde_json::from_str(successor).map_err(|_| DispatchError::Invariant)?;
    let successor_id = successor_item["id"]
        .as_str()
        .filter(|s| !s.is_empty() && s.len() <= 13)
        .ok_or(DispatchError::Invariant)?;
    let prestate: Value =
        serde_json::from_str(&envelope.prestate).map_err(|_| DispatchError::Invariant)?;
    let existing = &prestate[11]["successor"];
    let existing_len = if existing == false {
        0
    } else {
        existing.as_str().ok_or(DispatchError::Invariant)?.len()
    };
    let successor_len = successor.len().max(existing_len).max(successor_reader_size);
    if successor_len > 262_144 {
        return Err(DispatchError::Invariant);
    }
    // The actual captured existing item may be preserved. Charge the larger
    // possible successor and bounded metadata numeric growth, replacing the
    // predecessor already included in the read-only snapshot accounting.
    let action_growth = if snapshot.saved_actions.contains(id) {
        0
    } else {
        output.len().saturating_add(id.len().saturating_mul(2))
    };
    if snapshot
        .reader_bytes
        .saturating_sub(snapshot.item_bytes)
        .saturating_add(action_growth)
        .saturating_add(successor_len + 64)
        > MAX_STATE
    {
        return Err(DispatchError::Invariant);
    }
    let source = &facts.retained.source;
    let effective_rv = if snapshot.rv == -1 { rv } else { snapshot.rv };
    if effective_rv < 0 {
        return Err(DispatchError::Invariant);
    }
    let next_die = if snapshot.rv == -1 || (effective_rv >= 2 && snapshot.die) {
        snapshot.die && effective_rv < 2
    } else {
        snapshot.die
    };
    let next_state_size = if snapshot.saved_actions.contains(id) {
        snapshot.state_size
    } else {
        snapshot
            .state_size
            .checked_add(output.len())
            .and_then(|n| n.checked_sub(snapshot.input_lengths.get(id).copied().unwrap_or(0)))
            .ok_or(DispatchError::Invariant)?
    };
    use base64::Engine;
    let queue_item_id =
        base64::engine::general_purpose::STANDARD.encode(format!("{successor_id}::"));
    sdk_transport::sdk_request::replay_request_body(ReplayRequest {
        account_id: &source.identity().account_id,
        function_id: &source.identity().function_id,
        run_id: &source.identity().run_id,
        environment: GO_HTTP_DRIVER_ENV,
        step_id: &source.function().step_id,
        max_attempts: source
            .function()
            .retries
            .checked_add(1)
            .ok_or(DispatchError::Invariant)?,
        queue_item_id: &queue_item_id,
        job_id: Some(successor_id),
        request_id: Some("00000000000000000000000000"),
        generation_id: Some(1),
        events_json: &snapshot.events,
        steps_json: &actions,
        stack: &stack,
        stack_index: stack.len(),
        attempt: 0,
        request_version: effective_rv,
        disable_immediate_execution: next_die,
        state_size: next_state_size,
        defers: &BTreeMap::new(),
    })
    .map_err(|_| DispatchError::Invariant)?;
    Ok(())
}
/// Go: handleGeneratorSleep's wake time.
fn sleep_wake_ms_at(
    opcode: &sdk_response::GeneratorOpcode,
    now_ms: i64,
) -> Result<i64, DispatchError> {
    let duration = opcode
        .sleep_duration(now_ms)
        .map_err(|_| DispatchError::Invariant)?;
    Ok(now_ms.saturating_add(i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)))
}
fn system_now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}
fn canonical_i64(raw: &str) -> Result<i64, DispatchError> {
    let value = raw.parse::<i64>().map_err(|_| DispatchError::Invariant)?;
    if value.to_string() != raw {
        return Err(DispatchError::Invariant);
    }
    Ok(value)
}
fn dispatch_request_id(now: i64, job: &str, generation: u64) -> Result<String, OwnedSdkError> {
    if !(0..(1_i64 << 48)).contains(&now) {
        return Err(OwnedSdkError::StateProfile);
    }
    let digest = Sha256::digest(format!("{job}:{generation}").as_bytes());
    let mut bytes = [0u8; 16];
    bytes[..6].copy_from_slice(&now.to_be_bytes()[2..]);
    bytes[6..].copy_from_slice(&digest[..10]);
    Ok(crate::intake::ulid_string(&bytes))
}

// Ordinary authenticated connection, never a reconnecting ConnectionManager.
// This is a data reader, not an additional native authority API or checker.
pub(super) async fn connect_state_reader(
    config: &ScheduleStoreConfig,
) -> Result<redis::aio::MultiplexedConnection, DispatchError> {
    let info = config
        .connection_info()
        .map_err(|_| DispatchError::Native)?;
    let client = redis::Client::open(info).map_err(|_| DispatchError::Native)?;
    let settings = redis::AsyncConnectionConfig::new()
        .set_response_timeout(Some(Duration::from_secs(1)))
        .set_connection_timeout(Some(Duration::from_secs(2)));
    tokio::time::timeout(
        Duration::from_secs(2),
        client.get_multiplexed_async_connection_with_config(&settings),
    )
    .await
    .map_err(|_| DispatchError::Native)?
    .map_err(|_| DispatchError::Native)
}

#[cfg(test)]
mod response_state_size_tests {
    use super::*;

    fn raw(value: &str) -> Box<serde_json::value::RawValue> {
        serde_json::value::RawValue::from_string(value.to_owned()).unwrap()
    }

    fn opcode(op: &str, id: &str, data: Option<&str>) -> sdk_response::GeneratorOpcode {
        sdk_response::GeneratorOpcode {
            op: op.to_owned(),
            id: id.to_owned(),
            name: String::new(),
            display_name: None,
            data: data.map(raw),
            opts: None,
            error: None,
            raw: raw("{}"),
        }
    }

    fn snapshot() -> SdkSnapshot {
        SdkSnapshot {
            events: vec![],
            actions: BTreeMap::new(),
            stack: vec![],
            stack_index: 0,
            rv: 2,
            die: false,
            state_size: 10,
            edge_step: String::new(),
            outgoing: String::new(),
            held: None,
            group: String::new(),
            attempt: 0,
            max_attempts: 1,
            generation: 1,
            job_id: String::new(),
            saved_actions: HashSet::new(),
            reader_bytes: 0,
            item_bytes: 0,
            input_lengths: BTreeMap::from([(String::from("step"), 3)]),
        }
    }

    #[test]
    fn completed_step_output_replaces_input_bytes_in_state_size() {
        let snapshot = snapshot();
        let opcode = opcode("StepRun", "step", Some("{\"x\":1}"));
        let output_size = opcode.output().len();
        assert_eq!(
            response_state_size(&snapshot, &sdk_response::SdkDisposition::StepRun(opcode)),
            Some(10 + output_size - 3)
        );
    }

    #[test]
    fn only_a_new_completed_step_changes_state_size() {
        let mut snapshot = snapshot();
        snapshot.saved_actions.insert("step".to_owned());
        let output_opcode = opcode("StepRun", "step", Some("1"));
        assert_eq!(
            response_state_size(
                &snapshot,
                &sdk_response::SdkDisposition::StepRun(output_opcode)
            ),
            None
        );

        let planned = opcode("StepPlanned", "next", None);
        assert_eq!(
            response_state_size(
                &snapshot,
                &sdk_response::SdkDisposition::Parallel(vec![planned])
            ),
            None
        );
    }
}
