//! Isolated direct request adapter over native queue items.
//!
//! The scheduled run's retained source supplies its immutable function
//! version, step ID, retry count, and URL. This module does not start a queue
//! consumer or change the service's current worker owner. Terminal outcomes
//! are returned to the caller for the separately owned finalization path.

use crate::executor::{Executor, Handled, Reply, Run};
#[cfg(test)]
use native_step_state::schedule::{VersionedPreparedScheduleV1, VersionedScheduleSource};
use native_step_state::{
    queue_consumer::{Retry, RunError, RunInfo},
    queue_item::{
        Item, KIND_EDGE, KIND_EDGE_ERROR, KIND_PAUSE, KIND_SLEEP, KIND_START, PayloadPauseTimeout,
        QueueItem,
    },
    schedule::{PreparedScheduleV1, ScheduleSource},
};
use redis::aio::ConnectionLike;
use sdk_transport::{
    sdk_http::{AddressPolicy, CallBudget, InitialSdkCall, ReplaySdkCall, SdkHttpClient},
    sdk_request::{InitialRequest, ReplayRequest},
    sdk_response::{self, GeneratorOpcode, ParsedOutput, SdkDisposition, SdkResponseFailure},
};
use sha2::{Digest, Sha256};
use sqlx::{Acquire, Connection, Row, SqlitePool, sqlite::SqliteRow};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::time::Instant;

const HTTP_BUDGET: Duration = Duration::from_secs(2 * 60 * 60);
const CONNECT_BUDGET: Duration = Duration::from_secs(15);
const CONNECT_UNAVAILABLE_RETRY_MS: i64 = 2_000;
const GO_HTTP_DRIVER_ENV: &str = "";
const RUN_INTEGRITY_BLOCK: &str = "direct_queue_integrity_failure";
const CLAIM_CHECK_BUDGET: Duration = Duration::from_millis(250);
const CANCEL_WAKE_POLL: Duration = Duration::from_millis(250);

#[derive(Debug)]
pub enum DirectRunFailure {
    Sdk(SdkResponseFailure),
    Early {
        name: &'static str,
        message: String,
    },
    Standard {
        error: String,
        name: &'static str,
        message: String,
        stack: String,
    },
    Limit {
        error: String,
        name: &'static str,
        message: String,
    },
    ResponseTooLarge,
    Transport(String),
}

enum DirectSdkCallError {
    Transport(sdk_transport::sdk_http::SdkHttpError),
    Connect(crate::connect_api::ConnectDispatchError),
}

impl From<sdk_transport::sdk_http::SdkHttpError> for DirectSdkCallError {
    fn from(error: sdk_transport::sdk_http::SdkHttpError) -> Self {
        Self::Transport(error)
    }
}

/// A completed request's next owner. The queue callback may acknowledge
/// `Continued` and `NoRequest`; it must hand terminal outcomes to its
/// finalizer before acknowledging the queue item.
#[derive(Debug)]
pub enum DirectRunOutcome {
    NoRequest,
    Continued,
    Cancelled,
    Completed {
        run: Run,
        output: ParsedOutput,
        history_result: Option<native_step_state::terminal::TerminalHistoryResultV1>,
    },
    Failed {
        run: Run,
        failure: DirectRunFailure,
    },
}

struct LoadedScheduleSource {
    source: ScheduleSource,
    trace_carrier: String,
}

/// Inactive read-only adapter for retained V2/V4 schedule sources. This is
/// deliberately separate from the active legacy loader and its callers.
#[cfg(test)]
pub(crate) struct VersionedLoadedScheduleSource {
    pub(crate) outbox_id: i64,
    pub(crate) source_bytes: Vec<u8>,
    pub(crate) witness: VersionedPreparedScheduleV1,
    pub(crate) source: VersionedScheduleSource,
    pub(crate) trace_carrier: String,
}

enum ValidatedScheduleSource {
    #[cfg(not(test))]
    Legacy(LoadedScheduleSource),
    #[cfg(test)]
    Legacy(Box<LoadedScheduleSource>),
    #[cfg(test)]
    Versioned(Box<VersionedLoadedScheduleSource>),
}

impl ValidatedScheduleSource {
    fn identity(&self) -> &native_step_state::RunIdentity {
        match self {
            Self::Legacy(loaded) => loaded.source.identity(),
            #[cfg(test)]
            Self::Versioned(loaded) => loaded.source.identity(),
        }
    }

    fn function(&self) -> &native_step_state::schedule::ScheduleFunction {
        match self {
            Self::Legacy(loaded) => loaded.source.function(),
            #[cfg(test)]
            Self::Versioned(loaded) => loaded.source.function(),
        }
    }

    fn scheduled_at_ms(&self) -> i64 {
        match self {
            Self::Legacy(loaded) => loaded.source.scheduled_at_ms(),
            #[cfg(test)]
            Self::Versioned(loaded) => loaded.source.scheduled_at_ms(),
        }
    }

    fn trace_carrier(&self) -> &str {
        match self {
            Self::Legacy(loaded) => &loaded.trace_carrier,
            #[cfg(test)]
            Self::Versioned(loaded) => &loaded.trace_carrier,
        }
    }

    fn history_fact(
        &self,
        identifier: &native_step_state::run_state::Identifier,
        attempt: i64,
        group_id: Option<&str>,
        kind: crate::history_store::HistoryType,
    ) -> Result<crate::history_store::HistoryFact, String> {
        match self {
            Self::Legacy(loaded) => crate::history_store::fact_from_source_item(
                &loaded.source,
                identifier,
                attempt,
                group_id,
                kind,
            ),
            #[cfg(test)]
            Self::Versioned(loaded) => crate::history_store::fact_from_versioned_source_item(
                &loaded.source,
                identifier,
                attempt,
                group_id,
                kind,
            ),
        }
    }

    async fn start_run_trace(
        &self,
        pool: &SqlitePool,
        identity: &crate::run_trace::RunIdentity,
        queued_at_ms: i64,
        started_at_ms: i64,
    ) -> Result<(), sqlx::Error> {
        match self {
            Self::Legacy(loaded) => {
                crate::run_trace::start_run_from_source(
                    pool,
                    identity,
                    &loaded.source,
                    queued_at_ms,
                    started_at_ms,
                )
                .await
            }
            #[cfg(test)]
            Self::Versioned(loaded) => {
                crate::run_trace::start_run_from_versioned_source(
                    pool,
                    identity,
                    &loaded.source,
                    queued_at_ms,
                    started_at_ms,
                )
                .await
            }
        }
    }
}

#[derive(Clone, Copy)]
enum SourceLookup {
    Legacy,
    #[cfg(test)]
    Versioned,
}

#[derive(Clone)]
pub struct DirectRequestAdapter<C> {
    pool: SqlitePool,
    executor: Executor<C>,
    address_policy: AddressPolicy,
    signing_key: Vec<u8>,
    run_limits: crate::run_limits::SharedRunLimitOverrides,
    connect_dispatcher: Option<Arc<dyn crate::connect_api::ConnectDispatcher>>,
    #[cfg(test)]
    cached_generated_proofs: Arc<Vec<crate::compact_terminal_evidence::GeneratedReceiptProofV2>>,
}

impl<C> DirectRequestAdapter<C>
where
    C: ConnectionLike + Clone + Send + Sync,
{
    pub fn new(
        pool: SqlitePool,
        executor: Executor<C>,
        address_policy: AddressPolicy,
        signing_key: &[u8],
    ) -> Self {
        Self {
            pool,
            executor,
            address_policy,
            signing_key: signing_key.to_vec(),
            run_limits: std::sync::Arc::new(crate::run_limits::RunLimitOverrides::default()),
            connect_dispatcher: None,
            #[cfg(test)]
            cached_generated_proofs: Arc::new(Vec::new()),
        }
    }

    pub(crate) fn with_run_limits(
        mut self,
        run_limits: crate::run_limits::SharedRunLimitOverrides,
    ) -> Self {
        self.run_limits = run_limits;
        self
    }

    pub(crate) fn with_connect_dispatcher(
        mut self,
        connect_dispatcher: Arc<dyn crate::connect_api::ConnectDispatcher>,
    ) -> Self {
        self.connect_dispatcher = Some(connect_dispatcher);
        self
    }

    /// Executes one leased native queue item through the local SDK transport
    /// and `Executor`. Dropping this future drops the HTTP request too, which
    /// is how `queue_consumer` fences an item after lease loss.
    pub async fn handle(&self, info: RunInfo, item: Item) -> Result<DirectRunOutcome, RunError> {
        self.handle_with_source_lookup(info, item, SourceLookup::Legacy)
            .await
    }

    #[cfg(test)]
    pub(crate) async fn handle_versioned_for_test(
        &self,
        info: RunInfo,
        item: Item,
    ) -> Result<DirectRunOutcome, RunError> {
        self.handle_with_source_lookup(info, item, SourceLookup::Versioned)
            .await
    }

    #[cfg(test)]
    pub(crate) async fn handle_versioned_with_generated_proofs_for_test(
        &self,
        info: RunInfo,
        item: Item,
        cached_proofs: &[crate::compact_terminal_evidence::GeneratedReceiptProofV2],
    ) -> Result<DirectRunOutcome, RunError> {
        let mut adapter = (*self).clone();
        adapter.cached_generated_proofs = Arc::new(cached_proofs.to_vec());
        adapter.handle_versioned_for_test(info, item).await
    }

    async fn handle_with_source_lookup(
        &self,
        info: RunInfo,
        item: Item,
        source_lookup: SourceLookup,
    ) -> Result<DirectRunOutcome, RunError> {
        match self.handle_claimed(&info, item, source_lookup).await {
            Err(error) if error.retry == Retry::Never => {
                if self.block_current_run(&info).await? {
                    Ok(DirectRunOutcome::NoRequest)
                } else {
                    Err(retry_always(
                        "could not durably record direct queue integrity failure",
                    ))
                }
            }
            result => result,
        }
    }

    async fn handle_claimed(
        &self,
        info: &RunInfo,
        item: Item,
        source_lookup: SourceLookup,
    ) -> Result<DirectRunOutcome, RunError> {
        let Some(queued) = self.current_claim(info).await? else {
            return Ok(DirectRunOutcome::NoRequest);
        };
        if !same_item(&queued.data, &item) {
            return Err(invariant("leased queue item changed during dispatch"));
        }
        if !self.run_is_active(&item).await? {
            return Ok(DirectRunOutcome::NoRequest);
        }
        if item.kind == KIND_PAUSE {
            let loaded = self.load_schedule_source(&item, source_lookup).await?;
            self.handle_pause_timeout(info, &item, loaded.identity())
                .await?;
            return Ok(DirectRunOutcome::NoRequest);
        }
        if !matches!(
            item.kind.as_str(),
            KIND_START | KIND_EDGE | KIND_EDGE_ERROR | KIND_SLEEP
        ) {
            return Err(RunError::new(
                Retry::Always,
                format!("unsupported direct queue item kind: {}", item.kind),
            ));
        }

        let source = self.load_schedule_source(&item, source_lookup).await?;
        let trace_carrier = crate::run_trace::canonicalize_execution_trace_carrier(
            &source.identity().run_id,
            source.trace_carrier(),
        )
        .map_err(|error| {
            invariant(format!(
                "prepared execution trace carrier is invalid: {error}"
            ))
        })?;
        // A cancellation can be durably consumed while this start or edge is
        // still waiting in the native queue. Finish it before invoking user
        // code; the post-response check below still fences cancellations that
        // arrive during an in-flight SDK request.
        if self.direct_cancel_requested(source.identity()).await? {
            return Ok(DirectRunOutcome::Cancelled);
        }
        let step_attempts = source
            .function()
            .retries
            .checked_add(1)
            .ok_or_else(|| invariant("registered retry count overflowed"))?;
        let Some(run) = self
            .executor
            .prepare(
                item.clone(),
                &source.function().step_id,
                i64::from(step_attempts),
            )
            .await?
        else {
            return Ok(DirectRunOutcome::NoRequest);
        };
        #[cfg(test)]
        if let ValidatedScheduleSource::Versioned(loaded) = &source {
            validate_run_events(&run.events, loaded.witness.events())?;
        }

        let generation = u64::try_from(info.generation_id)
            .ok()
            .filter(|value| (1..=i32::MAX as u64).contains(value))
            .ok_or_else(|| invariant("queue generation is invalid"))?;
        let request_id = dispatch_request_id(now_ms(), &info.job_id, generation)?;
        let queue_item_id = base64::Engine::encode(
            &base64::engine::general_purpose::STANDARD,
            format!("{}::", info.job_id),
        );
        let events: Vec<Vec<u8>> = run
            .events
            .iter()
            .map(|event| event.as_bytes().to_vec())
            .collect();
        let configured_attempts =
            u32::try_from(run.item.max_attempts.unwrap_or(i64::from(step_attempts)))
                .ok()
                .filter(|value| *value > 0)
                .ok_or_else(|| invariant("queue max attempts is invalid"))?;
        if configured_attempts != step_attempts {
            return Err(invariant(
                "queue max attempts do not match registered config",
            ));
        }
        let run_identity = source.identity();
        let trace_identity = crate::run_trace::RunIdentity {
            run_id: run_identity.run_id.clone(),
            account_id: run_identity.account_id.clone(),
            workspace_id: run_identity.env_id.clone(),
            app_id: run_identity.app_id.clone(),
            function_id: run_identity.function_id.clone(),
        };
        let request_started_at_ms = now_ms();
        source
            .start_run_trace(
                &self.pool,
                &trace_identity,
                source.scheduled_at_ms(),
                request_started_at_ms,
            )
            .await
            .map_err(|error| retry_always(format!("could not start run trace: {error}")))?;
        if run.item.kind == KIND_START && run.item.attempt == 0 {
            let fact = source
                .history_fact(
                    &run.metadata.identifier,
                    run.item.attempt,
                    Some(&run.item.group_id),
                    crate::history_store::HistoryType::FunctionStarted,
                )
                .map_err(|error| {
                    retry_always(format!("invalid FunctionStarted history facts: {error}"))
                })?;
            crate::history_store::write_history(
                &self.pool,
                &format!("function-started:{}", run_identity.run_id),
                &fact,
            )
            .await
            .map_err(|error| {
                retry_always(format!(
                    "could not persist FunctionStarted history: {error}"
                ))
            })?;
        }
        if let Err(error) =
            crate::run_trace::project_pending_trace_receipts(&self.pool, &trace_identity.run_id)
                .await
        {
            eprintln!(
                "inngest-service: run {}: project pending trace receipts before SDK request: {error}",
                trace_identity.run_id
            );
        }
        let step_limit = self.run_limits.step_limit(&run_identity.function_id).await;
        if let Some(failure) =
            crate::run_limits::step_limit_failure(run.metadata.step_count, step_limit)
        {
            return Ok(DirectRunOutcome::Failed {
                run,
                failure: DirectRunFailure::Limit {
                    error: failure.error,
                    name: failure.name,
                    message: failure.message,
                },
            });
        }
        let saved_steps = self
            .executor
            .state
            .load_steps(&source.identity().function_id, &source.identity().run_id)
            .await
            .map_err(|error| {
                retry_always(format!("could not load saved steps for trace: {error}"))
            })?;
        let saved_step_ids = saved_steps.keys().cloned().collect::<Vec<_>>();
        crate::run_trace::finish_saved_step_spans(
            &self.pool,
            &source.identity().run_id,
            &saved_step_ids,
        )
        .await
        .map_err(|error| retry_always(format!("could not reconcile saved step traces: {error}")))?;
        crate::run_trace::finish_saved_sleep_steps(
            &self.pool,
            &source.identity().run_id,
            if run.item.kind == KIND_SLEEP && !run.edge.outgoing.is_empty() {
                std::slice::from_ref(&run.edge.outgoing)
            } else {
                &[]
            },
            request_started_at_ms,
        )
        .await
        .map_err(|error| {
            retry_always(format!("could not reconcile saved sleep traces: {error}"))
        })?;
        let attempt =
            u32::try_from(run.item.attempt).map_err(|_| invariant("queue attempt is invalid"))?;
        if run.metadata.request_version == -1 {
            let started = crate::timeouts::direct_before_first_call(
                &self.pool,
                &run_identity.run_id,
                &run_identity.function_id,
                &run_identity.account_id,
                &run_identity.env_id,
                request_started_at_ms,
            )
            .await
            .map_err(|error| {
                retry_always(format!("could not check direct run timeout: {error}"))
            })?;
            match started {
                crate::timeouts::DirectStartTimeout::NoTimeout
                | crate::timeouts::DirectStartTimeout::Started => {}
                crate::timeouts::DirectStartTimeout::Expired => {
                    return Ok(DirectRunOutcome::Cancelled);
                }
                crate::timeouts::DirectStartTimeout::Inactive => {
                    return Ok(DirectRunOutcome::NoRequest);
                }
            }
        }
        if self.direct_cancel_requested(source.identity()).await? {
            return Ok(DirectRunOutcome::Cancelled);
        }
        let edge_step_id = if run.edge.generator_step.is_empty() {
            &run.edge.incoming
        } else {
            &run.edge.generator_step
        };
        let is_function_request = run.edge.generator_step.is_empty();
        let client = SdkHttpClient::new(self.address_policy);
        let budget = CallBudget::new(Instant::now() + HTTP_BUDGET, CONNECT_BUDGET)
            .map_err(|error| retry_always(format!("invalid SDK request budget: {error}")))?;
        let Some(lease_id) = info.current_lease_id().await else {
            return Ok(DirectRunOutcome::NoRequest);
        };
        let mut connection = self.executor.queue.connection_clone();
        let registered = crate::checkpoint_api::register_dispatch(
            &mut connection,
            self.executor.queue.keys(),
            &info.job_id,
            info.generation_id,
            &request_id,
            &lease_id,
            &crate::checkpoint_api::CheckpointDispatchIdentity {
                run_id: &run_identity.run_id,
                function_id: &run_identity.function_id,
                account_id: &run_identity.account_id,
                workspace_id: &run_identity.env_id,
                app_id: &run_identity.app_id,
            },
        )
        .await
        .map_err(|error| retry_always(format!("could not register SDK dispatch fence: {error}")))?;
        if !registered {
            return Ok(DirectRunOutcome::NoRequest);
        }
        let mut step_started = source
            .history_fact(
                &run.metadata.identifier,
                run.item.attempt,
                Some(&run.item.group_id),
                crate::history_store::HistoryType::StepStarted,
            )
            .map_err(|error| retry_always(format!("invalid StepStarted history facts: {error}")))?;
        let step_id = run.edge.incoming.clone();
        // Go OnStepStarted uses edge.Incoming for both fields. The display
        // name becomes available from a completed Step opcode, not the queue
        // edge itself.
        step_started.step_name = Some(step_id.clone());
        step_started.step_id = Some(step_id);
        step_started.url = Some(source.function().step_uri.clone());
        crate::history_store::write_history(
            &self.pool,
            &format!("step-started:{}:{}", run_identity.run_id, request_id),
            &step_started,
        )
        .await
        .map_err(|error| retry_always(format!("could not persist StepStarted history: {error}")))?;
        if run.metadata.request_version == -1 && events.is_empty() {
            return Err(invariant("scheduled run has no trigger event"));
        }
        let initial_steps = if run.metadata.request_version == -1
            && run.metadata.state_size > run.metadata.event_size
        {
            self.executor
                .state
                .load_steps(&source.identity().function_id, &source.identity().run_id)
                .await
                .map_err(|error| {
                    retry_always(format!("could not load prepopulated run steps: {error}"))
                })?
        } else {
            std::collections::BTreeMap::new()
        };
        let replay_state = if run.metadata.request_version == -1 {
            None
        } else {
            let steps = self
                .executor
                .state
                .load_steps(&source.identity().function_id, &source.identity().run_id)
                .await
                .map_err(|error| retry_always(format!("could not load run steps: {error}")))?;
            let state_size = usize::try_from(run.metadata.state_size)
                .map_err(|_| invariant("run state size is invalid"))?;
            Some((steps, state_size))
        };
        let defers = self
            .executor
            .state
            .load_defer_entries(&source.identity().function_id, &source.identity().run_id)
            .await
            .map_err(|error| retry_always(format!("could not load run defers: {error}")))?;
        let execution_started_at_ms = now_ms();
        let response_future = async {
            if is_connect_step_uri(&source.function().step_uri) {
                let dispatcher = self
                    .connect_dispatcher
                    .as_ref()
                    .ok_or(sdk_transport::sdk_http::SdkHttpError::RequestFailed)?;
                let app_name = sqlx::query_scalar::<_, String>(
                    "SELECT name FROM apps WHERE id = ? AND archived_at IS NULL",
                )
                .bind(&source.identity().app_id)
                .fetch_optional(&self.pool)
                .await
                .map_err(|_| sdk_transport::sdk_http::SdkHttpError::RequestFailed)?
                .ok_or(sdk_transport::sdk_http::SdkHttpError::RequestFailed)?;
                let request_payload = if run.metadata.request_version == -1 {
                    let first_event = &events[0];
                    sdk_transport::sdk_request::initial_request_body_with_state_and_defers(
                        InitialRequest {
                            account_id: &source.identity().account_id,
                            function_id: &source.identity().function_id,
                            run_id: &source.identity().run_id,
                            environment: GO_HTTP_DRIVER_ENV,
                            step_id: &source.function().step_id,
                            attempt,
                            max_attempts: configured_attempts,
                            queue_item_id: &queue_item_id,
                            job_id: Some(&info.job_id),
                            request_id: Some(&request_id),
                            generation_id: Some(generation),
                            event_json: first_event,
                            later_events_json: &events[1..],
                        },
                        &initial_steps,
                        &run.metadata.stack,
                        usize::try_from(run.metadata.state_size)
                            .map_err(|_| sdk_transport::sdk_http::SdkHttpError::InvalidRequest)?,
                        &defers,
                    )
                } else {
                    let (steps, state_size) = replay_state
                        .as_ref()
                        .expect("replay state was prepared for a replay request");
                    sdk_transport::sdk_request::replay_request_body(ReplayRequest {
                        account_id: &source.identity().account_id,
                        function_id: &source.identity().function_id,
                        run_id: &source.identity().run_id,
                        environment: GO_HTTP_DRIVER_ENV,
                        step_id: &source.function().step_id,
                        max_attempts: configured_attempts,
                        queue_item_id: &queue_item_id,
                        job_id: Some(&info.job_id),
                        request_id: Some(&request_id),
                        generation_id: Some(generation),
                        events_json: &events,
                        steps_json: steps,
                        stack: &run.metadata.stack,
                        stack_index: run.stack_index,
                        attempt,
                        request_version: run.metadata.request_version,
                        disable_immediate_execution: run.metadata.force_step_plan,
                        state_size: *state_size,
                        defers: &defers,
                    })
                }
                .map_err(|_| sdk_transport::sdk_http::SdkHttpError::InvalidRequest)?;
                let parse_uuid = |value: &str| {
                    uuid::Uuid::parse_str(value)
                        .map_err(|_| sdk_transport::sdk_http::SdkHttpError::InvalidRequest)
                };
                dispatcher
                    .dispatch(crate::connect_api::ConnectDispatchRequest {
                        account_id: parse_uuid(&source.identity().account_id)?,
                        env_id: parse_uuid(&source.identity().env_id)?,
                        app_id: parse_uuid(&source.identity().app_id)?,
                        app_name,
                        function_id: parse_uuid(&source.identity().function_id)?,
                        function_slug: source.function().slug.clone(),
                        step_id: (!edge_step_id.is_empty()).then(|| edge_step_id.to_owned()),
                        run_id: source.identity().run_id.clone(),
                        lease_id: lease_id.clone(),
                        job_id: info.job_id.clone(),
                        request_id: request_id.clone(),
                        request_payload,
                        // Go's Connect flush endpoint always unmarshals this
                        // field as a JSON propagation map. An absent context
                        // is therefore an empty object, not an empty byte
                        // string (which Go rejects with HTTP 400).
                        system_trace_ctx: b"{}".to_vec(),
                        user_trace_ctx: trace_carrier.as_bytes().to_vec(),
                        deadline: Instant::now() + HTTP_BUDGET,
                    })
                    .await
                    .map_err(DirectSdkCallError::Connect)
            } else if run.metadata.request_version == -1 {
                let first_event = &events[0];
                if !initial_steps.is_empty() || !run.metadata.stack.is_empty() || !defers.is_empty()
                {
                    let state_size = usize::try_from(run.metadata.state_size)
                        .map_err(|_| sdk_transport::sdk_http::SdkHttpError::InvalidRequest)?;
                    client
                        .execute_replay(
                            ReplaySdkCall {
                                url: &source.function().step_uri,
                                signing_key: &self.signing_key,
                                edge_step_id,
                                request: ReplayRequest {
                                    account_id: &source.identity().account_id,
                                    function_id: &source.identity().function_id,
                                    run_id: &source.identity().run_id,
                                    environment: GO_HTTP_DRIVER_ENV,
                                    step_id: &source.function().step_id,
                                    max_attempts: configured_attempts,
                                    queue_item_id: &queue_item_id,
                                    job_id: Some(&info.job_id),
                                    request_id: Some(&request_id),
                                    generation_id: Some(generation),
                                    events_json: &events,
                                    steps_json: &initial_steps,
                                    stack: &run.metadata.stack,
                                    stack_index: 0,
                                    attempt,
                                    request_version: -1,
                                    disable_immediate_execution: false,
                                    state_size,
                                    defers: &defers,
                                },
                            },
                            budget,
                            std::future::pending::<()>(),
                        )
                        .await
                        .map_err(DirectSdkCallError::Transport)
                } else {
                    client
                        .execute_initial(
                            InitialSdkCall {
                                url: &source.function().step_uri,
                                signing_key: &self.signing_key,
                                edge_step_id,
                                request: InitialRequest {
                                    account_id: &source.identity().account_id,
                                    function_id: &source.identity().function_id,
                                    run_id: &source.identity().run_id,
                                    environment: GO_HTTP_DRIVER_ENV,
                                    step_id: &source.function().step_id,
                                    attempt,
                                    max_attempts: configured_attempts,
                                    queue_item_id: &queue_item_id,
                                    job_id: Some(&info.job_id),
                                    request_id: Some(&request_id),
                                    generation_id: Some(generation),
                                    event_json: first_event,
                                    later_events_json: &events[1..],
                                },
                            },
                            budget,
                            std::future::pending::<()>(),
                        )
                        .await
                        .map_err(DirectSdkCallError::Transport)
                }
            } else {
                let (steps, state_size) = replay_state
                    .as_ref()
                    .expect("replay state was prepared for a replay request");
                client
                    .execute_replay(
                        ReplaySdkCall {
                            url: &source.function().step_uri,
                            signing_key: &self.signing_key,
                            edge_step_id,
                            request: ReplayRequest {
                                account_id: &source.identity().account_id,
                                function_id: &source.identity().function_id,
                                run_id: &source.identity().run_id,
                                environment: GO_HTTP_DRIVER_ENV,
                                step_id: &source.function().step_id,
                                max_attempts: configured_attempts,
                                queue_item_id: &queue_item_id,
                                job_id: Some(&info.job_id),
                                request_id: Some(&request_id),
                                generation_id: Some(generation),
                                events_json: &events,
                                steps_json: steps,
                                stack: &run.metadata.stack,
                                stack_index: run.stack_index,
                                attempt,
                                request_version: run.metadata.request_version,
                                disable_immediate_execution: run.metadata.force_step_plan,
                                state_size: *state_size,
                                defers: &defers,
                            },
                        },
                        budget,
                        std::future::pending::<()>(),
                    )
                    .await
                    .map_err(DirectSdkCallError::Transport)
            }
        };
        let response = tokio::select! {
            biased;
            _ = self.wait_for_direct_cancel(source.identity()) => {
                return Ok(DirectRunOutcome::Cancelled);
            }
            response = response_future => response,
        };
        let response_received_at_ms = now_ms();

        // A terminal owner may have won while the HTTP request was in flight.
        // Do not turn its late response into run-state writes or a retry.
        if self.current_claim_bounded(info).await?.is_none() {
            return Ok(DirectRunOutcome::NoRequest);
        }
        if self.direct_cancel_requested(source.identity()).await? {
            return Ok(DirectRunOutcome::Cancelled);
        }
        if !self.run_is_active(&item).await? {
            return Ok(DirectRunOutcome::NoRequest);
        }

        let response = match response {
            Ok(response) => Ok(response),
            Err(DirectSdkCallError::Connect(
                crate::connect_api::ConnectDispatchError::Unavailable,
            )) => {
                crate::run_trace::mark_run_queued(&self.pool, &trace_identity)
                    .await
                    .map_err(|error| {
                        retry_always(format!(
                            "could not return Connect run to queued status: {error}"
                        ))
                    })?;
                let mut retry = retry_always("no available Connect worker");
                retry.retry_at_ms = Some(now_ms().saturating_add(CONNECT_UNAVAILABLE_RETRY_MS));
                return Err(retry);
            }
            Err(DirectSdkCallError::Connect(error)) => Err(connect_dispatch_http_error(error)),
            Err(DirectSdkCallError::Transport(error)) => Err(error),
        };
        let response = match response {
            Ok(response) => response,
            Err(sdk_transport::sdk_http::SdkHttpError::ResponseTooLarge) => {
                let retryable = run.item.attempt.saturating_add(1) < i64::from(configured_attempts);
                let message = output_too_large_message();
                let error = format!("output_too_large: {message}");
                let output =
                    function_error_trace_output("output_too_large", &message, Some(&error));
                self.record_execution_attempt_trace(
                    &trace_identity,
                    &trace_carrier,
                    &run.item.group_id,
                    attempt,
                    execution_started_at_ms,
                    response_received_at_ms,
                    if retryable {
                        crate::run_trace::ExecutionAttemptStatus::Errored
                    } else {
                        crate::run_trace::ExecutionAttemptStatus::Failed
                    },
                    Some(&output),
                    is_function_request,
                    retryable,
                    None,
                    sdk_transport::sdk_http::MAX_SDK_RESPONSE_BODY_SIZE.saturating_add(1),
                )
                .await;
                if retryable {
                    return Err(RunError::new(Retry::Attempts, output_too_large_message()));
                }
                return Ok(DirectRunOutcome::Failed {
                    run,
                    failure: DirectRunFailure::ResponseTooLarge,
                });
            }
            Err(error) => {
                let message = go_transport_failure_message(error);
                let retryable = run.item.attempt.saturating_add(1) < i64::from(configured_attempts);
                let output = function_error_trace_output("Error", &message, None);
                self.record_execution_attempt_trace(
                    &trace_identity,
                    &trace_carrier,
                    &run.item.group_id,
                    attempt,
                    execution_started_at_ms,
                    response_received_at_ms,
                    if retryable {
                        crate::run_trace::ExecutionAttemptStatus::Errored
                    } else {
                        crate::run_trace::ExecutionAttemptStatus::Failed
                    },
                    Some(&output),
                    is_function_request,
                    retryable,
                    None,
                    0,
                )
                .await;
                return self.transport_failure(run, configured_attempts, message);
            }
        };
        // The direct executor persists StepRun checkpoints and can therefore
        // honor the SDK's DiscoveryRequest yield after those writes commit.
        // Legacy owned-SDK decoding intentionally keeps that opcode outside
        // its admitted response profile.
        let decoded = match sdk_response::decode_direct(response) {
            Ok(decoded) => decoded,
            Err(failure) => {
                let retryable = failure.retryable()
                    && run.item.attempt.saturating_add(1) < i64::from(configured_attempts);
                let (name, message, error, stack) =
                    crate::lifecycle::sdk_failure_error_fields(&failure);
                let output = if stack.is_empty() {
                    function_error_trace_output(&name, &message, Some(&error))
                } else {
                    function_standard_error_trace_output(&name, &message, &error, &stack)
                };
                self.record_execution_attempt_trace(
                    &trace_identity,
                    &trace_carrier,
                    &run.item.group_id,
                    attempt,
                    execution_started_at_ms,
                    response_received_at_ms,
                    if retryable {
                        crate::run_trace::ExecutionAttemptStatus::Errored
                    } else {
                        crate::run_trace::ExecutionAttemptStatus::Failed
                    },
                    Some(&output),
                    is_function_request,
                    retryable,
                    Some(failure.source.status),
                    failure.source.body.len(),
                )
                .await;
                return self.response_failure(run, failure, configured_attempts);
            }
        };
        if self.current_claim_bounded(info).await?.is_none() {
            return Ok(DirectRunOutcome::NoRequest);
        }
        if self.direct_cancel_requested(source.identity()).await? {
            return Ok(DirectRunOutcome::Cancelled);
        }
        if !self.run_is_active(&item).await? {
            return Ok(DirectRunOutcome::NoRequest);
        }
        let sdk_response::DecodedSdkResponse {
            source: response,
            disposition,
            lazy_ops,
        } = decoded;
        let lazy_handling = self
            .executor
            .handle_lazy_ops(
                &run,
                &lazy_ops,
                matches!(&disposition, SdkDisposition::Parallel(ops) if ops.is_empty()),
            )
            .await;
        for failure in &lazy_handling.failures {
            eprintln!(
                "inngest-service: run {}: defer operation was not applied: {}",
                trace_identity.run_id, failure
            );
        }
        for fact in &lazy_handling.facts {
            if let Err(error) =
                crate::run_trace::record_defer_fact(&self.pool, &trace_identity, fact).await
            {
                // Defer state is already durable. A trace projection failure
                // must not replay the accepted SDK response.
                eprintln!(
                    "inngest-service: run {}: could not persist defer trace: {}",
                    trace_identity.run_id, error
                );
            }
        }
        if lazy_handling.fenced {
            return if self.direct_cancel_requested(source.identity()).await? {
                Ok(DirectRunOutcome::Cancelled)
            } else {
                Ok(DirectRunOutcome::NoRequest)
            };
        }
        if !lazy_ops.is_empty()
            && matches!(&disposition, SdkDisposition::Parallel(ops) if ops.is_empty())
        {
            return Ok(DirectRunOutcome::Continued);
        }
        // Go projects OnStepFinished before it validates generator limits or
        // applies generator side effects. Keep this projection ahead of both
        // response limit gates so the accepted SDK response has one history
        // fact even when it fails the next phase.
        record_step_finished_history(
            &self.pool,
            &source,
            &run,
            &response,
            &disposition,
            &request_id,
            response_received_at_ms
                .saturating_sub(execution_started_at_ms)
                .max(0),
        )
        .await;
        if let Some(failure) = response_step_limit_failure(&disposition) {
            let output =
                function_error_trace_output(failure.name, &failure.message, Some(&failure.error));
            self.record_execution_attempt_trace(
                &trace_identity,
                &trace_carrier,
                &run.item.group_id,
                attempt,
                execution_started_at_ms,
                response_received_at_ms,
                crate::run_trace::ExecutionAttemptStatus::Failed,
                Some(&output),
                is_function_request,
                false,
                Some(response.status),
                response.body.len(),
            )
            .await;
            return Ok(DirectRunOutcome::Failed {
                run,
                failure: DirectRunFailure::Limit {
                    error: failure.error,
                    name: failure.name,
                    message: failure.message,
                },
            });
        }
        if let Some(failure) = self.response_limit_failure(&run, &disposition).await? {
            let output =
                function_error_trace_output(failure.name, &failure.message, Some(&failure.error));
            self.record_execution_attempt_trace(
                &trace_identity,
                &trace_carrier,
                &run.item.group_id,
                attempt,
                execution_started_at_ms,
                response_received_at_ms,
                crate::run_trace::ExecutionAttemptStatus::Failed,
                Some(&output),
                is_function_request,
                false,
                Some(response.status),
                response.body.len(),
            )
            .await;
            return Ok(DirectRunOutcome::Failed {
                run,
                failure: DirectRunFailure::Limit {
                    error: failure.error,
                    name: failure.name,
                    message: failure.message,
                },
            });
        }
        if let SdkDisposition::RunComplete(output) = disposition {
            let output_json = output.json();
            let trace_output = function_trace_output("data", &output_json)
                .ok_or_else(|| invariant("parsed SDK output was not valid JSON"))?;
            self.record_execution_attempt_trace(
                &trace_identity,
                &trace_carrier,
                &run.item.group_id,
                attempt,
                execution_started_at_ms,
                response_received_at_ms,
                crate::run_trace::ExecutionAttemptStatus::Completed,
                Some(&trace_output),
                true,
                false,
                Some(response.status),
                response.body.len(),
            )
            .await;
            let history_result = (response.status == 206).then(|| {
                native_step_state::terminal::TerminalHistoryResultV1 {
                    // Go persists no public result output for a RunComplete
                    // opcode in a generator response, while retaining the
                    // exact response body as raw_output.
                    output: String::new(),
                    raw_output: serde_json::Value::String(
                        String::from_utf8_lossy(&response.body).into_owned(),
                    ),
                }
            });
            return Ok(DirectRunOutcome::Completed {
                run,
                output,
                history_result,
            });
        }
        let handled_at_ms = now_ms();
        let gateway_started_at_ms = handled_at_ms;
        let ops = disposition_ops(disposition);
        let response_handling = self
            .executor
            .handle_response_with_gateway_report(
                &run,
                Reply {
                    ops: &ops,
                    request_version: response.request_version,
                    no_retry: response.no_retry,
                    retry_at_ms: response.retry_at_ms,
                },
                &crate::executor::invoke_direct::SqliteInvokePublisher::new(self.pool.clone()),
                &crate::executor::gateway::ReqwestGatewayClient::new(self.address_policy),
                self.wait_for_direct_cancel(source.identity()),
            )
            .await;
        let gateway_finished_at_ms = now_ms();
        for (operation_key, fact) in response_handling.scheduled_history_facts {
            if let Err(error) =
                crate::history_store::write_history(&self.pool, &operation_key, &fact).await
            {
                // Queue enqueue is already durable. Match Go's auxiliary
                // history callback: log the projection failure, but never
                // replay the accepted SDK response to retry this row.
                eprintln!(
                    "inngest-service: run {}: could not persist StepScheduled history: {error}",
                    trace_identity.run_id
                );
            }
        }
        let accepted_op_indices = response_handling.accepted_op_indices;
        let accepted_ops = accepted_op_indices
            .iter()
            .filter_map(|index| ops.get(*index))
            .collect::<Vec<_>>();
        let gateway_failures = response_handling.gateway_failures;
        let handled = match response_handling.result {
            Err(error)
                if error.message == crate::executor::gateway::DIRECT_GATEWAY_REQUEST_CANCELLED =>
            {
                if let Err(trace_error) = record_response_trace(
                    &self.pool,
                    &trace_identity,
                    &run.item.group_id,
                    &accepted_ops,
                    attempt,
                    request_started_at_ms,
                    handled_at_ms,
                    configured_attempts,
                    false,
                )
                .await
                {
                    eprintln!(
                        "inngest-service: run {}: persist accepted sibling traces before cancellation: {}",
                        trace_identity.run_id, trace_error.message
                    );
                }
                if let Some(trace_error) = self
                    .record_gateway_success_traces(
                        &trace_identity,
                        &run,
                        &accepted_ops,
                        attempt,
                        gateway_started_at_ms,
                        gateway_finished_at_ms,
                    )
                    .await
                {
                    eprintln!(
                        "inngest-service: run {}: persist accepted Gateway trace before cancellation: {trace_error}",
                        trace_identity.run_id
                    );
                }
                self.record_gateway_failure_traces(
                    &trace_identity,
                    &run.item.group_id,
                    &ops,
                    &gateway_failures,
                    attempt,
                )
                .await;
                return Ok(DirectRunOutcome::Cancelled);
            }
            Err(error) if error.message == crate::executor::STEP_ERROR_RETRY_REASON => {
                if let Err(trace_error) = record_response_trace(
                    &self.pool,
                    &trace_identity,
                    &run.item.group_id,
                    &accepted_ops,
                    attempt,
                    request_started_at_ms,
                    handled_at_ms,
                    configured_attempts,
                    true,
                )
                .await
                {
                    eprintln!(
                        "inngest-service: run {}: persist accepted sibling traces during StepError retry: {}",
                        trace_identity.run_id, trace_error.message
                    );
                }
                if let Some(trace_error) = self
                    .record_gateway_success_traces(
                        &trace_identity,
                        &run,
                        &accepted_ops,
                        attempt,
                        gateway_started_at_ms,
                        gateway_finished_at_ms,
                    )
                    .await
                {
                    eprintln!(
                        "inngest-service: run {}: persist accepted direct Gateway trace: {trace_error}",
                        trace_identity.run_id
                    );
                }
                self.record_gateway_failure_traces(
                    &trace_identity,
                    &run.item.group_id,
                    &ops,
                    &gateway_failures,
                    attempt,
                )
                .await;
                for opcode in ops.iter().filter(|opcode| {
                    opcode.op == "StepError"
                        && opcode.step_error_action(attempt, configured_attempts)
                            == Some(sdk_response::StepErrorAction::RetryCurrent)
                }) {
                    let output = opcode.output();
                    let retrying = error.retry != Retry::Never;
                    let effective_op = if retrying { "StepError" } else { "StepFailed" };
                    match std::str::from_utf8(&output) {
                        Ok(output) => {
                            if let Err(trace_error) =
                                crate::run_trace::enqueue_step_error_trace_receipt(
                                    &self.pool,
                                    &trace_identity,
                                    Some(&run.item.group_id),
                                    &opcode.id,
                                    opcode.display_name.as_deref().unwrap_or(&opcode.name),
                                    effective_op,
                                    attempt,
                                    request_started_at_ms,
                                    handled_at_ms,
                                    if retrying {
                                        crate::run_trace::StepErrorStatus::Errored
                                    } else {
                                        crate::run_trace::StepErrorStatus::Failed
                                    },
                                    output,
                                )
                                .await
                            {
                                eprintln!(
                                    "inngest-service: run {} step {}: persist retry trace: {trace_error}",
                                    trace_identity.run_id, opcode.id
                                );
                            }
                        }
                        Err(_) => {
                            eprintln!(
                                "inngest-service: run {} step {}: retry error output is not UTF-8",
                                trace_identity.run_id, opcode.id
                            );
                        }
                    }
                }
                self.record_execution_attempt_trace(
                    &trace_identity,
                    &trace_carrier,
                    &run.item.group_id,
                    attempt,
                    execution_started_at_ms,
                    handled_at_ms,
                    crate::run_trace::ExecutionAttemptStatus::Completed,
                    None,
                    false,
                    false,
                    Some(response.status),
                    response.body.len(),
                )
                .await;
                if error.retry == Retry::Never {
                    return Ok(DirectRunOutcome::Failed {
                        run,
                        failure: DirectRunFailure::Early {
                            name: "Error",
                            message: error.message,
                        },
                    });
                }
                return Err(error);
            }
            Err(error) => {
                let retryable = error.retry != Retry::Never;
                if let Err(trace_error) = record_response_trace(
                    &self.pool,
                    &trace_identity,
                    &run.item.group_id,
                    &accepted_ops,
                    attempt,
                    request_started_at_ms,
                    handled_at_ms,
                    configured_attempts,
                    false,
                )
                .await
                {
                    eprintln!(
                        "inngest-service: run {}: persist accepted sibling traces: {}",
                        trace_identity.run_id, trace_error.message
                    );
                }
                if let Some(trace_error) = self
                    .record_gateway_success_traces(
                        &trace_identity,
                        &run,
                        &accepted_ops,
                        attempt,
                        gateway_started_at_ms,
                        gateway_finished_at_ms,
                    )
                    .await
                {
                    eprintln!(
                        "inngest-service: run {}: persist accepted direct Gateway trace: {trace_error}",
                        trace_identity.run_id
                    );
                }
                self.record_gateway_failure_traces(
                    &trace_identity,
                    &run.item.group_id,
                    &ops,
                    &gateway_failures,
                    attempt,
                )
                .await;
                self.record_execution_attempt_trace(
                    &trace_identity,
                    &trace_carrier,
                    &run.item.group_id,
                    attempt,
                    execution_started_at_ms,
                    handled_at_ms.max(gateway_finished_at_ms),
                    if retryable {
                        crate::run_trace::ExecutionAttemptStatus::Errored
                    } else {
                        crate::run_trace::ExecutionAttemptStatus::Failed
                    },
                    None,
                    false,
                    retryable,
                    Some(response.status),
                    response.body.len(),
                )
                .await;
                return Err(error);
            }
            Ok(handled) => handled,
        };
        let trace_updates = match &handled {
            Handled::Continued => match record_response_trace(
                &self.pool,
                &trace_identity,
                &run.item.group_id,
                &accepted_ops,
                attempt,
                request_started_at_ms,
                handled_at_ms,
                configured_attempts,
                false,
            )
            .await
            {
                Ok(updates) => {
                    if let Some(gateway_trace_error) = self
                        .record_gateway_success_traces(
                            &trace_identity,
                            &run,
                            &accepted_ops,
                            attempt,
                            gateway_started_at_ms,
                            gateway_finished_at_ms,
                        )
                        .await
                    {
                        eprintln!(
                            "inngest-service: run {}: persist accepted direct Gateway trace: {gateway_trace_error}",
                            trace_identity.run_id
                        );
                    }
                    updates
                }
                Err(error) => {
                    // Executor effects are already durable. A projector
                    // failure leaves its exact receipt for the next request or
                    // terminal path. If receipt insertion itself failed, the
                    // saved SDK output cannot reconstruct its name and timing;
                    // never replay user code just to retry trace insertion.
                    eprintln!(
                        "inngest-service: run {}: persist accepted direct response trace: {}",
                        trace_identity.run_id, error.message
                    );
                    Vec::new()
                }
            },
            Handled::Failed { .. } | Handled::FailedStandard { .. } => Vec::new(),
        };
        let attempt_output = match &handled {
            Handled::Continued => None,
            Handled::Failed { name, message } => {
                Some(function_error_trace_output(name, message, None))
            }
            Handled::FailedStandard {
                error,
                name,
                message,
                stack,
            } => Some(function_standard_error_trace_output(
                name, message, error, stack,
            )),
        };
        self.record_execution_attempt_trace(
            &trace_identity,
            &trace_carrier,
            &run.item.group_id,
            attempt,
            execution_started_at_ms,
            handled_at_ms,
            if matches!(&handled, Handled::Continued) {
                crate::run_trace::ExecutionAttemptStatus::Completed
            } else {
                crate::run_trace::ExecutionAttemptStatus::Failed
            },
            attempt_output.as_deref(),
            is_function_request && attempt_output.is_some(),
            false,
            Some(response.status),
            response.body.len(),
        )
        .await;
        if matches!(&handled, Handled::Continued) {
            for update in trace_updates {
                let TraceAfter::Waiting(step_id) = update;
                let result = crate::run_trace::mark_step_waiting(
                    &self.pool,
                    &trace_identity.run_id,
                    &step_id,
                    attempt,
                )
                .await;
                if let Err(error) = result {
                    eprintln!(
                        "inngest-service: run {} step {}: finish confirmed direct trace: {error}",
                        trace_identity.run_id, step_id
                    );
                }
            }
        }
        match handled {
            Handled::Continued => Ok(DirectRunOutcome::Continued),
            Handled::Failed { name, message } => Ok(DirectRunOutcome::Failed {
                run,
                failure: DirectRunFailure::Early { name, message },
            }),
            Handled::FailedStandard {
                error,
                name,
                message,
                stack,
            } => Ok(DirectRunOutcome::Failed {
                run,
                failure: DirectRunFailure::Standard {
                    error,
                    name,
                    message,
                    stack,
                },
            }),
        }
    }

    async fn handle_pause_timeout(
        &self,
        info: &RunInfo,
        item: &Item,
        identity: &native_step_state::RunIdentity,
    ) -> Result<(), RunError> {
        let payload = item
            .payload
            .as_ref()
            .ok_or_else(|| invariant("pause timeout item has no payload"))?;
        let timeout: PayloadPauseTimeout = serde_json::from_str(payload.get())
            .map_err(|_| invariant("pause timeout payload is invalid"))?;
        let pause = timeout.pause;
        if timeout.pause_id != pause.id
            || pause.identifier.run_id != identity.run_id
            || pause.identifier.function_id != identity.function_id
            || pause.identifier.account_id != identity.account_id
            || pause.workspace_id != identity.env_id
            || pause.identifier.run_id != item.identifier.run_id
            || pause.identifier.function_id != item.identifier.function_id
            || pause.identifier.account_id != item.identifier.account_id
            || pause.workspace_id != item.env_id
        {
            return Err(invariant(
                "pause timeout does not match retained run source",
            ));
        }
        if !matches!(
            pause.opcode.as_deref(),
            Some("WaitForEvent" | "WaitForSignal" | "InvokeFunction")
        ) {
            return Err(retry_always(
                "pause timeout opcode is handled by another direct owner",
            ));
        }
        let stored = self
            .executor
            .pauses
            .by_id(&pause.id)
            .await
            .map_err(|_| retry_always("could not read persisted pause"))?;
        let Some(stored) = stored else {
            // The event/resume path may have won the race with this timeout.
            return Ok(());
        };
        if stored != pause
            || stored.identifier.run_id != item.identifier.run_id
            || stored.identifier.function_id != item.identifier.function_id
            || stored.identifier.account_id != item.identifier.account_id
            || stored.workspace_id != item.env_id
        {
            return Err(invariant("stored pause does not match timeout queue item"));
        }
        if self.current_claim(info).await?.is_none() {
            return Ok(());
        }
        if pause.opcode.as_deref() == Some("InvokeFunction") {
            let timeout_won = self
                .executor
                .handle_pause_timeout_retaining_invoke(item)
                .await?;
            if !timeout_won {
                // A function.finished receipt saved a different response
                // first; its event delivery owns the invoke trace transition.
                return Ok(());
            }
            let saved = self
                .executor
                .state
                .load_steps(&pause.identifier.function_id, &pause.identifier.run_id)
                .await
                .map_err(|error| {
                    retry_always(format!("could not verify timed-out invoke output: {error}"))
                })?;
            let timeout_output = native_step_state::continuation::INVOKE_TIMEOUT_OUTPUT.as_bytes();
            if saved.get(&pause.data_key).map(Vec::as_slice) != Some(timeout_output) {
                return Ok(());
            }
            let correlation_id = pause
                .invoke_correlation_id
                .as_deref()
                .ok_or_else(|| invariant("invoke timeout pause has no correlation ID"))?;
            let output = std::str::from_utf8(timeout_output)
                .map_err(|_| invariant("invoke timeout output is not valid UTF-8"))?;
            let ended_at_ms = now_ms();
            let mut connection = self
                .pool
                .acquire()
                .await
                .map_err(|error| retry_always(error.to_string()))?;
            let mut transaction = connection
                .begin_with("BEGIN IMMEDIATE")
                .await
                .map_err(|error| retry_always(error.to_string()))?;
            crate::run_trace::finish_invoke_step_in(
                &mut transaction,
                &pause.identifier.run_id,
                &pause.data_key,
                correlation_id,
                ended_at_ms,
                None,
                None,
                true,
                true,
                output,
            )
            .await
            .map_err(|error| retry_always(error.to_string()))?;
            transaction
                .commit()
                .await
                .map_err(|error| retry_always(error.to_string()))?;
            match self.executor.pauses.delete(&pause).await {
                Ok(()) | Err(native_step_state::pause_store::PauseStoreError::NotInBuffer) => {}
                Err(error) => return Err(retry_always(error.to_string())),
            }
            return Ok(());
        }
        self.executor.handle_pause_timeout(item).await?;
        if matches!(
            pause.opcode.as_deref(),
            Some("WaitForEvent" | "WaitForSignal")
        ) {
            let saved = self
                .executor
                .state
                .load_steps(&pause.identifier.function_id, &pause.identifier.run_id)
                .await
                .map_err(|error| {
                    retry_always(format!("could not verify timed-out wait output: {error}"))
                })?;
            if saved
                .get(&pause.data_key)
                .is_some_and(|output| output == b"null")
            {
                let ended_at_ms = now_ms();
                let mut connection = self
                    .pool
                    .acquire()
                    .await
                    .map_err(|error| retry_always(error.to_string()))?;
                let mut transaction = connection
                    .begin_with("BEGIN IMMEDIATE")
                    .await
                    .map_err(|error| retry_always(error.to_string()))?;
                crate::run_trace::finish_timed_out_wait_in(
                    &mut transaction,
                    &pause.identifier.run_id,
                    &pause.data_key,
                    pause.opcode.as_deref().unwrap_or_default(),
                    ended_at_ms,
                )
                .await
                .map_err(|error| retry_always(error.to_string()))?;
                transaction
                    .commit()
                    .await
                    .map_err(|error| retry_always(error.to_string()))?;
            }
        }
        Ok(())
    }

    async fn current_claim(&self, info: &RunInfo) -> Result<Option<QueueItem>, RunError> {
        for _ in 0..2 {
            let Some(before) = info.current_lease_id().await else {
                return Ok(None);
            };
            let item = match self.executor.queue.load(&info.job_id).await {
                Ok(item) => item,
                Err(native_step_state::queue_store::QueueError::ItemNotFound) => {
                    return Ok(None);
                }
                Err(_) => return Err(retry_always("could not verify native queue lease")),
            };
            let after = info.current_lease_id().await;
            if Some(before) != after {
                // A renewal overlapped the queue snapshot. Retry instead of
                // mistaking the old/new token gap for lease loss.
                continue;
            }
            if item.id != info.job_id
                || item.generation_id != info.generation_id
                || item.lease_id != after
                || !item.is_leased(now_ms())
            {
                return Ok(None);
            }
            return Ok(Some(item));
        }
        Err(retry_always(
            "native queue lease changed during verification",
        ))
    }

    async fn current_claim_bounded(&self, info: &RunInfo) -> Result<Option<QueueItem>, RunError> {
        tokio::time::timeout(CLAIM_CHECK_BUDGET, self.current_claim(info))
            .await
            .map_err(|_| retry_always("native queue lease check timed out"))?
    }

    async fn run_is_active(&self, item: &Item) -> Result<bool, RunError> {
        let run_id = crate::run_status::ulid_bytes(&item.identifier.run_id)
            .ok_or_else(|| invariant("queue item has an invalid run id"))?;
        let schedule_key = format!("schedule:{}", item.identifier.run_id);
        let row = sqlx::query(
            "SELECT n.status, n.blocked_reason,
                    EXISTS(SELECT 1 FROM function_runs f
                           WHERE f.run_id = n.run_id AND f.function_id = n.function_id
                             AND f.workspace_id = ?) AS run_workspace_matches,
                    EXISTS(SELECT 1 FROM native_outbox o
                           WHERE o.kind = 'schedule_run' AND o.dedupe_key = ?
                             AND o.account_id = ? AND o.workspace_id = ?)
                        AS source_tenant_matches
             FROM native_run_status n
             WHERE n.run_id = ? AND n.function_id = ?",
        )
        .bind(&item.env_id)
        .bind(&schedule_key)
        .bind(&item.identifier.account_id)
        .bind(&item.env_id)
        .bind(run_id.as_slice())
        .bind(&item.identifier.function_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(|_| retry_always("could not verify native run status"))?
        .ok_or_else(|| invariant("queue item has no native run status"))?;
        let status: String = row
            .try_get("status")
            .map_err(|_| retry_always("could not read native run status"))?;
        let blocked: Option<String> = row
            .try_get("blocked_reason")
            .map_err(|_| retry_always("could not read native run block"))?;
        if blocked.is_some() || !matches!(status.as_str(), "queued" | "running") {
            return Ok(false);
        }
        let run_workspace_matches: i64 = row
            .try_get("run_workspace_matches")
            .map_err(|_| retry_always("could not read run workspace binding"))?;
        let source_tenant_matches: i64 = row
            .try_get("source_tenant_matches")
            .map_err(|_| retry_always("could not read run tenant binding"))?;
        if run_workspace_matches != 1 || source_tenant_matches != 1 {
            return Err(invariant("native run tenant binding is invalid"));
        }
        Ok(true)
    }

    async fn response_limit_failure(
        &self,
        run: &Run,
        disposition: &SdkDisposition,
    ) -> Result<Option<crate::run_limits::RunLimitFailure>, RunError> {
        let ops: Vec<&GeneratorOpcode> = match disposition {
            SdkDisposition::StepRun(opcode) => vec![opcode],
            SdkDisposition::Parallel(ops) => ops.iter().collect(),
            _ => return Ok(None),
        };
        let ops = ops
            .into_iter()
            .filter(|opcode| matches!(opcode.op.as_str(), "Step" | "StepRun"))
            .collect::<Vec<_>>();
        if ops.is_empty() {
            return Ok(None);
        }

        let function_id = &run.metadata.identifier.function_id;
        let run_id = &run.metadata.identifier.run_id;
        let saved_outputs = self
            .executor
            .state
            .load_step_outputs(function_id, run_id)
            .await
            .map_err(|error| retry_always(format!("could not load saved step outputs: {error}")))?;
        let inputs = self
            .executor
            .state
            .load_step_inputs(function_id, run_id)
            .await
            .map_err(|error| retry_always(format!("could not load step inputs: {error}")))?;
        let state_size = usize::try_from(run.metadata.state_size)
            .map_err(|_| invariant("run state size is invalid"))?;
        let updates = ops
            .into_iter()
            .map(|opcode| (opcode.id.as_str(), opcode.output().len()))
            .collect::<Vec<_>>();
        let Some(state_size) = projected_state_size(state_size, &saved_outputs, &inputs, &updates)?
        else {
            return Ok(None);
        };

        let limit = self.run_limits.state_size_limit(function_id).await;
        Ok(crate::run_limits::state_size_limit_failure(
            state_size, limit,
        ))
    }

    async fn direct_cancel_requested(
        &self,
        identity: &native_step_state::RunIdentity,
    ) -> Result<bool, RunError> {
        let run_id = crate::run_status::ulid_bytes(&identity.run_id)
            .ok_or_else(|| invariant("cancelled run has an invalid ID"))?;
        sqlx::query_scalar(
            "SELECT EXISTS(
                SELECT 1
                FROM native_pauses p
                JOIN native_run_owners ro ON ro.run_id = p.run_id AND ro.owner = 'direct'
                JOIN native_outbox o ON o.id = ro.outbox_id
                JOIN native_run_status n ON n.run_id = ? AND n.function_id = p.function_id
                JOIN function_runs f ON f.run_id = n.run_id AND f.function_id = n.function_id
                WHERE p.run_id = ? AND p.function_id = ? AND p.account_id = ?
                  AND p.cancel = 1 AND p.state = 'consumed'
                  AND n.status IN ('queued', 'running')
                  AND f.workspace_id = ?
                  AND o.kind = 'schedule_run' AND o.dedupe_key = ?
                  AND o.account_id = ? AND o.workspace_id = ?
            )",
        )
        .bind(run_id.as_slice())
        .bind(&identity.run_id)
        .bind(&identity.function_id)
        .bind(&identity.account_id)
        .bind(&identity.env_id)
        .bind(format!("schedule:{}", identity.run_id))
        .bind(&identity.account_id)
        .bind(&identity.env_id)
        .fetch_one(&self.pool)
        .await
        .map_err(|_| retry_always("could not check direct run cancellation"))
    }

    /// Waits on the durable per-run marker while an SDK request is in flight.
    /// The SQL pause remains the authority; the marker only wakes this poll.
    /// Errors are retried because abandoning an accepted HTTP request would
    /// make a transient Valkey read failure replay user code.
    async fn wait_for_direct_cancel(&self, identity: &native_step_state::RunIdentity) {
        let run_id = identity.run_id.clone();
        let mut logged_read_error = false;
        loop {
            match self.executor.queue.cancel_wake_requested(&run_id).await {
                Ok(true) => match self.direct_cancel_requested(identity).await {
                    Ok(true) => return,
                    Ok(false) => {}
                    Err(error) if !logged_read_error => {
                        eprintln!(
                            "inngest-service: run {run_id}: cancellation marker verification failed: {}",
                            error.message
                        );
                        logged_read_error = true;
                    }
                    Err(_) => {}
                },
                Ok(false) => {}
                Err(error) if !logged_read_error => {
                    eprintln!(
                        "inngest-service: run {run_id}: cancellation marker read failed: {error}"
                    );
                    logged_read_error = true;
                }
                Err(_) => {}
            }
            tokio::time::sleep(CANCEL_WAKE_POLL).await;
        }
    }

    async fn block_current_run(&self, info: &RunInfo) -> Result<bool, RunError> {
        // Avoid taking SQLite's global writer lock when the callback has
        // already lost its Redis claim.
        let Some(queued) = self.current_claim_bounded(info).await? else {
            return Ok(false);
        };
        let item = queued.data.clone();
        let Some(run_id) = crate::run_status::ulid_bytes(&item.identifier.run_id) else {
            return Ok(false);
        };
        let schedule_key = format!("schedule:{}", item.identifier.run_id);
        let mut connection = self
            .pool
            .acquire()
            .await
            .map_err(|_| retry_always("could not open run integrity transaction"))?;
        let mut transaction = connection
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(|_| retry_always("could not begin run integrity transaction"))?;
        let latest = match self.current_claim_bounded(info).await {
            Ok(latest) => latest,
            Err(error) => {
                transaction
                    .rollback()
                    .await
                    .map_err(|_| retry_always("could not finish run integrity transaction"))?;
                return Err(error);
            }
        };
        let Some(latest) = latest else {
            transaction
                .rollback()
                .await
                .map_err(|_| retry_always("could not finish run integrity transaction"))?;
            return Ok(false);
        };
        if latest.id != queued.id
            || latest.generation_id != queued.generation_id
            || !same_item(&latest.data, &item)
        {
            transaction
                .rollback()
                .await
                .map_err(|_| retry_always("could not finish run integrity transaction"))?;
            return Ok(false);
        }
        let changed = sqlx::query(
            "UPDATE native_run_status
             SET blocked_reason = ?, updated_at = CURRENT_TIMESTAMP
             WHERE run_id = ? AND function_id = ? AND status IN ('queued', 'running')
               AND blocked_reason IS NULL
               AND EXISTS(SELECT 1 FROM function_runs f
                          WHERE f.run_id = native_run_status.run_id
                            AND f.function_id = native_run_status.function_id
                            AND f.workspace_id = ?)
               AND EXISTS(SELECT 1 FROM native_outbox o
                          WHERE o.kind = 'schedule_run' AND o.dedupe_key = ?
                            AND o.account_id = ? AND o.workspace_id = ?)",
        )
        .bind(RUN_INTEGRITY_BLOCK)
        .bind(run_id.as_slice())
        .bind(&item.identifier.function_id)
        .bind(&item.env_id)
        .bind(&schedule_key)
        .bind(&item.identifier.account_id)
        .bind(&item.env_id)
        .execute(&mut *transaction)
        .await
        .map_err(|_| retry_always("could not persist run integrity block"))?
        .rows_affected();
        if changed != 1 {
            transaction
                .rollback()
                .await
                .map_err(|_| retry_always("could not finish run integrity transaction"))?;
            return Ok(false);
        }
        transaction
            .commit()
            .await
            .map_err(|_| retry_always("could not commit run integrity block"))?;
        Ok(true)
    }

    async fn load_source(&self, item: &Item) -> Result<LoadedScheduleSource, RunError> {
        let row = retained_schedule_row(&self.pool, &item.identifier.run_id).await?;
        let outbox_id = row
            .try_get::<i64, _>("id")
            .map_err(|_| invariant("schedule source id is invalid"))?;
        let account_id = row
            .try_get::<String, _>("account_id")
            .map_err(|_| invariant("schedule source account is invalid"))?;
        let workspace_id = row
            .try_get::<String, _>("workspace_id")
            .map_err(|_| invariant("schedule source workspace is invalid"))?;
        let payload = row
            .try_get::<String, _>("payload")
            .map_err(|_| invariant("schedule source payload is invalid"))?;
        let source = ScheduleSource::from_bytes(payload.as_bytes())
            .map_err(|_| invariant("retained schedule source is invalid"))?;
        let canonical = source
            .to_bytes()
            .map_err(|_| invariant("retained schedule source is invalid"))?;
        let identity = source.identity();
        if canonical.as_slice() != payload.as_bytes()
            || identity.run_id != item.identifier.run_id
            || identity.function_id != item.identifier.function_id
            || identity.account_id != item.identifier.account_id
            || identity.env_id != item.identifier.env_id
            || identity.app_id != item.identifier.app_id
            || item.identifier.original_run_id.as_deref() != source.original_run_id()
            || i64::from(source.function().version) != item.identifier.function_version
            || item.env_id != identity.env_id
            || account_id != identity.account_id
            || workspace_id != identity.env_id
            || !source.function().is_admissible_direct()
        {
            return Err(invariant(
                "queue item does not match retained function config",
            ));
        }
        let prepared_payload = row
            .try_get::<Option<String>, _>("prepared_payload")
            .map_err(|_| invariant("schedule witness is invalid"))?
            .ok_or_else(|| invariant("schedule witness is missing"))?;
        let prepared_sha256 = row
            .try_get::<Option<String>, _>("prepared_sha256")
            .map_err(|_| invariant("schedule witness hash is invalid"))?
            .ok_or_else(|| invariant("schedule witness hash is missing"))?;
        let witness = PreparedScheduleV1::from_bytes(prepared_payload.as_bytes(), &prepared_sha256)
            .map_err(|_| invariant("schedule witness is invalid"))?;
        let source_sha256 = format!("{:x}", Sha256::digest(&canonical));
        if witness.source_digest() != source_sha256 {
            return Err(invariant("schedule witness does not bind retained source"));
        }
        let queue_item: serde_json::Value = serde_json::from_str(witness.queue_item())
            .map_err(|_| invariant("schedule witness queue item is invalid"))?;
        let trace_carrier = queue_item
            .pointer("/data/metadata/user-otel-ctx")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| invariant("schedule witness has no execution trace carrier"))?
            .to_owned();
        let trace_carrier = execution_trace_carrier_for_item(item, &trace_carrier)?;
        if source.is_internal() {
            self.verify_internal_source(&source, &payload, outbox_id)
                .await?;
        }
        Ok(LoadedScheduleSource {
            source,
            trace_carrier,
        })
    }

    #[cfg(not(test))]
    async fn load_schedule_source(
        &self,
        item: &Item,
        lookup: SourceLookup,
    ) -> Result<ValidatedScheduleSource, RunError> {
        match lookup {
            SourceLookup::Legacy => self
                .load_source(item)
                .await
                .map(ValidatedScheduleSource::Legacy),
        }
    }

    #[cfg(test)]
    async fn load_schedule_source(
        &self,
        item: &Item,
        lookup: SourceLookup,
    ) -> Result<ValidatedScheduleSource, RunError> {
        match lookup {
            SourceLookup::Legacy => self
                .load_source(item)
                .await
                .map(|loaded| ValidatedScheduleSource::Legacy(Box::new(loaded))),
            #[cfg(test)]
            SourceLookup::Versioned => lookup_source_versioned_with_generated_proofs_for_test(
                &self.pool,
                item,
                &self.cached_generated_proofs,
            )
            .await
            .map(|loaded| ValidatedScheduleSource::Versioned(Box::new(loaded))),
        }
    }

    async fn verify_internal_source(
        &self,
        source: &native_step_state::schedule::ScheduleSource,
        payload: &str,
        outbox_id: i64,
    ) -> Result<(), RunError> {
        let mut connection = self
            .pool
            .acquire()
            .await
            .map_err(|_| retry_always("could not open internal schedule source"))?;
        let mut transaction = connection
            .begin()
            .await
            .map_err(|_| retry_always("could not begin internal schedule source check"))?;
        let result =
            crate::internal_source::load_source(&mut transaction, source, payload, outbox_id).await;
        transaction
            .rollback()
            .await
            .map_err(|_| retry_always("could not finish internal schedule source check"))?;
        match result {
            Ok(_) => Ok(()),
            Err(crate::operation_store::StoreError::Sqlite(_)) => {
                Err(retry_always("could not check internal schedule source"))
            }
            Err(_) => Err(invariant("internal schedule source failed validation")),
        }
    }

    fn response_failure(
        &self,
        run: Run,
        failure: SdkResponseFailure,
        max_attempts: u32,
    ) -> Result<DirectRunOutcome, RunError> {
        let can_retry =
            failure.retryable() && run.item.attempt.saturating_add(1) < i64::from(max_attempts);
        if can_retry {
            let mut error = RunError::new(
                Retry::Attempts,
                format!("SDK response: {:?}", failure.error),
            );
            error.retry_at_ms = failure.source.retry_at_ms;
            return Err(error);
        }
        Ok(DirectRunOutcome::Failed {
            run,
            failure: DirectRunFailure::Sdk(failure),
        })
    }

    async fn record_gateway_failure_traces(
        &self,
        identity: &crate::run_trace::RunIdentity,
        group_id: &str,
        ops: &[GeneratorOpcode],
        failures: &[crate::executor::GatewayOperationFailure],
        attempt: u32,
    ) {
        for failure in failures {
            let Some(opcode) = ops.get(failure.op_index) else {
                eprintln!(
                    "inngest-service: run {}: gateway failure trace index was out of range",
                    identity.run_id
                );
                continue;
            };
            let (name, prefix) = if opcode.op == "AIGateway" {
                ("AIGatewayError", "Error making AI request")
            } else {
                ("GatewayError", "Error making gateway request")
            };
            let output = match crate::executor::gateway::gateway_error_output(
                name,
                &format!("{prefix}: {}", failure.message),
                None,
            ) {
                Ok(output) => match std::str::from_utf8(&output) {
                    Ok(output) => output.to_owned(),
                    Err(_) => {
                        eprintln!(
                            "inngest-service: run {} step {}: gateway trace output is not UTF-8",
                            identity.run_id, opcode.id
                        );
                        continue;
                    }
                },
                Err(_) => {
                    eprintln!(
                        "inngest-service: run {} step {}: could not format gateway trace output",
                        identity.run_id, opcode.id
                    );
                    continue;
                }
            };
            if let Err(error) = crate::run_trace::enqueue_step_error_trace_receipt(
                &self.pool,
                identity,
                Some(group_id),
                &opcode.id,
                opcode.display_name.as_deref().unwrap_or(&opcode.name),
                &opcode.op,
                attempt,
                failure.started_at_ms,
                failure.finished_at_ms,
                crate::run_trace::StepErrorStatus::Errored,
                &output,
            )
            .await
            {
                eprintln!(
                    "inngest-service: run {} step {}: persist retry gateway trace: {error}",
                    identity.run_id, opcode.id
                );
            }
        }
    }

    async fn record_gateway_success_traces(
        &self,
        identity: &crate::run_trace::RunIdentity,
        run: &Run,
        ops: &[&GeneratorOpcode],
        attempt: u32,
        started_at_ms: i64,
        ended_at_ms: i64,
    ) -> Option<String> {
        let gateway_ops: Vec<_> = ops
            .iter()
            .filter(|opcode| matches!(opcode.op.as_str(), "Gateway" | "AIGateway"))
            .collect();
        if gateway_ops.is_empty() {
            return None;
        }
        let ids: Vec<_> = gateway_ops.iter().map(|opcode| opcode.id.clone()).collect();
        let outputs = match self
            .executor
            .state
            .load_steps_with_ids(&identity.function_id, &identity.run_id, &ids)
            .await
        {
            Ok(outputs) => outputs,
            Err(error) => return Some(format!("could not load accepted Gateway outputs: {error}")),
        };

        let mut first_error = None;
        for opcode in gateway_ops {
            let Some(output) = outputs.get(&opcode.id) else {
                first_error.get_or_insert_with(|| {
                    format!("accepted Gateway output is missing for step {}", opcode.id)
                });
                continue;
            };
            let output = match std::str::from_utf8(output) {
                Ok(output) => output,
                Err(_) => {
                    first_error.get_or_insert_with(|| {
                        format!(
                            "accepted Gateway output is not UTF-8 for step {}",
                            opcode.id
                        )
                    });
                    continue;
                }
            };
            let is_error = serde_json::from_str::<serde_json::Value>(output)
                .ok()
                .and_then(|value| value.get("error").cloned())
                .is_some();
            let result = if is_error {
                crate::run_trace::enqueue_step_error_trace_receipt(
                    &self.pool,
                    identity,
                    Some(&run.item.group_id),
                    &opcode.id,
                    opcode.display_name.as_deref().unwrap_or(&opcode.name),
                    &opcode.op,
                    attempt,
                    started_at_ms,
                    ended_at_ms,
                    crate::run_trace::StepErrorStatus::Failed,
                    output,
                )
                .await
            } else {
                crate::run_trace::enqueue_step_run_trace_receipt(
                    &self.pool,
                    identity,
                    Some(&run.item.group_id),
                    &opcode.id,
                    opcode.display_name.as_deref().unwrap_or(&opcode.name),
                    &opcode.op,
                    attempt,
                    started_at_ms,
                    ended_at_ms,
                    Some(output),
                )
                .await
            };
            if let Err(error) = result {
                first_error.get_or_insert_with(|| {
                    format!(
                        "could not enqueue accepted Gateway trace for step {}: {error}",
                        opcode.id
                    )
                });
            }
        }
        first_error
    }

    #[allow(clippy::too_many_arguments)] // Keeps each accepted HTTP response's exact trace facts together.
    async fn record_execution_attempt_trace(
        &self,
        identity: &crate::run_trace::RunIdentity,
        trace_carrier: &str,
        group_id: &str,
        attempt: u32,
        started_at_ms: i64,
        ended_at_ms: i64,
        status: crate::run_trace::ExecutionAttemptStatus,
        output: Option<&str>,
        is_function_output: bool,
        retryable: bool,
        response_status_code: Option<u16>,
        response_output_size: usize,
    ) {
        if let Err(error) = crate::run_trace::enqueue_execution_attempt_trace_receipt(
            &self.pool,
            identity,
            crate::run_trace::ExecutionAttempt {
                group_id,
                user_otel_ctx: trace_carrier,
                attempt,
                started_at_ms,
                ended_at_ms,
                status,
                output,
                is_function_output,
                retryable,
                response_status_code,
                response_output_size,
            },
        )
        .await
        {
            // Response state may already be durable. Do not retry user code to
            // recover a failed trace receipt insert.
            eprintln!(
                "inngest-service: run {}: persist accepted SDK execution attempt: {error}",
                identity.run_id
            );
        }
        if let Err(error) =
            crate::run_trace::project_pending_trace_receipts(&self.pool, &identity.run_id).await
        {
            eprintln!(
                "inngest-service: run {}: project SDK execution attempt receipts: {error}",
                identity.run_id
            );
        }
    }

    fn transport_failure(
        &self,
        run: Run,
        max_attempts: u32,
        message: String,
    ) -> Result<DirectRunOutcome, RunError> {
        if run.item.attempt.saturating_add(1) < i64::from(max_attempts) {
            return Err(RunError::new(Retry::Attempts, message));
        }
        Ok(DirectRunOutcome::Failed {
            run,
            failure: DirectRunFailure::Transport(message),
        })
    }
}

async fn retained_schedule_row(pool: &SqlitePool, run_id: &str) -> Result<SqliteRow, RunError> {
    let rows = sqlx::query(
        "SELECT o.id, o.account_id, o.workspace_id, o.payload,
                o.prepared_payload, o.prepared_sha256,
                (SELECT count(*) FROM native_outbox candidate
                 WHERE candidate.kind = 'schedule_run'
                   AND CASE WHEN json_valid(candidate.payload) THEN
                       CASE json_extract(candidate.payload, '$.v')
                           WHEN 1 THEN json_extract(candidate.payload, '$.identity.runId')
                           WHEN 2 THEN json_extract(candidate.payload, '$.identity.runId')
                           WHEN 3 THEN json_extract(candidate.payload, '$.schedule.identity.runId') WHEN 4 THEN json_extract(candidate.payload, '$.schedule.identity.runId')
                       END
                       END = ?) AS source_count
         FROM native_run_owners ro
         JOIN native_outbox o ON o.id = ro.outbox_id
         WHERE ro.run_id = ? AND ro.owner = 'direct'
           AND o.kind = 'schedule_run'",
    )
    .bind(run_id)
    .bind(run_id)
    .fetch_all(pool)
    .await
    .map_err(|_| retry_always("could not read retained schedule source"))?;
    if rows.len() != 1 {
        return Err(invariant("run has no unique retained schedule source"));
    }
    if rows[0]
        .try_get::<i64, _>("source_count")
        .map_err(|_| invariant("schedule source count is invalid"))?
        != 1
    {
        return Err(invariant("run has no unique retained schedule source"));
    }
    Ok(rows.into_iter().next().expect("row count checked above"))
}

/// Read a persisted V2/V4 source and its exact stored witness without
/// preparing, rematching, or invoking the SDK. Kept inactive until a caller
/// explicitly adopts the versioned direct path.
#[cfg(test)]
pub(crate) async fn lookup_source_versioned(
    pool: &SqlitePool,
    item: &Item,
) -> Result<VersionedLoadedScheduleSource, RunError> {
    lookup_source_versioned_with_generated_proofs_for_test(pool, item, &[]).await
}

#[cfg(test)]
pub(crate) async fn lookup_source_versioned_with_generated_proofs_for_test(
    pool: &SqlitePool,
    item: &Item,
    cached_proofs: &[crate::compact_terminal_evidence::GeneratedReceiptProofV2],
) -> Result<VersionedLoadedScheduleSource, RunError> {
    let row = retained_schedule_row(pool, &item.identifier.run_id).await?;
    let outbox_id = row
        .try_get::<i64, _>("id")
        .map_err(|_| invariant("schedule source id is invalid"))?;
    let account_id = row
        .try_get::<String, _>("account_id")
        .map_err(|_| invariant("schedule source account is invalid"))?;
    let workspace_id = row
        .try_get::<String, _>("workspace_id")
        .map_err(|_| invariant("schedule source workspace is invalid"))?;
    let payload = row
        .try_get::<String, _>("payload")
        .map_err(|_| invariant("schedule source payload is invalid"))?;
    let source_bytes = payload.as_bytes().to_vec();
    let source = VersionedScheduleSource::from_bytes(&source_bytes)
        .map_err(|_| invariant("retained schedule source is invalid"))?;
    let canonical = source
        .to_bytes()
        .map_err(|_| invariant("retained schedule source is invalid"))?;
    let wire: serde_json::Value = serde_json::from_slice(payload.as_bytes())
        .map_err(|_| invariant("retained schedule source is invalid"))?;
    let version = wire.get("v").and_then(serde_json::Value::as_u64);
    let identity = source.identity();
    if canonical.as_slice() != payload.as_bytes()
        || !matches!(version, Some(2 | 4))
        || identity.run_id != item.identifier.run_id
        || identity.function_id != item.identifier.function_id
        || identity.account_id != item.identifier.account_id
        || identity.env_id != item.identifier.env_id
        || identity.app_id != item.identifier.app_id
        || item.identifier.original_run_id.as_deref() != source.original_run_id()
        || i64::from(source.function().version) != item.identifier.function_version
        || item.identifier.event_id != source.internal_event_id()
        || item.identifier.event_ids != source.internal_event_ids()
        || item.identifier.batch_id.as_deref() != source.batch_id()
        || item.env_id != identity.env_id
        || account_id != identity.account_id
        || workspace_id != identity.env_id
        || !source.function().is_admissible_direct()
    {
        return Err(invariant(
            "queue item does not match retained function config",
        ));
    }

    let prepared_payload = row
        .try_get::<Option<String>, _>("prepared_payload")
        .map_err(|_| invariant("schedule witness is invalid"))?
        .ok_or_else(|| invariant("schedule witness is missing"))?;
    let prepared_sha256 = row
        .try_get::<Option<String>, _>("prepared_sha256")
        .map_err(|_| invariant("schedule witness hash is invalid"))?
        .ok_or_else(|| invariant("schedule witness hash is missing"))?;
    let witness =
        PreparedScheduleV1::from_bytes_versioned(prepared_payload.as_bytes(), &prepared_sha256)
            .map_err(|_| invariant("schedule witness is invalid"))?;
    let source_digest = source
        .source_digest()
        .map_err(|_| invariant("retained schedule source is invalid"))?;
    if witness.source_digest() != source_digest
        || witness.run_id() != identity.run_id
        || !same_versioned_identity(witness.identity(), identity)
    {
        return Err(invariant("schedule witness does not bind retained source"));
    }

    let queue_item: serde_json::Value = serde_json::from_str(witness.queue_item())
        .map_err(|_| invariant("schedule witness queue item is invalid"))?;
    let prepared_carrier = queue_item
        .pointer("/data/metadata/user-otel-ctx")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| invariant("schedule witness has no execution trace carrier"))?;
    let trace_carrier = execution_trace_carrier_for_item(item, prepared_carrier)?;

    let mut connection = pool
        .acquire()
        .await
        .map_err(|_| retry_always("could not open internal schedule source"))?;
    let mut transaction = connection
        .begin()
        .await
        .map_err(|_| retry_always("could not begin internal schedule source check"))?;
    let evidence =
        crate::internal_source::load_source_versioned_nested_with_generated_proofs_for_test(
            &mut transaction,
            &payload,
            outbox_id,
            cached_proofs,
        )
        .await;
    transaction
        .rollback()
        .await
        .map_err(|_| retry_always("could not finish internal schedule source check"))?;
    match evidence {
        Ok(_) => {}
        Err(crate::operation_store::StoreError::Sqlite(_)) => {
            return Err(retry_always("could not check internal schedule source"));
        }
        Err(_) => return Err(invariant("internal schedule source failed validation")),
    }

    Ok(VersionedLoadedScheduleSource {
        outbox_id,
        source_bytes,
        witness,
        source,
        trace_carrier,
    })
}

#[cfg(test)]
fn same_versioned_identity(
    left: &native_step_state::RunIdentity,
    right: &native_step_state::RunIdentity,
) -> bool {
    left.run_id == right.run_id
        && left.function_id == right.function_id
        && left.account_id == right.account_id
        && left.env_id == right.env_id
        && left.app_id == right.app_id
}

#[cfg(test)]
fn validate_run_events(run_events: &[String], witness_events: &str) -> Result<(), RunError> {
    let expected = serde_json::from_str::<Vec<Box<serde_json::value::RawValue>>>(witness_events)
        .map_err(|_| invariant("schedule witness events are invalid"))?
        .into_iter()
        .map(|event| event.get().to_owned())
        .collect::<Vec<_>>();
    if run_events != expected.as_slice() {
        return Err(invariant(
            "run events do not match retained schedule witness order",
        ));
    }
    Ok(())
}

#[derive(Debug)]
enum TraceAfter {
    Waiting(String),
}

async fn record_step_finished_history(
    pool: &SqlitePool,
    source: &ValidatedScheduleSource,
    run: &Run,
    response: &sdk_transport::sdk_http::SdkHttpResponse,
    disposition: &SdkDisposition,
    request_id: &str,
    response_duration_ms: i64,
) {
    let visible_step = history_visible_step(disposition);
    let (kind, output, raw_output) = match disposition {
        SdkDisposition::RunComplete(parsed) => {
            let (output, raw_output) = if response.status == 206 {
                // Go retains the raw 206 body but does not extract a history
                // output for RunComplete because it is a generator response
                // and not a HistoryVisibleStep.
                (
                    String::new(),
                    serde_json::Value::String(String::from_utf8_lossy(&response.body).into_owned()),
                )
            } else {
                parsed_output_for_history(parsed)
            };
            (
                crate::history_store::HistoryType::StepCompleted,
                output,
                raw_output,
            )
        }
        _ => {
            let kind = match visible_step {
                Some(op) if op.op == "StepError" && response.no_retry => {
                    crate::history_store::HistoryType::StepFailed
                }
                Some(op) if op.op == "StepError" => crate::history_store::HistoryType::StepErrored,
                _ => crate::history_store::HistoryType::StepCompleted,
            };
            let output = visible_step
                .map(|op| String::from_utf8_lossy(&op.output()).into_owned())
                .unwrap_or_default();
            let raw_output =
                serde_json::Value::String(String::from_utf8_lossy(&response.body).into_owned());
            (kind, output, raw_output)
        }
    };

    let mut fact = match source.history_fact(
        &run.metadata.identifier,
        run.item.attempt,
        Some(&run.item.group_id),
        kind,
    ) {
        Ok(fact) => fact,
        Err(error) => {
            eprintln!(
                "inngest-service: run {}: could not build StepFinished history: {error}",
                source.identity().run_id
            );
            return;
        }
    };
    fact.step_name = Some(run.edge.generator_step_name.clone());
    fact.step_id = Some(run.edge.incoming.clone());
    fact.url = Some(source.function().step_uri.clone());
    if let Some(op) = visible_step {
        fact.step_name = Some(op.display_name.as_deref().unwrap_or(&op.name).to_owned());
        fact.step_id = Some(op.id.clone());
        if matches!(op.op.as_str(), "Step" | "StepRun" | "StepError")
            && (op.data.is_some() || op.error.is_some())
        {
            fact.step_type = Some(if op.name == "sendEvent" {
                "Send".to_owned()
            } else {
                "Run".to_owned()
            });
        }
    }

    let mut sdk_language = String::new();
    let mut sdk_version = String::new();
    if let Some(sdk) = response.sdk_version.as_deref() {
        let mut parts = sdk.split(':');
        if let (Some(language), Some(version), None) = (parts.next(), parts.next(), parts.next()) {
            sdk_language = language
                .strip_prefix("inngest-")
                .unwrap_or(language)
                .to_owned();
            sdk_version = version.to_owned();
        }
    }
    fact.result = Some(crate::history_store::HistoryResult {
        duration_ms: response_duration_ms,
        error_code: None,
        framework: None,
        // SdkHttpResponse currently retains only content-type and retry headers,
        // not the full response header map that the Go history callback stores.
        response_headers: None,
        output,
        raw_output,
        platform: None,
        sdk_language,
        sdk_version,
        size_bytes: i64::try_from(response.body.len()).unwrap_or(i64::MAX),
        stack: None,
    });

    let operation_key = format!(
        "step-finished:{}:{}",
        run.item.identifier.run_id, request_id
    );
    if let Err(error) = crate::history_store::write_history(pool, &operation_key, &fact).await {
        // Go lifecycle history errors are auxiliary and do not replay an SDK
        // call whose response has already been accepted.
        eprintln!(
            "inngest-service: run {}: could not persist StepFinished history: {error}",
            source.identity().run_id
        );
    }
}

fn history_visible_step(disposition: &SdkDisposition) -> Option<&GeneratorOpcode> {
    match disposition {
        SdkDisposition::StepRun(op) | SdkDisposition::StepError(op) => Some(op),
        SdkDisposition::Parallel(ops) if ops.len() == 1 => ops
            .first()
            .filter(|op| matches!(op.op.as_str(), "Step" | "StepRun" | "StepError")),
        _ => None,
    }
}

fn parsed_output_for_history(output: &ParsedOutput) -> (String, serde_json::Value) {
    match output {
        ParsedOutput::Empty => (String::new(), serde_json::Value::Null),
        ParsedOutput::Text(text) => (text.clone(), serde_json::Value::String(text.clone())),
        ParsedOutput::Object(_) | ParsedOutput::RawJson(_) => {
            let json = output.json();
            let text = String::from_utf8_lossy(&json).into_owned();
            let value = serde_json::from_slice(&json).unwrap_or(serde_json::Value::Null);
            (text, value)
        }
    }
}

fn function_trace_output(key: &str, raw_json: &[u8]) -> Option<String> {
    if !matches!(key, "data" | "error")
        || serde_json::from_slice::<serde_json::Value>(raw_json).is_err()
    {
        return None;
    }
    let raw_json = std::str::from_utf8(raw_json).ok()?;
    Some(format!("{{\"{key}\":{raw_json}}}"))
}

fn function_error_trace_output(name: &str, message: &str, error: Option<&str>) -> String {
    let mut fields = serde_json::Map::new();
    if let Some(error) = error {
        fields.insert(
            "error".to_owned(),
            serde_json::Value::String(error.to_owned()),
        );
    }
    fields.insert(
        "message".to_owned(),
        serde_json::Value::String(message.to_owned()),
    );
    fields.insert(
        "name".to_owned(),
        serde_json::Value::String(name.to_owned()),
    );
    serde_json::json!({"error": fields}).to_string()
}

fn function_standard_error_trace_output(
    name: &str,
    message: &str,
    error: &str,
    stack: &str,
) -> String {
    let mut fields = serde_json::Map::new();
    fields.insert(
        "error".to_owned(),
        serde_json::Value::String(error.to_owned()),
    );
    fields.insert(
        "message".to_owned(),
        serde_json::Value::String(message.to_owned()),
    );
    fields.insert(
        "name".to_owned(),
        serde_json::Value::String(name.to_owned()),
    );
    if !stack.is_empty() {
        fields.insert(
            "stack".to_owned(),
            serde_json::Value::String(stack.to_owned()),
        );
    }
    serde_json::json!({"error": fields}).to_string()
}

#[allow(clippy::too_many_arguments)]
async fn record_response_trace(
    pool: &SqlitePool,
    identity: &crate::run_trace::RunIdentity,
    group_id: &str,
    ops: &[&GeneratorOpcode],
    attempt: u32,
    started_at_ms: i64,
    handled_at_ms: i64,
    max_attempts: u32,
    skip_step_errors: bool,
) -> Result<Vec<TraceAfter>, RunError> {
    let mut after = Vec::new();
    for opcode in ops {
        if skip_step_errors && opcode.op == "StepError" {
            continue;
        }
        match opcode.op.as_str() {
            "StepRun" | "Step" => {
                crate::run_trace::enqueue_step_run_trace_receipt(
                    pool,
                    identity,
                    Some(group_id),
                    &opcode.id,
                    opcode.display_name.as_deref().unwrap_or(&opcode.name),
                    &opcode.op,
                    attempt,
                    started_at_ms,
                    handled_at_ms,
                    opcode.data.as_ref().map(|data| data.get()),
                )
                .await
                .map_err(|error| {
                    retry_always(format!(
                        "could not enqueue accepted direct StepRun trace: {error}"
                    ))
                })?;
            }
            "StepPlanned" => {
                crate::run_trace::record_step_planned(
                    pool,
                    identity,
                    &opcode.id,
                    opcode.display_name.as_deref().unwrap_or(&opcode.name),
                    handled_at_ms,
                )
                .await
                .map_err(|error| {
                    retry_always(format!(
                        "could not record direct StepPlanned trace: {error}"
                    ))
                })?;
            }
            "Sleep" | "WaitForEvent" | "WaitForSignal" => {
                record_wait_trace(pool, identity, opcode, attempt, handled_at_ms).await?;
                after.push(TraceAfter::Waiting(opcode.id.clone()));
            }
            "StepError" | "StepFailed" => {
                let retrying = opcode.op == "StepError"
                    && opcode.step_error_action(attempt, max_attempts)
                        == Some(sdk_response::StepErrorAction::RetryCurrent);
                let output = opcode.output();
                let output = std::str::from_utf8(&output)
                    .map_err(|_| invariant("step error output is not UTF-8"))?;
                let effective_op = if retrying { "StepError" } else { "StepFailed" };
                crate::run_trace::enqueue_step_error_trace_receipt(
                    pool,
                    identity,
                    Some(group_id),
                    &opcode.id,
                    opcode.display_name.as_deref().unwrap_or(&opcode.name),
                    effective_op,
                    attempt,
                    started_at_ms,
                    handled_at_ms,
                    if retrying {
                        crate::run_trace::StepErrorStatus::Errored
                    } else {
                        crate::run_trace::StepErrorStatus::Failed
                    },
                    output,
                )
                .await
                .map_err(|error| {
                    retry_always(format!(
                        "could not enqueue direct step error trace: {error}"
                    ))
                })?;
            }
            "InvokeFunction" | "Gateway" | "AIGateway" | "None" | "DiscoveryRequest" => {}
            _ => return Err(invariant("unsupported opcode for direct trace")),
        }
    }
    Ok(after)
}

async fn record_wait_trace(
    pool: &SqlitePool,
    identity: &crate::run_trace::RunIdentity,
    opcode: &GeneratorOpcode,
    attempt: u32,
    now_ms: i64,
) -> Result<(), RunError> {
    let step_name = opcode.display_name.as_deref().unwrap_or(&opcode.name);
    let write = match opcode.op.as_str() {
        "Sleep" => {
            let duration = opcode
                .sleep_duration(now_ms)
                .map_err(|_| invariant("direct sleep opcode lost its validated duration"))?;
            let millis = i64::try_from(duration.as_millis()).unwrap_or(i64::MAX);
            crate::run_trace::record_waiting_step(
                pool,
                identity,
                &opcode.id,
                step_name,
                attempt,
                now_ms,
                crate::run_trace::WaitingStep::Sleep {
                    sleep_until_ms: now_ms.saturating_add(millis),
                },
            )
            .await
        }
        "WaitForEvent" => {
            let wait = opcode
                .wait_for_event(now_ms)
                .map_err(|_| invariant("direct event wait lost its validated options"))?;
            crate::run_trace::record_waiting_step(
                pool,
                identity,
                &opcode.id,
                step_name,
                attempt,
                now_ms,
                crate::run_trace::WaitingStep::WaitForEvent {
                    event_name: &wait.event,
                    expression: wait.expression.as_deref(),
                    timeout_ms: wait.expires_at_ms,
                },
            )
            .await
        }
        "WaitForSignal" => {
            let wait = opcode
                .wait_for_signal(now_ms)
                .map_err(|_| invariant("direct signal wait lost its validated options"))?;
            crate::run_trace::record_waiting_step(
                pool,
                identity,
                &opcode.id,
                step_name,
                attempt,
                now_ms,
                crate::run_trace::WaitingStep::WaitForSignal {
                    signal: &wait.signal,
                    timeout_ms: wait.expires_at_ms,
                },
            )
            .await
        }
        _ => return Err(invariant("opcode is not a direct waiting step")),
    };
    write.map_err(|error| {
        retry_always(format!(
            "could not record direct waiting-step trace: {error}"
        ))
    })
}

fn disposition_ops(disposition: SdkDisposition) -> Vec<GeneratorOpcode> {
    match disposition {
        SdkDisposition::StepRun(op)
        | SdkDisposition::StepError(op)
        | SdkDisposition::StepFailed(op)
        | SdkDisposition::Sleep(op)
        | SdkDisposition::WaitForEvent(op)
        | SdkDisposition::InvokeFunction(op)
        | SdkDisposition::WaitForSignal(op) => vec![op],
        SdkDisposition::Parallel(ops) => ops,
        SdkDisposition::RunComplete(_) => unreachable!("handled above"),
    }
}

fn disposition_opcode_count(disposition: &SdkDisposition) -> usize {
    match disposition {
        SdkDisposition::Parallel(ops) => ops.len(),
        SdkDisposition::RunComplete(_) => 0,
        SdkDisposition::StepRun(_)
        | SdkDisposition::StepError(_)
        | SdkDisposition::StepFailed(_)
        | SdkDisposition::Sleep(_)
        | SdkDisposition::WaitForEvent(_)
        | SdkDisposition::WaitForSignal(_)
        | SdkDisposition::InvokeFunction(_) => 1,
    }
}

fn response_step_limit_failure(
    disposition: &SdkDisposition,
) -> Option<crate::run_limits::RunLimitFailure> {
    if disposition_opcode_count(disposition) <= crate::executor::MAX_STEPS {
        return None;
    }
    Some(crate::run_limits::RunLimitFailure {
        error: "function has too many steps".to_owned(),
        name: "InngestErrFunctionOverflowed",
        message: format!(
            "The function run exceeded the step limit of {} steps.",
            crate::executor::MAX_STEPS
        ),
    })
}

fn dispatch_request_id(now: i64, job: &str, generation: u64) -> Result<String, RunError> {
    if !(0..(1_i64 << 48)).contains(&now) {
        return Err(invariant("request timestamp is outside ULID range"));
    }
    let digest = Sha256::digest(format!("{job}:{generation}").as_bytes());
    let mut bytes = [0; 16];
    bytes[..6].copy_from_slice(&now.to_be_bytes()[2..]);
    bytes[6..].copy_from_slice(&digest[..10]);
    Ok(crate::intake::ulid_string(&bytes))
}

fn projected_state_size(
    state_size: usize,
    saved_outputs: &BTreeMap<String, Vec<u8>>,
    inputs: &BTreeMap<String, Vec<u8>>,
    updates: &[(&str, usize)],
) -> Result<Option<usize>, RunError> {
    let mut state_size = state_size;
    let mut changed = false;
    for (id, output_size) in updates {
        if saved_outputs.contains_key(*id) {
            continue;
        }
        state_size = state_size
            .checked_add(*output_size)
            .and_then(|size| size.checked_sub(inputs.get(*id).map_or(0, Vec::len)))
            .ok_or_else(|| invariant("run state size accounting overflowed"))?;
        changed = true;
    }
    Ok(changed.then_some(state_size))
}

fn same_item(left: &Item, right: &Item) -> bool {
    matches!(
        (serde_json::to_value(left), serde_json::to_value(right)),
        (Ok(left), Ok(right)) if left == right
    )
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |time| time.as_millis() as i64)
}

fn execution_trace_carrier_for_item(
    item: &Item,
    prepared_carrier: &str,
) -> Result<String, RunError> {
    let prepared_trace_id = trace_carrier_trace_id(prepared_carrier)?;
    match (item.kind.as_str(), item.metadata.get("user-otel-ctx")) {
        (KIND_START, Some(serde_json::Value::String(carrier))) if carrier == prepared_carrier => {
            Ok(carrier.clone())
        }
        (KIND_START, _) => Err(invariant(
            "start queue trace carrier differs from prepared schedule witness",
        )),
        (_, Some(serde_json::Value::String(carrier)))
            if trace_carrier_trace_id(carrier)? == prepared_trace_id =>
        {
            Ok(carrier.clone())
        }
        (_, Some(serde_json::Value::String(_))) => Err(invariant(
            "queue item trace carrier differs from prepared schedule trace",
        )),
        (_, Some(_)) => Err(invariant("queue item trace carrier is invalid")),
        (_, None) => Ok(crate::run_trace::fallback_execution_trace_carrier(
            &item.identifier.run_id,
            &item.group_id,
        )),
    }
}

fn trace_carrier_trace_id(carrier: &str) -> Result<String, RunError> {
    let value: serde_json::Value = serde_json::from_str(carrier)
        .map_err(|_| invariant("queue item trace carrier is invalid"))?;
    let traceparent = value
        .pointer("/ctx/traceparent")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| invariant("queue item trace carrier is invalid"))?;
    let parts = traceparent.split('-').collect::<Vec<_>>();
    if parts.len() != 4
        || parts[0] != "00"
        || parts[1].len() != 32
        || !parts[1].bytes().all(|byte| byte.is_ascii_hexdigit())
        || parts[1].bytes().all(|byte| byte == b'0')
        || parts[2].len() != 16
        || !parts[2].bytes().all(|byte| byte.is_ascii_hexdigit())
        || parts[3].len() != 2
        || !parts[3].bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        return Err(invariant("queue item trace carrier is invalid"));
    }
    Ok(parts[1].to_owned())
}

fn go_transport_failure_message(error: sdk_transport::sdk_http::SdkHttpError) -> String {
    match error {
        sdk_transport::sdk_http::SdkHttpError::ResponseBodyFailed => {
            "Your server reset the connection while we were reading the reply: Unexpected ending response".into()
        }
        error => error.to_string(),
    }
}

fn output_too_large_message() -> String {
    "output_too_large: Your function's response body exceeds the maximum size limit".into()
}

fn invariant(message: impl Into<String>) -> RunError {
    RunError::new(Retry::Never, message)
}

fn is_connect_step_uri(raw: &str) -> bool {
    let Ok(url) = url::Url::parse(raw) else {
        return false;
    };
    url.scheme() == "ws"
        && url
            .host_str()
            .is_some_and(|host| host.eq_ignore_ascii_case("connect"))
        && url.port().is_none()
        && url.username().is_empty()
        && url.password().is_none()
        && matches!(url.path(), "" | "/")
}

fn connect_dispatch_http_error(
    error: crate::connect_api::ConnectDispatchError,
) -> sdk_transport::sdk_http::SdkHttpError {
    use crate::connect_api::ConnectDispatchError;
    use sdk_transport::sdk_http::SdkHttpError;

    match error {
        ConnectDispatchError::Unavailable => SdkHttpError::RequestFailed,
        ConnectDispatchError::DeadlineExceeded => SdkHttpError::DeadlineExceeded,
        ConnectDispatchError::Protocol => SdkHttpError::InvalidStreamResponse,
        ConnectDispatchError::ResponseTooLarge => SdkHttpError::ResponseTooLarge,
    }
}

fn retry_always(message: impl Into<String>) -> RunError {
    RunError::new(Retry::Always, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn planned_opcode(index: usize) -> GeneratorOpcode {
        GeneratorOpcode {
            op: "StepPlanned".into(),
            id: format!("step-{index}"),
            name: format!("step-{index}"),
            display_name: None,
            data: None,
            opts: None,
            error: None,
            raw: serde_json::value::RawValue::from_string(r#"{"op":"StepPlanned"}"#.to_owned())
                .unwrap(),
        }
    }

    #[test]
    fn run_events_must_match_the_retained_witness_in_order() {
        let witness = r#"[{"id":"first","ts":1},{"id":"second","ts":2}]"#;
        assert!(
            validate_run_events(
                &[
                    r#"{"id":"first","ts":1}"#.into(),
                    r#"{"id":"second","ts":2}"#.into(),
                ],
                witness,
            )
            .is_ok()
        );

        let error = validate_run_events(
            &[
                r#"{"id":"second","ts":2}"#.into(),
                r#"{"id":"first","ts":1}"#.into(),
            ],
            witness,
        )
        .unwrap_err();
        assert_eq!(error.retry, Retry::Never);
        assert!(error.message.contains("witness order"));
    }

    #[test]
    fn response_body_read_failure_uses_go_user_message() {
        assert_eq!(
            go_transport_failure_message(sdk_transport::sdk_http::SdkHttpError::ResponseBodyFailed),
            "Your server reset the connection while we were reading the reply: Unexpected ending response"
        );
        assert_eq!(
            go_transport_failure_message(sdk_transport::sdk_http::SdkHttpError::DnsFailure),
            "SDK transport: DnsFailure"
        );
    }

    #[test]
    fn prepared_trace_carrier_allows_omission_but_rejects_mismatch() {
        let carrier = r#"{"ctx":{"sid":"0123456789abcdef","traceparent":"00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"}}"#;
        let start = Item {
            kind: KIND_START.to_owned(),
            metadata: BTreeMap::from([(
                "user-otel-ctx".to_owned(),
                serde_json::Value::String(carrier.to_owned()),
            )]),
            ..Item::default()
        };
        assert_eq!(
            execution_trace_carrier_for_item(&start, carrier).unwrap(),
            carrier
        );

        let mismatched_start = Item {
            kind: KIND_START.to_owned(),
            metadata: BTreeMap::from([(
                "user-otel-ctx".to_owned(),
                serde_json::Value::String("tampered".to_owned()),
            )]),
            ..Item::default()
        };
        assert_eq!(
            execution_trace_carrier_for_item(&mismatched_start, carrier)
                .unwrap_err()
                .retry,
            Retry::Never
        );

        let successor = Item {
            kind: KIND_EDGE.to_owned(),
            group_id: "next-group".to_owned(),
            identifier: native_step_state::run_state::Identifier {
                run_id: "01ARZ3NDEKTSV4RRFFQ69G5FAV".to_owned(),
                ..Default::default()
            },
            ..Item::default()
        };
        let omitted = execution_trace_carrier_for_item(&successor, carrier).unwrap();
        assert_eq!(
            omitted,
            crate::run_trace::fallback_execution_trace_carrier(
                &successor.identifier.run_id,
                &successor.group_id,
            )
        );

        let mismatched_successor = Item {
            metadata: BTreeMap::from([(
                "user-otel-ctx".to_owned(),
                serde_json::Value::String(carrier.replace(
                    "0123456789abcdef0123456789abcdef",
                    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                )),
            )]),
            ..successor.clone()
        };
        assert_eq!(
            execution_trace_carrier_for_item(&mismatched_successor, carrier)
                .unwrap_err()
                .retry,
            Retry::Never
        );
    }

    #[test]
    fn response_step_limit_rejects_only_more_than_one_thousand_operations() {
        let exactly_at_limit = SdkDisposition::Parallel(
            (0..crate::executor::MAX_STEPS)
                .map(planned_opcode)
                .collect(),
        );
        assert!(response_step_limit_failure(&exactly_at_limit).is_none());

        let over_limit = SdkDisposition::Parallel(
            (0..=crate::executor::MAX_STEPS)
                .map(planned_opcode)
                .collect(),
        );
        let failure = response_step_limit_failure(&over_limit).unwrap();
        assert_eq!(failure.error, "function has too many steps");
        assert_eq!(failure.name, "InngestErrFunctionOverflowed");
        assert_eq!(
            failure.message,
            "The function run exceeded the step limit of 1000 steps."
        );
    }

    #[test]
    fn standard_error_attempt_output_keeps_parser_stack() {
        assert_eq!(
            function_standard_error_trace_output(
                "InvalidExpression",
                "Wait for event If expression failed to compile",
                "InvalidExpression: Wait for event If expression failed to compile",
                "unexpected token",
            ),
            r#"{"error":{"error":"InvalidExpression: Wait for event If expression failed to compile","message":"Wait for event If expression failed to compile","name":"InvalidExpression","stack":"unexpected token"}}"#
        );
        assert_eq!(
            function_standard_error_trace_output("Error", "failure", "failure", ""),
            r#"{"error":{"error":"failure","message":"failure","name":"Error"}}"#
        );
    }

    #[test]
    fn projected_state_size_replaces_inputs_and_ignores_saved_outputs() {
        let mut saved_outputs = BTreeMap::new();
        saved_outputs.insert("already-done".into(), b"12345".to_vec());
        let mut inputs = BTreeMap::new();
        inputs.insert("replace".into(), b"1234".to_vec());

        assert_eq!(
            projected_state_size(
                20,
                &saved_outputs,
                &inputs,
                &[("replace", 7), ("already-done", 100)],
            )
            .unwrap(),
            Some(23),
        );
    }

    #[test]
    fn projected_state_size_has_no_change_without_new_step_outputs() {
        let saved_outputs = BTreeMap::from([("done".into(), b"1".to_vec())]);
        assert_eq!(
            projected_state_size(20, &saved_outputs, &BTreeMap::new(), &[("done", 2)]).unwrap(),
            None,
        );
    }
}
