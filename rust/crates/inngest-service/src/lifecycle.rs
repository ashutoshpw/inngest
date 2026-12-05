use crate::pause::Resumer;
use crate::{
    Config, SHUTDOWN_DRAIN_TIMEOUT, ServiceSession, initialize_resources,
    schedule_dispatch::effect_dispatch::{
        DispatchError, DispatchResult, EffectDispatcher as Dispatcher, OperationDispatchResult,
        OwnedSdkError, OwnedSdkFailure, OwnedSdkOutcome, SdkExecutionConfig,
    },
};
use native_step_state::{
    retry::{RetryFacts, RetryReason},
    schedule::ScheduleStoreConfig,
};
use sdk_transport::{
    sdk_http::AddressPolicy,
    sdk_response::{SdkDisposition, StepErrorAction},
};
use sqlx::SqlitePool;
use std::{
    future::{Future, IntoFuture},
    io,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};
use tokio::{net::TcpListener, sync::Notify};

const DISPATCH_POLL_INTERVAL: Duration = Duration::from_millis(200);
const WORKER_POLL_INTERVAL: Duration = Duration::from_millis(200);
const SCAVENGE_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Default)]
struct Stop {
    until: OnceLock<Instant>,
    notify: Notify,
}

/// One monotonic, process-local stop latch. Construction starts no work.
#[derive(Clone, Default)]
pub struct ShutdownContext(Arc<Stop>);

impl ShutdownContext {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn begin_stop(&self) -> Instant {
        let mut first_stop = false;
        let until = *self.0.until.get_or_init(|| {
            first_stop = true;
            Instant::now() + SHUTDOWN_DRAIN_TIMEOUT
        });
        self.0.notify.notify_waiters();
        // Publish the latch and wake waiters before diagnostic I/O can block.
        if first_stop {
            eprintln!("inngest-service: shutdown started (30s budget)");
        }
        until
    }

    pub fn until(&self) -> Option<Instant> {
        self.0.until.get().copied()
    }

    pub async fn cancelled(&self) {
        let notified = self.0.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.until().is_none() {
            notified.await;
        }
    }
}

impl ServiceSession {
    pub fn new(shutdown: ShutdownContext) -> Self {
        Self {
            shutdown,
            db: None,
            valkey: None,
            state: None,
            server: None,
            schedule: None,
            dispatcher: None,
            worker: None,
            retry_backoff_divisor: 1,
            incomplete: false,
        }
    }

    pub async fn initialize<F>(&mut self, config: &Config, shutdown: F) -> Result<bool, String>
    where
        F: Future<Output = Result<(), String>>,
    {
        let result = tokio::select! {
            biased;
            result = shutdown => { self.shutdown.begin_stop(); return result.map(|()| false); }
            result = initialize_resources(config, &mut self.valkey, &mut self.db) => result,
        };
        match result {
            Ok(state) => {
                self.schedule = schedule_store_config(config)
                    .map(|store| Arc::new(SharedDispatcher::new(state.db.clone(), store)));
                self.state = Some(state);
                Ok(true)
            }
            Err(error) => {
                self.shutdown.begin_stop();
                Err(error)
            }
        }
    }

    /// Spawns the outbox dispatch loop. Go: executor.Service.Run runs the
    /// scheduling loop beside the API. Call after `initialize`, before `serve`.
    pub fn start_dispatcher(&mut self) {
        if let (Some(shared), None) = (&self.schedule, &self.dispatcher) {
            self.dispatcher = Some(tokio::spawn(dispatch_loop(
                shared.clone(),
                self.shutdown.clone(),
            )));
        }
    }

    /// Shortens the default retry backoff table by `divisor`; for tests only.
    /// Go has no such knob (backoff.DefaultBackoff is fixed), so the default 1
    /// keeps Go's schedule. A Retry-After header is never scaled.
    pub fn set_retry_backoff_divisor(&mut self, divisor: u32) {
        self.retry_backoff_divisor = divisor.max(1);
    }

    /// Spawns the queue worker: claim, call the SDK, finalize. Go: the executor
    /// queue consumer (queue.Run -> executor.Execute). Call after `initialize`.
    pub fn start_worker(
        &mut self,
        config: &Config,
        address_policy: AddressPolicy,
    ) -> Result<(), String> {
        let (Some(shared), None) = (&self.schedule, &self.worker) else {
            return Ok(());
        };
        // Go signs SDK requests with the key minus its "signkey-<env>-" prefix.
        let sdk = SdkExecutionConfig::new(
            crate::auth::normalize_key(&config.signing_key).as_bytes(),
            address_policy,
        )
        .map_err(|error| error.to_string())?;
        self.worker = Some(tokio::spawn(worker_loop(
            shared.clone(),
            sdk,
            self.retry_backoff_divisor,
            self.shutdown.clone(),
        )));
        Ok(())
    }

    pub async fn serve<F>(&mut self, listener: TcpListener, shutdown: F) -> io::Result<()>
    where
        F: Future<Output = ()> + Send,
    {
        let context = self.shutdown.clone();
        let state = self.state.as_ref().expect("initialize before serving");
        // Own the actual server before first poll; timeouts borrow this same frame.
        self.server = Some(Box::pin(
            axum::serve(listener, state.router())
                .with_graceful_shutdown(async move {
                    context.cancelled().await;
                })
                .into_future(),
        ));
        let result = tokio::select! {
            result = self.server.as_mut().expect("stored server").as_mut() => Some(result),
            _ = shutdown => None,
        };
        self.shutdown.begin_stop();
        if let Some(result) = result {
            self.server = None;
            result
        } else {
            self.drain_before_cutoff().await
        }
    }

    async fn drain_before_cutoff(&mut self) -> io::Result<()> {
        let until = self.shutdown.begin_stop();
        if Instant::now() >= until {
            self.cutoff();
            return Err(incomplete());
        }
        if let Some(server) = &mut self.server {
            match tokio::time::timeout_at(tokio::time::Instant::from_std(until), server.as_mut())
                .await
            {
                Ok(result) => {
                    self.server = None;
                    // A ready inner future can win timeout_at even after expiry.
                    if Instant::now() >= until {
                        self.cutoff();
                        return Err(incomplete());
                    }
                    result?;
                }
                Err(_) => {
                    self.cutoff();
                    return Err(incomplete());
                }
            }
        }
        Ok(())
    }

    fn close_admission(&self) {
        if let Some(probe) = &self.valkey {
            probe.close();
        }
        if let Some(db) = &self.db {
            // Call SQLx's synchronous close NOW, before an async wrapper can be unpolled.
            // The retained pool below drives its idempotent async completion.
            drop(db.close());
        }
    }

    fn cutoff(&mut self) {
        self.incomplete = true;
        self.close_admission();
    }

    /// A panicked server frame cannot be polled again. Hidden tasks are unconfirmed.
    pub fn record_panic(&mut self) {
        self.shutdown.begin_stop();
        self.cutoff();
        self.server = None;
    }

    pub async fn close(&mut self) -> Result<(), String> {
        let until = self.shutdown.begin_stop();
        let drain = self.drain_before_cutoff().await;
        // Stop the background loops before the pool closes under them.
        for task in [self.worker.take(), self.dispatcher.take()] {
            if let Some(mut task) = task
                && tokio::time::timeout_at(tokio::time::Instant::from_std(until), &mut task)
                    .await
                    .is_err()
            {
                task.abort();
                self.incomplete = true;
            }
        }
        self.close_admission();
        // Retain and drive the SAME server and pool even when the budget is spent.
        // This creates no detached cleanup and gives no hidden-task join guarantee.
        let (result, timed_out) = {
            let server = &mut self.server;
            let db = &self.db;
            let finish = async {
                tokio::join!(finish_server(server), async {
                    if let Some(db) = db {
                        db.close().await;
                    }
                })
                .0
            };
            tokio::pin!(finish);
            match tokio::time::timeout_at(tokio::time::Instant::from_std(until), &mut finish).await
            {
                Ok(result) => (result, false),
                Err(_) => {
                    self.incomplete = true;
                    (finish.await, true)
                }
            }
        };
        if timed_out {
            self.incomplete = true;
        }
        self.state = None;
        self.db = None;
        self.valkey = None;
        if Instant::now() >= until {
            self.incomplete = true;
        }
        drain.map_err(|error| error.to_string())?;
        result.map_err(|error| error.to_string())?;
        if self.incomplete {
            Err(incomplete().to_string())
        } else {
            Ok(())
        }
    }
}

/// The dispatcher accepts only a loopback address; Config already enforces it.
fn schedule_store_config(config: &Config) -> Option<ScheduleStoreConfig> {
    let ip = if config.valkey.host.eq_ignore_ascii_case("localhost") {
        IpAddr::V4(Ipv4Addr::LOCALHOST)
    } else {
        config.valkey.host.parse().ok()?
    };
    Some(ScheduleStoreConfig {
        address: SocketAddr::new(ip, config.valkey.port),
        username: config.valkey.username.clone(),
        password: config.valkey.password.clone(),
    })
}

/// One coordinator shared by the dispatch and worker loops: the dispatcher
/// documents that independent coordinators must not share SQL/Valkey. Any failed
/// unit closes it, so the failing loop asks for a rebuild.
pub(crate) struct SharedDispatcher {
    pool: SqlitePool,
    config: ScheduleStoreConfig,
    slot: tokio::sync::Mutex<(u64, Option<Dispatcher>)>,
}

impl SharedDispatcher {
    fn new(pool: SqlitePool, config: ScheduleStoreConfig) -> Self {
        Self {
            pool,
            config,
            slot: tokio::sync::Mutex::new((0, None)),
        }
    }

    async fn get(&self) -> Result<(u64, Dispatcher), DispatchError> {
        let mut slot = self.slot.lock().await;
        if slot.1.is_none() {
            slot.0 += 1;
            slot.1 = Some(Dispatcher::connect(self.pool.clone(), &self.config).await?);
        }
        Ok((slot.0, slot.1.clone().expect("connected above")))
    }

    /// Drops the coordinator unless another loop already replaced it.
    async fn reset(&self, generation: u64) {
        let mut slot = self.slot.lock().await;
        if slot.0 == generation {
            slot.1 = None;
        }
    }
}

/// Moves accepted outbox rows into Valkey state/queue until shutdown. Errors are
/// logged and retried; cancellation drops the in-flight future.
async fn dispatch_loop(shared: Arc<SharedDispatcher>, shutdown: ShutdownContext) {
    let work = async {
        loop {
            let generation = match shared.get().await {
                Ok((generation, dispatcher)) => match dispatch_once(&dispatcher).await {
                    Ok(()) => None,
                    Err(error) => {
                        eprintln!("inngest-service: effect dispatch: {error}");
                        Some(generation)
                    }
                },
                Err(error) => {
                    eprintln!("inngest-service: effect dispatch: connect: {error}");
                    None
                }
            };
            if let Some(generation) = generation {
                // Reconnect rather than reuse a possibly broken connection.
                shared.reset(generation).await;
            }
            tokio::time::sleep(DISPATCH_POLL_INTERVAL).await;
        }
    };
    tokio::select! {
        biased;
        _ = shutdown.cancelled() => {}
        _ = work => {}
    }
}

async fn dispatch_once(dispatcher: &Dispatcher) -> Result<(), DispatchError> {
    // Drain until idle; Proven/LostClaim may leave more rows behind.
    while matches!(
        dispatcher.dispatch_next().await?,
        DispatchResult::Proven { .. } | DispatchResult::LostClaim
    ) {}
    dispatcher.reconcile().await?;
    Ok(())
}

/// Claims queue items and runs them until shutdown. Errors are logged and the
/// connection rebuilt; cancellation drops any in-flight SDK call, whose lease
/// then expires and is reclaimed by scavenging.
async fn worker_loop(
    shared: Arc<SharedDispatcher>,
    sdk: SdkExecutionConfig,
    backoff_divisor: u32,
    shutdown: ShutdownContext,
) {
    let mut pauses = Resumer::new(shared.pool.clone(), shared.config.clone());
    let work = async {
        let mut last_scavenge = Instant::now();
        loop {
            match shared.get().await {
                Ok((generation, dispatcher)) => {
                    if let Err(error) = worker_once(
                        &dispatcher,
                        &sdk,
                        backoff_divisor,
                        &mut last_scavenge,
                        &mut pauses,
                    )
                    .await
                    {
                        eprintln!("inngest-service: queue worker: {error}");
                        // A failed unit closes its dispatcher; rebuild it.
                        shared.reset(generation).await;
                    }
                }
                Err(error) => eprintln!("inngest-service: queue worker: connect: {error}"),
            }
            tokio::time::sleep(WORKER_POLL_INTERVAL).await;
        }
    };
    tokio::select! {
        biased;
        _ = shutdown.cancelled() => {}
        _ = work => {}
    }
}

async fn worker_once(
    dispatcher: &Dispatcher,
    sdk: &SdkExecutionConfig,
    backoff_divisor: u32,
    last_scavenge: &mut Instant,
    pauses: &mut Resumer,
) -> Result<(), String> {
    // Reclaim expired leases (Go: queue scavenger) so crashed work is retried.
    if last_scavenge.elapsed() >= SCAVENGE_INTERVAL {
        *last_scavenge = Instant::now();
        dispatcher
            .scavenge_next()
            .await
            .map_err(|error| format!("scavenge: {error:?}"))?;
    }
    loop {
        // Go: Resume and ResumePauseTimeout (step.waitForEvent). Run between
        // queue operations, never while one is prepared or in flight. A failure
        // must stop here: claiming a held item whose matched event was not
        // applied would replay the wait as timed out.
        pauses
            .settle_due()
            .await
            .map_err(|error| format!("pause resume: {error}"))?;
        match dispatcher
            .claim_next()
            .await
            .map_err(|error| format!("claim: {error:?}"))?
        {
            OperationDispatchResult::Confirmed {
                owner: Some(owner), ..
            } => {
                // execute_owned_sdk renews the lease while the call is in flight.
                let run_id = owner.run_id().to_owned();
                let outcome = dispatcher
                    .execute_owned_sdk_outcome(&owner, sdk)
                    .await
                    .map_err(|error| format!("run {run_id}: {error}"))?;
                handle_outcome(dispatcher, &run_id, outcome, backoff_divisor).await?;
            }
            _ => return Ok(()),
        }
    }
}

/// Go: executor.Execute -> handleGeneratorResponse. StepRun saves the output
/// and enqueues the next edge; a final result finalizes the run; retryable
/// errors requeue the item (queue process.go) until attempts are exhausted.
async fn handle_outcome(
    dispatcher: &Dispatcher,
    run_id: &str,
    outcome: OwnedSdkOutcome,
    backoff_divisor: u32,
) -> Result<(), String> {
    let finalize = |what: &'static str, result: Result<_, OwnedSdkError>| {
        result
            .map(|result| eprintln!("inngest-service: run {run_id} {what}: {result:?}"))
            .map_err(|error| format!("finalize run {run_id}: {error}"))
    };
    let retry = |authority, facts| async move {
        dispatcher
            .retry_owned_sdk(authority, facts)
            .await
            .map(|result| eprintln!("inngest-service: run {run_id} retry queued: {result:?}"))
            .map_err(|error| format!("retry run {run_id}: {error}"))
    };
    match outcome {
        // Go: Execute on a due sleep item / ResumePauseTimeout inside a
        // parallel batch: save null; discovery only once nothing is pending.
        OwnedSdkOutcome::Held(held) => {
            eprintln!("inngest-service: run {run_id} step {} woke", held.step_id);
            dispatcher
                .continue_held_step(held)
                .await
                .map(|_| ())
                .map_err(|error| format!("continue run {run_id}: {error}"))
        }
        OwnedSdkOutcome::Response(proposal) => match &proposal.response().disposition {
            SdkDisposition::RunComplete(_) => {
                finalize("finalized", dispatcher.complete_owned_sdk(*proposal).await)
            }
            SdkDisposition::StepRun(opcode) => {
                eprintln!("inngest-service: run {run_id} step {} saved", opcode.id);
                dispatcher
                    .continue_owned_sdk(*proposal)
                    .await
                    .map(|_| ())
                    .map_err(|error| format!("continue run {run_id}: {error}"))
            }
            // Go: handleGeneratorSleep enqueues the post-sleep edge at now+duration;
            // the queue does not hand it out before then.
            SdkDisposition::Sleep(opcode) => {
                eprintln!("inngest-service: run {run_id} step {} sleeping", opcode.id);
                dispatcher
                    .continue_owned_sdk(*proposal)
                    .await
                    .map(|_| ())
                    .map_err(|error| format!("continue run {run_id}: {error}"))
            }
            // Go: handleGeneratorWaitForEvent writes the pause and the timeout
            // item; the run resumes on a matching event or at the timeout.
            SdkDisposition::WaitForEvent(opcode) => {
                eprintln!(
                    "inngest-service: run {run_id} step {} waiting for event",
                    opcode.id
                );
                dispatcher
                    .continue_owned_sdk(*proposal)
                    .await
                    .map(|_| ())
                    .map_err(|error| format!("continue run {run_id}: {error}"))
            }
            // Go: HandleGeneratorResponse with several opcodes (Promise.all):
            // pending steps are saved and one item enqueued per step.
            SdkDisposition::Parallel(ops) => {
                let count = ops.len();
                // Go ShouldCoalesceParallelism: older SDKs expect one
                // discovery per finished step, which is not implemented.
                if count > 1 && proposal.response().source.request_version < 2 {
                    let (_, authority) = (*proposal).into_authority();
                    let message = "parallel steps require SDK request version 2".to_owned();
                    eprintln!("inngest-service: run {run_id}: {message}");
                    return finalize(
                        "failed",
                        dispatcher.fail_owned_sdk(authority, message).await,
                    );
                }
                eprintln!("inngest-service: run {run_id} planned {count} parallel steps");
                dispatcher
                    .continue_owned_sdk(*proposal)
                    .await
                    .map(|_| ())
                    .map_err(|error| format!("continue run {run_id}: {error}"))
            }
            // Go: handleStepFailed saves {"error": ...} as the step output and
            // enqueues an edge-error item; the SDK is called again and user
            // code may catch the error.
            SdkDisposition::StepFailed(opcode) => {
                eprintln!(
                    "inngest-service: run {run_id} step {} failed; replaying error",
                    opcode.id
                );
                dispatcher
                    .continue_owned_sdk(*proposal)
                    .await
                    .map(|_| ())
                    .map_err(|error| format!("continue run {run_id}: {error}"))
            }
            // Go: handleGeneratorStepError retries the step while attempts
            // remain (queue requeue with attempt+1).
            SdkDisposition::StepError(opcode) => {
                let (attempt, max) = (proposal.attempt(), proposal.max_attempts());
                let source = &proposal.response().source;
                let rv = source.request_version;
                let at = retry_at(
                    source.retry_after.as_deref(),
                    now_ms(),
                    attempt,
                    backoff_divisor,
                );
                let retrying =
                    opcode.step_error_action(attempt, max) == Some(StepErrorAction::RetryCurrent);
                match at.filter(|_| retrying) {
                    Some(requested_at_ms) => {
                        let (_, authority) = (*proposal).into_authority();
                        retry(
                            authority,
                            RetryFacts {
                                reason: RetryReason::StepError,
                                requested_at_ms,
                                negotiated_request_version: Some(rv),
                            },
                        )
                        .await
                    }
                    // Go: handleStepError converts the final attempt (or a noRetry
                    // error) to StepFailed -> save error, enqueue edge-error.
                    None => dispatcher
                        .continue_owned_sdk(*proposal)
                        .await
                        .map(|_| ())
                        .map_err(|error| format!("continue run {run_id}: {error}")),
                }
            }
        },
        OwnedSdkOutcome::Failure(failed) => {
            let OwnedSdkFailure {
                failure,
                authority,
                attempt,
                max_attempts,
            } = failed;
            // Go: queue.ShouldRetry -> (attempt+1) < max for retryable errors.
            let at = (failure.retryable() && attempt.saturating_add(1) < max_attempts)
                .then(|| {
                    retry_at(
                        failure.source.retry_after.as_deref(),
                        now_ms(),
                        attempt,
                        backoff_divisor,
                    )
                })
                .flatten();
            if let Some(requested_at_ms) = at {
                return retry(
                    authority,
                    RetryFacts {
                        reason: RetryReason::Request,
                        requested_at_ms,
                        negotiated_request_version: None,
                    },
                )
                .await;
            }
            // Non-retriable (x-inngest-no-retry), exhausted attempts or an
            // unsupported opcode: finalize as failed instead of redelivering.
            let message = format!(
                "SDK response not supported or not retriable: {:?}",
                failure.error
            );
            eprintln!("inngest-service: run {run_id}: {message}");
            finalize(
                "failed",
                dispatcher.fail_owned_sdk(authority, message).await,
            )
        }
    }
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

/// Next run time for a retried item. Go: queue process.go uses
/// backoff.DefaultBackoff(attempt) (TableBackoff: 15s..2h plus 0-30s jitter)
/// unless the error carries Retry-After (RetryAtError). `divisor` only shrinks
/// the table path for tests.
fn retry_at(retry_after: Option<&str>, now: i64, attempt: u32, divisor: u32) -> Option<i64> {
    let mut jitter = [0u8; 4];
    getrandom::fill(&mut jitter).ok()?;
    let jitter = u32::from_le_bytes(jitter) % 30_000;
    retry_at_with_jitter(retry_after, now, attempt, divisor, jitter)
}

fn retry_at_with_jitter(
    retry_after: Option<&str>,
    now: i64,
    attempt: u32,
    divisor: u32,
    jitter: u32,
) -> Option<i64> {
    let at = sdk_transport::retry::retry_at_ms(retry_after, now, attempt, jitter)?;
    let honoured =
        retry_after.is_some_and(|v| sdk_transport::retry::parse_retry_after_ms(v, now).is_some());
    Some(if honoured || divisor <= 1 {
        at
    } else {
        now + (at - now) / i64::from(divisor)
    })
}

fn incomplete() -> io::Error {
    io::Error::new(
        io::ErrorKind::TimedOut,
        "ShutdownIncomplete: original shutdown deadline exceeded or work unconfirmed",
    )
}

async fn finish_server(server: &mut Option<crate::ServerFuture>) -> io::Result<()> {
    let result = match server.as_mut() {
        Some(server) => server.as_mut().await,
        None => Ok(()),
    };
    // Retire immediately on Ready, so cancellation while pool close is pending
    // cannot cause a completed server frame to be polled again.
    *server = None;
    result
}

#[cfg(test)]
mod tests {
    use super::retry_at_with_jitter;

    #[test]
    fn backoff_matches_go_table_backoff() {
        // pkg/backoff.BackoffTable, indexed by the 0-based attempt, capped at
        // the last entry; jitter 0..30s is added.
        let now = 1_800_000_000_000;
        let table_s = [15, 30, 60, 120, 300, 600, 1200, 2400, 3600, 7200];
        for (attempt, secs) in table_s.iter().enumerate() {
            assert_eq!(
                retry_at_with_jitter(None, now, attempt as u32, 1, 0),
                Some(now + secs * 1000)
            );
        }
        assert_eq!(
            retry_at_with_jitter(None, now, 50, 1, 29_999),
            Some(now + 7_200_000 + 29_999)
        );
        // Jitter outside Go's rand.Int31n(30_000) range is rejected.
        assert_eq!(retry_at_with_jitter(None, now, 0, 1, 30_000), None);
    }

    #[test]
    fn retry_after_replaces_backoff_and_is_not_scaled() {
        let now = 1_800_000_000_500;
        // Numeric delay is relative to the whole-second clock.
        assert_eq!(
            retry_at_with_jitter(Some("120"), now, 0, 1000, 7),
            Some(1_800_000_000_000 + 120_000)
        );
        // Invalid value falls back to backoff; the divisor scales only that.
        assert_eq!(
            retry_at_with_jitter(Some("soon"), now, 0, 1000, 0),
            Some(now + 15)
        );
    }
}
