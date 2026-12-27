use crate::discovery::{self, PollOptions};
use crate::pause::Resumer;
use crate::{
    Config, SHUTDOWN_DRAIN_TIMEOUT, ServiceSession, initialize_resources,
    schedule_dispatch::effect_dispatch::{
        DispatchError, DispatchResult, EffectDispatcher as Dispatcher, ObservedOwner,
        OperationDispatchResult, OwnedSdkError, OwnedSdkFailure, OwnedSdkOutcome, OwnedSdkProposal,
        SdkExecutionConfig, WaitExpressionError,
    },
};
use native_step_state::{
    retry::{RetryFacts, RetryReason},
    schedule::ScheduleStoreConfig,
};
use sdk_transport::{
    sdk_http::AddressPolicy,
    sdk_response::{GeneratorOpcode, SdkDisposition, StepErrorAction},
};
use sqlx::SqlitePool;
use std::{
    future::{Future, IntoFuture},
    io,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};
use tokio::{
    net::TcpListener,
    sync::{Notify, OwnedSemaphorePermit, Semaphore},
    task::JoinSet,
};

const DISPATCH_POLL_INTERVAL: Duration = Duration::from_millis(200);
const DEFAULT_TICK_INTERVAL: Duration = Duration::from_millis(150);
const CRON_POLL_INTERVAL: Duration = Duration::from_millis(500);
const CRON_HEALTH_CHECK_INTERVAL: Duration = Duration::from_secs(60);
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
            cron: None,
            polling: None,
            retry_backoff_divisor: 1,
            tick_interval: DEFAULT_TICK_INTERVAL,
            retry_interval: None,
            queue_workers: crate::DEFAULT_QUEUE_WORKERS,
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
                self.schedule = schedule_store_config(config).map(|store| {
                    Arc::new(SharedDispatcher::new(
                        state.db.clone(),
                        store,
                        state.run_limits.clone(),
                        state.function_pauses.clone(),
                    ))
                });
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

    /// Spawns the cron scheduler: fires each cron trigger's ticks as they fall
    /// due. Go: the "cron" queue items handled by the executor service, plus
    /// the runner's InitializeCrons and the cron health check. Call after
    /// `initialize`.
    pub fn start_cron_scheduler(&mut self) {
        if let (Some(state), None) = (&self.state, &self.cron) {
            self.cron = Some(tokio::spawn(cron_loop(
                state.db.clone(),
                self.shutdown.clone(),
            )));
        }
    }

    /// Asks SDK apps to sync: Go's devserver service (`pollSDKs` and
    /// `runDiscovery`). Call once the listener is bound, since a ping makes the
    /// SDK call back.
    pub fn start_polling(&mut self, config: &Config, options: PollOptions) {
        let (Some(state), None) = (&self.state, &self.polling) else {
            return;
        };
        let polling = discovery::run(
            state.db.clone(),
            options,
            config.server_kind,
            config.signing_key.clone(),
        );
        let shutdown = self.shutdown.clone();
        self.polling = Some(tokio::spawn(async move {
            tokio::select! {
                () = shutdown.cancelled() => {}
                () = polling => {}
            }
        }));
    }

    /// Shortens the default retry backoff table by `divisor`; for tests only.
    /// Go has no such knob (backoff.DefaultBackoff is fixed), so the default 1
    /// keeps Go's schedule. A Retry-After header is never scaled.
    pub fn set_retry_backoff_divisor(&mut self, divisor: u32) {
        self.retry_backoff_divisor = divisor.max(1);
    }

    /// Sets the worker's idle poll tick in milliseconds. Go treats zero as
    /// the default 150 ms tick.
    pub fn set_tick_millis(&mut self, millis: u64) {
        self.tick_interval = if millis == 0 {
            DEFAULT_TICK_INTERVAL
        } else {
            Duration::from_millis(millis)
        };
    }

    /// Uses a fixed retry delay in seconds. Zero leaves Go's table backoff
    /// enabled; a valid Retry-After value takes precedence over this delay.
    pub fn set_retry_interval_seconds(&mut self, seconds: u64) {
        self.retry_interval = (seconds > 0).then(|| Duration::from_secs(seconds));
    }

    /// How many queue items may execute at once. Go: queue WithNumWorkers
    /// (default 100). Call before `start_worker`.
    pub fn set_queue_workers(&mut self, workers: usize) {
        self.queue_workers = workers.max(1);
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
            Arc::new(sdk),
            self.retry_backoff_divisor,
            self.retry_interval,
            self.tick_interval,
            self.queue_workers,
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
        let tasks = [
            self.worker.take(),
            self.dispatcher.take(),
            self.cron.take(),
            self.polling.take(),
        ];
        for task in tasks {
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

/// A URI carries its own address; without one the store accepts only a
/// loopback address, which Config already enforces.
fn schedule_store_config(config: &Config) -> Option<ScheduleStoreConfig> {
    let valkey = &config.valkey;
    let ip = if valkey.uri.is_some() {
        IpAddr::V4(Ipv4Addr::UNSPECIFIED)
    } else if valkey.host.eq_ignore_ascii_case("localhost") {
        IpAddr::V4(Ipv4Addr::LOCALHOST)
    } else {
        valkey.host.parse().ok()?
    };
    Some(ScheduleStoreConfig {
        address: SocketAddr::new(ip, valkey.port),
        username: valkey.username.clone(),
        password: valkey.password.clone(),
        uri: valkey.uri.clone(),
    })
}

/// One coordinator shared by the dispatch loop, the claimer and every item
/// task: the dispatcher documents that independent coordinators must not share
/// SQL/Valkey. A connection or store failure closes it, so the loop that sees
/// the failure asks for a rebuild.
pub(crate) struct SharedDispatcher {
    pool: SqlitePool,
    config: ScheduleStoreConfig,
    run_limits: crate::run_limits::SharedRunLimitOverrides,
    function_pauses: crate::flow::FunctionPauses,
    slot: tokio::sync::Mutex<(u64, Option<Dispatcher>)>,
}

impl SharedDispatcher {
    fn new(
        pool: SqlitePool,
        config: ScheduleStoreConfig,
        run_limits: crate::run_limits::SharedRunLimitOverrides,
        function_pauses: crate::flow::FunctionPauses,
    ) -> Self {
        Self {
            pool,
            config,
            run_limits,
            function_pauses,
            slot: tokio::sync::Mutex::new((0, None)),
        }
    }

    async fn get(&self) -> Result<(u64, Dispatcher), DispatchError> {
        let mut slot = self.slot.lock().await;
        if slot.1.is_none() {
            slot.0 += 1;
            slot.1 = Some(
                Dispatcher::connect_with_function_pauses(
                    self.pool.clone(),
                    &self.config,
                    self.run_limits.clone(),
                    self.function_pauses.clone(),
                )
                .await?,
            );
        }
        Ok((slot.0, slot.1.clone().expect("connected above")))
    }

    /// Retires the coordinator unless another loop already replaced it. Item
    /// tasks still holding it fail their next unit; their leases expire and
    /// are scavenged.
    async fn reset(&self, generation: u64) {
        let mut slot = self.slot.lock().await;
        if slot.0 == generation
            && let Some(old) = slot.1.take()
        {
            old.retire().await;
        }
    }
}

/// Rebuild only for a closed coordinator or a broken connection; a busy mutex
/// or one item's refusal is not a reason to abort every other item.
fn needs_rebuild(dispatcher: &Dispatcher, error: &DispatchError) -> bool {
    dispatcher.is_closed() || matches!(error, DispatchError::Native | DispatchError::Store)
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
                        needs_rebuild(&dispatcher, &error).then_some(generation)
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

/// Fires due cron ticks until shutdown, re-syncing the schedules with the
/// registered functions at start and then every `CRON_HEALTH_CHECK_INTERVAL`
/// (Go: InitializeCrons, then the periodic cron health check that re-syncs a
/// schedule whose queue item is missing), and runs the functions of debounces
/// whose timeout has passed. Errors are logged and retried.
async fn cron_loop(db: SqlitePool, shutdown: ShutdownContext) {
    let work = async {
        let mut last_sync: Option<Instant> = None;
        loop {
            let now = now_ms();
            if last_sync.is_none_or(|at| at.elapsed() >= CRON_HEALTH_CHECK_INTERVAL) {
                match crate::cron::sync_all(&db, now).await {
                    Ok(()) => last_sync = Some(Instant::now()),
                    Err(error) => eprintln!("inngest-service: cron sync: {error}"),
                }
            }
            if let Err(error) = crate::cron::fire_due(&db, now).await {
                eprintln!("inngest-service: cron: {error}");
            }
            // Go's KindDebounce queue items, polled with the cron schedules.
            if let Err(error) = crate::debounce::fire_due(&db, now).await {
                eprintln!("inngest-service: debounce: {error}");
            }
            // Go's batch timeout jobs.
            if let Err(error) = crate::batch::fire_due(&db, now).await {
                eprintln!("inngest-service: batch: {error}");
            }
            tokio::time::sleep(CRON_POLL_INTERVAL).await;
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

/// Claims queue items and runs up to `workers` of them at once until
/// shutdown. Go: queueProcessor.Run starts numWorkers workers; leaseItem
/// takes worker capacity (sem.TryAcquire) before leasing, and each worker runs
/// ProcessItem, extending the lease while the item executes. Here one claimer
/// owns claiming, scavenging and pause settling, and each claimed item runs in
/// its own task. The SDK call and lease renewal hold no shared lock; SQL and
/// Valkey units stay serialized by the coordinator's mutex. Every queue item
/// has its own native lease, so the steps of one parallel batch execute at
/// the same time. An item's error is logged and does not stop the others; its
/// lease expires and is scavenged. Cancellation aborts in-flight items the
/// same way.
async fn worker_loop(
    shared: Arc<SharedDispatcher>,
    sdk: Arc<SdkExecutionConfig>,
    backoff_divisor: u32,
    retry_interval: Option<Duration>,
    tick_interval: Duration,
    workers: usize,
    shutdown: ShutdownContext,
) {
    let mut pauses = Resumer::new(shared.pool.clone(), shared.config.clone());
    let capacity = Arc::new(Semaphore::new(workers));
    let mut items = JoinSet::new();
    let work = async {
        let mut last_scavenge = Instant::now();
        loop {
            while let Some(joined) = items.try_join_next() {
                log_item_exit(joined);
            }
            // Go leaseItem: no worker capacity, no lease.
            let Ok(permit) = capacity.clone().try_acquire_owned() else {
                if let Some(joined) = items.join_next().await {
                    log_item_exit(joined);
                }
                continue;
            };
            let claimed = match shared.get().await {
                Ok((generation, dispatcher)) => {
                    match claim_once(&dispatcher, &mut last_scavenge, &mut pauses).await {
                        Ok(owner) => owner.map(|owner| (dispatcher, owner)),
                        Err(error) => {
                            eprintln!("inngest-service: queue worker: {error}");
                            if needs_rebuild(&dispatcher, &error) {
                                shared.reset(generation).await;
                            }
                            None
                        }
                    }
                }
                Err(error) => {
                    eprintln!("inngest-service: queue worker: connect: {error}");
                    None
                }
            };
            if let Some((dispatcher, owner)) = claimed {
                items.spawn(process_item(
                    dispatcher,
                    owner,
                    sdk.clone(),
                    backoff_divisor,
                    retry_interval,
                    permit,
                ));
                continue;
            }
            drop(permit);
            // Idle: poll again, or as soon as an item finishes, since it may
            // have enqueued its run's next item.
            tokio::select! {
                _ = tokio::time::sleep(tick_interval) => {}
                Some(joined) = items.join_next() => log_item_exit(joined),
            }
        }
    };
    tokio::select! {
        biased;
        _ = shutdown.cancelled() => {}
        _ = work => {}
    }
    // Drop in-flight items before the pool closes under them.
    items.shutdown().await;
}

fn log_item_exit(joined: Result<(), tokio::task::JoinError>) {
    if let Err(error) = joined
        && error.is_panic()
    {
        eprintln!("inngest-service: queue worker: item task panicked: {error}");
    }
}

/// Scavenges when due, settles pauses and claims one ready item. Pause
/// settling and the claim share one hold of the coordinator's mutex: the
/// Resumer (owned by the claimer alone) then never runs while a queue
/// operation of any run is prepared or in flight, and a held item that is
/// about to become due has a decided pause before it can be claimed.
async fn claim_once(
    dispatcher: &Dispatcher,
    last_scavenge: &mut Instant,
    pauses: &mut Resumer,
) -> Result<Option<ObservedOwner>, DispatchError> {
    // Reclaim expired leases (Go: queue scavenger) so crashed work is retried.
    if last_scavenge.elapsed() >= SCAVENGE_INTERVAL {
        *last_scavenge = Instant::now();
        dispatcher.scavenge_next().await?;
    }
    let exclusive = dispatcher.exclusive().await?;
    // Go: Resume and ResumePauseTimeout (step.waitForEvent). A failure must
    // stop here: claiming a held item whose matched event was not applied
    // would replay the wait as timed out. The Resumer reconnects on its own.
    if let Err(error) = pauses.settle_due().await {
        eprintln!("inngest-service: queue worker: pause resume: {error}");
        return Ok(None);
    }
    match exclusive.claim_next().await? {
        OperationDispatchResult::Confirmed {
            owner: Some(owner), ..
        } => Ok(Some(owner)),
        // A journaled operation whose effect is not known yet holds every
        // claim back. Once its deadline has passed unchanged it is replaced:
        // an expired claim is carried, an expired owner is scavenged. Go: an
        // item whose lease expired is simply re-leased by the scavenger.
        OperationDispatchResult::Waiting => {
            dispatcher.recover_operation().await?;
            Ok(None)
        }
        _ => Ok(None),
    }
}

/// Go: worker -> ProcessItem for one claimed item. Holds one unit of worker
/// capacity until the item is handed off, failed or abandoned.
async fn process_item(
    dispatcher: Dispatcher,
    owner: ObservedOwner,
    sdk: Arc<SdkExecutionConfig>,
    backoff_divisor: u32,
    retry_interval: Option<Duration>,
    _capacity: OwnedSemaphorePermit,
) {
    let run_id = owner.run_id().to_owned();
    let result = async {
        // execute_owned_sdk renews the lease while the call is in flight.
        let outcome = dispatcher
            .execute_owned_sdk_outcome(&owner, &sdk)
            .await
            .map_err(|error| format!("run {run_id}: {error}"))?;
        handle_outcome(
            &dispatcher,
            &run_id,
            outcome,
            backoff_divisor,
            retry_interval,
        )
        .await
    }
    .await;
    // Go worker: "error processing queue item"; the other workers carry on.
    if let Err(error) = result {
        eprintln!("inngest-service: queue worker: {error}");
    }
}

/// Go handleGeneratorWaitForEvent refuses an `if` expression before it writes
/// the pause: the first of the response's waits that cannot be stored.
async fn wait_expression_error(
    dispatcher: &Dispatcher,
    run_id: &str,
    ops: &[GeneratorOpcode],
) -> Result<Option<WaitExpressionError>, String> {
    for opcode in ops.iter().filter(|op| op.op == "WaitForEvent") {
        let Some(expression) = opcode
            .wait_for_event(now_ms())
            .ok()
            .and_then(|wait| wait.expression)
        else {
            continue;
        };
        let error = dispatcher
            .check_wait_expression(run_id, &expression)
            .await
            .map_err(|error| format!("check wait of run {run_id}: {error}"))?;
        if error.is_some() {
            return Ok(error);
        }
    }
    Ok(None)
}

/// Go HandleResponse: an InvalidExpression (a compile error) fails the run at
/// once; a failed interpolation is returned to the queue, which retries the
/// request while attempts remain. Go then leaves the run; here it fails.
async fn refuse_wait(
    dispatcher: &Dispatcher,
    run_id: &str,
    proposal: OwnedSdkProposal,
    error: WaitExpressionError,
    backoff_divisor: u32,
    retry_interval: Option<Duration>,
) -> Result<(), String> {
    let (attempt, max) = (proposal.attempt(), proposal.max_attempts());
    let request_version = proposal.response().source.request_version;
    let (_, authority) = proposal.into_authority();
    let failed = match error {
        WaitExpressionError::Invalid(stack) => {
            eprintln!("inngest-service: run {run_id}: invalid waitForEvent expression: {stack}");
            dispatcher
                .fail_owned_sdk_opcode(
                    authority,
                    "InvalidExpression",
                    "Wait for event If expression failed to compile",
                    &stack,
                )
                .await
        }
        WaitExpressionError::Interpolate(error) => {
            let message = format!("error interpolating wait for event expression: {error}");
            eprintln!("inngest-service: run {run_id}: {message}");
            let at = (attempt.saturating_add(1) < max)
                .then(|| retry_at(None, now_ms(), attempt, backoff_divisor, retry_interval))
                .flatten();
            if let Some(requested_at_ms) = at {
                return dispatcher
                    .retry_owned_sdk(
                        authority,
                        RetryFacts {
                            reason: RetryReason::Request,
                            requested_at_ms,
                            negotiated_request_version: Some(request_version),
                        },
                    )
                    .await
                    .map(|_| ())
                    .map_err(|error| format!("retry run {run_id}: {error}"));
            }
            dispatcher.fail_owned_sdk(authority, message).await
        }
    };
    failed
        .map(|result| eprintln!("inngest-service: run {run_id} failed: {result:?}"))
        .map_err(|error| format!("finalize run {run_id}: {error}"))
}

/// Go state.WrapInStandardError(ErrSignalConflict, "Error", ...): the run
/// fails at once, without retries.
const SIGNAL_CONFLICT: &str = "Signal conflict; signal wait already exists for another run";

/// Whether any WaitForSignal opcode of the response conflicts with a wait that
/// another run or step still holds (and does not ask to replace it).
async fn signal_conflicts(
    dispatcher: &Dispatcher,
    run_id: &str,
    ops: &[GeneratorOpcode],
) -> Result<bool, String> {
    for opcode in ops.iter().filter(|op| op.op == "WaitForSignal") {
        let Ok(wait) = opcode.wait_for_signal(now_ms()) else {
            continue;
        };
        if wait.replace_on_conflict {
            continue;
        }
        if dispatcher
            .signal_conflict(run_id, &opcode.id, &wait.signal)
            .await
            .map_err(|error| format!("check signal of run {run_id}: {error}"))?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Go boundedSleepDuration: the message for the first of the response's sleeps
/// that ends too far in the future.
fn too_long_sleep(ops: &[GeneratorOpcode]) -> Option<String> {
    ops.iter()
        .filter(|op| op.op == "Sleep")
        .find_map(|op| op.sleep_duration(now_ms()).err()?.too_long_message())
}

/// Go HandleResponse shouldFailEarly, for ErrTimeoutTooLong.
async fn refuse_sleep(
    dispatcher: &Dispatcher,
    run_id: &str,
    proposal: OwnedSdkProposal,
    message: String,
) -> Result<(), String> {
    let (_, authority) = proposal.into_authority();
    eprintln!("inngest-service: run {run_id}: {message}");
    dispatcher
        .fail_owned_sdk_opcode(authority, "InngestErrTimeoutTooLong", &message, "")
        .await
        .map(|result| eprintln!("inngest-service: run {run_id} failed: {result:?}"))
        .map_err(|error| format!("finalize run {run_id}: {error}"))
}

/// Go: executor.Execute -> handleGeneratorResponse. StepRun saves the output
/// and enqueues the next edge; a final result finalizes the run; retryable
/// errors requeue the item (queue process.go) until attempts are exhausted.
async fn handle_outcome(
    dispatcher: &Dispatcher,
    run_id: &str,
    outcome: OwnedSdkOutcome,
    backoff_divisor: u32,
    retry_interval: Option<Duration>,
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
        // Go: HandlePauses -> executor.Cancel for a matching cancelOn event.
        OwnedSdkOutcome::Cancelled(authority) => {
            eprintln!("inngest-service: run {run_id} cancelling");
            finalize("cancelled", dispatcher.cancel_owned_sdk(authority).await)
        }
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
        OwnedSdkOutcome::LimitExceeded {
            authority,
            error,
            name,
            message,
        } => {
            eprintln!("inngest-service: run {run_id}: {message}");
            finalize(
                "failed",
                dispatcher
                    .fail_owned_sdk_standard(authority, name, &error, &message)
                    .await,
            )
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
                if let Some(message) = too_long_sleep(std::slice::from_ref(opcode)) {
                    return refuse_sleep(dispatcher, run_id, *proposal, message).await;
                }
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
                let ops = std::slice::from_ref(opcode);
                if let Some(error) = wait_expression_error(dispatcher, run_id, ops).await? {
                    return refuse_wait(
                        dispatcher,
                        run_id,
                        *proposal,
                        error,
                        backoff_divisor,
                        retry_interval,
                    )
                    .await;
                }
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
            // Go: handleGeneratorWaitForSignal writes the pause and the timeout
            // item; the run resumes when the signal API receives the signal
            // or at the timeout. A signal another run still waits for fails
            // the run (state.ErrSignalConflict).
            SdkDisposition::WaitForSignal(opcode) => {
                if signal_conflicts(dispatcher, run_id, std::slice::from_ref(opcode)).await? {
                    let (_, authority) = (*proposal).into_authority();
                    eprintln!("inngest-service: run {run_id}: {SIGNAL_CONFLICT}");
                    return finalize(
                        "failed",
                        dispatcher
                            .fail_owned_sdk(authority, SIGNAL_CONFLICT.to_owned())
                            .await,
                    );
                }
                eprintln!(
                    "inngest-service: run {run_id} step {} waiting for a signal",
                    opcode.id
                );
                dispatcher
                    .continue_owned_sdk(*proposal)
                    .await
                    .map(|_| ())
                    .map_err(|error| format!("continue run {run_id}: {error}"))
            }
            // Go: handleGeneratorInvokeFunction writes the pause and publishes
            // the invocation event; the run resumes when the invoked run
            // finishes (function.finished) or fails the step at the timeout.
            SdkDisposition::InvokeFunction(opcode) => {
                eprintln!(
                    "inngest-service: run {run_id} step {} invoking a function",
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
                if let Some(message) = too_long_sleep(ops) {
                    return refuse_sleep(dispatcher, run_id, *proposal, message).await;
                }
                if signal_conflicts(dispatcher, run_id, ops).await? {
                    let (_, authority) = (*proposal).into_authority();
                    eprintln!("inngest-service: run {run_id}: {SIGNAL_CONFLICT}");
                    return finalize(
                        "failed",
                        dispatcher
                            .fail_owned_sdk(authority, SIGNAL_CONFLICT.to_owned())
                            .await,
                    );
                }
                if let Some(error) = wait_expression_error(dispatcher, run_id, ops).await? {
                    return refuse_wait(
                        dispatcher,
                        run_id,
                        *proposal,
                        error,
                        backoff_divisor,
                        retry_interval,
                    )
                    .await;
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
                    retry_interval,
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
                        retry_interval,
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
            // Go stores the SDK's own error (resp.StandardError()); the
            // message is kept only where Go has no driver response.
            let message = format!(
                "SDK response not supported or not retriable: {:?}",
                failure.error
            );
            eprintln!("inngest-service: run {run_id}: {message}");
            finalize(
                "failed",
                dispatcher
                    .fail_owned_sdk_response(authority, &failure, message)
                    .await,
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
fn retry_at(
    retry_after: Option<&str>,
    now: i64,
    attempt: u32,
    divisor: u32,
    fixed_interval: Option<Duration>,
) -> Option<i64> {
    if let Some(at) =
        retry_after.and_then(|value| sdk_transport::retry::parse_retry_after_ms(value, now))
    {
        return Some(at);
    }
    if let Some(interval) = fixed_interval {
        let delay = i64::try_from(interval.as_millis()).ok()?;
        return now.checked_add(delay);
    }

    let mut jitter = [0u8; 4];
    getrandom::fill(&mut jitter).ok()?;
    let jitter = u32::from_le_bytes(jitter) % 30_000;
    retry_at_with_jitter(None, now, attempt, divisor, jitter)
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
