use crate::{
    Config, SHUTDOWN_DRAIN_TIMEOUT, ServiceSession, initialize_resources,
    schedule_dispatch::effect_dispatch::{
        DispatchError, DispatchResult, EffectDispatcher as Dispatcher, OperationDispatchResult,
        OwnedSdkError, OwnedSdkFailure, OwnedSdkOutcome, SdkExecutionConfig,
    },
};
use native_step_state::schedule::ScheduleStoreConfig;
use sdk_transport::{sdk_http::AddressPolicy, sdk_response::SdkDisposition};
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
    shutdown: ShutdownContext,
) {
    let work = async {
        let mut last_scavenge = Instant::now();
        loop {
            match shared.get().await {
                Ok((generation, dispatcher)) => {
                    if let Err(error) = worker_once(&dispatcher, &sdk, &mut last_scavenge).await {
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
    last_scavenge: &mut Instant,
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
                handle_outcome(dispatcher, &run_id, outcome).await?;
            }
            _ => return Ok(()),
        }
    }
}

/// Go: executor.Execute -> handleGeneratorResponse. StepRun saves the output
/// and enqueues the next edge; a final result finalizes the run.
async fn handle_outcome(
    dispatcher: &Dispatcher,
    run_id: &str,
    outcome: OwnedSdkOutcome,
) -> Result<(), String> {
    let finalize = |what: &'static str, result: Result<_, OwnedSdkError>| {
        result
            .map(|result| eprintln!("inngest-service: run {run_id} {what}: {result:?}"))
            .map_err(|error| format!("finalize run {run_id}: {error}"))
    };
    match outcome {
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
            // Go would save the step error and replay it to the SDK; that
            // error-continuation path has no service glue yet, so fail loudly
            // rather than redeliver forever.
            SdkDisposition::StepFailed(opcode) => {
                let message = format!(
                    "step {} failed: {}",
                    opcode.id,
                    opcode.error.as_ref().map_or("", |e| e.message.as_str())
                );
                eprintln!("inngest-service: run {run_id}: {message}");
                let (_, authority) = (*proposal).into_authority();
                finalize(
                    "failed",
                    dispatcher.fail_owned_sdk(authority, message).await,
                )
            }
            // Retry with attempt+1 (Go: queue Requeue + backoff) has no service
            // glue; leave the item to lease expiry and scavenging.
            SdkDisposition::StepError(opcode) => Err(format!(
                "run {run_id}: step {} errored; retry unsupported",
                opcode.id
            )),
        },
        OwnedSdkOutcome::Failure(failed) => {
            let OwnedSdkFailure {
                failure, authority, ..
            } = failed;
            if failure.retryable() {
                return Err(format!(
                    "run {run_id}: retryable SDK failure {:?}; retry unsupported",
                    failure.error
                ));
            }
            // Non-retriable (x-inngest-no-retry) or an unsupported opcode:
            // finalize as failed instead of redelivering.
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
