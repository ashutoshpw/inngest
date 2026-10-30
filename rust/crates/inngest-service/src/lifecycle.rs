use crate::{
    Config, SHUTDOWN_DRAIN_TIMEOUT, ServiceSession, initialize_resources,
    schedule_dispatch::effect_dispatch::{DispatchError, DispatchResult, EffectDispatcher},
};
use native_step_state::schedule::ScheduleStoreConfig;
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
                self.schedule = schedule_store_config(config);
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
        if let (Some(state), Some(config), None) =
            (&self.state, self.schedule.take(), &self.dispatcher)
        {
            self.dispatcher = Some(tokio::spawn(dispatch_loop(
                state.db.clone(),
                config,
                self.shutdown.clone(),
            )));
        }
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
        // Stop the dispatch loop before the pool closes under it.
        if let Some(mut task) = self.dispatcher.take()
            && tokio::time::timeout_at(tokio::time::Instant::from_std(until), &mut task)
                .await
                .is_err()
        {
            task.abort();
            self.incomplete = true;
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

/// Moves accepted outbox rows into Valkey state/queue until shutdown. Errors are
/// logged and retried; cancellation drops the in-flight future.
async fn dispatch_loop(pool: SqlitePool, config: ScheduleStoreConfig, shutdown: ShutdownContext) {
    let work = async {
        let mut dispatcher = None;
        loop {
            if let Err(error) = dispatch_once(&pool, &config, &mut dispatcher).await {
                eprintln!("inngest-service: effect dispatch: {error}");
                // Reconnect on the next tick rather than reuse a possibly broken connection.
                dispatcher = None;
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

async fn dispatch_once(
    pool: &SqlitePool,
    config: &ScheduleStoreConfig,
    dispatcher: &mut Option<EffectDispatcher>,
) -> Result<(), DispatchError> {
    if dispatcher.is_none() {
        *dispatcher = Some(EffectDispatcher::connect(pool.clone(), config).await?);
    }
    let dispatcher = dispatcher.as_ref().expect("connected above");
    // Drain until idle; Proven/LostClaim may leave more rows behind.
    while matches!(
        dispatcher.dispatch_next().await?,
        DispatchResult::Proven { .. } | DispatchResult::LostClaim
    ) {}
    dispatcher.reconcile().await?;
    Ok(())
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
