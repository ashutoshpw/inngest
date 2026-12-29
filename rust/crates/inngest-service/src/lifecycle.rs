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
    pause_store::PauseKeys,
    queue_store::QueueKeys,
    retry::{RetryFacts, RetryReason},
    run_state::RunStateKeys,
    schedule::ScheduleStoreConfig,
};
use sdk_transport::{
    sdk_http::AddressPolicy,
    sdk_response::{GeneratorOpcode, SdkDisposition, StepErrorAction},
};
use sqlx::{Connection, Row, Sqlite, SqlitePool, Transaction};
use std::{
    future::{Future, IntoFuture},
    io,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};
use tokio::{
    net::TcpListener,
    sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc},
    task::JoinSet,
};

const DISPATCH_POLL_INTERVAL: Duration = Duration::from_millis(200);
const DIRECT_DISPATCH_DRAIN_BATCH: usize = 32;
const DIRECT_IDLE_RECOVERY_INTERVAL: Duration = Duration::from_secs(1);
const DIRECT_TERMINAL_RECOVERY_PAGE: usize = 64;
const DEFAULT_TICK_INTERVAL: Duration = Duration::from_millis(150);
const CRON_POLL_INTERVAL: Duration = Duration::from_millis(500);
const CRON_HEALTH_CHECK_INTERVAL: Duration = Duration::from_secs(60);
const SCAVENGE_INTERVAL: Duration = Duration::from_secs(5);
const DIRECT_KEYSPACE_PREFIX: &str = "rust-direct";
const SESSION_LEASE_MS: i64 = 30_000;
const SESSION_RENEW_INTERVAL: Duration = Duration::from_secs(10);
const SESSION_SQL_DEADLINE: Duration = Duration::from_secs(2);
/// Go `constraintapi.ConcurrencyLimitRetryAfter`.
const DIRECT_FN_CONCURRENCY_RETRY_MS: i64 = 2_000;
const OWNER_SCAN_PAGE: i64 = 128;
const TRACE_RECEIPT_RECOVERY_PAGE: usize = 16;

#[derive(Default)]
struct DirectDrainBudget {
    progressed_passes: usize,
}

#[derive(Debug, Eq, PartialEq)]
enum DirectDrainAction {
    Idle,
    Continue,
    Yield,
}

impl DirectDrainBudget {
    fn after_pass(&mut self, progressed: bool) -> DirectDrainAction {
        if !progressed {
            self.progressed_passes = 0;
            return DirectDrainAction::Idle;
        }

        self.progressed_passes += 1;
        if self.progressed_passes >= DIRECT_DISPATCH_DRAIN_BATCH {
            self.progressed_passes = 0;
            DirectDrainAction::Yield
        } else {
            DirectDrainAction::Continue
        }
    }
}

struct DirectRecoveryCadence {
    next_poll: Instant,
}

impl DirectRecoveryCadence {
    fn new(now: Instant) -> Self {
        Self { next_poll: now }
    }

    fn due(&self, now: Instant) -> bool {
        now >= self.next_poll
    }

    fn complete_poll(&mut self, now: Instant, more_work: bool) {
        self.next_poll = if more_work {
            now
        } else {
            now + DIRECT_IDLE_RECOVERY_INTERVAL
        };
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SessionMode {
    Auto,
    Legacy,
    Direct,
}

/// A durable store identity is persisted in SQLite on the first direct opt-in.
/// Every direct Valkey subsystem derives its own cluster tag from that same ID,
/// so restarts reconnect to the same data while independent databases cannot
/// collide in one Valkey deployment.
#[derive(Clone, Debug)]
pub(crate) struct DirectKeyspace {
    pub queue: QueueKeys,
    pub state: RunStateKeys,
    pub pause: PauseKeys,
}

impl DirectKeyspace {
    pub(crate) fn from_store_id(store_id: String) -> Result<Self, String> {
        uuid::Uuid::parse_str(&store_id)
            .map_err(|_| "direct store identity is malformed".to_owned())?;
        let prefix = format!("{DIRECT_KEYSPACE_PREFIX}:{store_id}");
        Ok(Self {
            queue: QueueKeys {
                prefix: format!("{prefix}:queue"),
            },
            state: RunStateKeys {
                prefix: format!("{prefix}:estate"),
                sharded: true,
            },
            pause: PauseKeys::new(format!("{prefix}:state")),
        })
    }
}

#[derive(Clone)]
pub(crate) struct SessionLease {
    pool: SqlitePool,
    session_id: String,
    mode: SessionMode,
}

impl SessionLease {
    async fn acquire(
        pool: &SqlitePool,
        mode: SessionMode,
    ) -> Result<(Self, Option<DirectKeyspace>), String> {
        Self::acquire_with_ids(
            pool,
            mode,
            uuid::Uuid::new_v4().to_string(),
            uuid::Uuid::new_v4().to_string(),
            wall_now_ms(),
        )
        .await
    }

    async fn acquire_with_ids(
        pool: &SqlitePool,
        mode: SessionMode,
        session_id: String,
        proposed_store_id: String,
        now_ms: i64,
    ) -> Result<(Self, Option<DirectKeyspace>), String> {
        let operation = async {
            let mut connection = pool
                .acquire()
                .await
                .map_err(|_| "could not open service ownership transaction".to_owned())?;
            let mut transaction = connection
                .begin_with("BEGIN IMMEDIATE")
                .await
                .map_err(|_| "could not lock service ownership state".to_owned())?;

            let result = async {
                sqlx::query("DELETE FROM native_service_sessions WHERE lease_until_ms <= ?")
                    .bind(now_ms)
                    .execute(&mut *transaction)
                    .await
                    .map_err(|_| "could not expire stale service ownership leases".to_owned())?;
                let mode = resolve_session_mode(&mut transaction, mode, now_ms).await?;
                let conflicting: i64 = sqlx::query_scalar(
                    "SELECT EXISTS(
                         SELECT 1 FROM native_service_sessions WHERE mode <> ?
                     )",
                )
                .bind(mode.as_str())
                .fetch_one(&mut *transaction)
                .await
                .map_err(|_| "could not read service ownership leases".to_owned())?;
                if conflicting != 0 {
                    return Err(match mode {
                        SessionMode::Auto => "automatic worker mode could not be resolved".to_owned(),
                        SessionMode::Direct => {
                            "an active legacy service session owns this SQLite store".to_owned()
                        }
                        SessionMode::Legacy => {
                            "an active direct service session owns this SQLite store".to_owned()
                        }
                    });
                }

                let keyspace = match mode {
                    SessionMode::Auto => {
                        return Err("automatic worker mode could not be resolved".to_owned());
                    }
                    SessionMode::Legacy => {
                        let has_direct_store: i64 = sqlx::query_scalar(
                            "SELECT EXISTS(SELECT 1 FROM native_direct_store WHERE singleton = 1)",
                        )
                        .fetch_one(&mut *transaction)
                        .await
                        .map_err(|_| "could not read direct store ownership".to_owned())?;
                        if has_direct_store != 0 {
                            return Err(
                                "this SQLite store is direct-owned; start with --direct-worker (verified downgrade is not available)"
                                    .to_owned(),
                            );
                        }
                        None
                    }
                    SessionMode::Direct => {
                        let existing: Option<String> = sqlx::query_scalar(
                            "SELECT store_id FROM native_direct_store WHERE singleton = 1",
                        )
                        .fetch_optional(&mut *transaction)
                        .await
                        .map_err(|_| "could not read direct store identity".to_owned())?;
                        let (store_id, restarting) = match existing {
                            Some(existing) => (existing, true),
                            None => {
                                assert_no_legacy_runs(&mut transaction, false).await?;
                                if crate::store_mode::has_application_data(&mut transaction).await? {
                                    return Err(
                                        "unmarked SQLite store contains application or workflow data; review and apply the offline store transition command (`inngest store transition`) before starting with --direct-worker"
                                            .to_owned(),
                                    );
                                }
                                uuid::Uuid::parse_str(&proposed_store_id)
                                    .map_err(|_| "direct store identity is malformed".to_owned())?;
                                sqlx::query(
                                    "INSERT INTO native_direct_store(singleton, store_id, created_at_ms)
                                     VALUES (1, ?, ?)",
                                )
                                .bind(&proposed_store_id)
                                .bind(now_ms)
                                .execute(&mut *transaction)
                                .await
                                .map_err(|_| "could not persist direct store identity".to_owned())?;
                                (proposed_store_id, false)
                            }
                        };
                        if restarting {
                            assert_no_legacy_runs(&mut transaction, true).await?;
                        }
                        Some(DirectKeyspace::from_store_id(store_id)?)
                    }
                };

                sqlx::query(
                    "INSERT INTO native_service_sessions(session_id, mode, lease_until_ms, created_at_ms)
                     VALUES (?, ?, ?, ?)",
                )
                .bind(&session_id)
                .bind(mode.as_str())
                .bind(now_ms.saturating_add(SESSION_LEASE_MS))
                .bind(now_ms)
                .execute(&mut *transaction)
                .await
                .map_err(|_| "could not record service ownership lease".to_owned())?;
                Ok((mode, keyspace))
            }
            .await;

            match result {
                Ok((mode, keyspace)) => {
                    transaction
                        .commit()
                        .await
                        .map_err(|_| "could not commit service ownership lease".to_owned())?;
                    Ok((
                        Self {
                            pool: pool.clone(),
                            session_id,
                            mode,
                        },
                        keyspace,
                    ))
                }
                Err(error) => {
                    transaction
                        .rollback()
                        .await
                        .map_err(|_| "could not roll back service ownership lease".to_owned())?;
                    Err(error)
                }
            }
        };
        tokio::time::timeout(SESSION_SQL_DEADLINE, operation)
            .await
            .map_err(|_| "service ownership startup exceeded its SQL deadline".to_owned())?
    }

    async fn renew(&self) -> Result<bool, String> {
        let now_ms = wall_now_ms();
        let operation = sqlx::query(
            "UPDATE native_service_sessions SET lease_until_ms = ?
             WHERE session_id = ? AND mode = ? AND lease_until_ms > ?",
        )
        .bind(now_ms.saturating_add(SESSION_LEASE_MS))
        .bind(&self.session_id)
        .bind(self.mode.as_str())
        .bind(now_ms)
        .execute(&self.pool);
        let changed = tokio::time::timeout(SESSION_SQL_DEADLINE, operation)
            .await
            .map_err(|_| "service ownership renewal exceeded its SQL deadline".to_owned())?
            .map_err(|_| "could not renew service ownership lease".to_owned())?
            .rows_affected();
        Ok(changed == 1)
    }

    async fn release(&self) -> Result<(), String> {
        tokio::time::timeout(
            SESSION_SQL_DEADLINE,
            sqlx::query("DELETE FROM native_service_sessions WHERE session_id = ? AND mode = ?")
                .bind(&self.session_id)
                .bind(self.mode.as_str())
                .execute(&self.pool),
        )
        .await
        .map_err(|_| "service ownership release exceeded its SQL deadline".to_owned())?
        .map_err(|_| "could not release service ownership lease".to_owned())?;
        Ok(())
    }
}

impl SessionMode {
    fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Legacy => "legacy",
            Self::Direct => "direct",
        }
    }
}

/// Resolves startup under the caller's immediate transaction lock. A durable
/// direct marker is authoritative. Without one, active legacy leases,
/// unfinished legacy-owned work, or existing application/workflow rows keep
/// automatic mode on legacy. Explicit direct startup also refuses populated
/// unmarked stores; they must pass through the offline transition command.
/// A missing marker alongside direct ownership is corruption and must fail closed.
async fn resolve_session_mode(
    transaction: &mut Transaction<'_, Sqlite>,
    requested: SessionMode,
    now_ms: i64,
) -> Result<SessionMode, String> {
    let active_modes: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT mode FROM native_service_sessions WHERE lease_until_ms > ?",
    )
    .bind(now_ms)
    .fetch_all(&mut **transaction)
    .await
    .map_err(|_| "could not inspect active service ownership modes".to_owned())?;
    if active_modes
        .iter()
        .any(|mode| mode != "legacy" && mode != "direct")
    {
        return Err("an active service lease has an unknown owner mode".to_owned());
    }

    let direct_store_ids: Vec<String> = sqlx::query_scalar(
        "SELECT store_id FROM native_direct_store WHERE singleton = 1 ORDER BY singleton",
    )
    .fetch_all(&mut **transaction)
    .await
    .map_err(|_| "could not inspect direct store ownership".to_owned())?;
    if direct_store_ids.len() > 1 {
        return Err("direct store identity is malformed".to_owned());
    }
    let has_direct_marker = direct_store_ids.first().is_some();
    if let Some(store_id) = direct_store_ids.first() {
        uuid::Uuid::parse_str(store_id)
            .map_err(|_| "direct store identity is malformed".to_owned())?;
    } else {
        if active_modes.iter().any(|mode| mode == "direct") {
            return Err(
                "a live direct service lease exists without the durable direct store marker"
                    .to_owned(),
            );
        }
        let direct_owner_exists: i64 = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM native_run_owners WHERE owner = 'direct')",
        )
        .fetch_one(&mut **transaction)
        .await
        .map_err(|_| "could not inspect direct run ownership".to_owned())?;
        if direct_owner_exists != 0 {
            return Err(
                "direct-owned run records exist without the durable direct store marker".to_owned(),
            );
        }
    }

    if requested != SessionMode::Auto {
        return Ok(requested);
    }
    if has_direct_marker {
        return Ok(SessionMode::Direct);
    }
    if active_modes.iter().any(|mode| mode == "legacy")
        || crate::store_mode::has_application_data(transaction).await?
        || has_unfinished_legacy_work(transaction).await?
    {
        Ok(SessionMode::Legacy)
    } else {
        Ok(SessionMode::Direct)
    }
}

async fn has_unfinished_legacy_work(
    transaction: &mut Transaction<'_, Sqlite>,
) -> Result<bool, String> {
    if has_unrecoverable_active_run(transaction, false).await? {
        return Ok(true);
    }
    let pending_legacy_schedule: i64 = sqlx::query_scalar(
        "SELECT EXISTS(
             SELECT 1 FROM native_outbox o
             LEFT JOIN native_run_owners ro ON ro.outbox_id = o.id
             WHERE o.kind = 'schedule_run' AND o.outcome IS NULL
               AND o.completed_at IS NULL
               AND (ro.owner IS NULL OR ro.owner = 'legacy')
         )",
    )
    .fetch_one(&mut **transaction)
    .await
    .map_err(|_| "could not inspect unfinished legacy schedule work".to_owned())?;
    Ok(pending_legacy_schedule != 0)
}

async fn assert_no_legacy_runs(
    transaction: &mut Transaction<'_, Sqlite>,
    allow_untouched_legacy: bool,
) -> Result<(), String> {
    if has_unrecoverable_active_run(transaction, allow_untouched_legacy).await? {
        return Err("direct mode requires legacy-owned runs to drain first".to_owned());
    }
    let pending_legacy_schedules: i64 = sqlx::query_scalar(
        "SELECT EXISTS(
             SELECT 1 FROM native_outbox o
             LEFT JOIN native_run_owners ro ON ro.outbox_id = o.id
             WHERE o.kind = 'schedule_run' AND o.outcome IS NULL
               AND o.completed_at IS NULL
               AND (ro.owner IS NULL OR ro.owner = 'legacy')
               AND (? = 0 OR ro.owner IS NULL OR o.recovery_halt IS NOT NULL
                    OR o.attempts <> 0 OR o.claim_token IS NOT NULL
                    OR o.claim_until IS NOT NULL OR o.claim_until_ms IS NOT NULL
                    OR o.prepared_payload IS NOT NULL OR o.prepared_sha256 IS NOT NULL
                    OR o.had_unknown <> 0)
         )",
    )
    .bind(i64::from(allow_untouched_legacy))
    .fetch_one(&mut **transaction)
    .await
    .map_err(|_| "could not inspect legacy schedule ownership".to_owned())?;
    if pending_legacy_schedules != 0 {
        return Err("direct mode requires legacy schedule assignments to drain first".to_owned());
    }
    Ok(())
}

/// Runs a bounded-page scan of active run identities, looking up their
/// immutable schedule owner before admitting a mode transition. Pages keep
/// startup memory bounded even if a store has a large backlog.
async fn has_unrecoverable_active_run(
    transaction: &mut Transaction<'_, Sqlite>,
    allow_untouched_legacy: bool,
) -> Result<bool, String> {
    let mut after_rowid = 0_i64;
    loop {
        let rows = sqlx::query(
            "SELECT rowid, run_id FROM native_run_status
             WHERE rowid > ? AND status IN ('queued', 'running')
             ORDER BY rowid LIMIT ?",
        )
        .bind(after_rowid)
        .bind(OWNER_SCAN_PAGE)
        .fetch_all(&mut **transaction)
        .await
        .map_err(|_| "could not inspect active run ownership".to_owned())?;
        if rows.is_empty() {
            return Ok(false);
        }
        after_rowid = rows
            .last()
            .and_then(|row| row.try_get::<i64, _>("rowid").ok())
            .ok_or_else(|| "active run ownership row is malformed".to_owned())?;
        for row in &rows {
            let bytes: Vec<u8> = row
                .try_get("run_id")
                .map_err(|_| "active run identity is malformed".to_owned())?;
            let bytes: [u8; 16] = bytes
                .try_into()
                .map_err(|_| "active run identity is malformed".to_owned())?;
            let run_id = ulid::Ulid::from_bytes(bytes).to_string();
            let owner: Option<String> =
                sqlx::query_scalar("SELECT owner FROM native_run_owners WHERE run_id = ?")
                    .bind(run_id)
                    .fetch_optional(&mut **transaction)
                    .await
                    .map_err(|_| "could not read active run owner".to_owned())?;
            let direct_owner = owner.as_deref() == Some("direct");
            let recoverable_legacy = allow_untouched_legacy
                && owner.as_deref() == Some("legacy")
                && has_untouched_legacy_schedule(
                    transaction,
                    &ulid::Ulid::from_bytes(bytes).to_string(),
                )
                .await?;
            if !direct_owner && !recoverable_legacy {
                return Ok(true);
            }
        }
        if rows.len() < OWNER_SCAN_PAGE as usize {
            return Ok(false);
        }
    }
}

async fn has_untouched_legacy_schedule(
    transaction: &mut Transaction<'_, Sqlite>,
    run_id: &str,
) -> Result<bool, String> {
    sqlx::query_scalar(
        "SELECT EXISTS(
             SELECT 1 FROM native_run_owners ro
             JOIN native_outbox o ON o.id = ro.outbox_id
             WHERE ro.run_id = ? AND ro.owner = 'legacy' AND o.kind = 'schedule_run'
               AND o.outcome IS NULL AND o.completed_at IS NULL AND o.recovery_halt IS NULL
               AND o.attempts = 0 AND o.claim_token IS NULL AND o.claim_until IS NULL
               AND o.claim_until_ms IS NULL AND o.prepared_payload IS NULL
               AND o.prepared_sha256 IS NULL AND o.had_unknown = 0
         )",
    )
    .bind(run_id)
    .fetch_one(&mut **transaction)
    .await
    .map_err(|_| "could not inspect recoverable direct schedule ownership".to_owned())
}

fn wall_now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |time| time.as_millis().min(i64::MAX as u128) as i64)
}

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
    /// Selects the worker mode atomically when the durable store lease is
    /// acquired. Fresh stores start direct; unmarked stores with existing
    /// application data stay on the legacy dispatcher.
    pub fn new(shutdown: ShutdownContext) -> Self {
        Self::new_with_mode(shutdown, SessionMode::Auto)
    }

    /// Selects the worker mode atomically when the durable store lease is
    /// acquired. This named alias makes CLI intent explicit.
    pub fn new_auto(shutdown: ShutdownContext) -> Self {
        Self::new(shutdown)
    }

    /// Explicitly keeps the compatibility dispatcher for this service session.
    pub fn new_legacy(shutdown: ShutdownContext) -> Self {
        Self::new_with_mode(shutdown, SessionMode::Legacy)
    }

    /// Explicitly opts one service session into a durable, per-SQLite-store
    /// native keyspace.
    pub fn new_direct(shutdown: ShutdownContext) -> Self {
        Self::new_with_mode(shutdown, SessionMode::Direct)
    }

    pub fn is_direct_worker(&self) -> bool {
        self.mode == SessionMode::Direct
    }

    fn new_with_mode(shutdown: ShutdownContext, mode: SessionMode) -> Self {
        Self {
            mode,
            direct_keyspace: None,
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
            lease_renewal: None,
            lease_stop: None,
            role_lease: None,
            connect_dispatcher: None,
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
        let requested_mode = self.mode;
        let result = tokio::select! {
            biased;
            result = shutdown => { self.shutdown.begin_stop(); return result.map(|()| false); }
            result = async {
                let state = initialize_resources(config, &mut self.valkey, &mut self.db).await?;
                let (lease, keyspace) = SessionLease::acquire(&state.db, requested_mode).await?;
                Ok::<_, String>((state, lease, keyspace))
            } => result,
        };
        match result {
            Ok((mut state, lease, keyspace)) => {
                let mode = lease.mode;
                self.mode = mode;
                state.direct_keyspace = keyspace.clone();
                self.direct_keyspace = keyspace;
                self.start_lease_renewal(lease);
                self.schedule = (mode == SessionMode::Legacy)
                    .then(|| schedule_store_config(config))
                    .flatten()
                    .map(|store| {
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

    fn start_lease_renewal(&mut self, lease: SessionLease) {
        let (stop, mut stopped) = tokio::sync::watch::channel(false);
        let shutdown = self.shutdown.clone();
        self.role_lease = Some(lease.clone());
        self.lease_stop = Some(stop);
        self.lease_renewal = Some(tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    changed = stopped.changed() => {
                        if changed.is_err() || *stopped.borrow_and_update() {
                            break;
                        }
                    }
                    () = tokio::time::sleep(SESSION_RENEW_INTERVAL) => {
                        match lease.renew().await {
                            Ok(true) => {}
                            Ok(false) => {
                                eprintln!("inngest-service: service ownership lease was lost");
                                shutdown.begin_stop();
                                return;
                            }
                            Err(error) => {
                                eprintln!("inngest-service: service ownership lease renewal failed: {error}");
                                shutdown.begin_stop();
                                return;
                            }
                        }
                    }
                }
            }
        }));
    }

    /// Spawns the outbox dispatch loop. Go: executor.Service.Run runs the
    /// scheduling loop beside the API. Call after `initialize`, before `serve`.
    pub fn start_dispatcher(&mut self) {
        if self.mode == SessionMode::Direct {
            let (Some(state), Some(keyspace), None) =
                (&self.state, &self.direct_keyspace, &self.dispatcher)
            else {
                return;
            };
            let Some(config) = schedule_store_config_from_valkey(&state.valkey_config) else {
                eprintln!("inngest-service: direct Valkey address is invalid");
                self.shutdown.begin_stop();
                return;
            };
            self.dispatcher = Some(tokio::spawn(direct_dispatch_loop(
                state.db.clone(),
                state.valkey_config.clone(),
                config,
                keyspace.clone(),
                self.shutdown.clone(),
            )));
            return;
        }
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
        if self.mode == SessionMode::Direct {
            let (Some(state), Some(keyspace), None) =
                (&self.state, &self.direct_keyspace, &self.worker)
            else {
                return Ok(());
            };
            native_step_state::queue_consumer::validate_worker_count(self.queue_workers)
                .map_err(|error| error.to_string())?;
            self.worker = Some(tokio::spawn(direct_worker_loop(
                state.db.clone(),
                state.valkey_config.clone(),
                DirectWorkerOptions {
                    keyspace: keyspace.clone(),
                    signing_key: crate::auth::normalize_key(&config.signing_key)
                        .as_bytes()
                        .to_vec(),
                    address_policy,
                    run_limits: state.run_limits.clone(),
                    connect_dispatcher: self.connect_dispatcher.clone(),
                    workers: self.queue_workers,
                    retry_backoff_divisor: self.retry_backoff_divisor,
                    tick_interval: self.tick_interval,
                    retry_interval: self.retry_interval,
                },
                self.shutdown.clone(),
            )));
            return Ok(());
        }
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

    /// Installs the direct Connect worker dispatcher before queue consumption
    /// starts. The Connect API installs its durable response store first.
    pub fn install_connect_gateway(
        &mut self,
        gateway: &crate::connect_gateway::DevConnectGateway,
    ) -> Result<(), String> {
        if self.mode != SessionMode::Direct {
            return Err("Connect dispatch requires the direct worker mode".to_owned());
        }
        if self.worker.is_some() {
            return Err("Connect dispatch must be installed before the worker starts".to_owned());
        }
        self.connect_dispatcher = Some(gateway.dispatcher());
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
        for mut task in tasks.into_iter().flatten() {
            match tokio::time::timeout_at(tokio::time::Instant::from_std(until), &mut task).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) => self.incomplete = true,
                Err(_) => {
                    task.abort();
                    let _ = task.await;
                    self.incomplete = true;
                }
            }
        }
        if let Some(stop) = self.lease_stop.take() {
            stop.send_replace(true);
        }
        if let Some(mut renewal) = self.lease_renewal.take() {
            match tokio::time::timeout_at(tokio::time::Instant::from_std(until), &mut renewal).await
            {
                Ok(Ok(())) => {}
                Ok(Err(_)) => self.incomplete = true,
                Err(_) => {
                    renewal.abort();
                    let _ = renewal.await;
                    self.incomplete = true;
                }
            }
        }
        let lease_release = if let Some(lease) = self.role_lease.take() {
            match tokio::time::timeout_at(tokio::time::Instant::from_std(until), lease.release())
                .await
            {
                Ok(result) => result,
                Err(_) => {
                    self.incomplete = true;
                    Err("service ownership release exceeded shutdown deadline".to_owned())
                }
            }
        } else {
            Ok(())
        };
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
        lease_release?;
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
    schedule_store_config_from_valkey(&config.valkey)
}

fn schedule_store_config_from_valkey(valkey: &crate::ValkeyConfig) -> Option<ScheduleStoreConfig> {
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

/// Owns the isolated direct schedule, event-resume and terminal-recovery
/// loops. Every native write uses a keyset derived from the durable SQLite
/// store identity; legacy queue items remain in their default slot.
async fn direct_dispatch_loop(
    pool: SqlitePool,
    valkey_config: crate::ValkeyConfig,
    schedule_config: ScheduleStoreConfig,
    keyspace: DirectKeyspace,
    shutdown: ShutdownContext,
) {
    let work_shutdown = shutdown.clone();
    let work = async move {
        loop {
            let connection = match crate::valkey::data_connection(&valkey_config).await {
                Ok(connection) => connection,
                Err(error) => {
                    eprintln!("inngest-service: direct Valkey connect: {error}");
                    tokio::time::sleep(DISPATCH_POLL_INTERVAL).await;
                    continue;
                }
            };
            if let Err(error) = crate::direct_fence::reconcile_consumed_cancel_fences(
                &pool,
                &connection,
                &keyspace.state,
                &keyspace.pause,
                &keyspace.queue,
            )
            .await
            {
                eprintln!("inngest-service: reconcile direct cancellation fences: {error}");
                tokio::time::sleep(DISPATCH_POLL_INTERVAL).await;
                continue;
            }
            let executor = direct_executor(connection.clone(), &keyspace);
            let scheduler =
                crate::schedule_dispatch::direct::DirectScheduleConsumer::new_with_all_keys(
                    pool.clone(),
                    connection.clone(),
                    keyspace.state.clone(),
                    keyspace.pause.clone(),
                    keyspace.queue.clone(),
                );
            let events = crate::event_delivery::DirectEventDeliveryStore::new(pool.clone());
            let signals = crate::direct_signal::DirectSignalDelivery::new(pool.clone());
            let finalizer = crate::schedule_dispatch::effect_dispatch::direct_terminal::
                DirectTerminalFinalizer::new_with_keyspaces(
                    pool.clone(),
                    connection.clone(),
                    keyspace.queue.clone(),
                    keyspace.state.clone(),
                    keyspace.pause.clone(),
                );
            let fn_concurrency = crate::direct_fn_concurrency::DirectFnConcurrency::new(
                pool.clone(),
                connection.clone(),
                keyspace.queue.clone(),
            );
            let mut resumer = Resumer::new_direct(
                pool.clone(),
                schedule_config.clone(),
                keyspace.state.clone(),
                keyspace.pause.clone(),
                keyspace.queue.clone(),
            );
            let mut trace_receipt_after: Option<String> = None;
            let mut fn_concurrency_cursor = 0;
            let mut drain_budget = DirectDrainBudget::default();
            let mut next_resumer_poll = Instant::now();
            let mut recovery_cadence = DirectRecoveryCadence::new(Instant::now());

            loop {
                let mut reconnect = false;
                for _ in 0..DIRECT_DISPATCH_DRAIN_BATCH {
                    if work_shutdown.until().is_some() {
                        return;
                    }
                    let mut progressed = false;
                    match scheduler.dispatch_cancelled_batch().await {
                        Ok(outcomes) => {
                            progressed |= outcomes.iter().any(|outcome| {
                                matches!(
                                    outcome,
                                    crate::schedule_dispatch::direct::DirectScheduleOutcome::Applied { .. }
                                        | crate::schedule_dispatch::direct::DirectScheduleOutcome::Skipped { .. }
                                )
                            });
                        }
                        Err(error) => {
                            eprintln!(
                                "inngest-service: direct cancellation schedule dispatch: {error}"
                            );
                            reconnect = true;
                        }
                    }
                    if !reconnect {
                        let schedule_result = scheduler.dispatch_next().await;
                        match schedule_result {
                            Ok(
                                crate::schedule_dispatch::direct::DirectScheduleOutcome::Applied {
                                    ..
                                }
                                | crate::schedule_dispatch::direct::DirectScheduleOutcome::Skipped {
                                    ..
                                },
                            ) => {
                                progressed = true;
                            }
                            Ok(
                                crate::schedule_dispatch::direct::DirectScheduleOutcome::NeedsClaim {
                                    ..
                                },
                            ) => {}
                            Ok(_) => {}
                            Err(error) => {
                                eprintln!("inngest-service: direct schedule dispatch: {error}");
                                reconnect = true;
                            }
                        }
                    }
                    if !reconnect {
                        let event_result =
                            events.deliver_next(&executor, crate::pause::now_ms()).await;
                        match event_result {
                            Ok(Some(_)) => progressed = true,
                            Ok(None) => {}
                            Err(error) => {
                                eprintln!("inngest-service: direct event delivery: {error}");
                                reconnect = true;
                            }
                        }
                    }
                    if !reconnect {
                        let signal_result = signals
                            .deliver_next(&executor, crate::pause::now_ms())
                            .await;
                        match signal_result {
                            Ok(Some(crate::direct_signal::DirectSignalOutcome::InFlight))
                            | Ok(None) => {}
                            Ok(Some(_)) => progressed = true,
                            Err(error) => {
                                eprintln!("inngest-service: direct signal delivery: {error}");
                                reconnect = true;
                            }
                        }
                    }
                    if !reconnect && Instant::now() >= next_resumer_poll {
                        if let Err(error) = resumer.settle_due().await {
                            eprintln!("inngest-service: direct pause settlement: {error}");
                            reconnect = true;
                        }
                        next_resumer_poll = Instant::now() + DISPATCH_POLL_INTERVAL;
                    }
                    if !reconnect && recovery_cadence.due(Instant::now()) {
                        let mut recovery_progress = false;
                        let mut recovery_more = false;
                        match finalizer
                            .recover_pending_page(DIRECT_TERMINAL_RECOVERY_PAGE)
                            .await
                        {
                            Ok(recovered) => {
                                recovery_progress |= recovered > 0;
                                recovery_more |= recovered == DIRECT_TERMINAL_RECOVERY_PAGE;
                            }
                            Err(error) => {
                                eprintln!("inngest-service: direct terminal recovery: {error}");
                                reconnect = true;
                            }
                        }
                        if !reconnect {
                            let fn_result = fn_concurrency
                                .recover_terminal_releases(
                                    &finalizer,
                                    fn_concurrency_cursor,
                                    DIRECT_TERMINAL_RECOVERY_PAGE,
                                )
                                .await;
                            match fn_result {
                                Ok((cursor, recovered)) => {
                                    fn_concurrency_cursor = cursor;
                                    recovery_progress |= recovered > 0;
                                    recovery_more |= cursor != 0;
                                }
                                Err(error) => {
                                    eprintln!(
                                        "inngest-service: direct function concurrency recovery: {error}"
                                    );
                                    reconnect = true;
                                }
                            }
                        }
                        if !reconnect {
                            let trace_result = crate::run_trace::pending_trace_receipt_run_page(
                                &pool,
                                trace_receipt_after.as_deref(),
                                TRACE_RECEIPT_RECOVERY_PAGE,
                            )
                            .await;
                            match trace_result {
                                Ok(run_ids) if run_ids.is_empty() => trace_receipt_after = None,
                                Ok(run_ids) => {
                                    recovery_more |= run_ids.len() == TRACE_RECEIPT_RECOVERY_PAGE;
                                    let mut projection_failed = false;
                                    for run_id in &run_ids {
                                        match crate::run_trace::project_pending_trace_receipts(
                                            &pool, run_id,
                                        )
                                        .await
                                        {
                                            Ok(projected) => {
                                                recovery_progress |= projected > 0;
                                            }
                                            Err(error) => {
                                                eprintln!(
                                                    "inngest-service: run {run_id}: project recovered trace receipt: {error}"
                                                );
                                                reconnect = true;
                                                projection_failed = true;
                                                break;
                                            }
                                        }
                                    }
                                    if !projection_failed {
                                        trace_receipt_after = run_ids.last().cloned();
                                    }
                                }
                                Err(error) => {
                                    eprintln!(
                                        "inngest-service: list pending trace receipts: {error}"
                                    );
                                    reconnect = true;
                                }
                            }
                        }
                        progressed |= recovery_progress;
                        if !reconnect {
                            recovery_cadence
                                .complete_poll(Instant::now(), recovery_progress || recovery_more);
                        }
                    }
                    if reconnect {
                        break;
                    }
                    match drain_budget.after_pass(progressed) {
                        DirectDrainAction::Idle => {
                            tokio::time::sleep(DISPATCH_POLL_INTERVAL).await;
                            break;
                        }
                        DirectDrainAction::Continue => {}
                        DirectDrainAction::Yield => tokio::task::yield_now().await,
                    }
                }
                if reconnect {
                    if work_shutdown.until().is_some() {
                        return;
                    }
                    // A broken dependency must not turn a persistent failure
                    // into a hot reconnect loop.
                    tokio::time::sleep(DISPATCH_POLL_INTERVAL).await;
                    break;
                }
            }
        }
    };
    if !drain_direct_dispatch_work(&shutdown, work).await {
        // Dropping the work future drops its JoinSet and cancels any remaining
        // child finalizers after the bounded shutdown drain window.
        eprintln!("inngest-service: direct dispatcher shutdown drain deadline elapsed");
    }
}

async fn drain_direct_dispatch_work(
    shutdown: &ShutdownContext,
    work: impl Future<Output = ()>,
) -> bool {
    tokio::pin!(work);
    tokio::select! {
        biased;
        _ = shutdown.cancelled() => {
            let deadline = shutdown.until().unwrap_or_else(Instant::now);
            tokio::time::timeout_at(
                tokio::time::Instant::from_std(deadline),
                &mut work,
            )
            .await
            .is_ok()
        }
        _ = &mut work => true,
    }
}

struct DirectWorkerOptions {
    keyspace: DirectKeyspace,
    signing_key: Vec<u8>,
    address_policy: AddressPolicy,
    run_limits: crate::run_limits::SharedRunLimitOverrides,
    connect_dispatcher: Option<Arc<dyn crate::connect_api::ConnectDispatcher>>,
    workers: usize,
    retry_backoff_divisor: u32,
    tick_interval: Duration,
    retry_interval: Option<Duration>,
}

struct DirectWorkerContext<C> {
    pool: SqlitePool,
    keyspace: DirectKeyspace,
    connection: C,
    adapter: crate::direct_worker::DirectRequestAdapter<C>,
    finalizer:
        crate::schedule_dispatch::effect_dispatch::direct_terminal::DirectTerminalFinalizer<C>,
    fn_concurrency: crate::direct_fn_concurrency::DirectFnConcurrency<C>,
    admission: crate::direct_admission::DirectAdmission<C>,
    lease_duration: Duration,
}

/// Runs the native queue consumer for one direct-owned keyspace. A connection
/// failure closes this consumer instance; the outer loop reconnects without
/// changing the durable store identity or allowing legacy queue items in.
async fn direct_worker_loop(
    pool: SqlitePool,
    valkey_config: crate::ValkeyConfig,
    options: DirectWorkerOptions,
    shutdown: ShutdownContext,
) {
    let DirectWorkerOptions {
        keyspace,
        signing_key,
        address_policy,
        run_limits,
        connect_dispatcher,
        workers,
        retry_backoff_divisor,
        tick_interval,
        retry_interval,
    } = options;
    let task_shutdown = shutdown.clone();
    let work = async move {
        loop {
            let connection = match crate::valkey::data_connection(&valkey_config).await {
                Ok(connection) => connection,
                Err(error) => {
                    eprintln!("inngest-service: direct worker Valkey connect: {error}");
                    tokio::time::sleep(tick_interval).await;
                    continue;
                }
            };
            if let Err(error) = crate::direct_fence::reconcile_consumed_cancel_fences(
                &pool,
                &connection,
                &keyspace.state,
                &keyspace.pause,
                &keyspace.queue,
            )
            .await
            {
                eprintln!("inngest-service: reconcile direct cancellation fences: {error}");
                tokio::time::sleep(tick_interval).await;
                continue;
            }
            let queue = native_step_state::queue_store::QueueStore::new_direct(
                connection.clone(),
                keyspace.queue.clone(),
            );
            let executor = direct_executor(connection.clone(), &keyspace);
            let adapter = crate::direct_worker::DirectRequestAdapter::new(
                pool.clone(),
                executor,
                address_policy,
                &signing_key,
            )
            .with_run_limits(run_limits.clone());
            let adapter = connect_dispatcher
                .as_ref()
                .map(|dispatcher| adapter.clone().with_connect_dispatcher(dispatcher.clone()))
                .unwrap_or(adapter);
            let finalizer = crate::schedule_dispatch::effect_dispatch::direct_terminal::
                DirectTerminalFinalizer::new_with_keyspaces(
                    pool.clone(),
                    connection.clone(),
                    keyspace.queue.clone(),
                    keyspace.state.clone(),
                    keyspace.pause.clone(),
                );
            let fn_concurrency = crate::direct_fn_concurrency::DirectFnConcurrency::new(
                pool.clone(),
                connection.clone(),
                keyspace.queue.clone(),
            );
            let admission = crate::direct_admission::DirectAdmission::new(
                pool.clone(),
                connection.clone(),
                keyspace.queue.clone(),
            );
            let wake_admission = admission.clone();
            let consumer_options = native_step_state::queue_consumer::ConsumerOptions {
                workers,
                poll_tick: tick_interval,
                retry_backoff_divisor,
                retry_interval,
                ..Default::default()
            };
            let lease_duration = consumer_options.lease_duration;
            let callback = {
                let pool = pool.clone();
                let keyspace = keyspace.clone();
                move |info, item| {
                    let context = DirectWorkerContext {
                        pool: pool.clone(),
                        keyspace: keyspace.clone(),
                        connection: connection.clone(),
                        adapter: adapter.clone(),
                        finalizer: finalizer.clone(),
                        fn_concurrency: fn_concurrency.clone(),
                        admission: admission.clone(),
                        lease_duration,
                    };
                    direct_worker_item_future(context, info, item)
                }
            };
            let (capacity_wakeup_tx, mut capacity_wakeup_rx) = mpsc::channel(workers.max(1));
            let consumer_shutdown = task_shutdown.clone();
            let mut consumer = Box::pin(
                native_step_state::queue_consumer::consume_with_retry_wakeup_and_claim_feedback(
                    queue,
                    consumer_options,
                    callback,
                    capacity_wakeup_tx,
                    consumer_shutdown.cancelled(),
                ),
            );
            loop {
                tokio::select! {
                    result = &mut consumer => {
                        if let Err(error) = result {
                            eprintln!("inngest-service: direct queue consumer: {error}");
                        }
                        break;
                    }
                    Some((item, wakeup)) = capacity_wakeup_rx.recv() => {
                        let wakeup = crate::direct_admission::CapacityWakeup {
                            usage: wakeup.usage,
                            generation: wakeup.generation,
                        };
                        if let Err(error) = wake_admission.wake_settled_retry(&item, &wakeup).await {
                            eprintln!(
                                "inngest-service: capacity retry wake for {}: {error}",
                                item.id
                            );
                        }
                    }
                }
            }
            if task_shutdown.until().is_some() {
                break;
            }
            tokio::time::sleep(tick_interval).await;
        }
    };
    tokio::select! {
        biased;
        _ = shutdown.cancelled() => {}
        _ = work => {}
    }
}

async fn direct_worker_item(
    mut context: DirectWorkerContext<redis::aio::MultiplexedConnection>,
    info: native_step_state::queue_consumer::RunInfo,
    item: native_step_state::queue_item::Item,
) -> Result<(), native_step_state::queue_consumer::RunError> {
    use native_step_state::queue_consumer::{ClaimDecision, Retry, RunError};
    use native_step_state::queue_item::KIND_CANCEL;

    let pool = &context.pool;
    let keyspace = &context.keyspace;
    let connection = &mut context.connection;
    let adapter = &context.adapter;
    let finalizer = &context.finalizer;
    let fn_concurrency = &context.fn_concurrency;
    let admission = &context.admission;

    if item.kind == KIND_CANCEL {
        let cancellation = crate::executor::direct_cancel::decode_item(&item)
            .map_err(|error| RunError::new(Retry::Always, error.to_string()))?;
        match crate::executor::direct_cancel::handle(pool, &item, now_ms())
            .await
            .map_err(|error| RunError::new(Retry::Always, error.to_string()))?
        {
            crate::executor::direct_cancel::DirectCancelOutcome::Ignored => {
                info.decide_claim(ClaimDecision::Continue);
                return Ok(());
            }
            crate::executor::direct_cancel::DirectCancelOutcome::RequeueAt { at_ms } => {
                let mut error = RunError::new(Retry::Always, "direct cancel timeout is not due");
                error.retry_at_ms = Some(at_ms);
                return Err(error);
            }
            crate::executor::direct_cancel::DirectCancelOutcome::Requested { .. } => {
                // The pause transaction is committed by `handle`; later queue
                // items can now observe cancellation before reaching the SDK.
                info.decide_claim(ClaimDecision::Continue);
                let target = crate::direct_fence::DirectFenceTarget {
                    run_id: cancellation.target_id.clone(),
                    function_id: cancellation.function_id.clone(),
                    account_id: cancellation.account_id.clone(),
                    workspace_id: cancellation.workspace_id.clone(),
                    app_id: cancellation.app_id.clone(),
                };
                let fenced = crate::direct_fence::ensure_consumed_cancel_fenced(
                    pool,
                    connection,
                    &keyspace.state,
                    &keyspace.pause,
                    &keyspace.queue,
                    &target,
                )
                .await
                .map_err(|error| RunError::new(Retry::Always, error))?;
                if !fenced {
                    return Ok(());
                }
                crate::executor::direct_cancel::wake_native_cancel(
                    connection,
                    &keyspace.queue,
                    &cancellation.function_id,
                    &cancellation.account_id,
                    &cancellation.target_id,
                )
                .await
                .map_err(|error| RunError::new(Retry::Always, error.to_string()))?;
                return Ok(());
            }
        }
    }

    // Cancel finalization is authorized by a consumed pause on a leased run
    // item. KIND_PAUSE is checked for consumed cancellation first; without that
    // SQL authority the finalizer returns None and the timeout reaches adapter.
    let is_run_item = matches!(
        item.kind.as_str(),
        native_step_state::queue_item::KIND_START
            | native_step_state::queue_item::KIND_EDGE
            | native_step_state::queue_item::KIND_EDGE_ERROR
            | native_step_state::queue_item::KIND_SLEEP
            | native_step_state::queue_item::KIND_PAUSE
    );
    if is_run_item {
        let target = crate::direct_fence::DirectFenceTarget {
            run_id: item.identifier.run_id.clone(),
            function_id: item.identifier.function_id.clone(),
            account_id: item.identifier.account_id.clone(),
            workspace_id: item.env_id.clone(),
            app_id: item.identifier.app_id.clone(),
        };
        let consumed_cancel = crate::direct_fence::ensure_consumed_cancel_fenced(
            pool,
            connection,
            &keyspace.state,
            &keyspace.pause,
            &keyspace.queue,
            &target,
        )
        .await
        .map_err(|error| RunError::new(Retry::Always, error))?;
        if consumed_cancel {
            // The durable pause/fence already prevents this run from reaching
            // the SDK. Let the partition scan advance before the idempotent
            // terminal projection so a cancellation storm cannot hold sibling
            // runs behind a slow receipt write.
            info.decide_claim(ClaimDecision::Continue);
        }
        if let Some(result) =
            crate::executor::direct_cancel::finalize_claimed(pool, finalizer, &info, &item)
                .await
                .map_err(|error| RunError::new(Retry::Always, error.to_string()))?
        {
            if !consumed_cancel {
                info.decide_claim(ClaimDecision::Continue);
            }
            admission
                .release_claimed(&info, &item)
                .await
                .map_err(|error| RunError::new(Retry::Always, error.to_string()))?;
            fn_concurrency
                .release_after_terminal(&result.terminal)
                .await
                .map_err(|error| RunError::new(Retry::Always, error.to_string()))?;
            return Ok(());
        }
        if consumed_cancel {
            return Err(RunError::new(
                Retry::Always,
                "consumed cancellation is fenced but has no terminal receipt",
            ));
        }
    }

    let needs_admission = matches!(
        item.kind.as_str(),
        native_step_state::queue_item::KIND_START
            | native_step_state::queue_item::KIND_EDGE
            | native_step_state::queue_item::KIND_EDGE_ERROR
            | native_step_state::queue_item::KIND_SLEEP
    );
    let function_hold = if item.kind == native_step_state::queue_item::KIND_START {
        match fn_concurrency.prepare_claimed_start(&info, &item).await {
            Ok(crate::direct_fn_concurrency::PreparedStartAdmission::Ready(hold)) => hold,
            Ok(crate::direct_fn_concurrency::PreparedStartAdmission::Terminal) => {
                info.decide_claim(ClaimDecision::Continue);
                let result = finalizer
                    .recover_run(&item.identifier.run_id)
                    .await
                    .map_err(|error| RunError::new(Retry::Always, error.to_string()))?
                    .ok_or_else(|| {
                        RunError::new(
                            Retry::Always,
                            "terminal receipt disappeared during function concurrency admission",
                        )
                    })?;
                admission
                    .release_claimed(&info, &item)
                    .await
                    .map_err(|error| RunError::new(Retry::Always, error.to_string()))?;
                fn_concurrency
                    .release_after_terminal(&result.terminal)
                    .await
                    .map_err(|error| RunError::new(Retry::Always, error.to_string()))?;
                return Ok(());
            }
            Err(error) => {
                return Err(RunError::new(Retry::Always, error.to_string()));
            }
        }
    } else {
        None
    };

    if needs_admission {
        match admission
            .admit_claimed(&info, &item, function_hold)
            .await
            .map_err(|error| RunError::new(Retry::Always, error.to_string()))?
        {
            crate::direct_admission::AdmissionOutcome::Admitted
            | crate::direct_admission::AdmissionOutcome::AlreadyHeld => {}
            crate::direct_admission::AdmissionOutcome::Limited {
                retry_at_ms,
                capacity_wakeup,
            } => {
                // Stop this partition at the first capacity-limited item. The
                // retry remains in the queue, where the normal score ordering
                // can put newly arrived high-priority work ahead of it.
                info.decide_claim(ClaimDecision::Stop);
                let mut error = RunError::new(
                    Retry::Always,
                    "direct concurrency or throttle limit reached",
                );
                error.retry_at_ms = retry_at_ms
                    .or_else(|| Some(now_ms().saturating_add(DIRECT_FN_CONCURRENCY_RETRY_MS)));
                error.capacity_wakeup =
                    capacity_wakeup.map(|wakeup| native_step_state::queue_consumer::RetryWakeup {
                        usage: wakeup.usage,
                        generation: wakeup.generation,
                    });
                return Err(error);
            }
            crate::direct_admission::AdmissionOutcome::Terminal => {
                info.decide_claim(ClaimDecision::Continue);
                let result = finalizer
                    .recover_run(&item.identifier.run_id)
                    .await
                    .map_err(|error| RunError::new(Retry::Always, error.to_string()))?
                    .ok_or_else(|| {
                        RunError::new(
                            Retry::Always,
                            "terminal receipt disappeared during direct admission",
                        )
                    })?;
                admission
                    .release_claimed(&info, &item)
                    .await
                    .map_err(|error| RunError::new(Retry::Always, error.to_string()))?;
                fn_concurrency
                    .release_after_terminal(&result.terminal)
                    .await
                    .map_err(|error| RunError::new(Retry::Always, error.to_string()))?;
                return Ok(());
            }
        }
    }

    // Admission has either succeeded, or this item does not consume function
    // capacity. Release the scanner before any SDK request so another function
    // can use the partition worker while this run executes.
    info.decide_claim(ClaimDecision::Continue);

    let adapter_result = if needs_admission {
        handle_direct_with_admission_lease(admission, adapter, &info, &item, context.lease_duration)
            .await
    } else {
        adapter.handle(info.clone(), item.clone()).await
    };
    let outcome = match adapter_result {
        Ok(outcome) => outcome,
        Err(error) => {
            if needs_admission {
                admission
                    .release_claimed(&info, &item)
                    .await
                    .map_err(|release_error| {
                        RunError::new(Retry::Always, release_error.to_string())
                    })?;
            }
            return Err(error);
        }
    };
    match outcome {
        crate::direct_worker::DirectRunOutcome::NoRequest
        | crate::direct_worker::DirectRunOutcome::Continued => {
            if needs_admission {
                admission
                    .release_claimed(&info, &item)
                    .await
                    .map_err(|error| RunError::new(Retry::Always, error.to_string()))?;
            }
            Ok(())
        }
        crate::direct_worker::DirectRunOutcome::Cancelled => finish_direct_terminal(
            finalizer,
            fn_concurrency,
            admission,
            &info,
            &item,
            crate::schedule_dispatch::effect_dispatch::direct_terminal::DirectTerminalEnd::Cancelled,
        )
        .await,
        crate::direct_worker::DirectRunOutcome::Completed {
            output,
            history_result,
            ..
        } => {
            let output = match terminal_output(output) {
                Ok(output) => output,
                Err(error) => {
                    admission
                        .release_claimed(&info, &item)
                        .await
                        .map_err(|release_error| {
                            RunError::new(Retry::Always, release_error.to_string())
                        })?;
                    return Err(error);
                }
            };
            finish_direct_terminal(
                finalizer,
                fn_concurrency,
                admission,
                &info,
                &item,
                match history_result {
                    Some(history_result) => crate::schedule_dispatch::effect_dispatch::direct_terminal::DirectTerminalEnd::CompletedWithHistory {
                        output,
                        history_result,
                    },
                    None => crate::schedule_dispatch::effect_dispatch::direct_terminal::DirectTerminalEnd::Completed(output),
                },
            )
            .await
        }
        crate::direct_worker::DirectRunOutcome::Failed { failure, .. } => {
            let (output, error_json) = terminal_failure(&failure);
            finish_direct_terminal(
                finalizer,
                fn_concurrency,
                admission,
                &info,
                &item,
                crate::schedule_dispatch::effect_dispatch::direct_terminal::DirectTerminalEnd::Failed {
                    output,
                    error_json,
                },
            )
            .await
        }
    }
}

async fn direct_worker_item_future(
    context: DirectWorkerContext<redis::aio::MultiplexedConnection>,
    info: native_step_state::queue_consumer::RunInfo,
    item: native_step_state::queue_item::Item,
) -> Result<(), native_step_state::queue_consumer::RunError> {
    direct_worker_item(context, info, item).await
}

async fn handle_direct_with_admission_lease<C: redis::aio::ConnectionLike + Clone + Send + Sync>(
    admission: &crate::direct_admission::DirectAdmission<C>,
    adapter: &crate::direct_worker::DirectRequestAdapter<C>,
    info: &native_step_state::queue_consumer::RunInfo,
    item: &native_step_state::queue_item::Item,
    lease_duration: Duration,
) -> Result<crate::direct_worker::DirectRunOutcome, native_step_state::queue_consumer::RunError> {
    use native_step_state::queue_consumer::{Retry, RunError};

    let request = adapter.handle(info.clone(), item.clone());
    tokio::pin!(request);
    let interval = admission_heartbeat_interval(lease_duration);
    let mut renew = tokio::time::interval_at((Instant::now() + interval).into(), interval);
    loop {
        tokio::select! {
            result = &mut request => return result,
            _ = renew.tick() => match admission.renew_claimed(info, item).await {
                Ok(true) => {}
                Ok(false) => {
                    return Err(RunError::new(Retry::Always, "direct step capacity lease was lost"));
                }
                Err(error) => {
                    return Err(RunError::new(Retry::Always, error.to_string()));
                }
            }
        }
    }
}

fn admission_heartbeat_interval(lease_duration: Duration) -> Duration {
    let interval = (lease_duration / 3).min(Duration::from_secs(10));
    if interval.is_zero() {
        Duration::from_millis(1)
    } else {
        interval
    }
}

async fn finish_direct_terminal<C: redis::aio::ConnectionLike + Clone + Send + Sync>(
    finalizer: &crate::schedule_dispatch::effect_dispatch::direct_terminal::DirectTerminalFinalizer<
        C,
    >,
    fn_concurrency: &crate::direct_fn_concurrency::DirectFnConcurrency<C>,
    admission: &crate::direct_admission::DirectAdmission<C>,
    info: &native_step_state::queue_consumer::RunInfo,
    item: &native_step_state::queue_item::Item,
    end: crate::schedule_dispatch::effect_dispatch::direct_terminal::DirectTerminalEnd,
) -> Result<(), native_step_state::queue_consumer::RunError> {
    use native_step_state::queue_consumer::{Retry, RunError};
    let result = finalizer
        .finish_claimed(info, item, end)
        .await
        .map_err(|error| {
            eprintln!(
                "inngest-service: run {} queue item {}: direct terminal projection failed: {error}",
                item.identifier.run_id,
                item.job_id.as_deref().unwrap_or("unknown")
            );
            RunError::new(Retry::Always, error.to_string())
        })?;
    admission
        .release_claimed(info, item)
        .await
        .map_err(|error| RunError::new(Retry::Always, error.to_string()))?;
    fn_concurrency
        .release_after_terminal(&result.terminal)
        .await
        .map_err(|error| RunError::new(Retry::Always, error.to_string()))?;
    Ok(())
}

fn terminal_output(
    output: sdk_transport::sdk_response::ParsedOutput,
) -> Result<
    native_step_state::terminal::TerminalOutputV1,
    native_step_state::queue_consumer::RunError,
> {
    use native_step_state::{
        queue_consumer::{Retry, RunError},
        terminal::TerminalOutputV1,
    };
    use sdk_transport::sdk_response::ParsedOutput;
    Ok(match output {
        ParsedOutput::Empty => TerminalOutputV1::Empty,
        ParsedOutput::Object(bytes) => TerminalOutputV1::Object(
            String::from_utf8(bytes)
                .map_err(|_| RunError::new(Retry::Always, "SDK object output was not UTF-8"))?,
        ),
        ParsedOutput::RawJson(bytes) => TerminalOutputV1::RawJson(
            String::from_utf8(bytes)
                .map_err(|_| RunError::new(Retry::Always, "SDK JSON output was not UTF-8"))?,
        ),
        ParsedOutput::Text(text) => TerminalOutputV1::Text(text),
    })
}

fn terminal_failure(
    failure: &crate::direct_worker::DirectRunFailure,
) -> (native_step_state::terminal::TerminalOutputV1, String) {
    use native_step_state::terminal::TerminalOutputV1;
    use sdk_transport::sdk_response::ParsedOutput;

    let (name, message, output) = match failure {
        crate::direct_worker::DirectRunFailure::Sdk(failure) => {
            if let Some(message) = invalid_206_generator_response_message(failure) {
                let output_error = go_standard_error_json(&message, "Error", &message, None);
                let error_json = canonical_standard_error_json(&message, "Error", &message, None);
                return (
                    TerminalOutputV1::RawJson(format!("{{\"error\":{output_error}}}")),
                    error_json,
                );
            }
            let output = failure.output.as_ref().and_then(|output| match output {
                ParsedOutput::Empty => Some(TerminalOutputV1::Empty),
                ParsedOutput::Object(bytes) => String::from_utf8(bytes.clone())
                    .ok()
                    .map(TerminalOutputV1::Object),
                ParsedOutput::RawJson(bytes) => String::from_utf8(bytes.clone())
                    .ok()
                    .map(TerminalOutputV1::RawJson),
                ParsedOutput::Text(text) => Some(TerminalOutputV1::Text(text.clone())),
            });
            let (name, message, error, stack) = sdk_failure_error_fields(failure);
            let error_json = canonical_standard_error_json(&error, &name, &message, Some(&stack));
            return (output.unwrap_or(TerminalOutputV1::Absent), error_json);
        }
        crate::direct_worker::DirectRunFailure::Early { name, message } => {
            // Go's fail-early path stores a StandardError envelope in the
            // function output while keeping the canonical error separately
            // for function.finished. A plain text output loses the public
            // error name (notably InngestErrTimeoutTooLong).
            let error = format!("{name}: {message}");
            let output_error = go_standard_error_json(&error, name, message, None);
            let error_json = canonical_standard_error_json(&error, name, message, None);
            return (
                TerminalOutputV1::RawJson(format!("{{\"error\":{output_error}}}")),
                error_json,
            );
        }
        crate::direct_worker::DirectRunFailure::Limit {
            error,
            name,
            message,
        } => {
            let output_error = go_standard_error_json(error, name, message, None);
            let error_json = canonical_standard_error_json(error, name, message, None);
            let output = format!("{{\"error\":{output_error}}}");
            return (TerminalOutputV1::RawJson(output), error_json);
        }
        crate::direct_worker::DirectRunFailure::Standard {
            error,
            name,
            message,
            stack,
        } => {
            let output_error = go_standard_error_json(error, name, message, Some(stack));
            let error_json = canonical_standard_error_json(error, name, message, Some(stack));
            let output = format!("{{\"error\":{output_error}}}");
            return (TerminalOutputV1::RawJson(output), error_json);
        }
        crate::direct_worker::DirectRunFailure::ResponseTooLarge => {
            let name = "output_too_large";
            let message = "Your function's response body exceeds the maximum size limit";
            let error = format!("{name}: {message}");
            let output_error = go_standard_error_json(&error, name, message, None);
            let error_json = canonical_standard_error_json(&error, name, message, None);
            return (
                TerminalOutputV1::RawJson(format!("{{\"error\":{output_error}}}")),
                error_json,
            );
        }
        crate::direct_worker::DirectRunFailure::Transport(message) => (
            "Error",
            message.clone(),
            Some(TerminalOutputV1::Text(message.clone())),
        ),
    };
    let error_json = serde_json::to_string(&std::collections::BTreeMap::from([
        ("message", message.as_str()),
        ("name", name),
    ]))
    .unwrap_or_else(|_| "{\"message\":\"Function execution error\",\"name\":\"Error\"}".into());
    (output.unwrap_or(TerminalOutputV1::Absent), error_json)
}

/// Go's `StandardError.Serialize("error")` field order is observable in the
/// user-visible function output string.
fn go_standard_error_json(error: &str, name: &str, message: &str, stack: Option<&str>) -> String {
    let quote = |value: &str| {
        native_step_state::go_json::go_json(&serde_json::Value::String(value.to_owned()))
            .expect("a string always has a Go-compatible JSON encoding")
    };
    let mut encoded = format!(
        "{{\"error\":{},\"name\":{},\"message\":{}",
        quote(error),
        quote(name),
        quote(message)
    );
    if let Some(stack) = stack.filter(|stack| !stack.is_empty()) {
        encoded.push_str(&format!(",\"stack\":{}", quote(stack)));
    }
    encoded.push('}');
    encoded
}

/// Native terminal DATA stores error_json as canonical Go map JSON. The
/// user-visible finish output uses Go's StandardError struct field order via
/// `go_standard_error_json`; this form is only the terminal event's map value.
fn canonical_standard_error_json(
    error: &str,
    name: &str,
    message: &str,
    stack: Option<&str>,
) -> String {
    let mut fields = serde_json::Map::new();
    fields.insert("error".into(), serde_json::Value::String(error.into()));
    fields.insert("message".into(), serde_json::Value::String(message.into()));
    fields.insert("name".into(), serde_json::Value::String(name.into()));
    if let Some(stack) = stack.filter(|stack| !stack.is_empty()) {
        fields.insert("stack".into(), serde_json::Value::String(stack.into()));
    }
    native_step_state::go_json::go_json(&serde_json::Value::Object(fields))
        .expect("Go-compatible standard error fields always encode")
}

pub(crate) fn sdk_failure_error_fields(
    failure: &sdk_transport::sdk_response::SdkResponseFailure,
) -> (String, String, String, String) {
    use sdk_transport::sdk_response::{ParsedOutput, SdkResponseError};

    let fallback = format!("SDK response: {:?}", failure.error);
    let default_error = if failure.source.no_retry {
        "NonRetriableError".to_owned()
    } else {
        match &failure.error {
            SdkResponseError::HttpStatus(status) => format!("invalid status code: {status}"),
            _ => fallback.clone(),
        }
    };
    let parsed = failure.output.as_ref().and_then(|output| match output {
        ParsedOutput::Object(bytes) | ParsedOutput::RawJson(bytes) => {
            serde_json::from_slice::<serde_json::Value>(bytes).ok()
        }
        ParsedOutput::Text(text) => Some(serde_json::json!({"message": text})),
        ParsedOutput::Empty => None,
    });
    let fields = parsed.as_ref().and_then(|value| {
        let object = value.as_object()?;
        for key in ["error", "body"] {
            match object.get(key) {
                Some(serde_json::Value::Object(inner)) => {
                    return Some(serde_json::Value::Object(inner.clone()));
                }
                Some(serde_json::Value::String(raw)) if raw.len() <= 32 * 1024 => {
                    if let Ok(serde_json::Value::Object(inner)) =
                        serde_json::from_str::<serde_json::Value>(raw)
                    {
                        return Some(serde_json::Value::Object(inner));
                    }
                }
                _ => {}
            }
        }
        Some(value.clone())
    });
    let name = fields
        .as_ref()
        .and_then(|value| value.get("name"))
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.is_empty())
        .unwrap_or("Error")
        .to_owned();
    let error = fields
        .as_ref()
        .and_then(|value| value.get("error"))
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.is_empty())
        .unwrap_or(&default_error)
        .to_owned();
    let message = fields
        .as_ref()
        .and_then(|value| value.get("message"))
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.is_empty())
        .unwrap_or(&default_error)
        .to_owned();
    let stack = fields
        .as_ref()
        .and_then(|value| value.get("stack"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
        .to_owned();
    (name, message, error, stack)
}

fn invalid_206_generator_response_message(
    failure: &sdk_transport::sdk_response::SdkResponseFailure,
) -> Option<String> {
    use sdk_transport::sdk_response::SdkResponseError;

    if failure.source.status != 206 || !matches!(failure.error, SdkResponseError::InvalidGenerator)
    {
        return None;
    }
    let body = std::str::from_utf8(&failure.source.body).ok()?.trim_start();
    match body.as_bytes().first() {
        None => Some("no response data".to_owned()),
        Some(b'{') | Some(b'[') => None,
        Some(_) => Some(
            "error reading generator opcode response: expected JSON object or array".to_owned(),
        ),
    }
}

pub(crate) fn direct_executor(
    connection: redis::aio::MultiplexedConnection,
    keyspace: &DirectKeyspace,
) -> crate::executor::Executor<redis::aio::MultiplexedConnection> {
    crate::executor::Executor {
        state: native_step_state::run_state::RunStateStore::new_direct(
            connection.clone(),
            keyspace.state.clone(),
        ),
        queue: native_step_state::queue_store::QueueStore::new_direct(
            connection.clone(),
            keyspace.queue.clone(),
        ),
        pauses: native_step_state::pause_store::PauseStore::new_direct(
            connection,
            keyspace.pause.clone(),
        ),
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
    use super::{
        DIRECT_DISPATCH_DRAIN_BATCH, DIRECT_IDLE_RECOVERY_INTERVAL, DirectDrainAction,
        DirectDrainBudget, DirectKeyspace, DirectRecoveryCadence, DirectWorkerContext,
        ServiceSession, SessionLease, SessionMode, ShutdownContext, admission_heartbeat_interval,
        canonical_standard_error_json, direct_worker_item_future, drain_direct_dispatch_work,
        go_standard_error_json, retry_at_with_jitter, terminal_failure,
    };
    use sqlx::sqlite::SqlitePoolOptions;
    use std::{
        net::TcpListener,
        path::PathBuf,
        process::{Child, Command, Stdio},
        sync::{
            Arc, Mutex,
            atomic::{AtomicUsize, Ordering},
        },
        time::{Duration, Instant},
    };

    struct TestValkey {
        child: Child,
        _directory: tempfile::TempDir,
        address: std::net::SocketAddr,
        password: String,
    }

    impl Drop for TestValkey {
        fn drop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }

    impl TestValkey {
        async fn start() -> Self {
            let directory = tempfile::tempdir().unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap();
            drop(listener);
            let password = uuid::Uuid::new_v4().to_string();
            let binary = std::env::var_os("NATIVE_SCHEDULE_VALKEY")
                .map(PathBuf::from)
                .unwrap_or_else(|| {
                    PathBuf::from("/home/ashutosh/.cache/valkey-8.0.11/source/src/valkey-server")
                });
            let child = Command::new(binary)
                .args([
                    "--bind",
                    "127.0.0.1",
                    "--port",
                    &address.port().to_string(),
                    "--requirepass",
                    &password,
                    "--appendonly",
                    "yes",
                    "--appendfsync",
                    "always",
                    "--save",
                    "",
                    "--dir",
                    directory.path().to_str().unwrap(),
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap();
            let store = Self {
                child,
                _directory: directory,
                address,
                password,
            };
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                if store.connection().await.is_ok() {
                    return store;
                }
                assert!(Instant::now() < deadline, "Valkey did not start");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }

        async fn connection(&self) -> redis::RedisResult<redis::aio::MultiplexedConnection> {
            let client = redis::Client::open(format!(
                "redis://:{}@{}:{}/",
                self.password,
                self.address.ip(),
                self.address.port()
            ))?;
            client.get_multiplexed_async_connection().await
        }
    }

    async fn counted_direct_sdk(
        axum::extract::State(calls): axum::extract::State<Arc<AtomicUsize>>,
        _body: axum::body::Bytes,
    ) -> axum::http::Response<axum::body::Body> {
        calls.fetch_add(1, Ordering::SeqCst);
        axum::http::Response::builder()
            .status(axum::http::StatusCode::PARTIAL_CONTENT)
            .header("content-type", "application/json")
            .header("x-inngest-sdk", "inngest-js:v3.0.0")
            .header("x-inngest-req-version", "2")
            .body(axum::body::Body::from(
                r#"[{"op":"RunComplete","data":{"done":true}}]"#,
            ))
            .unwrap()
    }

    #[tokio::test]
    async fn direct_shutdown_joins_current_dispatch_work_within_drain_window() {
        let shutdown = ShutdownContext::new();
        let completed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let task_shutdown = shutdown.clone();
        let inner_shutdown = task_shutdown.clone();
        let task_completed = completed.clone();
        let task = tokio::spawn(async move {
            drain_direct_dispatch_work(&task_shutdown, async move {
                inner_shutdown.cancelled().await;
                task_completed.store(true, Ordering::SeqCst);
            })
            .await
        });

        shutdown.begin_stop();
        assert!(task.await.unwrap());
        assert!(completed.load(Ordering::SeqCst));
    }

    #[test]
    fn direct_drain_yields_after_bounded_progress_and_resets_when_idle() {
        let mut budget = DirectDrainBudget::default();
        let mut yields = Vec::new();
        for pass in 0..50 {
            if budget.after_pass(true) == DirectDrainAction::Yield {
                yields.push(pass);
            }
        }
        assert_eq!(yields, [DIRECT_DISPATCH_DRAIN_BATCH - 1]);
        assert_eq!(budget.progressed_passes, 18);

        assert_eq!(budget.after_pass(false), DirectDrainAction::Idle);
        assert_eq!(budget.progressed_passes, 0);
        assert_eq!(budget.after_pass(true), DirectDrainAction::Continue);
    }

    #[test]
    fn idle_recovery_is_bounded_and_backlog_drain_stays_immediate() {
        let start = Instant::now();
        let mut cadence = DirectRecoveryCadence::new(start);
        assert!(cadence.due(start), "startup recovery runs immediately");

        cadence.complete_poll(start, false);
        assert!(!cadence.due(start + DIRECT_IDLE_RECOVERY_INTERVAL - Duration::from_millis(1)));
        assert!(cadence.due(start + DIRECT_IDLE_RECOVERY_INTERVAL));
        assert!(
            !cadence.due(start + Duration::from_millis(250)),
            "unrelated productive work does not bypass the recovery cadence"
        );

        let productive = start + Duration::from_millis(250);
        cadence.complete_poll(productive, true);
        assert!(
            cadence.due(productive),
            "a full or productive page drains immediately"
        );
    }

    #[test]
    fn admission_heartbeat_tracks_nondefault_queue_lease_duration() {
        assert_eq!(
            admission_heartbeat_interval(Duration::from_secs(30)),
            Duration::from_secs(10)
        );
        assert_eq!(
            admission_heartbeat_interval(Duration::from_millis(300)),
            Duration::from_millis(100)
        );
        assert_eq!(
            admission_heartbeat_interval(Duration::from_millis(1_000)),
            Duration::from_nanos(333_333_333)
        );
    }

    #[test]
    fn direct_keyspace_is_stable_for_one_uuid_and_separate_between_stores() {
        const FIRST: &str = "00000000-0000-4000-8000-000000000001";
        const SECOND: &str = "00000000-0000-4000-8000-000000000002";
        let first = DirectKeyspace::from_store_id(FIRST.into()).unwrap();
        let restarted = DirectKeyspace::from_store_id(FIRST.into()).unwrap();
        let other = DirectKeyspace::from_store_id(SECOND.into()).unwrap();
        assert_eq!(first.queue.prefix, restarted.queue.prefix);
        assert_eq!(first.state.prefix, restarted.state.prefix);
        assert_eq!(
            first.pause.global_pause_index(),
            restarted.pause.global_pause_index()
        );
        assert_ne!(first.queue.prefix, other.queue.prefix);
        assert!(DirectKeyspace::from_store_id("not-a-uuid".into()).is_err());
    }

    #[tokio::test]
    async fn consumed_timeout_finalizes_a_durably_limited_start_before_sdk_dispatch() {
        use native_step_state::{
            RunIdentity,
            pause_store::PauseStore,
            queue_consumer::consume,
            queue_item::KIND_START,
            queue_store::QueueStore,
            run_state::RunStateStore,
            schedule::{
                ScheduleConcurrencyV1, ScheduleConstraintsV1, ScheduleEvent, ScheduleFunction,
                ScheduleSourceV1,
            },
        };
        use sha2::Digest;

        let store = TestValkey::start().await;
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&pool).await.unwrap();

        let connection = store.connection().await.unwrap();
        let keyspace = DirectKeyspace::from_store_id(uuid::Uuid::new_v4().to_string()).unwrap();
        let now = chrono::Utc::now().timestamp_millis();
        let run = ulid::Ulid::new();
        let internal_event = ulid::Ulid::new();
        let function_id = uuid::Uuid::new_v4().to_string();
        let account_id = uuid::Uuid::new_v4().to_string();
        let env_id = uuid::Uuid::new_v4().to_string();
        let app_id = uuid::Uuid::new_v4().to_string();
        let run_id = run.to_string();
        let internal_event_id = internal_event.to_string();
        let constraint_key = format!("f:{function_id}:slot");
        let scheduled_at_ms = now
            .max(i64::try_from(run.timestamp_ms()).unwrap())
            .max(i64::try_from(internal_event.timestamp_ms()).unwrap());
        let mut source = ScheduleSourceV1 {
            v: 1,
            identity: RunIdentity {
                run_id: run_id.clone(),
                function_id: function_id.clone(),
                account_id: account_id.clone(),
                env_id: env_id.clone(),
                app_id: app_id.clone(),
            },
            internal_event_id: internal_event_id.clone(),
            function: ScheduleFunction {
                version: 1,
                name: "Limited Function".into(),
                slug: "limited-function".into(),
                step_id: "step".into(),
                step_name: "step".into(),
                step_uri: String::new(),
                retries: 0,
                priority_factor: None,
            },
            event: ScheduleEvent {
                id: format!("event-{run_id}"),
                name: "test/limited-start".into(),
                data: serde_json::json!({}),
                ts: now,
                v: None,
                user: serde_json::json!({}),
                meta: None,
            },
            constraints: Some(ScheduleConstraintsV1 {
                buckets: vec![ScheduleConcurrencyV1 {
                    key: constraint_key.clone(),
                    hash: "scope-hash".into(),
                    limit: 1,
                }],
                throttle: None,
            }),
            received_at_ms: now,
            scheduled_at_ms,
            batch: None,
        };
        let sdk_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let sdk_address = sdk_listener.local_addr().unwrap();
        source.function.step_uri = format!("http://{sdk_address}/serve");
        let calls = Arc::new(AtomicUsize::new(0));
        let sdk_calls = calls.clone();
        let sdk_task = tokio::spawn(async move {
            axum::serve(
                sdk_listener,
                axum::Router::new()
                    .route("/serve", axum::routing::post(counted_direct_sdk))
                    .with_state(sdk_calls),
            )
            .await
            .unwrap();
        });

        let run_bytes = run.to_bytes();
        let event_bytes = internal_event.to_bytes();
        sqlx::query(
            "INSERT INTO function_runs(run_id,function_id,function_version,event_id,workspace_id)
             VALUES (?, ?, 1, ?, ?)",
        )
        .bind(run_bytes.as_slice())
        .bind(&function_id)
        .bind(event_bytes.as_slice())
        .bind(&env_id)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO native_run_status(run_id,function_id,event_internal_id,status)
             VALUES (?, ?, ?, 'queued')",
        )
        .bind(run_bytes.as_slice())
        .bind(&function_id)
        .bind(event_bytes.as_slice())
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO events(internal_id,event_id,event_name,event_data,event_user,event_ts)
             VALUES (?, ?, ?, '{}', '{}', strftime('%Y-%m-%dT%H:%M:%fZ', ? / 1000.0,'unixepoch'))",
        )
        .bind(event_bytes.as_slice())
        .bind(&source.event.id)
        .bind(&source.event.name)
        .bind(now)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO functions(id,app_id,name,slug,config)
             VALUES(?,?,'limited-function','limited-function',?)",
        )
        .bind(&function_id)
        .bind(&app_id)
        .bind(serde_json::json!({"fv": 1, "concurrency": {"fn": [{"limit": 1}]}}).to_string())
        .execute(&pool)
        .await
        .unwrap();
        let source_bytes = source.to_bytes().unwrap();
        let outbox_id = sqlx::query(
            "INSERT INTO native_outbox(account_id,workspace_id,dedupe_key,kind,payload)
             VALUES (?, ?, ?, 'schedule_run', ?)",
        )
        .bind(&account_id)
        .bind(&env_id)
        .bind(format!("schedule:{run_id}"))
        .bind(String::from_utf8(source_bytes).unwrap())
        .execute(&pool)
        .await
        .unwrap()
        .last_insert_rowid();

        let scheduler = crate::schedule_dispatch::direct::DirectScheduleConsumer::new_with_keys(
            pool.clone(),
            connection.clone(),
            keyspace.state.clone(),
            keyspace.queue.clone(),
        );
        assert_eq!(
            scheduler.dispatch_next().await.unwrap(),
            crate::schedule_dispatch::direct::DirectScheduleOutcome::Applied { outbox_id }
        );
        let queue = QueueStore::new(connection.clone(), keyspace.queue.clone());
        let start = queue
            .run_jobs(&run_id, &env_id)
            .await
            .unwrap()
            .into_iter()
            .find(|item| item.data.kind == KIND_START)
            .expect("direct schedule should enqueue the start item");

        let admission = crate::direct_admission::DirectAdmission::new(
            pool.clone(),
            connection.clone(),
            keyspace.queue.clone(),
        );
        let usage_digest = format!(
            "{:x}",
            sha2::Sha256::digest(format!("{account_id}:{constraint_key}"))
        );
        let usage = format!("step-usage:{usage_digest}");
        let step_key = admission.step_key(&usage_digest);
        let mut seed_connection = connection.clone();
        let _: () = redis::pipe()
            .cmd("HSET")
            .arg(admission.state_key())
            .arg(&usage)
            .arg(1)
            .cmd("ZADD")
            .arg(step_key)
            .arg(now + 60_000)
            .arg("other-holder|1")
            .query_async(&mut seed_connection)
            .await
            .unwrap();

        let executor = crate::executor::Executor {
            state: RunStateStore::new(connection.clone(), keyspace.state.clone()),
            queue: queue.clone(),
            pauses: PauseStore::new(connection.clone(), keyspace.pause.clone()),
        };
        let adapter = crate::direct_worker::DirectRequestAdapter::new(
            pool.clone(),
            executor,
            sdk_transport::sdk_http::AddressPolicy::AllowLoopback,
            b"lifecycle-limited-timeout-test",
        );
        let finalizer = crate::schedule_dispatch::effect_dispatch::direct_terminal::
            DirectTerminalFinalizer::new_with_keyspaces(
                pool.clone(),
                connection.clone(),
                keyspace.queue.clone(),
                keyspace.state.clone(),
                keyspace.pause.clone(),
            );
        let fn_concurrency = crate::direct_fn_concurrency::DirectFnConcurrency::new(
            pool.clone(),
            connection.clone(),
            keyspace.queue.clone(),
        );
        let (limited_tx, limited_rx) = tokio::sync::oneshot::channel();
        let limited_tx = Arc::new(Mutex::new(Some(limited_tx)));
        let (diagnostic_tx, mut diagnostic_rx) = tokio::sync::oneshot::channel();
        let diagnostic_tx = Arc::new(Mutex::new(Some(diagnostic_tx)));
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let done_tx = Arc::new(Mutex::new(Some(done_tx)));
        let callback_pool = pool.clone();
        let callback_keyspace = keyspace.clone();
        let callback_connection = connection.clone();
        let callback_adapter = adapter.clone();
        let callback_finalizer = finalizer.clone();
        let callback_fn_concurrency = fn_concurrency.clone();
        let callback_admission = admission.clone();
        let callback_limited_tx = limited_tx.clone();
        let callback_diagnostic_tx = diagnostic_tx.clone();
        let callback_done_tx = done_tx.clone();
        let callback = move |info, item| {
            let context = DirectWorkerContext {
                pool: callback_pool.clone(),
                keyspace: callback_keyspace.clone(),
                connection: callback_connection.clone(),
                adapter: callback_adapter.clone(),
                finalizer: callback_finalizer.clone(),
                fn_concurrency: callback_fn_concurrency.clone(),
                admission: callback_admission.clone(),
                lease_duration: Duration::from_secs(30),
            };
            let limited_tx = callback_limited_tx.clone();
            let diagnostic_tx = callback_diagnostic_tx.clone();
            let done_tx = callback_done_tx.clone();
            async move {
                let result = direct_worker_item_future(context, info, item).await;
                match &result {
                    Err(error)
                        if error.message == "direct concurrency or throttle limit reached" =>
                    {
                        if let Some(sender) = limited_tx.lock().unwrap().take() {
                            let _ = sender.send((error.message.clone(), error.retry_at_ms));
                        }
                    }
                    Err(error) => {
                        if let Some(sender) = diagnostic_tx.lock().unwrap().take() {
                            let _ = sender.send(error.message.clone());
                        }
                    }
                    Ok(()) => {
                        if let Some(sender) = done_tx.lock().unwrap().take() {
                            let _ = sender.send(());
                        }
                    }
                }
                result
            }
        };
        let options = native_step_state::queue_consumer::ConsumerOptions {
            workers: 8,
            partition_workers: 2,
            poll_tick: Duration::from_millis(10),
            sequential: true,
            scavenger: false,
            retry_interval: Some(Duration::from_millis(20)),
            ..Default::default()
        };
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let consumer = tokio::spawn(consume(queue.clone(), options, callback, async move {
            let _ = stop_rx.await;
        }));

        let (message, retry_at_ms) = tokio::select! {
            limited = tokio::time::timeout(Duration::from_secs(5), limited_rx) => {
                limited.expect("start admission did not reach the real limited result").unwrap()
            }
            diagnostic = &mut diagnostic_rx => {
                panic!("start worker callback returned before limiting: {}", diagnostic.unwrap())
            }
        };
        assert_eq!(message, "direct concurrency or throttle limit reached");
        assert!(
            retry_at_ms.is_some(),
            "limited start should be parked for retry"
        );
        let requeued = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(item) = queue.load(&start.id).await
                    && item.lease_id.is_none()
                    && item.generation_id > start.generation_id
                    && item.at_ms > chrono::Utc::now().timestamp_millis()
                {
                    return item;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("Limited callback did not durably requeue its start");
        assert!(requeued.at_ms >= retry_at_ms.unwrap());

        let cancellation_now = chrono::Utc::now().timestamp_millis();
        sqlx::query(
            "INSERT INTO native_pauses
             (run_id, step_id, function_id, account_id, event_name, expression,
              trigger_event, created_at_ms, expires_at_ms, state, applied, cancel)
             VALUES (?, 'timeout:start', ?, ?, '', NULL, '{}', ?, ?, 'consumed', 1, 1)",
        )
        .bind(&run_id)
        .bind(&function_id)
        .bind(&account_id)
        .bind(cancellation_now)
        .bind(cancellation_now + 60_000)
        .execute(&pool)
        .await
        .unwrap();
        let mut wake_connection = connection.clone();
        assert!(
            crate::executor::direct_cancel::wake_native_cancel(
                &mut wake_connection,
                &keyspace.queue,
                &function_id,
                &account_id,
                &run_id,
            )
            .await
            .unwrap()
                > 0
        );

        tokio::select! {
            done = tokio::time::timeout(Duration::from_secs(5), done_rx) => {
                done.expect("consumed timeout did not finalize the parked start").unwrap();
            }
            diagnostic = &mut diagnostic_rx => {
                panic!("consumed timeout callback failed before finalization: {}", diagnostic.unwrap());
            }
        }
        stop_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), consumer)
            .await
            .expect("direct queue consumer did not stop")
            .unwrap()
            .unwrap();
        sdk_task.abort();

        let status: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_run_status WHERE run_id = ? AND status = 'cancelled'",
        )
        .bind(run_bytes.as_slice())
        .fetch_one(&pool)
        .await
        .unwrap();
        let finishes: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM function_finishes WHERE run_id = ? AND status = 'Cancelled'",
        )
        .bind(run_bytes.as_slice())
        .fetch_one(&pool)
        .await
        .unwrap();
        let finalizations: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_finalizations WHERE run_id = ?")
                .bind(run_bytes.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!((status, finishes, finalizations), (1, 1, 1));
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "SDK must not run after cancel"
        );
    }

    #[tokio::test]
    async fn direct_step_limit_uses_production_failure_projection_and_delivers_event_pair() {
        use native_step_state::{
            RunIdentity,
            pause_store::PauseStore,
            queue_consumer::{ConsumerOptions, consume},
            queue_item::KIND_START,
            queue_store::QueueStore,
            run_state::RunStateStore,
            schedule::{ScheduleEvent, ScheduleFunction, ScheduleSourceV1},
        };

        let store = TestValkey::start().await;
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&pool).await.unwrap();
        let connection = store.connection().await.unwrap();
        let keyspace = DirectKeyspace::from_store_id(uuid::Uuid::new_v4().to_string()).unwrap();
        let now = chrono::Utc::now().timestamp_millis();
        let run = ulid::Ulid::new();
        let internal_event = ulid::Ulid::new();
        let function_id = uuid::Uuid::new_v4().to_string();
        let account_id = uuid::Uuid::new_v4().to_string();
        let env_id = uuid::Uuid::new_v4().to_string();
        let app_id = uuid::Uuid::new_v4().to_string();
        let run_id = run.to_string();
        let event_internal_id = internal_event.to_string();
        let scheduled_at_ms = now
            .max(i64::try_from(run.timestamp_ms()).unwrap())
            .max(i64::try_from(internal_event.timestamp_ms()).unwrap());
        let source = ScheduleSourceV1 {
            v: 1,
            identity: RunIdentity {
                run_id: run_id.clone(),
                function_id: function_id.clone(),
                account_id: account_id.clone(),
                env_id: env_id.clone(),
                app_id: app_id.clone(),
            },
            internal_event_id: event_internal_id.clone(),
            function: ScheduleFunction {
                version: 1,
                name: "Limited Function".into(),
                slug: "limited-function".into(),
                step_id: "step".into(),
                step_name: "step".into(),
                step_uri: "http://127.0.0.1:9/unused".into(),
                retries: 0,
                priority_factor: None,
            },
            event: ScheduleEvent {
                id: format!("event-{run_id}"),
                name: "test/step-limit".into(),
                data: serde_json::json!({}),
                ts: now,
                v: None,
                user: serde_json::json!({}),
                meta: None,
            },
            constraints: None,
            received_at_ms: now,
            scheduled_at_ms,
            batch: None,
        };
        let run_bytes = run.to_bytes();
        let event_bytes = internal_event.to_bytes();
        sqlx::query(
            "INSERT INTO function_runs(run_id,function_id,function_version,event_id,workspace_id)
             VALUES (?, ?, 1, ?, ?)",
        )
        .bind(run_bytes.as_slice())
        .bind(&function_id)
        .bind(event_bytes.as_slice())
        .bind(&env_id)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO native_run_status(run_id,function_id,event_internal_id,status)
             VALUES (?, ?, ?, 'queued')",
        )
        .bind(run_bytes.as_slice())
        .bind(&function_id)
        .bind(event_bytes.as_slice())
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO events(internal_id,event_id,event_name,event_data,event_user,event_ts)
             VALUES (?, ?, ?, '{}', '{}', strftime('%Y-%m-%dT%H:%M:%fZ', ? / 1000.0,'unixepoch'))",
        )
        .bind(event_bytes.as_slice())
        .bind(&source.event.id)
        .bind(&source.event.name)
        .bind(now)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO functions(id,app_id,name,slug,config)
             VALUES(?,?,'limited-function','limited-function',?)",
        )
        .bind(&function_id)
        .bind(&app_id)
        .bind(serde_json::json!({"fv": 1}).to_string())
        .execute(&pool)
        .await
        .unwrap();
        let listener_app = uuid::Uuid::new_v4().to_string();
        let listener_id = uuid::Uuid::new_v4().to_string();
        sqlx::query(
            "INSERT INTO apps(id,name,sdk_language,sdk_version,status,checksum,url)
             VALUES(?,'failure-listener','js','3.0.0','ok','failure-listener','http://127.0.0.1:9999')",
        )
        .bind(&listener_app)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("INSERT INTO functions(id,app_id,name,slug,config) VALUES(?,?,'failure-listener','failure-listener',?)")
            .bind(&listener_id)
            .bind(&listener_app)
            .bind(serde_json::json!({
                "id": listener_id,
                "fv": 1,
                "name": "failure-listener",
                "slug": "failure-listener",
                "triggers": [
                    {"event": "inngest/function.finished"},
                    {"event": "inngest/function.failed"}
                ],
                "steps": [{"id": "step", "name": "step", "uri": "http://127.0.0.1:9999/handler"}]
            }).to_string())
            .execute(&pool)
            .await
            .unwrap();
        let source_bytes = source.to_bytes().unwrap();
        let outbox_id = sqlx::query(
            "INSERT INTO native_outbox(account_id,workspace_id,dedupe_key,kind,payload)
             VALUES (?, ?, ?, 'schedule_run', ?)",
        )
        .bind(&account_id)
        .bind(&env_id)
        .bind(format!("schedule:{run_id}"))
        .bind(String::from_utf8(source_bytes).unwrap())
        .execute(&pool)
        .await
        .unwrap()
        .last_insert_rowid();
        let scheduler = crate::schedule_dispatch::direct::DirectScheduleConsumer::new_with_keys(
            pool.clone(),
            connection.clone(),
            keyspace.state.clone(),
            keyspace.queue.clone(),
        );
        assert_eq!(
            scheduler.dispatch_next().await.unwrap(),
            crate::schedule_dispatch::direct::DirectScheduleOutcome::Applied { outbox_id }
        );
        let queue = QueueStore::new(connection.clone(), keyspace.queue.clone());
        let _start = queue
            .run_jobs(&run_id, &env_id)
            .await
            .unwrap()
            .into_iter()
            .find(|item| item.data.kind == KIND_START)
            .expect("direct schedule should enqueue the start item");
        let run_state = RunStateStore::new(connection.clone(), keyspace.state.clone());
        let metadata_key = run_state.keys().metadata(&run_id);
        let mut metadata_connection = connection.clone();
        let _: i64 = redis::cmd("HSET")
            .arg(metadata_key)
            .arg("step_count")
            .arg(1)
            .query_async(&mut metadata_connection)
            .await
            .unwrap();

        let run_limits = Arc::new(crate::run_limits::RunLimitOverrides::default());
        run_limits.set_step_limit(function_id.clone(), 1).await;
        let executor = crate::executor::Executor {
            state: run_state,
            queue: queue.clone(),
            pauses: PauseStore::new(connection.clone(), keyspace.pause.clone()),
        };
        let adapter = crate::direct_worker::DirectRequestAdapter::new(
            pool.clone(),
            executor,
            sdk_transport::sdk_http::AddressPolicy::AllowLoopback,
            b"lifecycle-step-limit-test",
        )
        .with_run_limits(run_limits);
        let finalizer = crate::schedule_dispatch::effect_dispatch::direct_terminal::
            DirectTerminalFinalizer::new_with_queue_keys(
                pool.clone(),
                connection.clone(),
                keyspace.queue.clone(),
            );
        let fn_concurrency = crate::direct_fn_concurrency::DirectFnConcurrency::new(
            pool.clone(),
            connection.clone(),
            keyspace.queue.clone(),
        );
        let admission = crate::direct_admission::DirectAdmission::new(
            pool.clone(),
            connection.clone(),
            keyspace.queue.clone(),
        );
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let done_tx = Arc::new(Mutex::new(Some(done_tx)));
        let callback_pool = pool.clone();
        let callback_keyspace = keyspace.clone();
        let callback_connection = connection.clone();
        let callback_adapter = adapter.clone();
        let callback_finalizer = finalizer.clone();
        let callback_fn_concurrency = fn_concurrency.clone();
        let callback_admission = admission.clone();
        let callback_done_tx = done_tx.clone();
        let callback = move |info, item| {
            let context = DirectWorkerContext {
                pool: callback_pool.clone(),
                keyspace: callback_keyspace.clone(),
                connection: callback_connection.clone(),
                adapter: callback_adapter.clone(),
                finalizer: callback_finalizer.clone(),
                fn_concurrency: callback_fn_concurrency.clone(),
                admission: callback_admission.clone(),
                lease_duration: Duration::from_secs(30),
            };
            let done_tx = callback_done_tx.clone();
            async move {
                let result = direct_worker_item_future(context, info, item).await;
                if let Some(sender) = done_tx.lock().unwrap().take() {
                    let _ = sender.send(
                        result
                            .as_ref()
                            .map(|_| ())
                            .map_err(|error| error.message.clone()),
                    );
                }
                result
            }
        };
        let options = ConsumerOptions {
            workers: 8,
            partition_workers: 2,
            poll_tick: Duration::from_millis(10),
            sequential: true,
            scavenger: false,
            ..Default::default()
        };
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let consumer = tokio::spawn(consume(queue, options, callback, async move {
            let _ = stop_rx.await;
        }));
        tokio::time::timeout(Duration::from_secs(8), done_rx)
            .await
            .expect("step-limit run did not finish through the real queue callback")
            .unwrap()
            .unwrap_or_else(|error| panic!("terminal failure projection failed: {error}"));
        stop_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(4), consumer)
            .await
            .expect("direct queue consumer did not stop")
            .unwrap()
            .unwrap();

        let status: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_run_status WHERE run_id = ? AND status = 'failed'",
        )
        .bind(run_bytes.as_slice())
        .fetch_one(&pool)
        .await
        .unwrap();
        let finish: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM function_finishes WHERE run_id = ? AND status = 'Failed'",
        )
        .bind(run_bytes.as_slice())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!((status, finish), (1, 1));
        let finish_output: String =
            sqlx::query_scalar("SELECT output FROM function_finishes WHERE run_id = ?")
                .bind(run_bytes.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(
            finish_output,
            r#"{"error":{"error":"function has too many steps","name":"InngestErrFunctionOverflowed","message":"The function run exceeded the step limit of 1 steps."}}"#
        );
        let terminal_bytes: String =
            sqlx::query_scalar("SELECT payload FROM native_finalizations WHERE run_id = ?")
                .bind(run_bytes.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        let terminal: serde_json::Value = serde_json::from_str(&terminal_bytes).unwrap();
        assert_eq!(
            terminal["error_json"],
            r#"{"error":"function has too many steps","message":"The function run exceeded the step limit of 1 steps.","name":"InngestErrFunctionOverflowed"}"#
        );
        let names = terminal["generated_events"]
            .as_array()
            .unwrap()
            .iter()
            .map(|event| {
                let delivery: serde_json::Value =
                    serde_json::from_str(event["delivery_event_json"].as_str().unwrap()).unwrap();
                delivery["name"].as_str().unwrap().to_owned()
            })
            .collect::<Vec<_>>();
        assert_eq!(
            names,
            [
                "inngest/function.finished".to_owned(),
                "inngest/function.failed".to_owned()
            ]
        );
        let delivered: Vec<String> = sqlx::query_scalar(
            "SELECT e.event_name
             FROM native_direct_event_deliveries d
             JOIN events e ON e.rowid = d.event_rowid
             WHERE e.event_name IN ('inngest/function.finished','inngest/function.failed')
             ORDER BY e.event_name COLLATE BINARY",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            delivered,
            [
                "inngest/function.failed".to_owned(),
                "inngest/function.finished".to_owned()
            ]
        );
        let child_schedules: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_outbox
             WHERE kind='schedule_run' AND dedupe_key LIKE 'schedule:%'
               AND account_id = ? AND workspace_id = ?",
        )
        .bind(&account_id)
        .bind(&env_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(child_schedules, 3, "parent plus both lifecycle listeners");
    }

    #[test]
    fn terminal_failure_uses_sdk_body_message_and_preserves_raw_output() {
        use crate::direct_worker::DirectRunFailure;
        use native_step_state::terminal::TerminalOutputV1;
        use sdk_transport::{
            sdk_http::SdkHttpResponse,
            sdk_response::{ParsedOutput, SdkResponseError, SdkResponseFailure},
        };

        let raw_output = br#"{"message":"nope!"}"#.to_vec();
        let failure = DirectRunFailure::Sdk(SdkResponseFailure {
            source: Box::new(SdkHttpResponse {
                status: 500,
                body: raw_output.clone(),
                sdk_version: None,
                request_version: -1,
                is_sdk: true,
                no_retry: false,
                retry_after: None,
                retry_at_ms: None,
                content_type: Some("application/json".into()),
            }),
            error: SdkResponseError::HttpStatus(500),
            output: Some(ParsedOutput::Object(raw_output.clone())),
        });

        let (output, error_json) = terminal_failure(&failure);
        assert_eq!(
            output,
            TerminalOutputV1::Object(String::from_utf8(raw_output).unwrap())
        );
        let error: serde_json::Value = serde_json::from_str(&error_json).unwrap();
        assert_eq!(error["error"], "invalid status code: 500");
        assert_eq!(error["message"], "nope!");
        assert_eq!(error["name"], "Error");
        assert_eq!(
            error_json,
            r#"{"error":"invalid status code: 500","message":"nope!","name":"Error"}"#
        );
    }

    #[test]
    fn terminal_failure_uses_transport_fallback_without_sdk_output() {
        use crate::direct_worker::DirectRunFailure;
        use native_step_state::terminal::TerminalOutputV1;
        use sdk_transport::{
            sdk_http::SdkHttpResponse,
            sdk_response::{SdkResponseError, SdkResponseFailure},
        };

        let failure = DirectRunFailure::Sdk(SdkResponseFailure {
            source: Box::new(SdkHttpResponse {
                status: 500,
                body: Vec::new(),
                sdk_version: None,
                request_version: -1,
                is_sdk: true,
                no_retry: false,
                retry_after: None,
                retry_at_ms: None,
                content_type: None,
            }),
            error: SdkResponseError::HttpStatus(500),
            output: None,
        });

        let (output, error_json) = terminal_failure(&failure);
        assert_eq!(output, TerminalOutputV1::Absent);
        let error: serde_json::Value = serde_json::from_str(&error_json).unwrap();
        assert_eq!(error["error"], "invalid status code: 500");
        assert_eq!(error["message"], "invalid status code: 500");
        assert_eq!(error["name"], "Error");
    }

    #[test]
    fn terminal_failure_uses_no_retry_error_for_unhandled_step_errors() {
        use crate::direct_worker::DirectRunFailure;
        use sdk_transport::{
            sdk_http::SdkHttpResponse,
            sdk_response::{ParsedOutput, SdkResponseError, SdkResponseFailure},
        };

        let body = br#"{"message":"unhandled step error: nope"}"#.to_vec();
        let failure = DirectRunFailure::Sdk(SdkResponseFailure {
            source: Box::new(SdkHttpResponse {
                status: 500,
                body: body.clone(),
                sdk_version: None,
                request_version: -1,
                is_sdk: true,
                no_retry: true,
                retry_after: None,
                retry_at_ms: None,
                content_type: Some("application/json".into()),
            }),
            error: SdkResponseError::HttpStatus(500),
            output: Some(ParsedOutput::Object(body)),
        });

        let (_, error_json) = terminal_failure(&failure);
        let error: serde_json::Value = serde_json::from_str(&error_json).unwrap();
        assert_eq!(error["error"], "NonRetriableError");
        assert_eq!(error["message"], "unhandled step error: nope");
        assert_eq!(error["name"], "Error");
        assert_eq!(
            error_json,
            r#"{"error":"NonRetriableError","message":"unhandled step error: nope","name":"Error"}"#
        );
    }

    #[test]
    fn terminal_failure_maps_response_too_large_to_go_system_error() {
        use crate::direct_worker::DirectRunFailure;
        use native_step_state::terminal::TerminalOutputV1;

        let (output, error_json) = terminal_failure(&DirectRunFailure::ResponseTooLarge);
        let expected_output = r#"{"error":{"error":"output_too_large: Your function's response body exceeds the maximum size limit","name":"output_too_large","message":"Your function's response body exceeds the maximum size limit"}}"#;
        assert_eq!(output, TerminalOutputV1::RawJson(expected_output.into()));
        let error: serde_json::Value = serde_json::from_str(&error_json).unwrap();
        assert_eq!(
            error["error"],
            "output_too_large: Your function's response body exceeds the maximum size limit"
        );
        assert_eq!(
            error["message"],
            "Your function's response body exceeds the maximum size limit"
        );
        assert_eq!(error["name"], "output_too_large");
        assert_eq!(
            error_json,
            r#"{"error":"output_too_large: Your function's response body exceeds the maximum size limit","message":"Your function's response body exceeds the maximum size limit","name":"output_too_large"}"#
        );
    }

    #[test]
    fn terminal_failure_wraps_non_sdk_206_body_shape_with_go_parser_error() {
        use crate::direct_worker::DirectRunFailure;
        use native_step_state::terminal::TerminalOutputV1;
        use sdk_transport::{
            sdk_http::SdkHttpResponse,
            sdk_response::{SdkResponseError, SdkResponseFailure},
        };

        let message = "error reading generator opcode response: expected JSON object or array";
        let failure = DirectRunFailure::Sdk(SdkResponseFailure {
            source: Box::new(SdkHttpResponse {
                status: 206,
                body: b"<html>hi</html>".to_vec(),
                sdk_version: None,
                request_version: -1,
                is_sdk: false,
                no_retry: false,
                retry_after: None,
                retry_at_ms: None,
                content_type: Some("text/html".into()),
            }),
            error: SdkResponseError::InvalidGenerator,
            output: None,
        });

        let (output, error_json) = terminal_failure(&failure);
        assert_eq!(
            output,
            TerminalOutputV1::RawJson(format!(
                r#"{{"error":{{"error":"{message}","name":"Error","message":"{message}"}}}}"#
            ))
        );
        assert_eq!(
            error_json,
            format!(r#"{{"error":"{message}","message":"{message}","name":"Error"}}"#)
        );
    }

    #[test]
    fn terminal_failure_maps_direct_run_limits_to_go_standard_errors() {
        use crate::direct_worker::DirectRunFailure;
        use native_step_state::terminal::TerminalOutputV1;

        let cases: [(String, &'static str, String); 2] = [
            (
                "function has too many steps".into(),
                "InngestErrFunctionOverflowed",
                "The function run exceeded the step limit of 1 steps.".into(),
            ),
            (
                "InngestErrStateOverflowed: The function run exceeded the state size limit of 17 bytes.".into(),
                "InngestErrStateOverflowed",
                "The function run exceeded the state size limit of 17 bytes.".into(),
            ),
        ];
        for (error, name, message) in cases {
            let expected_output_error = go_standard_error_json(&error, name, &message, None);
            let expected_error = canonical_standard_error_json(&error, name, &message, None);
            let (output, error_json) = terminal_failure(&DirectRunFailure::Limit {
                error: error.clone(),
                name,
                message: message.clone(),
            });
            let TerminalOutputV1::RawJson(output) = output else {
                panic!("a generated run limit should use the Go StandardError output");
            };
            assert_eq!(output, format!("{{\"error\":{expected_output_error}}}"));
            assert_eq!(error_json, expected_error);
        }
    }

    #[test]
    fn terminal_failure_preserves_go_standard_error_stack_field_order() {
        use crate::direct_worker::DirectRunFailure;
        use native_step_state::terminal::TerminalOutputV1;

        let failure = DirectRunFailure::Standard {
            error: "InvalidExpression: unexpected token".into(),
            name: "InvalidExpression",
            message: "invalid wait expression".into(),
            stack: "parser stack at byte 3".into(),
        };
        let expected_output_error = go_standard_error_json(
            "InvalidExpression: unexpected token",
            "InvalidExpression",
            "invalid wait expression",
            Some("parser stack at byte 3"),
        );
        let expected_error = canonical_standard_error_json(
            "InvalidExpression: unexpected token",
            "InvalidExpression",
            "invalid wait expression",
            Some("parser stack at byte 3"),
        );
        let (output, error_json) = terminal_failure(&failure);
        assert_eq!(error_json, expected_error);
        assert_eq!(
            output,
            TerminalOutputV1::RawJson(format!("{{\"error\":{expected_output_error}}}"))
        );
    }

    #[tokio::test]
    async fn session_lease_fences_cross_mode_and_reuses_direct_store_identity() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&pool).await.unwrap();

        let before_transition = crate::store_mode::inspect_pool(&pool, 1_000).await.unwrap();
        assert_eq!(before_transition.mode, crate::store_mode::StoreMode::Legacy);
        assert!(before_transition.direct_store_id.is_none());
        assert!(before_transition.direct_start_ready);
        assert!(before_transition.legacy_start_ready);
        assert!(before_transition.active_sessions.is_empty());

        let (first_lease, first_keyspace) = SessionLease::acquire_with_ids(
            &pool,
            SessionMode::Direct,
            "00000000-0000-4000-8000-000000000011".into(),
            "00000000-0000-4000-8000-000000000001".into(),
            1_000,
        )
        .await
        .unwrap();
        let first_keyspace = first_keyspace.unwrap();
        let after_transition = crate::store_mode::inspect_pool(&pool, 1_001).await.unwrap();
        assert_eq!(after_transition.mode, crate::store_mode::StoreMode::Direct);
        assert_eq!(
            after_transition.direct_store_id.as_deref(),
            Some("00000000-0000-4000-8000-000000000001")
        );
        assert!(after_transition.direct_start_ready);
        assert!(!after_transition.legacy_start_ready);
        assert_eq!(after_transition.active_sessions.len(), 1);
        let direct_peer = SessionLease::acquire_with_ids(
            &pool,
            SessionMode::Direct,
            "00000000-0000-4000-8000-000000000012".into(),
            "00000000-0000-4000-8000-000000000002".into(),
            1_001,
        )
        .await
        .unwrap();
        assert_eq!(
            direct_peer.1.unwrap().queue.prefix,
            first_keyspace.queue.prefix
        );
        let with_direct_peer = crate::store_mode::inspect_pool(&pool, 1_002).await.unwrap();
        assert_eq!(with_direct_peer.active_sessions.len(), 2);
        assert!(with_direct_peer.direct_start_ready);
        assert!(!with_direct_peer.legacy_start_ready);
        direct_peer.0.release().await.unwrap();

        let legacy = SessionLease::acquire_with_ids(
            &pool,
            SessionMode::Legacy,
            "00000000-0000-4000-8000-000000000013".into(),
            "00000000-0000-4000-8000-000000000003".into(),
            1_002,
        )
        .await;
        assert!(
            legacy
                .err()
                .unwrap()
                .contains("active direct service session")
        );

        // A stored direct identity stays sticky after the session lease ends;
        // omitting the opt-in flag cannot silently switch namespaces.
        first_lease.release().await.unwrap();
        let recovery_run = "00000000000000000000000001";
        let recovery_bytes = ulid::Ulid::from_string(recovery_run).unwrap().to_bytes();
        sqlx::query(
            "INSERT INTO native_run_status(run_id, function_id, event_internal_id, status)
             VALUES (?, 'recovery-function', zeroblob(16), 'queued')",
        )
        .bind(recovery_bytes.as_slice())
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO native_outbox(account_id, workspace_id, dedupe_key, kind, payload)
             VALUES ('account', 'workspace', ?, 'schedule_run', ?)",
        )
        .bind(format!("schedule:{recovery_run}"))
        .bind(format!(r#"{{"identity":{{"runId":"{recovery_run}"}}}}"#))
        .execute(&pool)
        .await
        .unwrap();
        let legacy = SessionLease::acquire_with_ids(
            &pool,
            SessionMode::Legacy,
            "00000000-0000-4000-8000-000000000015".into(),
            "00000000-0000-4000-8000-000000000005".into(),
            1_004,
        )
        .await;
        assert!(legacy.err().unwrap().contains("start with --direct-worker"));
        let after_legacy_rejection = crate::store_mode::inspect_pool(&pool, 1_004).await.unwrap();
        assert_eq!(
            after_legacy_rejection.mode,
            crate::store_mode::StoreMode::Direct
        );
        assert_eq!(
            after_legacy_rejection.direct_store_id.as_deref(),
            Some("00000000-0000-4000-8000-000000000001")
        );
        assert!(!after_legacy_rejection.legacy_start_ready);

        let (restarted, restarted_keyspace) = SessionLease::acquire_with_ids(
            &pool,
            SessionMode::Direct,
            "00000000-0000-4000-8000-000000000017".into(),
            "00000000-0000-4000-8000-000000000007".into(),
            1_006,
        )
        .await
        .unwrap();
        assert_eq!(
            restarted_keyspace.unwrap().queue.prefix,
            first_keyspace.queue.prefix
        );
        let recoverable_owner: String =
            sqlx::query_scalar("SELECT owner FROM native_run_owners WHERE run_id = ?")
                .bind(recovery_run)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(recoverable_owner, "legacy");
        let saved_id: String =
            sqlx::query_scalar("SELECT store_id FROM native_direct_store WHERE singleton = 1")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(saved_id, "00000000-0000-4000-8000-000000000001");
        let after_recovery_inspection =
            crate::store_mode::inspect_pool(&pool, 1_006).await.unwrap();
        assert_eq!(
            after_recovery_inspection.mode,
            crate::store_mode::StoreMode::Direct
        );
        assert_eq!(
            after_recovery_inspection.untouched_legacy_schedule_assignments,
            1
        );
        assert!(after_recovery_inspection.direct_start_ready);
        assert!(!after_recovery_inspection.legacy_start_ready);
        restarted.release().await.unwrap();
        pool.close().await;
    }

    #[test]
    fn default_service_session_constructor_uses_automatic_mode() {
        let session = ServiceSession::new(ShutdownContext::new());
        assert_eq!(session.mode, SessionMode::Auto);

        let legacy = ServiceSession::new_legacy(ShutdownContext::new());
        assert_eq!(legacy.mode, SessionMode::Legacy);
    }

    #[tokio::test]
    async fn automatic_mode_selects_direct_for_fresh_and_marked_store_restarts() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&pool).await.unwrap();

        let (first, first_keyspace) = SessionLease::acquire_with_ids(
            &pool,
            SessionMode::Auto,
            "00000000-0000-4000-8000-000000000051".into(),
            "00000000-0000-4000-8000-000000000052".into(),
            2_000,
        )
        .await
        .unwrap();
        assert_eq!(first.mode, SessionMode::Direct);
        let first_keyspace = first_keyspace.unwrap();
        first.release().await.unwrap();
        sqlx::query(
            "INSERT INTO native_outbox(account_id, workspace_id, dedupe_key, kind, payload)
             VALUES ('account', 'workspace', 'schedule:00000000000000000000000055', 'schedule_run', '{}')",
        )
        .execute(&pool)
        .await
        .unwrap();

        let (restarted, restarted_keyspace) = SessionLease::acquire_with_ids(
            &pool,
            SessionMode::Auto,
            "00000000-0000-4000-8000-000000000053".into(),
            "00000000-0000-4000-8000-000000000054".into(),
            2_001,
        )
        .await
        .unwrap();
        assert_eq!(restarted.mode, SessionMode::Direct);
        assert_eq!(
            restarted_keyspace.unwrap().queue.prefix,
            first_keyspace.queue.prefix
        );
        restarted.release().await.unwrap();
        pool.close().await;
    }

    #[tokio::test]
    async fn automatic_mode_keeps_active_legacy_store_on_legacy_dispatcher() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&pool).await.unwrap();
        let (legacy, _) = SessionLease::acquire_with_ids(
            &pool,
            SessionMode::Legacy,
            "00000000-0000-4000-8000-000000000061".into(),
            "00000000-0000-4000-8000-000000000062".into(),
            3_000,
        )
        .await
        .unwrap();
        let (automatic, keyspace) = SessionLease::acquire_with_ids(
            &pool,
            SessionMode::Auto,
            "00000000-0000-4000-8000-000000000063".into(),
            "00000000-0000-4000-8000-000000000064".into(),
            3_001,
        )
        .await
        .unwrap();
        assert_eq!(automatic.mode, SessionMode::Legacy);
        assert!(keyspace.is_none());
        automatic.release().await.unwrap();
        legacy.release().await.unwrap();
        pool.close().await;
    }

    #[tokio::test]
    async fn automatic_mode_keeps_pending_legacy_schedule_on_legacy_dispatcher() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&pool).await.unwrap();
        sqlx::query(
            "INSERT INTO native_outbox(account_id, workspace_id, dedupe_key, kind, payload)
             VALUES ('account', 'workspace', 'schedule:00000000000000000000000065', 'schedule_run', '{}')",
        )
        .execute(&pool)
        .await
        .unwrap();

        let (automatic, keyspace) = SessionLease::acquire_with_ids(
            &pool,
            SessionMode::Auto,
            "00000000-0000-4000-8000-000000000065".into(),
            "00000000-0000-4000-8000-000000000066".into(),
            3_500,
        )
        .await
        .unwrap();
        assert_eq!(automatic.mode, SessionMode::Legacy);
        assert!(keyspace.is_none());
        automatic.release().await.unwrap();
        pool.close().await;
    }

    #[tokio::test]
    async fn automatic_mode_keeps_drained_legacy_history_on_legacy_dispatcher() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&pool).await.unwrap();
        sqlx::query(
            "INSERT INTO native_outbox(account_id, workspace_id, dedupe_key, kind, payload)
             VALUES ('account', 'workspace', 'schedule:00000000000000000000000065', 'schedule_run', '{}')",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "UPDATE native_outbox SET outcome = 'applied', completed_at = '2026-12-28 00:00:00.000'
             WHERE dedupe_key = 'schedule:00000000000000000000000065'",
        )
        .execute(&pool)
        .await
        .unwrap();

        let before = crate::store_mode::inspect_pool(&pool, 4_000).await.unwrap();
        assert_eq!(before.legacy_schedule_assignments, 1);
        assert_eq!(before.pending_legacy_schedule_assignments, 0);
        assert!(before.application_data_present);
        assert!(!before.direct_start_ready);
        assert!(
            before
                .direct_start_blocker
                .as_deref()
                .is_some_and(|blocker| { blocker.contains("offline store transition") })
        );
        let (automatic, keyspace) = SessionLease::acquire_with_ids(
            &pool,
            SessionMode::Auto,
            "00000000-0000-4000-8000-000000000066".into(),
            "00000000-0000-4000-8000-000000000067".into(),
            4_000,
        )
        .await
        .unwrap();
        assert_eq!(automatic.mode, SessionMode::Legacy);
        assert!(keyspace.is_none());
        automatic.release().await.unwrap();

        let explicit_direct = SessionLease::acquire_with_ids(
            &pool,
            SessionMode::Direct,
            "00000000-0000-4000-8000-000000000068".into(),
            "00000000-0000-4000-8000-000000000069".into(),
            4_001,
        )
        .await;
        let explicit_direct = match explicit_direct {
            Err(error) => error,
            Ok((lease, _)) => {
                lease.release().await.unwrap();
                panic!("direct startup admitted an unmarked store with history");
            }
        };
        assert!(explicit_direct.contains("offline store transition"));
        let direct_marker_count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_direct_store")
                .fetch_one(&pool)
                .await
                .unwrap();
        let session_count: i64 = sqlx::query_scalar("SELECT count(*) FROM native_service_sessions")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(direct_marker_count, 0);
        assert_eq!(session_count, 0);
        pool.close().await;
    }

    #[tokio::test]
    async fn populated_store_requires_offline_transition_before_direct_startup() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("legacy.db");
        let backup = directory.path().join("before-direct.db");
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                sqlx::sqlite::SqliteConnectOptions::new()
                    .filename(&path)
                    .create_if_missing(true),
            )
            .await
            .unwrap();
        crate::migrations::migrate(&pool).await.unwrap();
        sqlx::query(
            "INSERT INTO events(
                internal_id, account_id, workspace_id, event_id, event_name,
                event_data, event_user, event_ts
             ) VALUES (zeroblob(16), 'account', 'workspace',
                       '01J7Y9W6GQ0000000000000002', 'example.event', '{}', '{}',
                       '2026-12-28 00:00:00.000')",
        )
        .execute(&pool)
        .await
        .unwrap();

        let (automatic, keyspace) = SessionLease::acquire(&pool, SessionMode::Auto)
            .await
            .unwrap();
        assert_eq!(automatic.mode, SessionMode::Legacy);
        assert!(keyspace.is_none());
        automatic.release().await.unwrap();

        let direct = SessionLease::acquire(&pool, SessionMode::Direct).await;
        let error = match direct {
            Err(error) => error,
            Ok((lease, _)) => {
                lease.release().await.unwrap();
                panic!("direct startup admitted an unmarked store with application data");
            }
        };
        assert!(error.contains("offline store transition"));
        let direct_marker_count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_direct_store")
                .fetch_one(&pool)
                .await
                .unwrap();
        let session_count: i64 = sqlx::query_scalar("SELECT count(*) FROM native_service_sessions")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(direct_marker_count, 0);
        assert_eq!(session_count, 0);
        pool.close().await;

        let transition = crate::store_mode::transition_path(&path, Some(&backup), true, true)
            .await
            .unwrap();
        assert!(transition.applied);
        assert_eq!(transition.store.mode, crate::store_mode::StoreMode::Direct);

        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                sqlx::sqlite::SqliteConnectOptions::new()
                    .filename(&path)
                    .create_if_missing(false),
            )
            .await
            .unwrap();
        let (restarted, keyspace) = SessionLease::acquire(&pool, SessionMode::Direct)
            .await
            .unwrap();
        assert!(keyspace.is_some());
        restarted.release().await.unwrap();
        pool.close().await;
    }

    #[tokio::test]
    async fn automatic_mode_keeps_go_only_event_history_on_legacy_dispatcher() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&pool).await.unwrap();
        sqlx::query(
            "INSERT INTO events(
                internal_id, account_id, workspace_id, event_id, event_name,
                event_data, event_user, event_ts
             ) VALUES (zeroblob(16), 'account', 'workspace',
                       '01J7Y9W6GQ0000000000000002', 'example.event', '{}', '{}',
                       '2026-12-28 00:00:00.000')",
        )
        .execute(&pool)
        .await
        .unwrap();

        let (automatic, keyspace) = SessionLease::acquire_with_ids(
            &pool,
            SessionMode::Auto,
            "00000000-0000-4000-8000-00000000006a".into(),
            "00000000-0000-4000-8000-00000000006b".into(),
            4_100,
        )
        .await
        .unwrap();
        assert_eq!(automatic.mode, SessionMode::Legacy);
        assert!(keyspace.is_none());
        let marker_count: i64 = sqlx::query_scalar("SELECT count(*) FROM native_direct_store")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(marker_count, 0);
        automatic.release().await.unwrap();
        pool.close().await;
    }

    #[tokio::test]
    async fn concurrent_automatic_startups_share_one_direct_store_identity() {
        let directory = tempfile::tempdir().unwrap();
        let pool = SqlitePoolOptions::new()
            .max_connections(4)
            .connect_with(
                sqlx::sqlite::SqliteConnectOptions::new()
                    .filename(directory.path().join("concurrent-auto.sqlite"))
                    .create_if_missing(true)
                    .busy_timeout(std::time::Duration::from_secs(5)),
            )
            .await
            .unwrap();
        crate::migrations::migrate(&pool).await.unwrap();

        let (left, right) = tokio::join!(
            SessionLease::acquire_with_ids(
                &pool,
                SessionMode::Auto,
                "00000000-0000-4000-8000-000000000071".into(),
                "00000000-0000-4000-8000-000000000072".into(),
                5_000,
            ),
            SessionLease::acquire_with_ids(
                &pool,
                SessionMode::Auto,
                "00000000-0000-4000-8000-000000000073".into(),
                "00000000-0000-4000-8000-000000000074".into(),
                5_000,
            )
        );
        let (left, left_keyspace) = left.unwrap();
        let (right, right_keyspace) = right.unwrap();
        assert_eq!(left.mode, SessionMode::Direct);
        assert_eq!(right.mode, SessionMode::Direct);
        assert_eq!(
            left_keyspace.unwrap().queue.prefix,
            right_keyspace.unwrap().queue.prefix
        );
        let marker_count: i64 = sqlx::query_scalar("SELECT count(*) FROM native_direct_store")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(marker_count, 1);
        left.release().await.unwrap();
        right.release().await.unwrap();
        pool.close().await;
    }

    #[tokio::test]
    async fn automatic_mode_fails_closed_on_direct_rows_without_marker() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&pool).await.unwrap();
        // Remove the owner guard only in this corruption fixture to model a
        // lost marker after direct use.
        sqlx::query("DROP TRIGGER native_run_owners_owner_guard")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO native_outbox(account_id, workspace_id, dedupe_key, kind, payload)
             VALUES ('account', 'workspace', 'schedule:corrupt-direct-owner', 'schedule_run', '{}')",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("UPDATE native_run_owners SET owner = 'direct' WHERE outbox_id = (SELECT id FROM native_outbox WHERE dedupe_key = 'schedule:corrupt-direct-owner')")
            .execute(&pool)
            .await
            .unwrap();

        let result = SessionLease::acquire_with_ids(
            &pool,
            SessionMode::Auto,
            "00000000-0000-4000-8000-000000000081".into(),
            "00000000-0000-4000-8000-000000000082".into(),
            6_000,
        )
        .await;
        assert!(
            result
                .err()
                .unwrap()
                .contains("direct-owned run records exist without")
        );
        let marker_count: i64 = sqlx::query_scalar("SELECT count(*) FROM native_direct_store")
            .fetch_one(&pool)
            .await
            .unwrap();
        let session_count: i64 = sqlx::query_scalar("SELECT count(*) FROM native_service_sessions")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(marker_count, 0);
        assert_eq!(session_count, 0);
        pool.close().await;
    }

    #[tokio::test]
    async fn direct_mode_can_adopt_a_drained_legacy_store() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&pool).await.unwrap();
        let (legacy, _) = SessionLease::acquire_with_ids(
            &pool,
            SessionMode::Legacy,
            "00000000-0000-4000-8000-000000000041".into(),
            "00000000-0000-4000-8000-000000000042".into(),
            1_000,
        )
        .await
        .unwrap();
        let while_legacy_active = crate::store_mode::inspect_pool(&pool, 1_001).await.unwrap();
        assert_eq!(
            while_legacy_active.mode,
            crate::store_mode::StoreMode::Legacy
        );
        assert!(!while_legacy_active.direct_start_ready);
        assert!(while_legacy_active.legacy_start_ready);
        assert!(
            while_legacy_active
                .blockers
                .iter()
                .any(|blocker| { blocker.contains("live legacy service session") })
        );
        let blocked = SessionLease::acquire_with_ids(
            &pool,
            SessionMode::Direct,
            "00000000-0000-4000-8000-000000000043".into(),
            "00000000-0000-4000-8000-000000000044".into(),
            1_001,
        )
        .await;
        let error = match blocked {
            Err(error) => error,
            Ok((lease, _)) => {
                lease.release().await.unwrap();
                panic!("direct startup admitted an active legacy session");
            }
        };
        assert!(error.contains("active legacy service session"));
        legacy.release().await.unwrap();
        let after_legacy_drain = crate::store_mode::inspect_pool(&pool, 1_002).await.unwrap();
        assert!(after_legacy_drain.direct_start_ready);
        assert!(after_legacy_drain.legacy_start_ready);
        assert!(after_legacy_drain.blockers.is_empty());

        let (direct, keyspace) = SessionLease::acquire_with_ids(
            &pool,
            SessionMode::Direct,
            "00000000-0000-4000-8000-000000000045".into(),
            "00000000-0000-4000-8000-000000000046".into(),
            1_002,
        )
        .await
        .unwrap();
        assert!(keyspace.is_some());
        direct.release().await.unwrap();
        pool.close().await;
    }

    #[tokio::test]
    async fn direct_start_rejects_pending_legacy_schedule_after_lease_expiry() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&pool).await.unwrap();
        sqlx::query(
            "INSERT INTO native_service_sessions(session_id, mode, lease_until_ms, created_at_ms)
             VALUES ('00000000-0000-4000-8000-000000000033', 'legacy', 999, 1)",
        )
        .execute(&pool)
        .await
        .unwrap();

        sqlx::query(
            "INSERT INTO native_outbox(account_id, workspace_id, dedupe_key, kind, payload)
             VALUES ('account', 'workspace', 'schedule:00000000000000000000000000', 'schedule_run', '{}')",
        )
        .execute(&pool)
        .await
        .unwrap();

        let before_direct_attempt = crate::store_mode::inspect_pool(&pool, 1_000).await.unwrap();
        assert_eq!(
            before_direct_attempt.mode,
            crate::store_mode::StoreMode::Legacy
        );
        assert_eq!(before_direct_attempt.expired_sessions, 1);
        assert_eq!(before_direct_attempt.legacy_schedule_assignments, 1);
        assert_eq!(before_direct_attempt.pending_legacy_schedule_assignments, 1);
        assert_eq!(
            before_direct_attempt.untouched_legacy_schedule_assignments,
            1
        );
        assert!(!before_direct_attempt.direct_start_ready);
        assert!(before_direct_attempt.legacy_start_ready);

        let result = SessionLease::acquire_with_ids(
            &pool,
            SessionMode::Direct,
            "00000000-0000-4000-8000-000000000031".into(),
            "00000000-0000-4000-8000-000000000032".into(),
            1_000,
        )
        .await;
        let error = match result {
            Err(error) => error,
            Ok((lease, _)) => {
                lease.release().await.unwrap();
                panic!("direct startup admitted an undrained legacy assignment");
            }
        };
        assert!(error.contains("legacy schedule assignments"));

        let remaining_expired_lease: i64 = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM native_service_sessions WHERE session_id = '00000000-0000-4000-8000-000000000033')",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            remaining_expired_lease, 1,
            "failed acquisition rolls back lease cleanup"
        );
        let after_direct_attempt = crate::store_mode::inspect_pool(&pool, 1_000).await.unwrap();
        assert_eq!(
            after_direct_attempt.mode,
            crate::store_mode::StoreMode::Legacy
        );
        assert_eq!(after_direct_attempt.expired_sessions, 1);
        assert_eq!(after_direct_attempt.legacy_schedule_assignments, 1);
        assert!(after_direct_attempt.direct_store_id.is_none());
        assert!(!after_direct_attempt.direct_start_ready);
        pool.close().await;
    }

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
