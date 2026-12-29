//! The queue worker over `QueueStore`, ported from
//! `pkg/execution/queue/{processor,scan,process_partition,processor_iterator,
//! lease_item,process,role,sequential,scavenger}.go`: it scans partitions,
//! leases a partition and then its items, runs them while extending their
//! leases, requeues or dequeues them, and scavenges expired leases. Several
//! consumers, in one process or many, share one queue through the leases.
//!
//! Defaults are the dev server's run mode: partition scanning, the sequential
//! and scavenger roles, no account scanning.
//!
//! Not ported here: capacity leases and constraints (R027-R030), so the
//! concurrency-limit partition requeues never happen; continuations, item
//! hints and earliest peek times (R039); key queues (R040); shard leases,
//! deleted-account parking, instrumentation and metrics.

use crate::queue_item::{Item, QueueItem};
use crate::queue_partition::{
    ACCOUNT_PEEK_MAX, PARTITION_PEEK_MAX, QueuePartition, SCAVENGE_PEEK_SIZE,
};
use crate::queue_store::{QueueError, QueueStore};
use rand::Rng;
use redis::aio::ConnectionLike;
use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::{OwnedSemaphorePermit, RwLock, Semaphore, mpsc, oneshot, watch},
    task::JoinSet,
    time::{Instant, MissedTickBehavior},
};

/// Go `consts.DefaultRetryCount`.
const DEFAULT_MAX_ATTEMPTS: i64 = 4;
/// Go `queue.minWorkersFree`: fewer free workers than this pauses scanning.
const MIN_WORKERS_FREE: usize = 5;
/// Go `queue.RoleLeaseDuration`.
const ROLE_LEASE: Duration = Duration::from_secs(10);
/// Go `queue.PartitionLookahead`, in milliseconds.
const PARTITION_LOOKAHEAD_MS: i64 = 1_000;
/// Bound the time a leased future run waits to notice a durable cancel marker.
const CANCEL_WAKE_POLL_MS: u64 = 250;
/// Go `queue.PartitionRequeueExtension` and `PartitionRequeueMaxJitter`.
const PARTITION_REQUEUE_MS: i64 = 30_000;
const PARTITION_REQUEUE_JITTER_MS: i64 = 30_000;
/// Go `backoff.BackoffTable`, in seconds.
const BACKOFF_S: [u64; 10] = [15, 30, 60, 120, 300, 600, 1200, 2400, 3600, 7200];

fn table_backoff(attempt: i64, divisor: u32, jitter_ms: u64) -> Duration {
    let step = usize::try_from(attempt)
        .unwrap_or(0)
        .min(BACKOFF_S.len() - 1);
    let table_ms = BACKOFF_S[step].saturating_mul(1_000);
    let delay_ms = table_ms.saturating_add(jitter_ms);
    let divisor = u64::from(divisor.max(1));
    Duration::from_millis(delay_ms / divisor)
}

/// Reject queue configurations that can never pass Go's `minWorkersFree`
/// partition-scan gate. Without this check, a smaller pool silently idles.
pub fn validate_worker_count(workers: usize) -> Result<(), QueueError> {
    if workers < MIN_WORKERS_FREE {
        return Err(QueueError::InsufficientWorkers {
            configured: workers,
            minimum: MIN_WORKERS_FREE,
        });
    }
    Ok(())
}

/// Go `QueueOptions`, the settings this port reads.
#[derive(Debug, Clone)]
pub struct ConsumerOptions {
    /// Items run at once. At least 5, or nothing is ever scanned.
    pub workers: usize,
    /// Partitions processed at once.
    pub partition_workers: usize,
    pub poll_tick: Duration,
    pub peek_min: i64,
    pub peek_max: i64,
    /// Higher values skew random peek sizes towards `peek_min`.
    pub peek_size_exponent: f64,
    /// Contend for the role whose holder scans partitions oldest first.
    pub sequential: bool,
    pub scavenger: bool,
    pub scan_partitions: bool,
    pub scan_accounts: bool,
    /// 0-100: how often accounts are scanned when both kinds are.
    pub account_weight: u32,
    pub lease_duration: Duration,
    pub partition_lease_duration: Duration,
    pub scavenge_interval: Duration,
    /// Divides the default TableBackoff delay, including jitter. One preserves
    /// Go's production retry timing; test fixtures use larger values to keep
    /// their bounded retry cases deterministic and short.
    pub retry_backoff_divisor: u32,
    /// A fixed retry delay (`--retry-interval`) instead of the backoff table.
    pub retry_interval: Option<Duration>,
}

/// Local clock used only while a leased item waits for its scheduled `at_ms`.
/// Queue-store lease and ownership decisions continue using their existing
/// time inputs; this seam never supplies timestamps to those operations.
pub trait LocalScheduleClock: Send + Sync + 'static {
    fn now_ms(&self) -> i64;

    fn sleep<'a>(&'a self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>;
}

struct SystemLocalScheduleClock;

impl LocalScheduleClock for SystemLocalScheduleClock {
    fn now_ms(&self) -> i64 {
        now_ms()
    }

    fn sleep<'a>(&'a self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(tokio::time::sleep(duration))
    }
}

#[cfg(test)]
mod lease_tests {
    use super::*;

    #[test]
    fn retry_backoff_divisor_scales_table_and_jitter_without_changing_default() {
        assert_eq!(table_backoff(0, 1, 0), Duration::from_secs(15));
        assert_eq!(table_backoff(0, 1, 29_999), Duration::from_millis(44_999));
        assert_eq!(table_backoff(0, 3, 29_999), Duration::from_millis(14_999));
        assert_eq!(table_backoff(99, 1, 0), Duration::from_secs(7_200));
        assert_eq!(table_backoff(0, 0, 500), Duration::from_millis(15_500));
        assert_eq!(
            table_backoff(0, 1, u64::MAX),
            Duration::from_millis(u64::MAX)
        );
    }

    #[test]
    fn worker_count_validation_rejects_the_permanently_idle_range() {
        for configured in 0..MIN_WORKERS_FREE {
            assert!(matches!(
                validate_worker_count(configured),
                Err(QueueError::InsufficientWorkers {
                    configured: actual,
                    minimum: MIN_WORKERS_FREE,
                }) if actual == configured
            ));
        }
        assert!(validate_worker_count(MIN_WORKERS_FREE).is_ok());
    }

    #[tokio::test]
    async fn run_info_read_waits_for_lease_renewal_to_publish() {
        let current_lease = Arc::new(RwLock::new(Some("old-token".to_owned())));
        let info = RunInfo {
            job_id: "job".into(),
            generation_id: 1,
            scavenge_count: 0,
            current_lease: current_lease.clone(),
            claim_feedback: None,
        };
        let mut renewal = current_lease.write().await;
        let (read_tx, mut read_rx) = tokio::sync::oneshot::channel();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let _ = started_tx.send(());
            let _ = read_tx.send(info.current_lease_id().await);
        });
        started_rx.await.unwrap();
        assert!(matches!(
            read_rx.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));

        *renewal = Some("new-token".to_owned());
        drop(renewal);
        assert_eq!(read_rx.await.unwrap().as_deref(), Some("new-token"));
    }

    #[tokio::test]
    async fn dropping_claim_feedback_guard_stops_partition_scanner() {
        let (sender, receiver) = oneshot::channel();
        let feedback = ClaimFeedback::new(sender);
        let guard = StopClaimFeedbackOnDrop(feedback);

        drop(guard);

        assert_eq!(receiver.await.unwrap(), ClaimDecision::Stop);
    }
}
impl Default for ConsumerOptions {
    fn default() -> Self {
        Self {
            workers: 100,
            partition_workers: 50,
            poll_tick: Duration::from_millis(150),
            peek_min: 300,
            peek_max: 750,
            peek_size_exponent: 7.0,
            sequential: true,
            scavenger: true,
            scan_partitions: true,
            scan_accounts: false,
            account_weight: 85,
            lease_duration: Duration::from_secs(30),
            partition_lease_duration: Duration::from_secs(4),
            scavenge_interval: Duration::from_secs(30),
            retry_backoff_divisor: 1,
            retry_interval: None,
        }
    }
}

/// Go `queue.RunInfo`, what the run function learns about the dispatch.
#[derive(Debug, Clone)]
pub struct RunInfo {
    pub job_id: String,
    pub generation_id: i64,
    /// How often the item was recovered from an expired lease.
    pub scavenge_count: i64,
    /// The lease currently held by this handler. The consumer refreshes it
    /// whenever it extends the lease, so a direct handler can fence durable
    /// writes against the exact active queue claim.
    current_lease: Arc<RwLock<Option<String>>>,
    claim_feedback: Option<ClaimFeedback>,
}
impl RunInfo {
    pub async fn current_lease_id(&self) -> Option<String> {
        self.current_lease.read().await.clone()
    }

    /// Lets the partition scanner claim another item after this callback has
    /// atomically passed admission. A capacity-limited callback sends `Stop`;
    /// if a callback returns or is cancelled without deciding, its owned guard
    /// sends `Stop` so the scanner cannot wait forever. Future items do not
    /// hold scanner feedback while sleeping; their callback and admission run
    /// only after the scheduled time.
    pub fn decide_claim(&self, decision: ClaimDecision) {
        if let Some(feedback) = &self.claim_feedback {
            feedback.send(decision);
        }
    }
}

/// Whether a failed item is retried (Go `queue.ShouldRetry`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Retry {
    /// While attempts remain.
    #[default]
    Attempts,
    /// Go `NeverRetryError`.
    Never,
    /// Go `AlwaysRetryError`: retried without using an attempt.
    Always,
}

#[derive(Debug, Clone, Default)]
pub struct RunError {
    pub retry: Retry,
    /// Go `RetryAtError`: when to retry instead of the backoff.
    pub retry_at_ms: Option<i64>,
    /// Optional work-conserving wake for a retry that is parked on external
    /// capacity. The consumer publishes it only after the retry is durably
    /// requeued, so a release cannot be consumed before queue mutation.
    pub capacity_wakeup: Option<RetryWakeup>,
    pub message: String,
}
impl RunError {
    pub fn new(retry: Retry, message: impl Into<String>) -> Self {
        Self {
            retry,
            retry_at_ms: None,
            capacity_wakeup: None,
            message: message.into(),
        }
    }
}

/// Identifies the capacity generation observed by a failed admission. The
/// service owns the interpretation of `usage`; the queue only forwards it
/// after the no-attempt retry has been stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetryWakeup {
    pub usage: String,
    pub generation: i64,
}

struct Leased {
    item: QueueItem,
    permit: LeasePermit,
    claim_decision: Option<oneshot::Sender<ClaimDecision>>,
}

enum LeasePermit {
    Worker(OwnedSemaphorePermit),
    Future(OwnedSemaphorePermit),
}

/// A callback's admission result for its queue partition. `Stop` mirrors Go's
/// processor iterator breaking after the first concurrency-limited item; the
/// next scan then observes the whole partition in queue score order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimDecision {
    Continue,
    Stop,
}

#[derive(Debug, Clone)]
struct ClaimFeedback(Arc<Mutex<Option<oneshot::Sender<ClaimDecision>>>>);

impl ClaimFeedback {
    fn new(sender: oneshot::Sender<ClaimDecision>) -> Self {
        Self(Arc::new(Mutex::new(Some(sender))))
    }

    fn send(&self, decision: ClaimDecision) {
        if let Some(sender) = self.0.lock().unwrap().take() {
            let _ = sender.send(decision);
        }
    }
}

struct StopClaimFeedbackOnDrop(ClaimFeedback);

impl Drop for StopClaimFeedbackOnDrop {
    fn drop(&mut self) {
        self.0.send(ClaimDecision::Stop);
    }
}

/// What the partition iterator does after one item.
#[derive(PartialEq)]
enum Flow {
    Continue,
    /// No free worker: leaving the rest keeps their order.
    Stop,
    /// Future work could not enter the bounded wait set. Leave it unleased,
    /// but continue so already-due siblings can be considered.
    DeferredFuture(i64),
}

struct Inner<C, F> {
    store: QueueStore<C>,
    options: ConsumerOptions,
    run: F,
    local_schedule_clock: Arc<dyn LocalScheduleClock>,
    retry_wakeup_tx: Option<mpsc::Sender<(QueueItem, RetryWakeup)>>,
    wait_for_claim_decision: bool,
    workers: Arc<Semaphore>,
    /// Future items are leased and renewed without occupying workers. Keep a
    /// separate bounded set and leave one slot of headroom for ordinary work.
    future_waiters: Arc<Semaphore>,
    partition_workers: Arc<Semaphore>,
    sequential_lease: Mutex<Option<String>>,
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_millis() as i64)
}

fn lease_active(lease: Option<&str>) -> bool {
    lease.is_some_and(|lease| crate::queue_item::ulid_ms(lease) > now_ms())
}

fn deadline_exceeded(error: &QueueError) -> bool {
    match error {
        QueueError::PeekTimeout => true,
        QueueError::Redis(error) => error.is_timeout(),
        _ => false,
    }
}

fn ticker(period: Duration) -> tokio::time::Interval {
    let mut ticker = tokio::time::interval(period);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    ticker
}

/// Runs queue items with `run` until `shutdown` resolves, then waits for the
/// items already leased. As in Go, their leases are still extended during that
/// wait, so no other consumer scavenges them. Dropping the returned future
/// abandons the running items, whose leases then expire and are scavenged.
pub async fn consume<C, F, R>(
    store: QueueStore<C>,
    options: ConsumerOptions,
    run: F,
    shutdown: impl Future<Output = ()>,
) -> Result<(), QueueError>
where
    C: ConnectionLike + Clone + Send + Sync + 'static,
    F: Fn(RunInfo, Item) -> R + Send + Sync + 'static,
    R: Future<Output = Result<(), RunError>> + Send + 'static,
{
    consume_inner(
        store,
        options,
        run,
        None,
        Arc::new(SystemLocalScheduleClock),
        false,
        shutdown,
    )
    .await
}

/// Runs queue items like [`consume`], with an injected local clock for the
/// worker's wait until an item reaches its scheduled `at_ms`. This clock does
/// not change partition scans, Redis leases, server timestamps or ownership
/// decisions; it only controls local sleeping before the callback starts.
pub async fn consume_with_local_schedule_clock<C, F, R>(
    store: QueueStore<C>,
    options: ConsumerOptions,
    run: F,
    clock: Arc<dyn LocalScheduleClock>,
    shutdown: impl Future<Output = ()>,
) -> Result<(), QueueError>
where
    C: ConnectionLike + Clone + Send + Sync + 'static,
    F: Fn(RunInfo, Item) -> R + Send + Sync + 'static,
    R: Future<Output = Result<(), RunError>> + Send + 'static,
{
    consume_inner(store, options, run, None, clock, false, shutdown).await
}

/// Runs queue items like [`consume`], and reports capacity-limited retry items
/// after their retry record has been stored. Ordinary retries are not sent.
pub async fn consume_with_retry_wakeup<C, F, R>(
    store: QueueStore<C>,
    options: ConsumerOptions,
    run: F,
    retry_wakeup_tx: mpsc::Sender<(QueueItem, RetryWakeup)>,
    shutdown: impl Future<Output = ()>,
) -> Result<(), QueueError>
where
    C: ConnectionLike + Clone + Send + Sync + 'static,
    F: Fn(RunInfo, Item) -> R + Send + Sync + 'static,
    R: Future<Output = Result<(), RunError>> + Send + 'static,
{
    consume_with_retry_wakeup_and_local_schedule_clock(
        store,
        options,
        run,
        retry_wakeup_tx,
        Arc::new(SystemLocalScheduleClock),
        shutdown,
    )
    .await
}

/// Runs queue items like [`consume_with_retry_wakeup`], with an injected local
/// clock for waiting until an item's scheduled `at_ms`. The clock affects only
/// that local wait; Redis lease and ownership decisions retain their existing
/// time inputs.
pub async fn consume_with_retry_wakeup_and_local_schedule_clock<C, F, R>(
    store: QueueStore<C>,
    options: ConsumerOptions,
    run: F,
    retry_wakeup_tx: mpsc::Sender<(QueueItem, RetryWakeup)>,
    clock: Arc<dyn LocalScheduleClock>,
    shutdown: impl Future<Output = ()>,
) -> Result<(), QueueError>
where
    C: ConnectionLike + Clone + Send + Sync + 'static,
    F: Fn(RunInfo, Item) -> R + Send + Sync + 'static,
    R: Future<Output = Result<(), RunError>> + Send + 'static,
{
    consume_inner(
        store,
        options,
        run,
        Some(retry_wakeup_tx),
        clock,
        false,
        shutdown,
    )
    .await
}

/// Runs queue items like [`consume_with_retry_wakeup`], but waits for each
/// item's callback to report its atomic admission decision before claiming the
/// next item in that partition. Direct workers use this to stop at a capacity
/// limit without leasing later items out of priority order.
pub async fn consume_with_retry_wakeup_and_claim_feedback<C, F, R>(
    store: QueueStore<C>,
    options: ConsumerOptions,
    run: F,
    retry_wakeup_tx: mpsc::Sender<(QueueItem, RetryWakeup)>,
    shutdown: impl Future<Output = ()>,
) -> Result<(), QueueError>
where
    C: ConnectionLike + Clone + Send + Sync + 'static,
    F: Fn(RunInfo, Item) -> R + Send + Sync + 'static,
    R: Future<Output = Result<(), RunError>> + Send + 'static,
{
    consume_with_retry_wakeup_and_claim_feedback_and_local_schedule_clock(
        store,
        options,
        run,
        retry_wakeup_tx,
        Arc::new(SystemLocalScheduleClock),
        shutdown,
    )
    .await
}

/// Claim-feedback variant of [`consume_with_retry_wakeup_and_local_schedule_clock`].
/// This keeps direct admission decisions intact while allowing a deterministic
/// local schedule clock to exercise future-item ordering.
pub async fn consume_with_retry_wakeup_and_claim_feedback_and_local_schedule_clock<C, F, R>(
    store: QueueStore<C>,
    options: ConsumerOptions,
    run: F,
    retry_wakeup_tx: mpsc::Sender<(QueueItem, RetryWakeup)>,
    clock: Arc<dyn LocalScheduleClock>,
    shutdown: impl Future<Output = ()>,
) -> Result<(), QueueError>
where
    C: ConnectionLike + Clone + Send + Sync + 'static,
    F: Fn(RunInfo, Item) -> R + Send + Sync + 'static,
    R: Future<Output = Result<(), RunError>> + Send + 'static,
{
    consume_inner(
        store,
        options,
        run,
        Some(retry_wakeup_tx),
        clock,
        true,
        shutdown,
    )
    .await
}

async fn consume_inner<C, F, R>(
    store: QueueStore<C>,
    options: ConsumerOptions,
    run: F,
    retry_wakeup_tx: Option<mpsc::Sender<(QueueItem, RetryWakeup)>>,
    local_schedule_clock: Arc<dyn LocalScheduleClock>,
    wait_for_claim_decision: bool,
    shutdown: impl Future<Output = ()>,
) -> Result<(), QueueError>
where
    C: ConnectionLike + Clone + Send + Sync + 'static,
    F: Fn(RunInfo, Item) -> R + Send + Sync + 'static,
    R: Future<Output = Result<(), RunError>> + Send + 'static,
{
    validate_worker_count(options.workers)?;
    let workers = options.workers.max(1);
    let inner = Arc::new(Inner {
        workers: Arc::new(Semaphore::new(workers)),
        future_waiters: Arc::new(Semaphore::new(workers.saturating_sub(1))),
        partition_workers: Arc::new(Semaphore::new(options.partition_workers.max(1))),
        sequential_lease: Mutex::new(None),
        retry_wakeup_tx,
        wait_for_claim_decision,
        store,
        options,
        run,
        local_schedule_clock,
    });
    let (dispatch, mut leased) = mpsc::channel(workers);
    let (stop, stopped) = watch::channel(false);
    let mut jobs = JoinSet::new();
    let scanner = inner.clone().scan_loop(dispatch, stopped);
    let sequential = inner.sequential_role();
    let scavenger = inner.scavenger_role();
    tokio::pin!(shutdown, scanner, sequential, scavenger);
    let mut stopping = false;
    let outcome = loop {
        tokio::select! {
            () = &mut shutdown, if !stopping => {
                stopping = true;
                let _ = stop.send(true);
            }
            // As Go, a failed scan still lets the running items finish.
            result = &mut scanner => break result,
            result = &mut sequential, if !stopping => result?,
            result = &mut scavenger, if !stopping => result?,
            Some(job) = leased.recv() => {
                jobs.spawn(inner.clone().process(job));
            }
            Some(_) = jobs.join_next() => {}
        }
    };
    while let Some(job) = leased.recv().await {
        jobs.spawn(inner.clone().process(job));
    }
    while jobs.join_next().await.is_some() {}
    outcome
}

impl<C, F, R> Inner<C, F>
where
    C: ConnectionLike + Clone + Send + Sync + 'static,
    F: Fn(RunInfo, Item) -> R + Send + Sync + 'static,
    R: Future<Output = Result<(), RunError>> + Send + 'static,
{
    /// Holds the sequential role while no other consumer does. Never returns
    /// unless the first claim fails.
    async fn sequential_role(&self) -> Result<(), QueueError> {
        if !self.options.sequential {
            return std::future::pending().await;
        }
        let mut renew = ticker(ROLE_LEASE / 3);
        let mut first = true;
        loop {
            renew.tick().await;
            let held = self.sequential_lease.lock().unwrap().clone();
            let held = self.claim("sequential", held, first).await?;
            *self.sequential_lease.lock().unwrap() = held;
            first = false;
        }
    }

    async fn scavenger_role(&self) -> Result<(), QueueError> {
        if !self.options.scavenger {
            return std::future::pending().await;
        }
        let mut lease = self.claim("scavenger", None, true).await?;
        let mut renew = ticker(ROLE_LEASE / 3);
        let mut scan = ticker(self.options.scavenge_interval);
        renew.tick().await;
        scan.tick().await;
        loop {
            tokio::select! {
                _ = renew.tick() => lease = self.claim("scavenger", lease, false).await?,
                _ = scan.tick() => {
                    if !lease_active(lease.as_deref()) {
                        continue;
                    }
                    match self.store.scavenge(SCAVENGE_PEEK_SIZE, now_ms()).await {
                        Ok(0) => {}
                        Ok(count) => eprintln!("queue: scavenged {count} lost jobs"),
                        Err(error) => eprintln!("queue: scavenge failed: {error}"),
                    }
                }
            }
        }
    }

    /// Claims or renews a role. Another holder gives `None`; a store failure
    /// keeps the current lease, except on the first claim, where it is fatal.
    async fn claim(
        &self,
        role: &str,
        held: Option<String>,
        first: bool,
    ) -> Result<Option<String>, QueueError> {
        match self
            .store
            .role_lease(role, ROLE_LEASE, held.as_deref(), now_ms())
            .await
        {
            Ok(lease) => Ok(Some(lease)),
            Err(QueueError::RoleAlreadyLeased) => Ok(None),
            Err(error) if first => Err(error),
            Err(error) => {
                eprintln!("queue: could not renew the {role} role: {error}");
                Ok(held)
            }
        }
    }

    /// Go `executionScan`.
    async fn scan_loop(
        self: Arc<Self>,
        dispatch: mpsc::Sender<Leased>,
        mut stopped: watch::Receiver<bool>,
    ) -> Result<(), QueueError> {
        let mut tick = ticker(self.options.poll_tick);
        let mut backoff = Duration::from_millis(250);
        loop {
            tokio::select! {
                biased;
                _ = stopped.wait_for(|stopped| *stopped) => return Ok(()),
                _ = tick.tick() => {}
            }
            // Leave partitions to other consumers when nearly out of workers.
            if self.workers.available_permits() < MIN_WORKERS_FREE
                || self.partition_workers.available_permits() == 0
            {
                continue;
            }
            match self.scan(&dispatch).await {
                Ok(()) => backoff = Duration::from_millis(250),
                // Go backs off on `context.DeadlineExceeded` and carries on.
                Err(error) if deadline_exceeded(&error) => {
                    eprintln!("queue: deadline exceeded scanning partitions: {error}");
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(5));
                }
                Err(error) => return Err(error),
            }
        }
    }

    async fn scan(self: &Arc<Self>, dispatch: &mpsc::Sender<Leased>) -> Result<(), QueueError> {
        let options = &self.options;
        if !options.scan_partitions && !options.scan_accounts {
            return Ok(());
        }
        let sequential = lease_active(self.sequential_lease.lock().unwrap().as_deref());
        let until = now_ms() + PARTITION_LOOKAHEAD_MS;
        let by_account = options.scan_accounts
            && (!options.scan_partitions
                || rand::rng().random_range(0..=100) <= options.account_weight);
        if !by_account {
            let partitions = self
                .store
                .partition_peek(sequential, until, PARTITION_PEEK_MAX)
                .await?;
            return self.process_partitions(partitions, dispatch).await;
        }
        let accounts = self
            .store
            .account_peek(sequential, until, ACCOUNT_PEEK_MAX)
            .await?;
        if accounts.is_empty() {
            return Ok(());
        }
        // Accounts share the partition budget equally.
        let limit = (PARTITION_PEEK_MAX / accounts.len() as i64).max(1);
        let mut scans = JoinSet::new();
        for account in accounts {
            let (inner, dispatch) = (self.clone(), dispatch.clone());
            scans.spawn(async move {
                let result = match inner
                    .store
                    .peek_account_partitions(&account, sequential, until, limit)
                    .await
                {
                    Ok(partitions) => inner.process_partitions(partitions, &dispatch).await,
                    Err(error) => Err(error),
                };
                if let Err(error) = result {
                    eprintln!("queue: error processing account {account}: {error}");
                }
            });
        }
        while scans.join_next().await.is_some() {}
        Ok(())
    }

    /// Go `processScannedPartitions`: partitions are processed concurrently.
    async fn process_partitions(
        self: &Arc<Self>,
        partitions: Vec<QueuePartition>,
        dispatch: &mpsc::Sender<Leased>,
    ) -> Result<(), QueueError> {
        let mut tasks = JoinSet::new();
        for partition in partitions {
            if self.workers.available_permits() == 0 {
                break;
            }
            let Ok(permit) = self.partition_workers.clone().try_acquire_owned() else {
                break;
            };
            let (inner, dispatch) = (self.clone(), dispatch.clone());
            tasks.spawn(async move {
                let _permit = permit;
                inner.process_partition(partition, &dispatch).await
            });
        }
        let mut failure = Ok(());
        while let Some(result) = tasks.join_next().await {
            let result = result
                .unwrap_or_else(|error| Err(QueueError::Invalid(format!("partition: {error}"))));
            match result {
                Ok(())
                | Err(
                    QueueError::PartitionNotFound
                    | QueueError::PartitionGarbageCollected
                    | QueueError::PartitionAlreadyLeased,
                ) => {}
                Err(error) => failure = Err(error),
            }
        }
        failure
    }

    /// Go `ProcessPartition`.
    async fn process_partition(
        self: &Arc<Self>,
        mut partition: QueuePartition,
        dispatch: &mpsc::Sender<Leased>,
    ) -> Result<(), QueueError> {
        let lease_for = self.options.partition_lease_duration;
        self.store
            .partition_lease(&mut partition, lease_for, now_ms())
            .await?;

        // Look up to two seconds ahead; the worker waits for the item's time.
        let now = now_ms();
        let until = now - now.rem_euclid(1_000) + PARTITION_LOOKAHEAD_MS;
        let (min, max) = (self.options.peek_min, self.options.peek_max);
        let skew = rand::rng()
            .random::<f64>()
            .powf(self.options.peek_size_exponent);
        let size = (min as f64 + (max - min) as f64 * skew) as i64;
        // A peek may not outlast the partition lease.
        let items = tokio::time::timeout(
            lease_for,
            self.store.peek(&partition, until, size, false, now),
        )
        .await
        .map_err(|_| QueueError::PeekTimeout)??;

        // Batch and cron queues give up FIFO order for throughput.
        let queue = partition.queue();
        let mut deferred_future_at = None;
        if queue.starts_with("schedule-batch") || queue.starts_with("cron") {
            let mut leases = JoinSet::new();
            for item in items {
                let (inner, dispatch) = (self.clone(), dispatch.clone());
                leases.spawn(async move {
                    inner
                        .lease_item(item, &dispatch, inner.wait_for_claim_decision)
                        .await
                });
            }
            while let Some(result) = leases.join_next().await {
                match result.map_err(|error| QueueError::Invalid(format!("leasing: {error}")))?? {
                    Flow::DeferredFuture(at_ms) => {
                        deferred_future_at = Some(
                            deferred_future_at.map_or(at_ms, |current: i64| current.min(at_ms)),
                        );
                    }
                    Flow::Continue | Flow::Stop => {}
                }
            }
        } else {
            for item in items {
                match self
                    .lease_item(item, dispatch, self.wait_for_claim_decision)
                    .await?
                {
                    Flow::Continue => {}
                    Flow::DeferredFuture(at_ms) => {
                        deferred_future_at = Some(
                            deferred_future_at.map_or(at_ms, |current: i64| current.min(at_ms)),
                        );
                    }
                    Flow::Stop => break,
                }
            }
        }

        // Release the partition for its next unleased item, or later.
        let jitter = rand::rng().random_range(1..=PARTITION_REQUEUE_JITTER_MS);
        let normal_requeue_at = now_ms() + PARTITION_REQUEUE_MS + jitter;
        let requeue_at = deferred_future_at.map_or(normal_requeue_at, |future_at| {
            normal_requeue_at.min(future_at)
        });
        self.store
            .partition_requeue(&partition, requeue_at, false)
            .await
    }

    /// Go `LeaseItem`: takes a worker, then the item's lease, then hands over.
    async fn lease_item(
        &self,
        mut item: QueueItem,
        dispatch: &mpsc::Sender<Leased>,
        wait_for_claim_decision: bool,
    ) -> Result<Flow, QueueError> {
        let now = now_ms();
        if item.is_leased(now) {
            return Ok(Flow::Continue);
        }
        let future = item.at_ms > now;
        let permit = if future {
            match self.future_waiters.clone().try_acquire_owned() {
                Ok(permit) => LeasePermit::Future(permit),
                Err(_) => return Ok(Flow::DeferredFuture(item.at_ms)),
            }
        } else {
            let Ok(permit) = self.workers.clone().try_acquire_owned() else {
                return Ok(Flow::Stop);
            };
            LeasePermit::Worker(permit)
        };
        match self
            .store
            .lease(&item, self.options.lease_duration, now)
            .await
        {
            Ok(lease) => item.lease_id = Some(lease),
            // Gone, or another consumer has it.
            Err(QueueError::ItemNotFound | QueueError::AlreadyLeased) => return Ok(Flow::Continue),
            Err(error) => return Err(error),
        }
        // A future item has not reached direct admission yet. Do not hold this
        // partition's scanner feedback while it waits for its due time.
        let (claim_decision, decision) = if wait_for_claim_decision && !future {
            let (sender, receiver) = oneshot::channel();
            (Some(sender), Some(receiver))
        } else {
            (None, None)
        };
        if dispatch
            .send(Leased {
                item,
                permit,
                claim_decision,
            })
            .await
            .is_err()
        {
            return Ok(Flow::Stop);
        }
        let Some(decision) = decision else {
            return Ok(Flow::Continue);
        };
        Ok(match decision.await.unwrap_or(ClaimDecision::Stop) {
            ClaimDecision::Continue => Flow::Continue,
            ClaimDecision::Stop => Flow::Stop,
        })
    }

    /// Go `ProcessItem`.
    async fn process(self: Arc<Self>, job: Leased) {
        let Leased {
            mut item,
            permit,
            claim_decision,
        } = job;
        let (worker_permit, future_permit) = match permit {
            LeasePermit::Worker(permit) => (Some(permit), None),
            LeasePermit::Future(permit) => (None, Some(permit)),
        };
        let _future_permit = future_permit;
        let current_lease = Arc::new(RwLock::new(item.lease_id.clone()));
        let claim_feedback = claim_decision.map(ClaimFeedback::new);
        let _stop_claim_feedback = claim_feedback.clone().map(StopClaimFeedbackOnDrop);
        let info = RunInfo {
            job_id: item.id.clone(),
            generation_id: item.generation_id,
            scavenge_count: item.scavenge_count,
            current_lease: current_lease.clone(),
            claim_feedback,
        };
        let mut running = JoinSet::new();
        let (inner, data, at_ms) = (self.clone(), item.data.clone(), item.at_ms);
        running.spawn(async move {
            let mut worker_permit = worker_permit;
            // Future items are the only jobs that can be held here. Check the
            // durable run marker throughout the bounded wait so a cancellation
            // arriving after the first read cannot leave this lease asleep to
            // its original deadline. Future work holds only its bounded
            // future-wait token until it reaches `at_ms`, then competes for a
            // normal worker permit before callback/admission.
            loop {
                let early =
                    u64::try_from(at_ms.saturating_sub(inner.local_schedule_clock.now_ms()))
                        .unwrap_or(0);
                if early == 0 {
                    if worker_permit.is_none() {
                        worker_permit =
                            Some(inner.workers.clone().acquire_owned().await.map_err(|_| {
                                RunError::new(Retry::Always, "worker pool is closed")
                            })?);
                    }
                    break;
                }
                match inner
                    .store
                    .cancel_wake_requested(&data.identifier.run_id)
                    .await
                {
                    Ok(true) => {
                        if worker_permit.is_none() {
                            worker_permit =
                                Some(inner.workers.clone().acquire_owned().await.map_err(
                                    |_| RunError::new(Retry::Always, "worker pool is closed"),
                                )?);
                        }
                        break;
                    }
                    Ok(false) => {
                        inner
                            .local_schedule_clock
                            .sleep(Duration::from_millis(early.min(CANCEL_WAKE_POLL_MS)))
                            .await;
                    }
                    Err(error) => {
                        return Err(RunError::new(
                            Retry::Always,
                            format!("native cancellation wake check failed: {error}"),
                        ));
                    }
                }
            }
            let _worker_permit = worker_permit;
            (inner.run)(info, data).await
        });
        let every = self.options.lease_duration / 2;
        let mut extend = tokio::time::interval_at(Instant::now() + every, every);
        let result = loop {
            tokio::select! {
                Some(joined) = running.join_next() => {
                    break joined.unwrap_or_else(|error| {
                        Err(RunError::new(Retry::Always, format!("job panicked: {error}")))
                    });
                }
                _ = extend.tick() => {
                    let Some(lease) = item.lease_id.as_deref() else {
                        continue;
                    };
                    // The run callback verifies its lease concurrently in
                    // another task. Keep that read behind this write lock
                    // until Valkey has returned and the refreshed token is
                    // published, so it cannot mistake a successful renewal
                    // for lease loss.
                    let mut current_lease = current_lease.write().await;
                    let extended = self
                        .store
                        .extend_lease(&item, lease, self.options.lease_duration, now_ms())
                        .await;
                    match extended {
                        Ok(lease) => {
                            item.lease_id = Some(lease.clone());
                            *current_lease = Some(lease);
                        }
                        // Without the lease the job must stop.
                        Err(error) => {
                            *current_lease = None;
                            drop(current_lease);
                            running.shutdown().await;
                            break Err(RunError::new(
                                Retry::Attempts,
                                format!("error extending lease: {error}"),
                            ));
                        }
                    }
                }
            }
        };
        self.settle(item, result).await;
    }

    /// Requeues a retryable failure and dequeues everything else. An item that
    /// is gone was dequeued or cancelled meanwhile, which is fine.
    async fn settle(&self, mut item: QueueItem, result: Result<(), RunError>) {
        let id = item.id.clone();
        let max = item.data.max_attempts.unwrap_or(DEFAULT_MAX_ATTEMPTS);
        let retry = result.err().filter(|error| match error.retry {
            Retry::Always => true,
            Retry::Never => false,
            Retry::Attempts => item.data.attempt + 1 < max,
        });
        let outcome = match retry {
            Some(error) => {
                let capacity_wakeup = error.capacity_wakeup.clone();
                let now = now_ms();
                let at = error
                    .retry_at_ms
                    .unwrap_or_else(|| now + self.backoff(item.data.attempt).as_millis() as i64);
                if error.retry != Retry::Always {
                    item.data.attempt += 1;
                }
                match self.store.requeue(item, at, now).await {
                    Ok(requeued) => {
                        if let (Some(wakeup), Some(sender)) =
                            (capacity_wakeup, self.retry_wakeup_tx.as_ref())
                        {
                            let _ = sender.send((requeued, wakeup)).await;
                        }
                        Ok(())
                    }
                    Err(error) => Err(error),
                }
            }
            None => self.store.dequeue(&item).await,
        };
        match outcome {
            Ok(()) | Err(QueueError::ItemNotFound) => {}
            // The lease expires and the scavenger recovers the item.
            Err(error) => eprintln!("queue: could not settle item {id}: {error}"),
        }
    }

    /// Go `TableBackoff`, or the linear backoff of `--retry-interval`.
    fn backoff(&self, attempt: i64) -> Duration {
        self.options.retry_interval.unwrap_or_else(|| {
            table_backoff(
                attempt,
                self.options.retry_backoff_divisor,
                rand::rng().random_range(0..30_000),
            )
        })
    }
}
