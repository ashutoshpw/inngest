//! Queue consumers over real Valkey: exclusive execution, lease renewal and
//! recovery, retries, shutdown and fairness between partitions.
use native_step_state::queue_consumer::{ConsumerOptions, Retry, RunError, RunInfo, consume};
use native_step_state::queue_item::Item;
use native_step_state::queue_store::{QueueKeys, QueueStore};
use native_step_state::run_state::Identifier;
use redis::aio::{ConnectionLike, MultiplexedConnection};
use redis::{Cmd, Pipeline, RedisFuture, Value};
use std::{
    collections::BTreeMap,
    future::Future,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{sync::oneshot, task::JoinHandle};
use ulid::Ulid;

mod common;
use common::valkey;

type Store = QueueStore<MultiplexedConnection>;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

fn function(index: u8) -> String {
    format!("{index}{index}222222-2222-4222-8222-222222222222")
}

/// Enqueues a step whose run function sees `name` as its group.
async fn enqueue(store: &Store, function_id: &str, name: &str, max_attempts: Option<i64>) {
    let item = Item {
        job_id: Some(name.into()),
        group_id: name.into(),
        kind: "edge".into(),
        max_attempts,
        identifier: Identifier {
            run_id: Ulid::new().to_string(),
            function_id: function_id.into(),
            account_id: "33333333-3333-4333-8333-333333333333".into(),
            ..Identifier::default()
        },
        ..Item::default()
    };
    store.enqueue(item, now_ms(), now_ms(), None).await.unwrap();
}

fn options() -> ConsumerOptions {
    ConsumerOptions {
        poll_tick: Duration::from_millis(10),
        sequential: false,
        scavenger: false,
        retry_interval: Some(Duration::from_millis(20)),
        ..ConsumerOptions::default()
    }
}

struct Consumer {
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}
impl Consumer {
    fn start<C, F, R>(store: &QueueStore<C>, options: ConsumerOptions, run: F) -> Self
    where
        C: ConnectionLike + Clone + Send + Sync + 'static,
        F: Fn(RunInfo, Item) -> R + Send + Sync + 'static,
        R: Future<Output = Result<(), RunError>> + Send + 'static,
    {
        let (stop, stopped) = oneshot::channel();
        let store = store.clone();
        let task = tokio::spawn(async move {
            consume(store, options, run, async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
        });
        Self { stop, task }
    }

    async fn stop(self) {
        let _ = self.stop.send(());
        tokio::time::timeout(Duration::from_secs(5), self.task)
            .await
            .expect("consumer did not stop")
            .unwrap();
    }
}

/// Which consumer ran which item, in order.
type Log = Arc<Mutex<Vec<(&'static str, String, RunInfo)>>>;

fn recorder(
    log: &Log,
    consumer: &'static str,
    takes: Duration,
) -> impl Fn(RunInfo, Item) -> std::pin::Pin<Box<dyn Future<Output = Result<(), RunError>> + Send>>
+ Send
+ Sync
+ 'static {
    let log = log.clone();
    move |info, item| {
        let log = log.clone();
        Box::pin(async move {
            log.lock()
                .unwrap()
                .push((consumer, item.group_id.clone(), info));
            tokio::time::sleep(takes).await;
            Ok(())
        })
    }
}

async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let start = std::time::Instant::now();
    while !done() {
        assert!(
            start.elapsed() < Duration::from_secs(20),
            "timed out: {what}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn queued(store_connection: &mut MultiplexedConnection) -> usize {
    redis::cmd("HLEN")
        .arg("{queue}:queue:item")
        .query_async(store_connection)
        .await
        .unwrap()
}

async fn drained(connection: &mut MultiplexedConnection) {
    let start = std::time::Instant::now();
    while queued(connection).await > 0 {
        assert!(start.elapsed() < Duration::from_secs(20), "not drained");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn two_consumers_never_run_one_item() {
    let mut valkey = valkey().await;
    let store = QueueStore::new(valkey.connection.clone(), QueueKeys::default());
    for f in 1..=6 {
        for n in 0..50 {
            enqueue(&store, &function(f), &format!("{f}-{n}"), None).await;
        }
    }
    let log = Log::default();
    let slow = Duration::from_millis(5);
    let small = ConsumerOptions {
        workers: 10,
        sequential: true,
        ..options()
    };
    let one = Consumer::start(&store, small.clone(), recorder(&log, "one", slow));
    // The other finds work through the account index.
    let by_account = ConsumerOptions {
        scan_accounts: true,
        scan_partitions: false,
        ..small
    };
    let two = Consumer::start(&store, by_account, recorder(&log, "two", slow));
    drained(&mut valkey.connection).await;
    one.stop().await;
    two.stop().await;

    let log = log.lock().unwrap();
    let mut runs: BTreeMap<&str, usize> = BTreeMap::new();
    for (_, name, _) in log.iter() {
        *runs.entry(name).or_default() += 1;
    }
    assert_eq!(runs.len(), 300);
    assert!(runs.values().all(|&count| count == 1), "{runs:?}");
    for consumer in ["one", "two"] {
        assert!(log.iter().any(|(who, ..)| *who == consumer), "{consumer}");
    }
}

#[tokio::test]
async fn an_expired_lease_is_scavenged_and_run_again() {
    let mut valkey = valkey().await;
    let store = QueueStore::new(valkey.connection.clone(), QueueKeys::default());
    enqueue(&store, &function(1), "lost", None).await;

    let log = Log::default();
    let short = ConsumerOptions {
        lease_duration: Duration::from_millis(500),
        ..options()
    };
    let dying = Consumer::start(
        &store,
        short.clone(),
        recorder(&log, "dying", Duration::from_secs(600)),
    );
    until("the item starts", || log.lock().unwrap().len() == 1).await;
    // A killed process: nothing is dequeued and the lease stops being extended.
    dying.task.abort();
    let _ = dying.task.await;

    let healthy = Consumer::start(
        &store,
        ConsumerOptions {
            scavenger: true,
            scavenge_interval: Duration::from_millis(100),
            ..short
        },
        recorder(&log, "healthy", Duration::ZERO),
    );
    drained(&mut valkey.connection).await;
    healthy.stop().await;

    let log = log.lock().unwrap();
    let runs: Vec<_> = log
        .iter()
        .map(|(who, _, info)| (*who, info.scavenge_count, info.generation_id))
        .collect();
    assert_eq!(runs, [("dying", 0, 1), ("healthy", 1, 2)]);
}

#[tokio::test]
async fn a_long_job_keeps_its_lease() {
    let mut valkey = valkey().await;
    let store = QueueStore::new(valkey.connection.clone(), QueueKeys::default());
    enqueue(&store, &function(1), "long", None).await;

    let log = Log::default();
    let options = ConsumerOptions {
        lease_duration: Duration::from_millis(1_000),
        scavenger: true,
        scavenge_interval: Duration::from_millis(50),
        ..options()
    };
    let takes = Duration::from_millis(2_500);
    let one = Consumer::start(&store, options.clone(), recorder(&log, "one", takes));
    let two = Consumer::start(&store, options, recorder(&log, "two", takes));
    drained(&mut valkey.connection).await;
    one.stop().await;
    two.stop().await;
    assert_eq!(log.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn failures_are_retried_as_the_error_says() {
    let mut valkey = valkey().await;
    let store = QueueStore::new(valkey.connection.clone(), QueueKeys::default());
    for name in ["attempts", "never", "always", "panics"] {
        enqueue(&store, &function(1), name, Some(3)).await;
    }
    let attempts: Arc<Mutex<BTreeMap<String, Vec<i64>>>> = Arc::default();
    let seen = attempts.clone();
    let consumer = Consumer::start(&store, options(), move |_, item: Item| {
        let seen = seen.clone();
        async move {
            let name = item.group_id.as_str();
            let calls = {
                let mut seen = seen.lock().unwrap();
                let calls = seen.entry(name.into()).or_default();
                calls.push(item.attempt);
                calls.len()
            };
            match name {
                "never" => Err(RunError::new(Retry::Never, "no")),
                // Beyond the attempt limit, without using an attempt.
                "always" if calls < 5 => Err(RunError::new(Retry::Always, "again")),
                "panics" if calls < 2 => panic!("expected by this test"),
                "attempts" => Err(RunError::new(Retry::Attempts, "failed")),
                _ => Ok(()),
            }
        }
    });
    drained(&mut valkey.connection).await;
    consumer.stop().await;
    let expected: BTreeMap<String, Vec<i64>> = [
        ("always", vec![0, 0, 0, 0, 0]),
        ("attempts", vec![0, 1, 2]),
        ("never", vec![0]),
        ("panics", vec![0, 0]),
    ]
    .map(|(name, calls)| (name.to_owned(), calls))
    .into();
    assert_eq!(*attempts.lock().unwrap(), expected);
}

#[tokio::test]
async fn shutdown_waits_for_running_items() {
    let mut valkey = valkey().await;
    let store = QueueStore::new(valkey.connection.clone(), QueueKeys::default());
    enqueue(&store, &function(1), "running", None).await;
    let log = Log::default();
    let consumer = Consumer::start(
        &store,
        options(),
        recorder(&log, "one", Duration::from_millis(300)),
    );
    until("the item starts", || !log.lock().unwrap().is_empty()).await;
    consumer.stop().await;
    assert_eq!(queued(&mut valkey.connection).await, 0);
}

#[tokio::test]
async fn a_job_outliving_its_lease_during_shutdown_keeps_it() {
    let mut valkey = valkey().await;
    let store = QueueStore::new(valkey.connection.clone(), QueueKeys::default());
    enqueue(&store, &function(1), "draining", None).await;

    let log = Log::default();
    let short = ConsumerOptions {
        lease_duration: Duration::from_millis(1_000),
        ..options()
    };
    let takes = Duration::from_millis(2_500);
    let one = Consumer::start(&store, short.clone(), recorder(&log, "one", takes));
    until("the item starts", || log.lock().unwrap().len() == 1).await;
    let two = Consumer::start(
        &store,
        ConsumerOptions {
            scavenger: true,
            scavenge_interval: Duration::from_millis(50),
            ..short
        },
        recorder(&log, "two", takes),
    );
    one.stop().await;
    drained(&mut valkey.connection).await;
    two.stop().await;
    let runs: Vec<_> = log.lock().unwrap().iter().map(|(who, ..)| *who).collect();
    assert_eq!(runs, ["one"]);
}

/// Holds back the first command naming `key` for `delay`.
#[derive(Clone)]
struct SlowOnce {
    inner: MultiplexedConnection,
    key: &'static str,
    delay: Duration,
    slowed: Arc<AtomicBool>,
}
impl ConnectionLike for SlowOnce {
    fn req_packed_command<'a>(&'a mut self, cmd: &'a Cmd) -> RedisFuture<'a, Value> {
        Box::pin(async move {
            let named = cmd
                .get_packed_command()
                .windows(self.key.len())
                .any(|part| part == self.key.as_bytes());
            if named && !self.slowed.swap(true, Ordering::SeqCst) {
                tokio::time::sleep(self.delay).await;
            }
            self.inner.req_packed_command(cmd).await
        })
    }

    fn req_packed_commands<'a>(
        &'a mut self,
        cmd: &'a Pipeline,
        offset: usize,
        count: usize,
    ) -> RedisFuture<'a, Vec<Value>> {
        self.inner.req_packed_commands(cmd, offset, count)
    }

    fn get_db(&self) -> i64 {
        self.inner.get_db()
    }
}

#[tokio::test]
async fn a_peek_outlasting_the_partition_lease_does_not_stop_the_consumer() {
    let mut valkey = valkey().await;
    let store = QueueStore::new(valkey.connection.clone(), QueueKeys::default());
    enqueue(&store, &function(1), "slow-peek", None).await;

    let slowed = Arc::new(AtomicBool::new(false));
    // The consumer's first use of the ready queue is its peek.
    let slow = QueueStore::new(
        SlowOnce {
            inner: valkey.connection.clone(),
            key: "{queue}:queue:sorted:",
            delay: Duration::from_millis(600),
            slowed: slowed.clone(),
        },
        QueueKeys::default(),
    );
    let log = Log::default();
    let consumer = Consumer::start(
        &slow,
        ConsumerOptions {
            partition_lease_duration: Duration::from_millis(200),
            ..options()
        },
        recorder(&log, "one", Duration::ZERO),
    );
    drained(&mut valkey.connection).await;
    consumer.stop().await;
    assert!(slowed.load(Ordering::SeqCst));
    assert_eq!(log.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn a_busy_partition_does_not_starve_another() {
    let mut valkey = valkey().await;
    let store = QueueStore::new(valkey.connection.clone(), QueueKeys::default());
    // The large backlog is older than everything in the small one.
    for n in 0..200 {
        enqueue(&store, &function(1), &format!("big-{n}"), None).await;
    }
    for n in 0..10 {
        enqueue(&store, &function(2), &format!("small-{n}"), None).await;
    }
    let log = Log::default();
    let consumer = Consumer::start(
        &store,
        ConsumerOptions {
            workers: 10,
            ..options()
        },
        recorder(&log, "one", Duration::from_millis(20)),
    );
    drained(&mut valkey.connection).await;
    consumer.stop().await;

    let log = log.lock().unwrap();
    let last_small = log
        .iter()
        .rposition(|(_, name, _)| name.starts_with("small-"))
        .unwrap();
    // Both partitions share the workers, so the small one is done long before
    // the big one's 200 items.
    assert!(
        last_small < 100,
        "small finished at {last_small} of {}",
        log.len()
    );
}
