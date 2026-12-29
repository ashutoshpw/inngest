//! Queue consumers over real Valkey: exclusive execution, lease renewal and
//! recovery, retries, shutdown and fairness between partitions.
use native_step_state::queue_consumer::{
    ClaimDecision, ConsumerOptions, LocalScheduleClock, Retry, RetryWakeup, RunError, RunInfo,
    consume, consume_with_retry_wakeup_and_claim_feedback,
    consume_with_retry_wakeup_and_claim_feedback_and_local_schedule_clock,
    consume_with_retry_wakeup_and_local_schedule_clock,
};
use native_step_state::queue_item::{Item, QueueItem};
use native_step_state::queue_store::{QueueKeys, QueueStore};
use native_step_state::run_state::Identifier;
use redis::aio::{ConnectionLike, MultiplexedConnection};
use redis::{Cmd, Pipeline, RedisFuture, Value};
use std::{
    collections::BTreeMap,
    future::Future,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering},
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

async fn wait_until(predicate: impl Fn() -> bool, message: &str) {
    tokio::time::timeout(Duration::from_secs(2), async {
        while !predicate() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect(message);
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

    fn start_with_clock<C, F, R>(
        store: &QueueStore<C>,
        options: ConsumerOptions,
        clock: Arc<dyn LocalScheduleClock>,
        retry_wakeup_tx: tokio::sync::mpsc::Sender<(QueueItem, RetryWakeup)>,
        run: F,
    ) -> Self
    where
        C: ConnectionLike + Clone + Send + Sync + 'static,
        F: Fn(RunInfo, Item) -> R + Send + Sync + 'static,
        R: Future<Output = Result<(), RunError>> + Send + 'static,
    {
        let (stop, stopped) = oneshot::channel();
        let store = store.clone();
        let task = tokio::spawn(async move {
            consume_with_retry_wakeup_and_local_schedule_clock(
                store,
                options,
                run,
                retry_wakeup_tx,
                clock,
                async {
                    let _ = stopped.await;
                },
            )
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

struct VirtualLocalScheduleClock {
    now_ms: AtomicI64,
    reads: Arc<AtomicUsize>,
    sleeps: AtomicUsize,
    wake: tokio::sync::watch::Sender<u64>,
}

impl VirtualLocalScheduleClock {
    fn new(epoch_ms: i64, reads: Arc<AtomicUsize>) -> Self {
        let (wake, _) = tokio::sync::watch::channel(0);
        Self {
            now_ms: AtomicI64::new(epoch_ms),
            reads,
            sleeps: AtomicUsize::new(0),
            wake,
        }
    }

    fn advance_to(&self, now_ms: i64) {
        self.now_ms.store(now_ms, Ordering::SeqCst);
        self.wake
            .send_modify(|generation| *generation = generation.wrapping_add(1));
    }

    fn sleeping(&self) -> usize {
        self.sleeps.load(Ordering::SeqCst)
    }
}

impl LocalScheduleClock for VirtualLocalScheduleClock {
    fn now_ms(&self) -> i64 {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.now_ms.load(Ordering::SeqCst)
    }

    fn sleep<'a>(
        &'a self,
        _duration: Duration,
    ) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        let mut wake = self.wake.subscribe();
        self.sleeps.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            let _ = wake.changed().await;
        })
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
async fn claim_feedback_stops_limited_partition_without_blocking_other_functions() {
    let valkey = valkey().await;
    let store = QueueStore::new(valkey.connection.clone(), QueueKeys::default());
    let now = now_ms();
    let account_id = "33333333-3333-4333-8333-333333333333";
    let other_start_offset = 100;
    for (function_id, name, offset) in [
        (function(1), "first-a", 0),
        (function(1), "low-a", 1),
        (function(1), "later-a", 2),
        (function(2), "other-b", other_start_offset),
        (function(2), "other-later-b", other_start_offset + 1),
    ] {
        store
            .enqueue(
                Item {
                    job_id: Some(name.into()),
                    group_id: name.into(),
                    kind: "edge".into(),
                    identifier: Identifier {
                        run_id: Ulid::from_parts((now as u64).saturating_add(offset), 0)
                            .to_string(),
                        function_id,
                        account_id: account_id.into(),
                        ..Identifier::default()
                    },
                    ..Item::default()
                },
                now,
                now,
                None,
            )
            .await
            .unwrap();
    }

    let (release_first_tx, release_first_rx) = oneshot::channel();
    let release_first_rx = Arc::new(tokio::sync::Mutex::new(Some(release_first_rx)));
    let (first_started_tx, mut first_started_rx) = tokio::sync::mpsc::unbounded_channel();
    let (low_limited_tx, mut low_limited_rx) = tokio::sync::mpsc::unbounded_channel();
    let (other_done_tx, mut other_done_rx) = tokio::sync::mpsc::unbounded_channel();
    let (later_a_tx, mut later_a_rx) = tokio::sync::mpsc::unbounded_channel();
    let (later_b_tx, mut later_b_rx) = tokio::sync::mpsc::unbounded_channel();
    let (wake_tx, mut wake_rx) = tokio::sync::mpsc::channel(8);
    let callback_release = release_first_rx.clone();
    let callback_first = first_started_tx.clone();
    let callback_low = low_limited_tx.clone();
    let callback_other = other_done_tx.clone();
    let callback_later_a = later_a_tx.clone();
    let callback_later_b = later_b_tx.clone();
    let (stop, stopped) = oneshot::channel();
    let consumer_store = store.clone();
    let task = tokio::spawn(async move {
        consume_with_retry_wakeup_and_claim_feedback(
            consumer_store,
            ConsumerOptions {
                workers: 8,
                partition_workers: 8,
                poll_tick: Duration::from_millis(5),
                peek_min: 20,
                peek_max: 20,
                sequential: false,
                scavenger: false,
                retry_interval: Some(Duration::from_secs(60)),
                ..ConsumerOptions::default()
            },
            move |info, item| {
                let release = callback_release.clone();
                let first = callback_first.clone();
                let low = callback_low.clone();
                let other = callback_other.clone();
                let later_a = callback_later_a.clone();
                let later_b = callback_later_b.clone();
                async move {
                    match item.group_id.as_str() {
                        "first-a" => {
                            info.decide_claim(ClaimDecision::Continue);
                            let _ = first.send(());
                            if let Some(release) = release.lock().await.take() {
                                let _ = release.await;
                            }
                            Ok(())
                        }
                        "low-a" => {
                            info.decide_claim(ClaimDecision::Stop);
                            let _ = low.send(());
                            let mut error = RunError::new(Retry::Always, "capacity held");
                            error.retry_at_ms = Some(now_ms().saturating_add(60_000));
                            error.capacity_wakeup = Some(RetryWakeup {
                                usage: "function-capacity".into(),
                                generation: 0,
                            });
                            Err(error)
                        }
                        "other-b" => {
                            // Returning without a decision exercises the
                            // cancellation/drop guard; it must unblock scan.
                            let _ = other.send(());
                            Ok(())
                        }
                        "later-a" => {
                            let _ = later_a.send(item.group_id);
                            Ok(())
                        }
                        "other-later-b" => {
                            let _ = later_b.send(item.group_id);
                            Ok(())
                        }
                        name => panic!("unexpected queue item {name}"),
                    }
                }
            },
            wake_tx,
            async {
                let _ = stopped.await;
            },
        )
        .await
        .unwrap();
    });

    tokio::time::timeout(Duration::from_secs(3), first_started_rx.recv())
        .await
        .expect("first function item did not start")
        .expect("first callback channel closed");
    tokio::time::timeout(Duration::from_secs(3), low_limited_rx.recv())
        .await
        .expect("low item did not hit capacity")
        .expect("low callback channel closed");
    tokio::time::timeout(Duration::from_secs(3), other_done_rx.recv())
        .await
        .expect("other function was blocked behind the limited partition")
        .expect("other callback channel closed");
    let (settled, _) = tokio::time::timeout(Duration::from_secs(3), wake_rx.recv())
        .await
        .expect("limited item was not durably requeued")
        .expect("capacity wake channel closed");
    assert_eq!(settled.data.group_id, "low-a");
    assert!(
        later_a_rx.try_recv().is_err(),
        "a later item from the limited function bypassed the stop"
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), later_b_rx.recv())
            .await
            .expect("a different function was blocked behind the limited partition"),
        Some("other-later-b".into())
    );

    let _ = release_first_tx.send(());
    let _ = stop.send(());
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("feedback consumer deadlocked while stopping")
        .unwrap();
}

#[tokio::test]
async fn future_items_at_the_two_second_boundary_leave_worker_capacity_for_due_siblings() {
    let valkey = valkey().await;
    let store = QueueStore::new(valkey.connection.clone(), QueueKeys::default());
    let now = now_ms();
    let future_at = now + 2_000;
    let function_id = function(4);
    let account_id = "33333333-3333-4333-8333-333333333333";
    let mut future_items = Vec::new();
    for offset in 0..5 {
        let run_started = now - 1_500 + offset;
        future_items.push(
            store
                .enqueue(
                    Item {
                        job_id: Some(format!("future-{offset}")),
                        group_id: format!("future-{offset}"),
                        kind: "sleep".into(),
                        identifier: Identifier {
                            run_id: Ulid::from_parts(run_started as u64, 0).to_string(),
                            function_id: function_id.clone(),
                            account_id: account_id.into(),
                            ..Identifier::default()
                        },
                        ..Item::default()
                    },
                    future_at,
                    now,
                    None,
                )
                .await
                .unwrap(),
        );
    }
    let mut due_items = Vec::new();
    for (offset, name) in ["due-a", "due-b", "due-limited", "due-later"]
        .into_iter()
        .enumerate()
    {
        let run_started = now - 500 + offset as i64;
        due_items.push(
            store
                .enqueue(
                    Item {
                        job_id: Some(name.into()),
                        group_id: name.into(),
                        kind: "edge".into(),
                        identifier: Identifier {
                            run_id: Ulid::from_parts(run_started as u64, 0).to_string(),
                            function_id: function_id.clone(),
                            account_id: account_id.into(),
                            ..Identifier::default()
                        },
                        ..Item::default()
                    },
                    now,
                    now,
                    None,
                )
                .await
                .unwrap(),
        );
    }
    assert_eq!(future_items[0].at_ms, future_at);
    assert!(
        future_items
            .iter()
            .all(|item| item.score(now) < due_items[0].score(now))
    );

    let clock = Arc::new(VirtualLocalScheduleClock::new(
        now,
        Arc::new(AtomicUsize::new(0)),
    ));
    let (wake_tx, mut wake_rx) = tokio::sync::mpsc::channel(8);
    let (started_tx, mut started_rx) = tokio::sync::mpsc::unbounded_channel();
    let (release_due_tx, release_due_rx) = tokio::sync::watch::channel(false);
    let (stop, stopped) = oneshot::channel();
    let consumer_store = store.clone();
    let consumer_clock = clock.clone();
    let task = tokio::spawn(async move {
        consume_with_retry_wakeup_and_claim_feedback_and_local_schedule_clock(
            consumer_store,
            ConsumerOptions {
                workers: 5,
                partition_workers: 8,
                poll_tick: Duration::from_millis(5),
                peek_min: 20,
                peek_max: 20,
                sequential: false,
                scavenger: false,
                retry_interval: Some(Duration::from_secs(60)),
                ..ConsumerOptions::default()
            },
            move |info, item| {
                let mut release = release_due_rx.clone();
                let started = started_tx.clone();
                async move {
                    match item.group_id.as_str() {
                        name if name.starts_with("future-") => {
                            info.decide_claim(ClaimDecision::Continue);
                            let _ = started.send(name.to_owned());
                            Ok(())
                        }
                        "due-a" | "due-b" => {
                            let _ = started.send(item.group_id);
                            info.decide_claim(ClaimDecision::Continue);
                            while !*release.borrow() {
                                if release.changed().await.is_err() {
                                    break;
                                }
                            }
                            Ok(())
                        }
                        "due-limited" => {
                            info.decide_claim(ClaimDecision::Stop);
                            let _ = started.send(item.group_id);
                            let mut error = RunError::new(Retry::Always, "capacity held");
                            error.retry_at_ms = Some(now_ms().saturating_add(60_000));
                            error.capacity_wakeup = Some(RetryWakeup {
                                usage: "function-capacity".into(),
                                generation: 1,
                            });
                            Err(error)
                        }
                        "due-later" => {
                            let _ = started.send(item.group_id);
                            Ok(())
                        }
                        name => panic!("unexpected queue item {name}"),
                    }
                }
            },
            wake_tx,
            consumer_clock.clone(),
            async {
                let _ = stopped.await;
            },
        )
        .await
        .unwrap();
    });

    wait_until(
        || clock.sleeping() >= 4,
        "four bounded future waiters did not reach their schedule wait",
    )
    .await;
    let first = tokio::time::timeout(Duration::from_secs(3), started_rx.recv())
        .await
        .expect("first due sibling did not start")
        .expect("callback channel closed");
    let second = tokio::time::timeout(Duration::from_secs(3), started_rx.recv())
        .await
        .expect("second due sibling was held behind future workers")
        .expect("callback channel closed");
    assert_eq!(
        [first.as_str(), second.as_str()]
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>(),
        ["due-a", "due-b"].into_iter().collect()
    );
    let limited_started_early = match started_rx.try_recv() {
        Ok(name) if name == "due-limited" => true,
        Ok(name) => panic!("unexpected item started before its due time: {name}"),
        Err(_) => false,
    };

    release_due_tx.send(true).unwrap();
    if !limited_started_early {
        let limited = tokio::time::timeout(Duration::from_secs(3), started_rx.recv())
            .await
            .expect("capacity-limited sibling did not run")
            .expect("callback channel closed");
        assert_eq!(limited, "due-limited");
    }
    let (settled, _) = tokio::time::timeout(Duration::from_secs(3), wake_rx.recv())
        .await
        .expect("limited sibling was not durably requeued")
        .expect("capacity wake channel closed");
    assert_eq!(settled.data.group_id, "due-limited");
    assert!(
        started_rx.try_recv().is_err(),
        "later sibling or future item bypassed ordering"
    );

    clock.advance_to(future_at);
    let mut future_started = std::collections::BTreeSet::new();
    for _ in 0..4 {
        future_started.insert(
            tokio::time::timeout(Duration::from_secs(3), started_rx.recv())
                .await
                .expect("leased future item did not start at its due time")
                .expect("callback channel closed"),
        );
    }
    assert_eq!(
        future_started,
        ["future-0", "future-1", "future-2", "future-3"]
            .into_iter()
            .map(str::to_owned)
            .collect()
    );
    let deferred = tokio::time::timeout(Duration::from_secs(3), started_rx.recv())
        .await
        .expect("deferred future item did not retry after a wait slot opened")
        .expect("callback channel closed");
    assert_eq!(deferred, "future-4");
    assert!(
        started_rx.try_recv().is_err(),
        "future work bypassed the due-time cap"
    );

    let _ = stop.send(());
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("future waiter consumer did not stop")
        .unwrap();
    drop(due_items);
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
async fn future_retry_replays_after_consumer_restart_with_a_stable_transcript() {
    let mut valkey = valkey().await;
    let store = QueueStore::new(valkey.connection.clone(), QueueKeys::default());
    let epoch_ms = now_ms();
    let due_ms = (epoch_ms.div_euclid(1_000) + 1) * 1_000;
    let virtual_clock = Arc::new(VirtualLocalScheduleClock::new(
        epoch_ms,
        Arc::new(AtomicUsize::new(0)),
    ));
    let clock_reads = virtual_clock.reads.clone();
    let clock: Arc<dyn LocalScheduleClock> = virtual_clock.clone();
    let (wake_tx, mut wake_rx) = tokio::sync::mpsc::channel(4);
    let run_id = Ulid::from_parts(1_700_000_000_000, 0).to_string();
    let queued_item = store
        .enqueue(
            Item {
                job_id: Some("r116-deterministic-job".into()),
                kind: "edge".into(),
                identifier: Identifier {
                    run_id: run_id.clone(),
                    function_id: function(1),
                    account_id: "33333333-3333-4333-8333-333333333333".into(),
                    ..Identifier::default()
                },
                ..Item::default()
            },
            due_ms,
            epoch_ms,
            None,
        )
        .await
        .unwrap();
    let job_id = queued_item.id;
    let transcript = Arc::new(Mutex::new(vec![format!("queued:{job_id}:{run_id}")]));
    let attempts = Arc::new(AtomicUsize::new(0));
    let (release_tx, release_rx) = oneshot::channel();
    let release_rx = Arc::new(tokio::sync::Mutex::new(Some(release_rx)));
    let retry_transcript = transcript.clone();
    let retry_attempts = attempts.clone();
    let retry_gate = release_rx.clone();
    let retry_clock = clock.clone();
    let first = Consumer::start_with_clock(
        &store,
        ConsumerOptions {
            retry_interval: Some(Duration::ZERO),
            ..options()
        },
        retry_clock,
        wake_tx.clone(),
        move |info, item| {
            let transcript = retry_transcript.clone();
            let attempts = retry_attempts.clone();
            let gate = retry_gate.clone();
            async move {
                let attempt_index = attempts.fetch_add(1, Ordering::SeqCst);
                transcript.lock().unwrap().push(format!(
                    "dispatch:{}:{}:{}",
                    info.job_id, item.identifier.run_id, item.attempt
                ));
                if attempt_index == 0 {
                    let release = gate.lock().await.take().unwrap();
                    let _ = release.await;
                    transcript.lock().unwrap().push("reply:retry-always".into());
                    Err(RunError::new(Retry::Always, "scripted retry"))
                } else {
                    transcript.lock().unwrap().push("reply:accepted".into());
                    Ok(())
                }
            }
        },
    );

    wait_until(
        || clock_reads.load(Ordering::SeqCst) > 0,
        "future item was not claimed",
    )
    .await;
    assert_eq!(
        attempts.load(Ordering::SeqCst),
        0,
        "callback ran before due time"
    );
    wait_until(
        || virtual_clock.sleeping() > 0,
        "future item did not enter its schedule wait",
    )
    .await;

    virtual_clock.advance_to(due_ms);
    wait_until(
        || attempts.load(Ordering::SeqCst) == 1,
        "due item did not start",
    )
    .await;
    assert_eq!(attempts.load(Ordering::SeqCst), 1, "due item did not start");

    let Consumer { stop, task } = first;
    let _ = stop.send(());
    let _ = release_tx.send(());
    task.await.unwrap();
    assert_eq!(
        queued(&mut valkey.connection).await,
        1,
        "retry was not durable"
    );
    assert!(wake_rx.try_recv().is_err(), "ordinary retry emitted a wake");

    let success_transcript = transcript.clone();
    let success_attempts = attempts.clone();
    let restarted = Consumer::start_with_clock(
        &store,
        ConsumerOptions {
            retry_interval: Some(Duration::ZERO),
            ..options()
        },
        clock,
        wake_tx,
        move |info, item| {
            let transcript = success_transcript.clone();
            let attempts = success_attempts.clone();
            async move {
                attempts.fetch_add(1, Ordering::SeqCst);
                transcript.lock().unwrap().push(format!(
                    "dispatch:{}:{}:{}",
                    info.job_id, item.identifier.run_id, item.attempt
                ));
                transcript.lock().unwrap().push("reply:accepted".into());
                Ok(())
            }
        },
    );
    wait_until(
        || attempts.load(Ordering::SeqCst) == 2,
        "restart did not resume retry",
    )
    .await;
    assert_eq!(
        attempts.load(Ordering::SeqCst),
        2,
        "restart did not resume retry"
    );
    restarted.stop().await;
    assert_eq!(
        queued(&mut valkey.connection).await,
        0,
        "accepted retry remains queued"
    );
    assert_eq!(
        *transcript.lock().unwrap(),
        vec![
            format!("queued:{job_id}:{run_id}"),
            format!("dispatch:{job_id}:{run_id}:0"),
            "reply:retry-always".into(),
            format!("dispatch:{job_id}:{run_id}:0"),
            "reply:accepted".into(),
        ]
    );
}

#[tokio::test]
async fn cancellation_wake_releases_a_future_item_without_advancing_its_deadline() {
    let mut valkey = valkey().await;
    let store = QueueStore::new(valkey.connection.clone(), QueueKeys::default());
    let epoch_ms = now_ms();
    let due_ms = (epoch_ms.div_euclid(1_000) + 1) * 1_000;
    let virtual_clock = Arc::new(VirtualLocalScheduleClock::new(
        epoch_ms,
        Arc::new(AtomicUsize::new(0)),
    ));
    let clock: Arc<dyn LocalScheduleClock> = virtual_clock.clone();
    let run_id = Ulid::from_parts(1_700_000_000_001, 0).to_string();
    store
        .enqueue(
            Item {
                job_id: Some("r116-cancel-wake-job".into()),
                kind: "pause".into(),
                identifier: Identifier {
                    run_id: run_id.clone(),
                    function_id: function(1),
                    account_id: "33333333-3333-4333-8333-333333333333".into(),
                    ..Identifier::default()
                },
                ..Item::default()
            },
            due_ms,
            epoch_ms,
            None,
        )
        .await
        .unwrap();

    let attempts = Arc::new(AtomicUsize::new(0));
    let (wake_tx, mut wake_rx) = tokio::sync::mpsc::channel(1);
    let callback_attempts = attempts.clone();
    let callback_run_id = run_id.clone();
    let consumer =
        Consumer::start_with_clock(&store, options(), clock, wake_tx, move |_info, item| {
            let attempts = callback_attempts.clone();
            let run_id = callback_run_id.clone();
            async move {
                assert_eq!(item.identifier.run_id, run_id);
                attempts.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        });

    wait_until(
        || virtual_clock.sleeping() > 0,
        "consumer did not wait for due time",
    )
    .await;
    assert_eq!(attempts.load(Ordering::SeqCst), 0);

    store
        .mark_run_fenced(&run_id, Duration::from_secs(30))
        .await
        .unwrap();
    // Keep virtual time before due_ms; this notification represents a wake
    // arriving between the marker check and sleeper registration.
    virtual_clock.advance_to(epoch_ms);

    wait_until(
        || attempts.load(Ordering::SeqCst) == 1,
        "cancel wake was missed",
    )
    .await;
    assert_eq!(attempts.load(Ordering::SeqCst), 1, "cancel wake was missed");
    consumer.stop().await;
    assert_eq!(queued(&mut valkey.connection).await, 0);
    assert!(wake_rx.try_recv().is_err());
}

#[tokio::test]
async fn cancellation_woken_future_waits_for_a_normal_worker_permit() {
    let mut valkey = valkey().await;
    let store = QueueStore::new(valkey.connection.clone(), QueueKeys::default());
    let epoch_ms = now_ms();
    let future_at = epoch_ms + 1_500;
    let function_id = function(5);
    let account_id = "33333333-3333-4333-8333-333333333333";
    let virtual_clock = Arc::new(VirtualLocalScheduleClock::new(
        epoch_ms,
        Arc::new(AtomicUsize::new(0)),
    ));
    let clock: Arc<dyn LocalScheduleClock> = virtual_clock.clone();

    let (release_due, release_rx) = tokio::sync::watch::channel(false);
    let release_due = Arc::new(release_due);
    for index in 0..5 {
        store
            .enqueue(
                Item {
                    job_id: Some(format!("permit-due-{index}")),
                    group_id: format!("due-{index}"),
                    kind: "edge".into(),
                    identifier: Identifier {
                        run_id: Ulid::from_parts((epoch_ms - 10_000 + index) as u64, 0).to_string(),
                        function_id: function_id.clone(),
                        account_id: account_id.into(),
                        ..Identifier::default()
                    },
                    ..Item::default()
                },
                epoch_ms,
                epoch_ms,
                None,
            )
            .await
            .unwrap();
    }
    let future_run_id = Ulid::from_parts((epoch_ms - 1) as u64, 0).to_string();
    store
        .enqueue(
            Item {
                job_id: Some("permit-future-cancelled".into()),
                group_id: "future-cancelled".into(),
                kind: "sleep".into(),
                identifier: Identifier {
                    run_id: future_run_id.clone(),
                    function_id,
                    account_id: account_id.into(),
                    ..Identifier::default()
                },
                ..Item::default()
            },
            future_at,
            epoch_ms,
            None,
        )
        .await
        .unwrap();
    let active = Arc::new(AtomicUsize::new(0));
    let max_active = Arc::new(AtomicUsize::new(0));
    let (started_tx, mut started_rx) = tokio::sync::mpsc::unbounded_channel();
    let (wake_tx, mut wake_rx) = tokio::sync::mpsc::channel(8);
    let callback_release = release_due.clone();
    let callback_active = active.clone();
    let callback_max = max_active.clone();
    let consumer = Consumer::start_with_clock(
        &store,
        ConsumerOptions {
            workers: 5,
            partition_workers: 8,
            poll_tick: Duration::from_millis(5),
            peek_min: 20,
            peek_max: 20,
            sequential: false,
            scavenger: false,
            retry_interval: Some(Duration::from_secs(60)),
            ..ConsumerOptions::default()
        },
        clock,
        wake_tx,
        move |_info, item| {
            let release = callback_release.subscribe();
            let started = started_tx.clone();
            let active = callback_active.clone();
            let max_active = callback_max.clone();
            async move {
                let active_now = active.fetch_add(1, Ordering::SeqCst) + 1;
                max_active.fetch_max(active_now, Ordering::SeqCst);
                let _ = started.send(item.group_id.clone());
                if item.group_id.starts_with("due-") {
                    let mut release = release;
                    while !*release.borrow() {
                        if release.changed().await.is_err() {
                            break;
                        }
                    }
                }
                active.fetch_sub(1, Ordering::SeqCst);
                Ok(())
            }
        },
    );

    let mut due_started = std::collections::BTreeSet::new();
    for _ in 0..5 {
        let name = tokio::time::timeout(Duration::from_secs(2), started_rx.recv())
            .await
            .expect("due callback did not start")
            .expect("callback channel closed");
        assert!(name.starts_with("due-"), "unexpected first callback {name}");
        due_started.insert(name);
    }
    assert_eq!(due_started.len(), 5);
    wait_until(
        || virtual_clock.sleeping() > 0,
        "future item did not enter its bounded schedule wait",
    )
    .await;
    store
        .mark_run_fenced(&future_run_id, Duration::from_secs(30))
        .await
        .unwrap();
    virtual_clock.advance_to(epoch_ms);

    assert!(
        tokio::time::timeout(Duration::from_millis(100), started_rx.recv())
            .await
            .is_err(),
        "cancel-woken future callback exceeded the saturated worker pool"
    );
    assert_eq!(active.load(Ordering::SeqCst), 5);

    release_due.send(true).unwrap();
    let future_started = tokio::time::timeout(Duration::from_secs(2), started_rx.recv())
        .await
        .expect("cancel-woken future did not acquire the released worker permit")
        .expect("callback channel closed");
    assert_eq!(future_started, "future-cancelled");
    assert!(max_active.load(Ordering::SeqCst) <= 5);
    consumer.stop().await;
    assert_eq!(queued(&mut valkey.connection).await, 0);
    assert!(wake_rx.try_recv().is_err());
    drop(release_rx);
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
