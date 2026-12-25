//! Real-Valkey tests of `QueueStore` against `fixtures/queue-go-v1.json`: the
//! keys and errors Go 1.26's `redis_state` queue produced on Valkey 8.0.11 for
//! the same operations on a fake clock at `T0`.
use native_step_state::queue_item::{
    Item, ParallelMode, QueueItem, Singleton, SingletonMode, Throttle, hash_id,
};
use native_step_state::queue_store::{QueueError, QueueKeys, QueueStore};
use native_step_state::run_state::{CustomConcurrency, Identifier};
use redis::aio::MultiplexedConnection;
use serde_json::{Value, json, value::RawValue};
use std::time::Duration;
use ulid::Ulid;

mod common;
use common::{dump, valkey};

const T0: i64 = 1_735_000_000_000;
const LEASE: Duration = Duration::from_secs(30);
const FUNCTION: &str = "22222222-2222-4222-8222-222222222222";
const ENV: &str = "44444444-4444-4444-8444-444444444444";
const NIL: &str = "00000000-0000-0000-0000-000000000000";

fn identifier() -> Identifier {
    let ulid = |ms: i64| Ulid::from_parts(ms as u64, 0).to_string();
    Identifier {
        run_id: ulid(T0 - 5_000),
        function_id: FUNCTION.into(),
        function_version: 3,
        event_id: ulid(T0 - 6_000),
        event_ids: vec![ulid(T0 - 6_000)],
        account_id: "33333333-3333-4333-8333-333333333333".into(),
        env_id: ENV.into(),
        app_id: "55555555-5555-4555-8555-555555555555".into(),
        ..Identifier::default()
    }
}

fn raw(json: &str) -> Option<Box<RawValue>> {
    Some(RawValue::from_string(json.into()).unwrap())
}

fn item(job_id: &str, kind: &str, payload: &str) -> Item {
    Item {
        job_id: Some(job_id.into()),
        env_id: ENV.into(),
        kind: kind.into(),
        identifier: identifier(),
        payload: raw(payload),
        ..Item::default()
    }
}

fn start() -> Item {
    Item {
        group_id: "group-1".into(),
        max_attempts: Some(4),
        priority_factor: Some(2),
        metadata: [("z".into(), json!("<&>")), ("a".into(), json!("é"))].into(),
        throttle: Some(Throttle {
            key: "tk".into(),
            limit: 1,
            burst: 2,
            period: 60,
            key_expression_hash: "keh".into(),
        }),
        singleton: Some(Singleton {
            key: "single".into(),
            mode: SingletonMode::Cancel,
        }),
        concurrency_keys: vec![CustomConcurrency {
            key: format!("f:{FUNCTION}:abc"),
            hash: "h1".into(),
            limit: 2,
        }],
        parallel_mode: ParallelMode::Race,
        ..item(
            "job-a",
            "start",
            r#"{"edge":{"incoming":"$trigger","outgoing":""}}"#,
        )
    }
}

fn sleep() -> Item {
    item(
        "job-sleep",
        "sleep",
        r#"{"edge":{"incoming":"step","gen":"g","outgoing":"s1"}}"#,
    )
}

fn system() -> Item {
    Item {
        job_id: Some("job-sys".into()),
        env_id: NIL.into(),
        kind: "pbf".into(),
        queue_name: Some("system-q".into()),
        payload: raw(r#"{"e":"a/b"}"#),
        identifier: Identifier {
            run_id: Ulid::nil().to_string(),
            function_id: NIL.into(),
            event_id: Ulid::nil().to_string(),
            account_id: NIL.into(),
            env_id: NIL.into(),
            app_id: NIL.into(),
            ..Identifier::default()
        },
        ..Item::default()
    }
}

/// Lease IDs end in random bits; only their time is comparable. Items the
/// scripts re-encoded with cjson are in table order, so compare those as JSON;
/// `exact` keeps the bytes of items no script rewrote.
fn normalized(mut dump: Value, exact: bool) -> Value {
    if let Some(items) = dump.get_mut("{queue}:queue:item") {
        for stored in items["value"].as_object_mut().unwrap().values_mut() {
            if exact {
                continue;
            }
            let mut item: Value = serde_json::from_str(stored.as_str().unwrap()).unwrap();
            if let Some(lease) = item.get_mut("leaseID") {
                *lease = json!(lease.as_str().unwrap()[..10]);
            }
            *stored = item;
        }
    }
    dump
}

async fn assert_dump(connection: &mut MultiplexedConnection, go: &Value, name: &str, exact: bool) {
    assert_eq!(
        normalized(dump(connection).await, exact),
        normalized(go[name].clone(), exact),
        "{name}"
    );
}

/// The error text as Go records it; empty on success.
fn said<T>(result: Result<T, QueueError>) -> String {
    result.err().map(|e| e.to_string()).unwrap_or_default()
}

#[tokio::test]
async fn item_operations_match_go() {
    let mut valkey = valkey().await;
    let go: Value = serde_json::from_str(include_str!("fixtures/queue-go-v1.json")).unwrap();
    let store = QueueStore::new(valkey.connection.clone(), QueueKeys::default())
        .with_idempotency_ttl(Duration::from_secs(3600));
    let check = |name: &str, actual: String| assert_eq!(go[name], actual, "{name}");

    // Idempotent enqueue.
    let enqueued = store.enqueue(start(), T0, T0, None).await;
    check("enqueue_start", said(enqueued));
    let again = store.enqueue(start(), T0, T0, None).await;
    assert!(matches!(
        &again,
        Err(QueueError::ItemExists { id, run_id: Some(run) })
            if *id == hash_id("job-a") && *run == identifier().run_id
    ));
    check("enqueue_start_again", said(again));
    check(
        "enqueue_sleep",
        said(store.enqueue(sleep(), T0 + 60_000, T0, None).await),
    );
    check(
        "enqueue_system",
        said(store.enqueue(system(), T0 - 1_500, T0, None).await),
    );
    assert_dump(&mut valkey.connection, &go, "after_enqueue", true).await;

    // Lease conflict.
    let id = hash_id("job-a");
    let mut now = T0;
    let item = store.load(&id).await.unwrap();
    assert_eq!(item.data.job_id.as_ref(), Some(&id));
    assert!(!item.is_leased(now));
    let lease = store.lease(&item, LEASE, now).await.unwrap();
    check("lease_again", said(store.lease(&item, LEASE, now).await));
    assert!(store.load(&id).await.unwrap().is_leased(now));
    assert_dump(&mut valkey.connection, &go, "after_lease", false).await;
    check(
        "requeue_by_id_leased",
        said(store.requeue_by_job_id("job-a", T0 + 1_000, now).await),
    );

    // Extension, then expiry.
    now += 5_000;
    let extended = store.extend_lease(&item, &lease, LEASE, now).await.unwrap();
    check(
        "extend_stale",
        said(store.extend_lease(&item, &lease, LEASE, now).await),
    );
    assert_dump(&mut valkey.connection, &go, "after_extend", false).await;
    now += 40_000;
    let item = store.load(&id).await.unwrap();
    assert!(!item.is_leased(now));
    let relet = store.lease(&item, LEASE, now).await.unwrap();
    check(
        "extend_lost",
        said(store.extend_lease(&item, &extended, LEASE, now).await),
    );

    // Requeue with the next attempt.
    let mut item = store.load(&id).await.unwrap();
    item.data.attempt += 1;
    let requeued = store.requeue(item, now + 10_000, now).await.unwrap();
    assert_eq!(requeued.generation_id, 2);
    let loaded: QueueItem = store.load(&id).await.unwrap();
    assert_eq!((loaded.data.attempt, loaded.lease_id), (1, None));
    assert_dump(&mut valkey.connection, &go, "after_requeue", true).await;
    check(
        "extend_unleased",
        said(store.extend_lease(&requeued, &relet, LEASE, now).await),
    );
    let mut stale = requeued.clone();
    stale.generation_id = 1;
    check(
        "lease_stale_generation",
        said(store.lease(&stale, LEASE, now).await),
    );

    check(
        "requeue_by_id",
        said(store.requeue_by_job_id("job-sleep", now + 1_000, now).await),
    );
    check(
        "requeue_by_id_missing",
        said(store.requeue_by_job_id("missing", now, now).await),
    );
    assert_dump(&mut valkey.connection, &go, "after_requeue_by_id", false).await;

    // Dequeue cleanup: lease, indexes and item go; the ID stays reserved.
    let item = store.load(&id).await.unwrap();
    store.lease(&item, LEASE, now).await.unwrap();
    let leased = store.load(&id).await.unwrap();
    check("dequeue", said(store.dequeue(&leased).await));
    check("dequeue_again", said(store.dequeue(&item).await));
    check("lease_dequeued", said(store.lease(&item, LEASE, now).await));
    check(
        "requeue_dequeued",
        said(store.requeue(item, now, now).await),
    );
    check(
        "enqueue_after_dequeue",
        said(store.enqueue(start(), now, now, None).await),
    );
    assert_dump(&mut valkey.connection, &go, "after_dequeue", false).await;
    store.dequeue_by_job_id(&id).await.unwrap();

    store
        .remove_item(FUNCTION, &hash_id("job-sleep"))
        .await
        .unwrap();
    store
        .remove_item("system-q", &hash_id("job-sys"))
        .await
        .unwrap();
    assert_dump(&mut valkey.connection, &go, "after_remove", false).await;
}

#[tokio::test]
async fn singletons_block_and_the_last_dequeue_releases_them() {
    let mut valkey = valkey().await;
    let store = QueueStore::new(valkey.connection.clone(), QueueKeys::default());
    let first = store.enqueue(start(), T0, T0, None).await.unwrap();
    let mut other = start();
    other.job_id = Some("job-b".into());
    assert!(matches!(
        store.enqueue(other.clone(), T0, T0, None).await,
        Err(QueueError::SingletonExists)
    ));
    store.dequeue(&first).await.unwrap();
    store.enqueue(other, T0, T0, None).await.unwrap();
    let locks: i64 = redis::cmd("EXISTS")
        .arg("{queue}:singleton:single")
        .query_async(&mut valkey.connection)
        .await
        .unwrap();
    assert_eq!(locks, 1);
}

#[tokio::test]
async fn an_item_idempotency_period_overrides_the_store_ttl() {
    let mut valkey = valkey().await;
    let store = QueueStore::new(valkey.connection.clone(), QueueKeys::default());
    for (job, period, ttl) in [
        ("default", None, 12 * 3600),
        ("custom", Some(Duration::from_secs(90)), 90),
        ("none", Some(Duration::ZERO), -2),
    ] {
        let mut item = sleep();
        item.job_id = Some(job.into());
        let queued = store.enqueue(item.clone(), T0, T0, period).await.unwrap();
        store.dequeue(&queued).await.unwrap();
        let left: i64 = redis::cmd("TTL")
            .arg(store.keys().idempotency(&queued.id))
            .query_async(&mut valkey.connection)
            .await
            .unwrap();
        assert!((ttl - 2..=ttl).contains(&left), "{job}: {left}");
        assert_eq!(
            store.enqueue(item, T0, T0, None).await.is_ok(),
            ttl < 0,
            "{job}"
        );
    }
}
