//! Real-Valkey tests of the partition, scavenger and role operations against
//! `fixtures/queue-partition-go-v1.json`: what Go 1.26's `redis_state` queue
//! returned and left in Valkey 8.0.11 for the same sequence on a fake clock at
//! `T0`.
use native_step_state::queue_item::{Item, QueueItem, hash_id};
use native_step_state::queue_partition::QueuePartition;
use native_step_state::queue_store::{QueueError, QueueKeys, QueueStore};
use native_step_state::run_state::Identifier;
use redis::aio::MultiplexedConnection;
use serde_json::{Value, json};
use std::time::Duration;
use ulid::Ulid;

mod common;
use common::{dump, valkey};

const T0: i64 = 1_735_000_000_000;
const ENV: &str = "44444444-4444-4444-8444-444444444444";
const ACCOUNT: &str = "33333333-3333-4333-8333-333333333333";
const FN_A: &str = "22222222-2222-4222-8222-222222222222";
const FN_B: &str = "66666666-6666-4666-8666-666666666666";

type Store = QueueStore<MultiplexedConnection>;

async fn enqueue(store: &Store, id: &str, function: &str, at_ms: i64) -> QueueItem {
    let run = Ulid::from_parts((T0 - 5_000) as u64, 0).to_string();
    let item = QueueItem {
        id: id.into(),
        function_id: function.into(),
        env_id: ENV.into(),
        data: Item {
            env_id: ENV.into(),
            kind: "edge".into(),
            identifier: Identifier {
                run_id: run.clone(),
                function_id: function.into(),
                function_version: 1,
                event_id: run.clone(),
                event_ids: vec![run],
                account_id: ACCOUNT.into(),
                env_id: ENV.into(),
                app_id: ENV.into(),
                ..Identifier::default()
            },
            ..Item::default()
        },
        ..QueueItem::default()
    };
    store.enqueue_item(item, at_ms, T0).await.unwrap()
}

/// Lease IDs end in random bits, and cjson orders keys its own way: compare
/// stored values as JSON with lease IDs cut to their time.
fn normalized(mut dump: Value) -> Value {
    for (key, entry) in dump.as_object_mut().unwrap() {
        let value = &mut entry["value"];
        if key.ends_with(":queue:scavenger") {
            *value = json!(value.as_str().unwrap()[..10]);
        }
        if key.ends_with(":item") {
            for stored in value.as_object_mut().unwrap().values_mut() {
                let mut parsed: Value = serde_json::from_str(stored.as_str().unwrap()).unwrap();
                if let Some(lease) = parsed.get_mut("leaseID") {
                    *lease = json!(lease.as_str().unwrap()[..10]);
                }
                *stored = parsed;
            }
        }
    }
    dump
}

fn queues(partitions: &[QueuePartition]) -> Value {
    json!(partitions.iter().map(|p| p.queue()).collect::<Vec<_>>())
}

fn ids(items: &[QueueItem]) -> Value {
    json!(items.iter().map(|i| &i.id).collect::<Vec<_>>())
}

fn said<T>(result: Result<T, QueueError>) -> Value {
    json!(
        result
            .err()
            .map_or(String::new(), |error| error.to_string())
    )
}

#[tokio::test]
async fn partition_operations_match_go() {
    let go: Value =
        serde_json::from_str(include_str!("fixtures/queue-partition-go-v1.json")).unwrap();
    let mut valkey = valkey().await;
    let store = QueueStore::new(valkey.connection.clone(), QueueKeys::default());
    let connection = &mut valkey.connection;
    macro_rules! same {
        ($name:literal, $value:expr) => {
            assert_eq!($value, go[$name], $name)
        };
    }
    macro_rules! same_dump {
        ($name:literal) => {
            assert_eq!(
                normalized(dump(connection).await),
                normalized(go[$name].clone()),
                $name
            )
        };
    }

    let a1 = enqueue(&store, "a1", FN_A, T0 - 2_000).await;
    enqueue(&store, "a2", FN_A, T0 - 1_000).await;
    enqueue(&store, "b1", FN_B, T0).await;
    enqueue(&store, "b2", FN_B, T0 + 600_000).await;
    same_dump!("enqueued");

    let peeked = store.partition_peek(true, T0 + 1_000, 100).await.unwrap();
    same!("partitions", queues(&peeked));
    let accounts = store.account_peek(true, T0 + 1_000, 30).await.unwrap();
    same!("accounts", json!(accounts));
    let in_account = store
        .peek_account_partitions(ACCOUNT, true, T0 + 1_000, 10)
        .await
        .unwrap();
    same!("accountPartitions", queues(&in_account));
    let (mut a, mut b) = (peeked[0].clone(), peeked[1].clone());

    let four = Duration::from_secs(4);
    same!(
        "partitionLease",
        said(store.partition_lease(&mut a, four, T0).await)
    );
    same!(
        "partitionLeaseAgain",
        said(store.partition_lease(&mut a, four, T0).await)
    );
    let peeked = store.partition_peek(true, T0 + 1_000, 100).await.unwrap();
    same!("partitionsWhileLeased", queues(&peeked));
    same_dump!("partitionLeased");

    let items = store.peek(&a, T0 + 1_000, 10, false, T0).await.unwrap();
    same!("peek", ids(&items));
    same!(
        "lease",
        said(store.lease(&a1, Duration::from_secs(30), T0).await)
    );
    let items = store.peek(&a, T0 + 1_000, 10, false, T0).await.unwrap();
    same!("peekAfterLease", ids(&items));
    same!(
        "requeue",
        said(store.partition_requeue(&a, T0 + 30_000, false).await)
    );
    same_dump!("partitionRequeued");
    same!(
        "requeueForced",
        said(store.partition_requeue(&a, T0 + 20_000, true).await)
    );
    same_dump!("partitionForced");
    let peeked = store.partition_peek(true, T0 + 1_000, 100).await.unwrap();
    same!("partitionsForced", queues(&peeked));

    same!(
        "scavengeEarly",
        json!([store.scavenge(100, T0).await.unwrap(), ""])
    );
    let later = T0 + 31_000;
    same!(
        "scavenge",
        json!([store.scavenge(100, later).await.unwrap(), ""])
    );
    same_dump!("scavenged");

    let items = store.peek(&b, later, 10, false, later).await.unwrap();
    same!("peekB", ids(&items));
    same!(
        "requeueFuture",
        said(store.partition_requeue(&b, later + 30_000, false).await)
    );
    same_dump!("partitionFuture");
    for item in &items {
        same!("dequeueB1", said(store.dequeue(item).await));
    }
    let b2 = store.load(&hash_id("b2")).await.unwrap();
    same!("dequeueB2", said(store.dequeue(&b2).await));
    same!(
        "requeueEmpty",
        said(store.partition_requeue(&b, later, false).await)
    );
    same!(
        "leaseGone",
        said(
            store
                .partition_lease(&mut b, Duration::from_secs(1), later)
                .await
        )
    );
    same_dump!("collected");

    let ten = Duration::from_secs(10);
    let held = store
        .role_lease("scavenger", ten, None, later)
        .await
        .unwrap();
    same!(
        "roleTaken",
        said(store.role_lease("scavenger", ten, None, later).await)
    );
    same!(
        "roleRenewed",
        said(store.role_lease("scavenger", ten, Some(&held), later).await)
    );
    same_dump!("role");

    // Pointers to a partition and to an item that no longer exist.
    let _: i64 = redis::cmd("ZADD")
        .arg("{queue}:partition:sorted")
        .arg(1)
        .arg("gone")
        .query_async(connection)
        .await
        .unwrap();
    let peeked = store.partition_peek(true, later, 100).await.unwrap();
    same!("partitionsStale", queues(&peeked));
    let removed = go["removedItem"][0].as_str().unwrap();
    let _: i64 = redis::cmd("HDEL")
        .arg("{queue}:queue:item")
        .arg(removed)
        .query_async(connection)
        .await
        .unwrap();
    let items = store.peek(&a, later, 10, false, later).await.unwrap();
    same!("peekStale", ids(&items));
    same_dump!("cleaned");
}
