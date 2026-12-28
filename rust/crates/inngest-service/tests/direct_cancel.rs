//! Isolated Go `KIND_CANCEL` decoding and native queue cancellation wake.
//! No production worker is switched to this handler by these tests.
mod support;

use inngest_service::{
    executor::direct_cancel::{self, DirectCancelOutcome},
    schedule_dispatch::direct::{DirectScheduleConsumer, DirectScheduleOutcome},
    schedule_dispatch::effect_dispatch::direct_terminal::DirectTerminalFinalizer,
};
use native_step_state::{
    pause_store::{Pause, PauseIdentifier, PauseKeys, PauseStore},
    queue_consumer::{ConsumerOptions, Retry, RunError, RunInfo, consume},
    queue_item::{
        Edge, Item, KIND_CANCEL, KIND_PAUSE, KIND_SLEEP, PayloadEdge, PayloadPauseTimeout,
        QueueItem,
    },
    queue_store::{QueueKeys, QueueStore},
    run_state::RunStateKeys,
    schedule::{ScheduleClient, ScheduleSourceV1},
};
use redis::aio::{ConnectionLike, MultiplexedConnection};
use redis::{Cmd, Pipeline, RedisFuture, Value};
use serde_json::{json, value::to_raw_value};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;
use support::{Database, Store};
use tokio::sync::{mpsc, oneshot};

const ZSET_ONLY_CANCEL_WAKE: &str = r#"
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local pointer = math.floor(now / 1000)
local woken = 0
for _, id in ipairs(redis.call('ZRANGE', KEYS[3], 0, -1)) do
  local raw = redis.call('HGET', KEYS[1], id)
  local ready = redis.call('ZSCORE', KEYS[2], id)
  if raw and ready and tonumber(ready) > now then
    local ok, item = pcall(cjson.decode, raw)
    if ok and type(item) == 'table' and item.leaseID == nil then
      redis.call('ZADD', KEYS[2], 'XX', now, id)
      redis.call('ZADD', KEYS[3], 'XX', now, id)
      redis.call('ZADD', KEYS[4], 'XX', now, id)
      redis.call('ZADD', KEYS[8], 'XX', now, id)
      redis.call('ZADD', KEYS[5], 'XX', 'LT', pointer, ARGV[1])
      redis.call('ZADD', KEYS[6], 'XX', 'LT', pointer, ARGV[1])
      redis.call('ZADD', KEYS[7], 'XX', 'LT', pointer, ARGV[2])
      woken = woken + 1
    end
  end
end
return woken
"#;

async fn setup() -> (
    Store,
    Database,
    ScheduleSourceV1,
    QueueStore<redis::aio::MultiplexedConnection>,
    i64,
) {
    let store = Store::start().await;
    let db = Database::open(&store).await;
    let outbox_id = db.seed(&store, "direct-cancel-test").await;
    let payload: String = sqlx::query_scalar("SELECT payload FROM native_outbox WHERE id = ?")
        .bind(outbox_id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    let source = ScheduleSourceV1::from_bytes(payload.as_bytes()).unwrap();
    let connection = store.connection().await;
    let queue = QueueStore::new(connection.clone(), QueueKeys::default());
    let scheduler = DirectScheduleConsumer::new(db.pool.clone(), connection);
    assert_eq!(
        scheduler.dispatch_next().await.unwrap(),
        DirectScheduleOutcome::Applied { outbox_id }
    );
    let mut client = ScheduleClient::connect(&store.config).await.unwrap();
    let now = client.server_time_ms().await.unwrap();
    set_current_timeouts(&db, &source, Some("1ms"), Some("2s")).await;
    (store, db, source, queue, now)
}

fn current_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

async fn install_cancel_fences(
    store: &Store,
    source: &ScheduleSourceV1,
    identifier: &native_step_state::run_state::Identifier,
) {
    let connection = store.connection().await;
    PauseStore::new_direct(connection.clone(), PauseKeys::default())
        .mark_run_fenced(&source.identity.run_id, Duration::from_secs(60))
        .await
        .unwrap();
    native_step_state::run_state::RunStateStore::new_direct(
        connection.clone(),
        RunStateKeys::default(),
    )
    .mark_run_fenced(identifier, Duration::from_secs(60))
    .await
    .unwrap();
    QueueStore::new_direct(connection, QueueKeys::default())
        .mark_run_fenced(&source.identity.run_id, Duration::from_secs(60))
        .await
        .unwrap();
}

async fn set_current_timeouts(
    db: &Database,
    source: &ScheduleSourceV1,
    start: Option<&str>,
    finish: Option<&str>,
) {
    let mut timeouts = serde_json::Map::new();
    if let Some(start) = start {
        timeouts.insert("start".into(), json!(start));
    }
    if let Some(finish) = finish {
        timeouts.insert("finish".into(), json!(finish));
    }
    let config = json!({"timeouts": timeouts}).to_string();
    sqlx::query(
        "INSERT INTO functions (id, app_id, name, slug, config)
         VALUES (?, ?, 'dispatch', 'dispatch', ?)
         ON CONFLICT(id) DO UPDATE SET config = excluded.config, archived_at = NULL",
    )
    .bind(&source.identity.function_id)
    .bind(&source.identity.app_id)
    .bind(config)
    .execute(&db.pool)
    .await
    .unwrap();
}

fn cancel_item(source: &ScheduleSourceV1, kind: &str, account_id: &str) -> Item {
    let payload = json!({
        "created_at": "0001-01-01T00:00:00Z",
        "name": null,
        "id": "01JQDAE4RQF8MBCR55T5AK4KXW",
        "account_id": account_id,
        "environment_id": source.identity.env_id,
        "app_id": source.identity.app_id,
        "function_internal_id": source.identity.function_id,
        "function_id": "",
        "started_after": null,
        "started_before": "0001-01-01T00:00:00Z",
        "kind": kind,
        "cause": "Event",
        "target_id": source.identity.run_id,
        "queue_name": null,
    });
    Item {
        env_id: source.identity.env_id.clone(),
        kind: KIND_CANCEL.into(),
        identifier: native_step_state::run_state::Identifier {
            function_id: source.identity.function_id.clone(),
            account_id: account_id.into(),
            env_id: source.identity.env_id.clone(),
            app_id: source.identity.app_id.clone(),
            ..native_step_state::run_state::Identifier::default()
        },
        payload: Some(to_raw_value(&payload).unwrap()),
        queue_name: Some(KIND_CANCEL.into()),
        ..Item::default()
    }
}

async fn wake_cancelled_run(store: &Store, source: &ScheduleSourceV1) -> i64 {
    let mut connection = store.connection().await;
    direct_cancel::wake_native_cancel(
        &mut connection,
        &QueueKeys::default(),
        &source.identity.function_id,
        &source.identity.account_id,
        &source.identity.run_id,
    )
    .await
    .unwrap()
}

async fn wake_cancelled_run_with_script(
    store: &Store,
    source: &ScheduleSourceV1,
    script: &str,
) -> i64 {
    try_wake_cancelled_run_with_script(store, source, script)
        .await
        .unwrap()
}

async fn try_wake_cancelled_run_with_script(
    store: &Store,
    source: &ScheduleSourceV1,
    script: &str,
) -> Result<i64, redis::RedisError> {
    let keys = QueueKeys::default();
    let mut connection = store.connection().await;
    redis::Script::new(script)
        .key(keys.queue_item())
        .key(keys.ready_queue(&source.identity.function_id))
        .key(keys.run_index(&source.identity.run_id))
        .key(keys.status("in-progress", &source.identity.function_id))
        .key(keys.global_partition_index())
        .key(keys.account_partition_index(&source.identity.account_id))
        .key(keys.global_account_index())
        .key(keys.status("start", &source.identity.function_id))
        .key(keys.run_cancel_wake(&source.identity.run_id))
        .arg(&source.identity.function_id)
        .arg(&source.identity.account_id)
        .invoke_async(&mut connection)
        .await
}

async fn put_data_before_top_level_deadlines(
    store: &Store,
    queue: &QueueStore<redis::aio::MultiplexedConnection>,
    item: &QueueItem,
) {
    let value = serde_json::to_value(item).unwrap();
    let field = |key| serde_json::to_string(&value[key]).unwrap();
    let raw = format!(
        "{{\"id\":{},\"data\":{},\"at\":{},\"wt\":{},\"wfID\":{},\"wsID\":{},\"genID\":{},\"eat\":{}}}",
        field("id"),
        field("data"),
        field("at"),
        field("wt"),
        field("wfID"),
        field("wsID"),
        field("genID"),
        field("eat"),
    );
    let mut connection = store.connection().await;
    redis::cmd("HSET")
        .arg(queue.keys().queue_item())
        .arg(&item.id)
        .arg(raw)
        .query_async::<i64>(&mut connection)
        .await
        .unwrap();
}

async fn raw_queue_item(
    store: &Store,
    queue: &QueueStore<redis::aio::MultiplexedConnection>,
    item_id: &str,
) -> String {
    let mut connection = store.connection().await;
    redis::cmd("HGET")
        .arg(queue.keys().queue_item())
        .arg(item_id)
        .query_async(&mut connection)
        .await
        .unwrap()
}

async fn ready_score(
    store: &Store,
    queue: &QueueStore<redis::aio::MultiplexedConnection>,
    source: &ScheduleSourceV1,
    item_id: &str,
) -> Option<f64> {
    let mut connection = store.connection().await;
    redis::cmd("ZSCORE")
        .arg(queue.keys().ready_queue(&source.identity.function_id))
        .arg(item_id)
        .query_async(&mut connection)
        .await
        .unwrap()
}

async fn put_raw_queue_item(
    store: &Store,
    queue: &QueueStore<redis::aio::MultiplexedConnection>,
    item_id: &str,
    raw: &str,
) {
    let mut connection = store.connection().await;
    redis::cmd("HSET")
        .arg(queue.keys().queue_item())
        .arg(item_id)
        .arg(raw)
        .query_async::<i64>(&mut connection)
        .await
        .unwrap();
}

fn duplicate_deadline(item: &QueueItem, key: &str) -> String {
    let value = serde_json::to_value(item).unwrap();
    let field = |key| serde_json::to_string(&value[key]).unwrap();
    let repeated = field(key);
    format!(
        "{{\"id\":{},\"data\":{},\"at\":{},\"wt\":{},\"{}\":{},\"wfID\":{},\"wsID\":{},\"genID\":{},\"eat\":{}}}",
        field("id"),
        field("data"),
        field("at"),
        field("wt"),
        key,
        repeated,
        field("wfID"),
        field("wsID"),
        field("genID"),
        field("eat"),
    )
}

fn malformed_deadline(item: &QueueItem, key: &str) -> String {
    let value = serde_json::to_value(item).unwrap();
    let field = |key| serde_json::to_string(&value[key]).unwrap();
    let at = if key == "at" {
        "null".to_owned()
    } else {
        field("at")
    };
    let wt = if key == "wt" {
        "null".to_owned()
    } else {
        field("wt")
    };
    format!(
        "{{\"id\":{},\"data\":{},\"at\":{},\"wt\":{},\"wfID\":{},\"wsID\":{},\"genID\":{},\"eat\":{}}}",
        field("id"),
        field("data"),
        at,
        wt,
        field("wfID"),
        field("wsID"),
        field("genID"),
        field("eat"),
    )
}

fn escaped_at_deadline(item: &QueueItem) -> String {
    let value = serde_json::to_value(item).unwrap();
    let field = |key| serde_json::to_string(&value[key]).unwrap();
    format!(
        "{{\"id\":{},\"data\":{},\"\\u0061t\":{},\"wt\":{},\"wfID\":{},\"wsID\":{},\"genID\":{},\"eat\":{}}}",
        field("id"),
        field("data"),
        field("at"),
        field("wt"),
        field("wfID"),
        field("wsID"),
        field("genID"),
        field("eat"),
    )
}

#[test]
fn cancel_payload_decodes_the_go_timeout_fixture() {
    let payload: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/cancel-start-timeout-go-v1.json")).unwrap();
    let item = Item {
        env_id: payload["environment_id"].as_str().unwrap().into(),
        kind: KIND_CANCEL.into(),
        queue_name: Some(KIND_CANCEL.into()),
        identifier: native_step_state::run_state::Identifier {
            function_id: payload["function_internal_id"].as_str().unwrap().into(),
            account_id: payload["account_id"].as_str().unwrap().into(),
            env_id: payload["environment_id"].as_str().unwrap().into(),
            app_id: payload["app_id"].as_str().unwrap().into(),
            ..native_step_state::run_state::Identifier::default()
        },
        payload: Some(to_raw_value(&payload).unwrap()),
        ..Item::default()
    };
    let decoded = direct_cancel::decode_item(&item).unwrap();
    assert_eq!(decoded.kind, "start_timeout");
    assert_eq!(decoded.cause, "Event");
    assert_eq!(decoded.target_id, "01JQDAE4RQF8MBCR55T5AK4KXS");
}

#[tokio::test]
async fn direct_cancel_rechecks_timeout_and_inserts_one_consumed_pause() {
    let (_store, db, source, _queue, now) = setup().await;
    let run_timestamp = ulid::Ulid::from_string(&source.identity.run_id)
        .unwrap()
        .timestamp_ms() as i64;
    let start_timeout = format!("{}ms", now + 2_000 - run_timestamp);
    set_current_timeouts(&db, &source, Some(&start_timeout), Some("2s")).await;
    sqlx::query(
        "INSERT INTO native_run_timeouts
         (run_id, function_id, account_id, start_deadline_ms, finish_ms, started_at_ms)
         VALUES (?, ?, ?, ?, NULL, NULL)",
    )
    .bind(&source.identity.run_id)
    .bind(&source.identity.function_id)
    .bind(&source.identity.account_id)
    .bind(now + 2_000)
    .execute(&db.pool)
    .await
    .unwrap();
    let item = cancel_item(&source, "start_timeout", &source.identity.account_id);

    assert_eq!(
        direct_cancel::handle(&db.pool, &item, now).await.unwrap(),
        DirectCancelOutcome::RequeueAt { at_ms: now + 2_000 }
    );
    assert_eq!(
        direct_cancel::handle(&db.pool, &item, now + 2_001)
            .await
            .unwrap(),
        DirectCancelOutcome::Requested {
            inserted: true,
            reason: "timeout:start"
        }
    );
    assert_eq!(
        direct_cancel::handle(&db.pool, &item, now + 2_002)
            .await
            .unwrap(),
        DirectCancelOutcome::Requested {
            inserted: false,
            reason: "timeout:start"
        }
    );
    let row: (String, String, i64, String) = sqlx::query_as(
        "SELECT function_id, account_id, cancel, state FROM native_pauses
         WHERE run_id = ? AND step_id = 'timeout:start'",
    )
    .bind(&source.identity.run_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        row,
        (
            source.identity.function_id,
            source.identity.account_id,
            1,
            "consumed".into()
        )
    );
}

#[tokio::test]
async fn blocked_run_timeout_does_not_insert_direct_cancellation_pause() {
    let (_store, db, source, _queue, now) = setup().await;
    sqlx::query(
        "INSERT INTO native_run_timeouts
         (run_id, function_id, account_id, start_deadline_ms, finish_ms, started_at_ms)
         VALUES (?, ?, ?, ?, NULL, NULL)",
    )
    .bind(&source.identity.run_id)
    .bind(&source.identity.function_id)
    .bind(&source.identity.account_id)
    .bind(now - 1)
    .execute(&db.pool)
    .await
    .unwrap();
    let run_bytes = ulid::Ulid::from_string(&source.identity.run_id)
        .unwrap()
        .to_bytes();
    sqlx::query(
        "UPDATE native_run_status SET blocked_reason = 'source integrity hold' WHERE run_id = ?",
    )
    .bind(run_bytes.as_slice())
    .execute(&db.pool)
    .await
    .unwrap();

    let cancel = cancel_item(&source, "start_timeout", &source.identity.account_id);
    assert_eq!(
        direct_cancel::handle(&db.pool, &cancel, now + 2)
            .await
            .unwrap(),
        DirectCancelOutcome::Ignored
    );
    let pauses: i64 = sqlx::query_scalar("SELECT count(*) FROM native_pauses WHERE run_id = ?")
        .bind(&source.identity.run_id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(pauses, 0);
}

#[tokio::test]
async fn finish_timeout_requeues_until_its_deadline_then_requests_cancel() {
    let (_store, db, source, _queue, now) = setup().await;
    sqlx::query(
        "INSERT INTO native_run_timeouts
         (run_id, function_id, account_id, start_deadline_ms, finish_ms, started_at_ms)
         VALUES (?, ?, ?, NULL, ?, ?)",
    )
    .bind(&source.identity.run_id)
    .bind(&source.identity.function_id)
    .bind(&source.identity.account_id)
    .bind(2_000_i64)
    .bind(now)
    .execute(&db.pool)
    .await
    .unwrap();
    let item = cancel_item(&source, "finish_timeout", &source.identity.account_id);
    assert_eq!(
        direct_cancel::handle(&db.pool, &item, now + 1_999)
            .await
            .unwrap(),
        DirectCancelOutcome::RequeueAt { at_ms: now + 2_000 }
    );
    assert_eq!(
        direct_cancel::handle(&db.pool, &item, now + 2_001)
            .await
            .unwrap(),
        DirectCancelOutcome::Requested {
            inserted: true,
            reason: "timeout:finish"
        }
    );
}

#[tokio::test]
async fn direct_cancel_uses_latest_timeout_configuration() {
    let (_store, db, source, _queue, now) = setup().await;
    sqlx::query(
        "INSERT INTO native_run_timeouts
         (run_id, function_id, account_id, start_deadline_ms, finish_ms, started_at_ms)
         VALUES (?, ?, ?, ?, NULL, NULL)",
    )
    .bind(&source.identity.run_id)
    .bind(&source.identity.function_id)
    .bind(&source.identity.account_id)
    .bind(now - 10_000)
    .execute(&db.pool)
    .await
    .unwrap();
    let run_timestamp = ulid::Ulid::from_string(&source.identity.run_id)
        .unwrap()
        .timestamp_ms() as i64;
    let extended_timeout = format!("{}ms", now + 5_000 - run_timestamp);
    set_current_timeouts(&db, &source, Some(&extended_timeout), None).await;
    let item = cancel_item(&source, "start_timeout", &source.identity.account_id);
    assert_eq!(
        direct_cancel::handle(&db.pool, &item, now).await.unwrap(),
        DirectCancelOutcome::RequeueAt { at_ms: now + 5_000 }
    );
    set_current_timeouts(&db, &source, None, None).await;
    assert_eq!(
        direct_cancel::handle(&db.pool, &item, now + 10_000)
            .await
            .unwrap(),
        DirectCancelOutcome::Ignored,
        "a removed current timeout must not cancel from its old snapshot"
    );
    let pauses: i64 = sqlx::query_scalar("SELECT count(*) FROM native_pauses")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(pauses, 0);
}

#[tokio::test]
async fn legacy_owned_run_is_not_mutated_by_direct_cancel() {
    let (_store, db, source, _queue, now) = setup().await;
    let outbox_id: i64 = sqlx::query_scalar("SELECT id FROM native_outbox WHERE dedupe_key = ?")
        .bind(format!("schedule:{}", source.identity.run_id))
        .fetch_one(&db.pool)
        .await
        .unwrap();
    sqlx::query("DROP TRIGGER native_run_owners_owner_guard")
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE native_run_owners SET owner = 'legacy' WHERE outbox_id = ?")
        .bind(outbox_id)
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO native_run_timeouts
         (run_id, function_id, account_id, start_deadline_ms, finish_ms, started_at_ms)
         VALUES (?, ?, ?, ?, NULL, NULL)",
    )
    .bind(&source.identity.run_id)
    .bind(&source.identity.function_id)
    .bind(&source.identity.account_id)
    .bind(now - 1)
    .execute(&db.pool)
    .await
    .unwrap();
    let item = cancel_item(&source, "start_timeout", &source.identity.account_id);
    assert_eq!(
        direct_cancel::handle(&db.pool, &item, now).await.unwrap(),
        DirectCancelOutcome::Ignored
    );
    let pauses: i64 = sqlx::query_scalar("SELECT count(*) FROM native_pauses")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(pauses, 0);
}

#[tokio::test]
async fn wrong_tenant_cancel_is_denied_before_pause_write() {
    let (_store, db, source, _queue, now) = setup().await;
    sqlx::query(
        "INSERT INTO native_run_timeouts
         (run_id, function_id, account_id, start_deadline_ms, finish_ms, started_at_ms)
         VALUES (?, ?, ?, ?, NULL, NULL)",
    )
    .bind(&source.identity.run_id)
    .bind(&source.identity.function_id)
    .bind(&source.identity.account_id)
    .bind(now - 1)
    .execute(&db.pool)
    .await
    .unwrap();
    let wrong = cancel_item(
        &source,
        "start_timeout",
        "20000000-0000-4000-8000-000000000002",
    );
    assert!(matches!(
        direct_cancel::handle(&db.pool, &wrong, now).await,
        Err(direct_cancel::DirectCancelError::Invalid(_))
    ));
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM native_pauses")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(count, 0);
}

#[tokio::test]
async fn native_cancel_wake_preserves_duplicate_and_malformed_deadline_envelopes() {
    let (store, _db, source, queue, now) = setup().await;
    let mut jobs = queue
        .run_jobs(&source.identity.run_id, &source.identity.env_id)
        .await
        .unwrap();
    let start = jobs.pop().unwrap();
    let future = now + 60_000;
    queue.requeue(start.clone(), future, now).await.unwrap();
    let start = queue.load(&start.id).await.unwrap();
    let mut sleep_data = Item {
        job_id: Some(format!("{}:preflight-sleep", source.identity.run_id)),
        kind: KIND_SLEEP.into(),
        payload: Some(
            to_raw_value(&PayloadEdge {
                edge: Edge {
                    incoming: "step".into(),
                    outgoing: "sleep".into(),
                    ..Edge::default()
                },
            })
            .unwrap(),
        ),
        ..start.data.clone()
    };
    sleep_data.metadata.insert("at".into(), json!(future + 19));
    let sleep = queue.enqueue(sleep_data, future, now, None).await.unwrap();
    let malformed_json_data = Item {
        job_id: Some(format!("{}:malformed-json", source.identity.run_id)),
        kind: KIND_SLEEP.into(),
        ..start.data.clone()
    };
    let malformed_json = queue
        .enqueue(malformed_json_data, future, now, None)
        .await
        .unwrap();

    let duplicate = duplicate_deadline(&start, "at");
    let malformed = malformed_deadline(&sleep, "wt");
    let broken_json = "{\"id\":";
    put_raw_queue_item(&store, &queue, &start.id, &duplicate).await;
    put_raw_queue_item(&store, &queue, &sleep.id, &malformed).await;
    put_raw_queue_item(&store, &queue, &malformed_json.id, broken_json).await;
    let start_score = ready_score(&store, &queue, &source, &start.id).await;
    let sleep_score = ready_score(&store, &queue, &source, &sleep.id).await;
    let malformed_json_score = ready_score(&store, &queue, &source, &malformed_json.id).await;

    assert_eq!(
        try_wake_cancelled_run_with_script(
            &store,
            &source,
            include_str!("../src/native_cancel_wake.lua"),
        )
        .await
        .unwrap(),
        2
    );
    assert!(
        queue
            .cancel_wake_requested(&source.identity.run_id)
            .await
            .unwrap()
    );
    assert_eq!(raw_queue_item(&store, &queue, &start.id).await, duplicate);
    assert_eq!(raw_queue_item(&store, &queue, &sleep.id).await, malformed);
    assert_eq!(
        raw_queue_item(&store, &queue, &malformed_json.id).await,
        broken_json
    );
    assert!(start_score.is_some_and(|score| score > now as f64));
    assert!(sleep_score.is_some_and(|score| score > now as f64));
    assert!(
        ready_score(&store, &queue, &source, &start.id)
            .await
            .is_some_and(|score| score <= now as f64 + 100.0)
    );
    assert!(
        ready_score(&store, &queue, &source, &sleep.id)
            .await
            .is_some_and(|score| score <= now as f64 + 100.0)
    );
    assert_eq!(
        ready_score(&store, &queue, &source, &malformed_json.id).await,
        malformed_json_score
    );
    assert!(malformed_json_score.is_some_and(|score| score > now as f64));
}

#[tokio::test]
async fn native_cancel_wake_accepts_escaped_root_key_and_preserves_nested_fields() {
    let (store, _db, source, queue, now) = setup().await;
    let mut jobs = queue
        .run_jobs(&source.identity.run_id, &source.identity.env_id)
        .await
        .unwrap();
    let start = jobs.pop().unwrap();
    let future = now + 60_000;
    queue.requeue(start.clone(), future, now).await.unwrap();
    let start = queue.load(&start.id).await.unwrap();
    put_raw_queue_item(&store, &queue, &start.id, &escaped_at_deadline(&start)).await;

    let mut sleep_data = Item {
        job_id: Some(format!("{}:escaped-sleep", source.identity.run_id)),
        kind: KIND_SLEEP.into(),
        payload: Some(
            to_raw_value(&PayloadEdge {
                edge: Edge {
                    incoming: "step".into(),
                    outgoing: "sleep".into(),
                    ..Edge::default()
                },
            })
            .unwrap(),
        ),
        ..start.data.clone()
    };
    sleep_data.metadata.insert("at".into(), json!(future + 123));
    let sleep = queue.enqueue(sleep_data, future, now, None).await.unwrap();
    put_data_before_top_level_deadlines(&store, &queue, &sleep).await;
    let start_before = raw_queue_item(&store, &queue, &start.id).await;
    let sleep_before = raw_queue_item(&store, &queue, &sleep.id).await;

    assert_eq!(wake_cancelled_run(&store, &source).await, 2);
    assert!(
        queue
            .cancel_wake_requested(&source.identity.run_id)
            .await
            .unwrap()
    );
    assert_eq!(
        raw_queue_item(&store, &queue, &start.id).await,
        start_before
    );
    assert_eq!(
        raw_queue_item(&store, &queue, &sleep.id).await,
        sleep_before
    );
    let woken = queue
        .run_jobs(&source.identity.run_id, &source.identity.env_id)
        .await
        .unwrap();
    assert_eq!(woken.len(), 2);
    assert!(woken.iter().all(|item| item.at_ms >= future));
    for item in &woken {
        assert!(
            ready_score(&store, &queue, &source, &item.id)
                .await
                .is_some_and(|score| score <= now as f64 + 100.0)
        );
    }
    assert_eq!(
        woken
            .iter()
            .find(|item| item.data.kind == KIND_SLEEP)
            .unwrap()
            .data
            .metadata
            .get("at"),
        Some(&json!(future + 123))
    );
}

async fn consume_cancelled_items(
    store: &Store,
    db: &Database,
    source: &ScheduleSourceV1,
    queue: &QueueStore<redis::aio::MultiplexedConnection>,
    expected: usize,
) -> Vec<(String, bool)> {
    let finalizer = DirectTerminalFinalizer::new(db.pool.clone(), store.connection().await);
    let pool = db.pool.clone();
    let (seen_tx, mut seen_rx) = mpsc::channel(expected);
    let run = move |info: RunInfo, item: Item| {
        let seen = seen_tx.clone();
        let finalizer = finalizer.clone();
        let pool = pool.clone();
        async move {
            match direct_cancel::finalize_claimed(&pool, &finalizer, &info, &item).await {
                Ok(result) => {
                    seen.send(Ok((item.kind, result.is_some())))
                        .await
                        .map_err(|error| RunError::new(Retry::Always, error.to_string()))?;
                    Ok(())
                }
                Err(error) => {
                    let message = error.to_string();
                    let _ = seen.send(Err(message.clone())).await;
                    Err(RunError::new(Retry::Always, message))
                }
            }
        }
    };
    let (stop_tx, stop_rx) = oneshot::channel();
    let consumer = tokio::spawn(consume(
        queue.clone(),
        ConsumerOptions {
            workers: 8,
            partition_workers: 2,
            poll_tick: Duration::from_millis(10),
            sequential: false,
            scavenger: false,
            ..ConsumerOptions::default()
        },
        run,
        async move {
            let _ = stop_rx.await;
        },
    ));
    let mut handled = Vec::with_capacity(expected);
    for _ in 0..expected {
        let result = tokio::time::timeout(Duration::from_secs(8), seen_rx.recv())
            .await
            .expect("cancel wake did not make native item claimable")
            .unwrap();
        handled.push(result.unwrap_or_else(|error| panic!("cancel finalizer failed: {error}")));
    }
    stop_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(4), consumer)
        .await
        .expect("native queue consumer did not stop")
        .unwrap()
        .unwrap();
    let remaining: Vec<QueueItem> = queue
        .run_jobs(&source.identity.run_id, &source.identity.env_id)
        .await
        .unwrap();
    assert!(remaining.is_empty(), "woken items were not acknowledged");
    handled
}

#[tokio::test]
async fn native_cancel_wake_releases_direct_start_and_sleep_items_to_native_consumer() {
    let (store, db, source, queue, now) = setup().await;
    sqlx::query(
        "INSERT INTO native_run_timeouts
         (run_id, function_id, account_id, start_deadline_ms, finish_ms, started_at_ms)
         VALUES (?, ?, ?, ?, NULL, NULL)",
    )
    .bind(&source.identity.run_id)
    .bind(&source.identity.function_id)
    .bind(&source.identity.account_id)
    .bind(now - 1)
    .execute(&db.pool)
    .await
    .unwrap();

    let mut jobs = queue
        .run_jobs(&source.identity.run_id, &source.identity.env_id)
        .await
        .unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].data.kind, "start");
    let start = jobs.pop().unwrap();
    let future = now + 60_000;
    queue.requeue(start.clone(), future, now).await.unwrap();
    let mut sleep_item = Item {
        job_id: Some(format!("{}:sleep-cancel-proof", source.identity.run_id)),
        kind: KIND_SLEEP.into(),
        payload: Some(
            to_raw_value(&PayloadEdge {
                edge: Edge {
                    incoming: "step".into(),
                    outgoing: "sleep".into(),
                    ..Edge::default()
                },
            })
            .unwrap(),
        ),
        ..start.data.clone()
    };
    sleep_item.metadata.insert("at".into(), json!(future + 123));
    let queued_sleep = queue.enqueue(sleep_item, future, now, None).await.unwrap();
    put_data_before_top_level_deadlines(&store, &queue, &queued_sleep).await;
    let start_raw = raw_queue_item(&store, &queue, &start.id).await;
    let sleep_raw = raw_queue_item(&store, &queue, &queued_sleep.id).await;

    let cancel = cancel_item(&source, "start_timeout", &source.identity.account_id);
    assert!(matches!(
        direct_cancel::handle(&db.pool, &cancel, now).await.unwrap(),
        DirectCancelOutcome::Requested { inserted: true, .. }
    ));
    install_cancel_fences(&store, &source, &start.data.identifier).await;
    assert_eq!(wake_cancelled_run(&store, &source).await, 2);
    assert_eq!(raw_queue_item(&store, &queue, &start.id).await, start_raw);
    assert_eq!(
        raw_queue_item(&store, &queue, &queued_sleep.id).await,
        sleep_raw
    );
    assert!(
        queue
            .cancel_wake_requested(&source.identity.run_id)
            .await
            .unwrap()
    );
    let mut wake_client = ScheduleClient::connect(&store.config).await.unwrap();
    let woken_at = wake_client.server_time_ms().await.unwrap();
    let woken: Vec<QueueItem> = queue
        .run_jobs(&source.identity.run_id, &source.identity.env_id)
        .await
        .unwrap();
    assert_eq!(woken.len(), 2);
    assert!(woken.iter().all(|item| item.at_ms >= future));
    for item in &woken {
        assert!(
            ready_score(&store, &queue, &source, &item.id)
                .await
                .is_some_and(|score| score <= woken_at as f64 + 100.0)
        );
    }
    let woken_sleep = woken
        .iter()
        .find(|item| item.data.kind == KIND_SLEEP)
        .unwrap();
    assert_eq!(
        woken_sleep.data.metadata.get("at"),
        Some(&json!(future + 123)),
        "cancel wake must not rewrite a nested metadata.at value"
    );

    let mut handled = consume_cancelled_items(&store, &db, &source, &queue, 2).await;
    handled.sort_by(|left, right| left.0.cmp(&right.0));
    assert_eq!(
        handled
            .iter()
            .map(|(kind, _)| kind.as_str())
            .collect::<Vec<_>>(),
        vec!["sleep", "start"]
    );
    assert!(
        handled.iter().any(|(_, finalized)| *finalized),
        "the native cancellation owner did not persist a terminal receipt"
    );
    let terminal: (String, i64, i64) = sqlx::query_as(
        "SELECT n.status,
                (SELECT count(*) FROM native_finalizations WHERE run_id = n.run_id),
                (SELECT count(*) FROM function_finishes WHERE run_id = n.run_id AND status = 'Cancelled')
         FROM native_run_status n WHERE n.run_id = ?",
    )
    .bind(support::ulid(&source.identity.run_id).as_slice())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(terminal, ("cancelled".into(), 1, 1));
    let pauses: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_pauses WHERE run_id = ? AND cancel = 1")
            .bind(&source.identity.run_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(
        pauses, 0,
        "terminal projection must retire the cancel pause"
    );
}

#[tokio::test]
async fn consumed_cancel_on_pause_alone_finalizes_native_claim() {
    let (store, db, source, queue, now) = setup().await;
    let start = queue
        .run_jobs(&source.identity.run_id, &source.identity.env_id)
        .await
        .unwrap()
        .into_iter()
        .next()
        .expect("scheduled run should have one start item");
    queue.dequeue(&start).await.unwrap();
    let fence_identifier = start.data.identifier.clone();

    let pause = Pause {
        id: format!("{}-wait", source.identity.run_id),
        workspace_id: source.identity.env_id.clone(),
        identifier: PauseIdentifier {
            run_id: source.identity.run_id.clone(),
            function_id: source.identity.function_id.clone(),
            account_id: source.identity.account_id.clone(),
        },
        outgoing: "step".into(),
        incoming: "wait".into(),
        step_name: "wait".into(),
        opcode: Some("WaitForEvent".into()),
        expires_ms: now + 60_000,
        group_id: start.data.group_id.clone(),
        ..Pause::default()
    };
    let pauses = PauseStore::new(store.connection().await, PauseKeys::default());
    pauses.save(pause.clone()).await.unwrap();
    let pause_item = Item {
        job_id: Some(format!("{}-wait-timeout", source.identity.run_id)),
        kind: KIND_PAUSE.into(),
        payload: Some(
            to_raw_value(&PayloadPauseTimeout {
                pause_id: pause.id.clone(),
                pause,
            })
            .unwrap(),
        ),
        ..start.data
    };
    queue.enqueue(pause_item, now, now, None).await.unwrap();
    let remaining = queue
        .run_jobs(&source.identity.run_id, &source.identity.env_id)
        .await
        .unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].data.kind, KIND_PAUSE);

    sqlx::query(
        "INSERT INTO native_pauses
         (run_id, step_id, function_id, account_id, event_name, trigger_event,
          created_at_ms, expires_at_ms, state, opcode, cancel)
         VALUES (?, 'cancel:0', ?, ?, 'test/cancel', '{}', ?, ?, 'consumed', 'WaitForEvent', 1)",
    )
    .bind(&source.identity.run_id)
    .bind(&source.identity.function_id)
    .bind(&source.identity.account_id)
    .bind(now)
    .bind(now + 60_000)
    .execute(&db.pool)
    .await
    .unwrap();
    let fence_connection = store.connection().await;
    PauseStore::new_direct(fence_connection.clone(), PauseKeys::default())
        .mark_run_fenced(&source.identity.run_id, Duration::from_secs(60))
        .await
        .unwrap();
    native_step_state::run_state::RunStateStore::new_direct(
        fence_connection.clone(),
        RunStateKeys::default(),
    )
    .mark_run_fenced(&fence_identifier, Duration::from_secs(60))
    .await
    .unwrap();
    QueueStore::new_direct(fence_connection, QueueKeys::default())
        .mark_run_fenced(&source.identity.run_id, Duration::from_secs(60))
        .await
        .unwrap();
    assert_eq!(wake_cancelled_run(&store, &source).await, 0);

    let handled = consume_cancelled_items(&store, &db, &source, &queue, 1).await;
    assert_eq!(handled, [(KIND_PAUSE.to_owned(), true)]);
    let terminal: (String, i64, i64) = sqlx::query_as(
        "SELECT n.status,
                (SELECT count(*) FROM native_finalizations WHERE run_id = n.run_id),
                (SELECT count(*) FROM function_finishes WHERE run_id = n.run_id AND status = 'Cancelled')
         FROM native_run_status n WHERE n.run_id = ?",
    )
    .bind(support::ulid(&source.identity.run_id).as_slice())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(terminal, ("cancelled".into(), 1, 1));
    assert!(
        queue
            .run_jobs(&source.identity.run_id, &source.identity.env_id)
            .await
            .unwrap()
            .is_empty(),
        "consumed cancellation must terminalize the paused-only run without resuming it"
    );
    let pauses: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_pauses WHERE run_id = ? AND cancel = 1")
            .bind(&source.identity.run_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(pauses, 0);
}

#[tokio::test]
async fn consumed_singleton_pause_alone_finalizes_native_claim() {
    let (store, db, source, queue, now) = setup().await;
    sqlx::query(
        "INSERT INTO native_pauses
         (run_id, step_id, function_id, account_id, event_name, trigger_event,
          created_at_ms, expires_at_ms, state, opcode, cancel)
         VALUES (?, 'singleton', ?, ?, NULL, '{}', ?, ?, 'consumed', 'WaitForEvent', 1)",
    )
    .bind(&source.identity.run_id)
    .bind(&source.identity.function_id)
    .bind(&source.identity.account_id)
    .bind(now)
    .bind(now + 60_000)
    .execute(&db.pool)
    .await
    .unwrap();
    let start = queue
        .run_jobs(&source.identity.run_id, &source.identity.env_id)
        .await
        .unwrap()
        .into_iter()
        .next()
        .expect("scheduled run should have a start item");
    install_cancel_fences(&store, &source, &start.data.identifier).await;

    let handled = consume_cancelled_items(&store, &db, &source, &queue, 1).await;
    assert_eq!(handled, [("start".to_owned(), true)]);
    let terminal: (String, i64, i64) = sqlx::query_as(
        "SELECT n.status,
                (SELECT count(*) FROM native_finalizations WHERE run_id = n.run_id),
                (SELECT count(*) FROM function_finishes WHERE run_id = n.run_id AND status = 'Cancelled')
         FROM native_run_status n WHERE n.run_id = ?",
    )
    .bind(support::ulid(&source.identity.run_id).as_slice())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(terminal, ("cancelled".into(), 1, 1));
    let pauses: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_pauses WHERE run_id = ? AND cancel = 1")
            .bind(&source.identity.run_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(
        pauses, 0,
        "terminal projection must retire the singleton pause"
    );
}

/// Reports the first completed `EXISTS run_cancel_wake` read for one run.
/// This lets the test place the durable marker strictly after a false poll.
#[derive(Clone)]
struct ObserveCancelCheck {
    inner: MultiplexedConnection,
    key: String,
    first_false: Arc<AtomicBool>,
    observed: mpsc::UnboundedSender<()>,
}

impl ConnectionLike for ObserveCancelCheck {
    fn req_packed_command<'a>(&'a mut self, command: &'a Cmd) -> RedisFuture<'a, Value> {
        Box::pin(async move {
            let is_target = command
                .get_packed_command()
                .windows(self.key.len())
                .any(|part| part == self.key.as_bytes());
            let reply = self.inner.req_packed_command(command).await?;
            if is_target
                && matches!(&reply, Value::Int(0))
                && !self.first_false.swap(true, Ordering::SeqCst)
            {
                let _ = self.observed.send(());
            }
            Ok(reply)
        })
    }

    fn req_packed_commands<'a>(
        &'a mut self,
        commands: &'a Pipeline,
        offset: usize,
        count: usize,
    ) -> RedisFuture<'a, Vec<Value>> {
        self.inner.req_packed_commands(commands, offset, count)
    }

    fn get_db(&self) -> i64 {
        self.inner.get_db()
    }
}

#[tokio::test]
async fn cancel_marker_after_future_lease_wakes_before_original_due_time() {
    let (store, _db, source, queue, _) = setup().await;
    let start = queue
        .run_jobs(&source.identity.run_id, &source.identity.env_id)
        .await
        .unwrap()
        .pop()
        .unwrap();
    // The consumer peeks one second ahead, rounded to the next whole second.
    // Start just after that boundary so the future item is visible on the
    // first partition scan, even under parallel test load.
    let now = current_ms();
    let until_next_second = 1_000 - now.rem_euclid(1_000) + 5;
    tokio::time::sleep(Duration::from_millis(
        u64::try_from(until_next_second).unwrap(),
    ))
    .await;
    let now = current_ms();
    let future = now + 800;
    queue.requeue(start, future, now).await.unwrap();

    let (seen_tx, mut seen_rx) = mpsc::channel(1);
    let (observed_tx, mut observed_rx) = mpsc::unbounded_channel();
    let observed_queue = QueueStore::new(
        ObserveCancelCheck {
            inner: store.connection().await,
            key: queue.keys().run_cancel_wake(&source.identity.run_id),
            first_false: Arc::new(AtomicBool::new(false)),
            observed: observed_tx,
        },
        QueueKeys::default(),
    );
    let run = move |_info, item: Item| {
        let seen = seen_tx.clone();
        async move {
            seen.send(item.kind)
                .await
                .map_err(|error| RunError::new(Retry::Always, error.to_string()))?;
            Ok(())
        }
    };
    let (stop_tx, stop_rx) = oneshot::channel();
    let consumer = tokio::spawn(consume(
        observed_queue,
        ConsumerOptions {
            workers: 8,
            partition_workers: 2,
            poll_tick: Duration::from_millis(10),
            sequential: false,
            scavenger: false,
            ..ConsumerOptions::default()
        },
        run,
        async move {
            let _ = stop_rx.await;
        },
    ));

    tokio::time::timeout(Duration::from_secs(2), observed_rx.recv())
        .await
        .expect("future item did not complete its first false cancel-marker read")
        .expect("cancel-marker observer closed before its first read");
    assert!(
        current_ms() < future,
        "marker read happened after item due time"
    );
    assert!(seen_rx.try_recv().is_err());

    assert_eq!(wake_cancelled_run(&store, &source).await, 0);
    assert!(
        queue
            .cancel_wake_requested(&source.identity.run_id)
            .await
            .unwrap()
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_millis(500), seen_rx.recv())
            .await
            .expect("cancel marker was not noticed during the bounded wait")
            .unwrap(),
        "start"
    );

    stop_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(4), consumer)
        .await
        .expect("native queue consumer did not stop")
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn zset_only_cancel_wake_claims_but_still_delays_the_native_sleep() {
    let (store, db, source, queue, now) = setup().await;
    sqlx::query(
        "INSERT INTO native_run_timeouts
         (run_id, function_id, account_id, start_deadline_ms, finish_ms, started_at_ms)
         VALUES (?, ?, ?, ?, NULL, NULL)",
    )
    .bind(&source.identity.run_id)
    .bind(&source.identity.function_id)
    .bind(&source.identity.account_id)
    .bind(now - 1)
    .execute(&db.pool)
    .await
    .unwrap();
    let mut jobs = queue
        .run_jobs(&source.identity.run_id, &source.identity.env_id)
        .await
        .unwrap();
    let start = jobs.pop().unwrap();
    let future = now + 60_000;
    queue.requeue(start.clone(), future, now).await.unwrap();
    let sleep_item = Item {
        job_id: Some(format!("{}:sleep-score-only", source.identity.run_id)),
        kind: KIND_SLEEP.into(),
        payload: Some(
            to_raw_value(&PayloadEdge {
                edge: Edge {
                    incoming: "step".into(),
                    outgoing: "sleep".into(),
                    ..Edge::default()
                },
            })
            .unwrap(),
        ),
        ..start.data
    };
    queue.enqueue(sleep_item, future, now, None).await.unwrap();
    let cancel = cancel_item(&source, "start_timeout", &source.identity.account_id);
    assert!(matches!(
        direct_cancel::handle(&db.pool, &cancel, now).await.unwrap(),
        DirectCancelOutcome::Requested { inserted: true, .. }
    ));
    assert_eq!(
        wake_cancelled_run_with_script(&store, &source, ZSET_ONLY_CANCEL_WAKE).await,
        2
    );

    let (seen_tx, mut seen_rx) = mpsc::channel(1);
    let run = move |_info, item: Item| {
        let seen = seen_tx.clone();
        async move {
            seen.send(item.kind)
                .await
                .map_err(|error| RunError::new(Retry::Always, error.to_string()))?;
            Ok(())
        }
    };
    let consumer = tokio::spawn(consume(
        queue.clone(),
        ConsumerOptions {
            workers: 8,
            partition_workers: 2,
            poll_tick: Duration::from_millis(10),
            sequential: false,
            scavenger: false,
            ..ConsumerOptions::default()
        },
        run,
        std::future::pending(),
    ));
    let lease_deadline = tokio::time::Instant::now() + Duration::from_secs(4);
    loop {
        let items = queue
            .run_jobs(&source.identity.run_id, &source.identity.env_id)
            .await
            .unwrap();
        if items.iter().any(|item| item.lease_id.is_some()) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < lease_deadline,
            "native consumer did not lease a woken item"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(300), seen_rx.recv())
            .await
            .is_err(),
        "score-only wake unexpectedly bypassed the item's stored future time"
    );
    consumer.abort();
    let _ = consumer.await;
}
