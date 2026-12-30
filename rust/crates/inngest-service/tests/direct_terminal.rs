//! Isolated direct terminal receipt integration. The live service owner remains
//! on its existing path; this test drives one real native queue lease into the
//! lease-fenced receipt and SQL projection boundary.
mod support;

use axum::{
    Router,
    body::{Body, Bytes, to_bytes},
    extract::State,
    http::{Request, header},
    routing::post,
};
use inngest_service::{
    AppState, Config, ServerKind, ValkeyConfig,
    direct_worker::{DirectRequestAdapter, DirectRunFailure, DirectRunOutcome},
    executor::Executor,
    schedule_dispatch::{
        direct::DirectScheduleConsumer,
        effect_dispatch::direct_terminal::{
            DirectTerminalEnd, DirectTerminalFaultPoint, DirectTerminalFaults,
            DirectTerminalFinalizer, DirectTerminalIdentitySource,
        },
    },
};
use native_step_state::{
    pause_store::{PauseKeys, PauseStore},
    queue_consumer::{ConsumerOptions, Retry, RunError, consume},
    queue_store::{QueueKeys, QueueStore},
    run_state::{RunStateKeys, RunStateStore},
    schedule::ScheduleClient,
    terminal::{TerminalHistoryResultV1, TerminalOutputV1},
};
use redis::aio::MultiplexedConnection;
use serde_json::{Value, json};
use std::{
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use support::{Database, Store, source, ulid};
use tokio::sync::{Notify, oneshot};
use tower::ServiceExt;

async fn schedule_one(
    store: &Store,
    db: &Database,
) -> (
    native_step_state::schedule::ScheduleSourceV1,
    QueueStore<MultiplexedConnection>,
) {
    schedule_one_with_uri(store, db, None).await
}

async fn schedule_one_with_uri(
    store: &Store,
    db: &Database,
    step_uri: Option<String>,
) -> (
    native_step_state::schedule::ScheduleSourceV1,
    QueueStore<MultiplexedConnection>,
) {
    schedule_one_with_uri_and_retries(store, db, step_uri, 0).await
}

async fn schedule_one_with_uri_and_retries(
    store: &Store,
    db: &Database,
    step_uri: Option<String>,
    retries: u32,
) -> (
    native_step_state::schedule::ScheduleSourceV1,
    QueueStore<MultiplexedConnection>,
) {
    let mut client = ScheduleClient::connect(&store.config).await.unwrap();
    let now = client.server_time_ms().await.unwrap();
    let mut source = source(now);
    source.function.retries = retries;
    if let Some(step_uri) = step_uri {
        source.function.step_uri = step_uri;
    }
    let run = ulid(&source.identity.run_id);
    let event_id = ulid(&source.internal_event_id);
    sqlx::query(
        "INSERT INTO function_runs(run_id,function_id,function_version,event_id,workspace_id)
         VALUES (?, ?, ?, ?, ?)",
    )
    .bind(run.as_slice())
    .bind(&source.identity.function_id)
    .bind(i64::from(source.function.version))
    .bind(event_id.as_slice())
    .bind(&source.identity.env_id)
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO native_run_status(run_id,function_id,event_internal_id,status)
         VALUES (?, ?, ?, 'queued')",
    )
    .bind(run.as_slice())
    .bind(&source.identity.function_id)
    .bind(event_id.as_slice())
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO events(internal_id,event_id,event_name,event_data,event_user,event_v,event_ts)
         VALUES (?, ?, ?, ?, ?, ?, strftime('%Y-%m-%dT%H:%M:%fZ', ? / 1000.0,'unixepoch'))",
    )
    .bind(event_id.as_slice())
    .bind(&source.event.id)
    .bind(&source.event.name)
    .bind(source.event.data.to_string())
    .bind(source.event.user.to_string())
    .bind(&source.event.v)
    .bind(source.event.ts)
    .execute(&db.pool)
    .await
    .unwrap();
    let outbox_id = sqlx::query(
        "INSERT INTO native_outbox(account_id,workspace_id,dedupe_key,kind,payload)
         VALUES (?, ?, ?, 'schedule_run', ?)",
    )
    .bind(&source.identity.account_id)
    .bind(&source.identity.env_id)
    .bind(format!("schedule:{}", source.identity.run_id))
    .bind(String::from_utf8(source.to_bytes().unwrap()).unwrap())
    .execute(&db.pool)
    .await
    .unwrap()
    .last_insert_rowid();

    let connection = store.connection().await;
    let queue = QueueStore::new(connection.clone(), QueueKeys::default());
    let consumer = DirectScheduleConsumer::new(db.pool.clone(), connection);
    assert_eq!(
        consumer.dispatch_next().await.unwrap(),
        inngest_service::schedule_dispatch::direct::DirectScheduleOutcome::Applied { outbox_id }
    );
    (source, queue)
}

async fn mark_cancel_fence(store: &Store, run_id: &str) {
    QueueStore::new_direct(store.connection().await, QueueKeys::default())
        .mark_run_fenced(run_id, Duration::from_secs(60))
        .await
        .unwrap();
}

async fn mark_all_cancel_fences(
    store: &Store,
    source: &native_step_state::schedule::ScheduleSourceV1,
) {
    mark_all_cancel_fences_on_connection(store.connection().await, source).await;
}

async fn mark_all_cancel_fences_on_connection(
    connection: MultiplexedConnection,
    source: &native_step_state::schedule::ScheduleSourceV1,
) {
    let identifier = native_step_state::run_state::Identifier {
        run_id: source.identity.run_id.clone(),
        function_id: source.identity.function_id.clone(),
        account_id: source.identity.account_id.clone(),
        ..Default::default()
    };
    RunStateStore::new_direct(connection.clone(), RunStateKeys::default())
        .mark_run_fenced(&identifier, Duration::from_secs(60))
        .await
        .unwrap();
    PauseStore::new_direct(connection.clone(), PauseKeys::default())
        .mark_run_fenced(&source.identity.run_id, Duration::from_secs(60))
        .await
        .unwrap();
    QueueStore::new_direct(connection, QueueKeys::default())
        .mark_run_fenced(&source.identity.run_id, Duration::from_secs(60))
        .await
        .unwrap();
}

async fn prepare_cancel_fence(
    store: &Store,
    db: &Database,
    source: &native_step_state::schedule::ScheduleSourceV1,
) {
    sqlx::query(
        "INSERT OR IGNORE INTO apps(id,name,sdk_language,sdk_version,status,checksum,url)
         VALUES(?,'direct-terminal-test','js','3.0.0','ok','direct-terminal-test',?)",
    )
    .bind(&source.identity.app_id)
    .bind(&source.function.step_uri)
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT OR IGNORE INTO functions(id,app_id,name,slug,config)
         VALUES(?,?,'direct-terminal-test','direct-terminal-test','{}')",
    )
    .bind(&source.identity.function_id)
    .bind(&source.identity.app_id)
    .execute(&db.pool)
    .await
    .unwrap();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    sqlx::query(
        "INSERT OR IGNORE INTO native_pauses
         (run_id, step_id, function_id, account_id, event_name, expression, trigger_event,
          created_at_ms, expires_at_ms, state, cancel)
         VALUES (?, 'cancel:0', ?, ?, NULL, NULL, '{}', ?, ?, 'consumed', 1)",
    )
    .bind(&source.identity.run_id)
    .bind(&source.identity.function_id)
    .bind(&source.identity.account_id)
    .bind(now)
    .bind(now)
    .execute(&db.pool)
    .await
    .unwrap();
    mark_all_cancel_fences(store, source).await;
}

async fn register_timeout_config(
    db: &Database,
    source: &native_step_state::schedule::ScheduleSourceV1,
    start: &str,
    finish: &str,
) {
    sqlx::query(
        "INSERT INTO apps(id,name,sdk_language,sdk_version,status,checksum,url)
         VALUES(?,'direct-timeout-test','js','3.0.0','ok','timeout-test',?)",
    )
    .bind(&source.identity.app_id)
    .bind(&source.function.step_uri)
    .execute(&db.pool)
    .await
    .unwrap();
    let config = serde_json::json!({
        "timeouts": {"start": start, "finish": finish},
    });
    sqlx::query(
        "INSERT INTO functions(id,app_id,name,slug,config)
         VALUES(?,?,'direct-timeout-test','direct-timeout-test',?)",
    )
    .bind(&source.identity.function_id)
    .bind(&source.identity.app_id)
    .bind(config.to_string())
    .execute(&db.pool)
    .await
    .unwrap();
}

fn consumer_options() -> ConsumerOptions {
    ConsumerOptions {
        workers: 8,
        partition_workers: 2,
        poll_tick: Duration::from_millis(10),
        sequential: false,
        scavenger: false,
        retry_interval: Some(Duration::from_millis(10)),
        ..ConsumerOptions::default()
    }
}

#[derive(Clone)]
struct FixedIdentitySource {
    now_ms: i64,
    next_id: Arc<AtomicUsize>,
}
impl DirectTerminalIdentitySource for FixedIdentitySource {
    fn now_ms(&self) -> Option<i64> {
        Some(self.now_ms)
    }

    fn random_ulid(&self, now_ms: i64) -> Option<[u8; 16]> {
        let sequence = self.next_id.fetch_add(1, Ordering::SeqCst) as u128 + 1;
        let mut bytes = [0; 16];
        bytes[..6].copy_from_slice(&((now_ms as u64).to_be_bytes())[2..]);
        bytes[6..].copy_from_slice(&sequence.to_be_bytes()[6..]);
        Some(bytes)
    }
}

#[derive(Clone)]
struct ScriptedSdk {
    calls: Arc<AtomicUsize>,
}

async fn scripted_sdk(
    State(state): State<ScriptedSdk>,
    _body: Bytes,
) -> axum::http::Response<axum::body::Body> {
    let response = match state.calls.fetch_add(1, Ordering::SeqCst) {
        0 => r#"[{"op":"StepRun","id":"first","name":"first","data":{"ok":true}}]"#,
        1 => r#"[{"id":"nap","op":"Sleep","name":"1s","displayName":"nap"}]"#,
        _ => r#"[{"op":"RunComplete","data":{"done":true}}]"#,
    };
    axum::http::Response::builder()
        .status(axum::http::StatusCode::PARTIAL_CONTENT)
        .header(header::CONTENT_TYPE, "application/json")
        .header("x-inngest-sdk", "inngest-js:v3.0.0")
        .header("x-inngest-req-version", "2")
        .body(axum::body::Body::from(response))
        .unwrap()
}

async fn serve_scripted_sdk(calls: Arc<AtomicUsize>) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = Router::new()
        .route("/serve", post(scripted_sdk))
        .with_state(ScriptedSdk { calls });
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (address, task)
}

#[derive(Clone)]
struct BlockingSdk {
    calls: Arc<AtomicUsize>,
    requested: Arc<Notify>,
    release: Arc<Notify>,
}

async fn blocking_sdk(
    State(state): State<BlockingSdk>,
    _body: Bytes,
) -> axum::http::Response<axum::body::Body> {
    state.calls.fetch_add(1, Ordering::SeqCst);
    state.requested.notify_one();
    state.release.notified().await;
    axum::http::Response::builder()
        .status(axum::http::StatusCode::PARTIAL_CONTENT)
        .header(header::CONTENT_TYPE, "application/json")
        .header("x-inngest-sdk", "inngest-js:v3.0.0")
        .header("x-inngest-req-version", "2")
        .body(axum::body::Body::from(
            r#"[{"op":"RunComplete","data":{"done":true}}]"#,
        ))
        .unwrap()
}

async fn serve_blocking_sdk(state: BlockingSdk) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = Router::new()
        .route("/serve", post(blocking_sdk))
        .with_state(state);
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (address, task)
}

fn terminal_output(output: sdk_transport::sdk_response::ParsedOutput) -> TerminalOutputV1 {
    use sdk_transport::sdk_response::ParsedOutput;
    match output {
        ParsedOutput::Empty => TerminalOutputV1::Empty,
        ParsedOutput::Object(bytes) => {
            TerminalOutputV1::Object(String::from_utf8(bytes).expect("object output is UTF-8"))
        }
        ParsedOutput::RawJson(bytes) => {
            TerminalOutputV1::RawJson(String::from_utf8(bytes).expect("JSON output is UTF-8"))
        }
        ParsedOutput::Text(text) => TerminalOutputV1::Text(text),
    }
}

fn failure_json(failure: &DirectRunFailure) -> String {
    serde_json::json!({"name":"Error","message":format!("{failure:?}")}).to_string()
}

async fn executor(store: &Store) -> Executor<MultiplexedConnection> {
    let connection = store.connection().await;
    Executor {
        state: RunStateStore::new(connection.clone(), RunStateKeys::default()),
        queue: QueueStore::new(connection.clone(), QueueKeys::default()),
        pauses: PauseStore::new(connection, PauseKeys::default()),
    }
}

async fn terminal_counts(
    db: &Database,
    run: &[u8; 16],
    native_status: &str,
    finish_status: &str,
) -> (i64, i64, Option<String>) {
    let status: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM native_run_status WHERE run_id = ? AND status = ?",
    )
    .bind(run.as_slice())
    .bind(native_status)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let finishes: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM function_finishes WHERE run_id = ? AND status = ?",
    )
    .bind(run.as_slice())
    .bind(finish_status)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let payload: Option<String> =
        sqlx::query_scalar("SELECT payload FROM native_finalizations WHERE run_id = ?")
            .bind(run.as_slice())
            .fetch_optional(&db.pool)
            .await
            .unwrap();
    (status, finishes, payload)
}

async fn assert_direct_finish_receipt(
    db: &Database,
    source: &native_step_state::schedule::ScheduleSourceV1,
    terminal_payload: Option<&str>,
    expected_count: usize,
) {
    let rows: Vec<(Vec<u8>, String, String)> = sqlx::query_as(
        "SELECT d.event_internal_id, d.account_id, d.workspace_id
         FROM native_direct_event_deliveries d
         JOIN events e ON e.internal_id = d.event_internal_id
         WHERE e.event_name = 'inngest/function.finished'
         ORDER BY d.id",
    )
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert_eq!(rows.len(), expected_count);
    if expected_count == 0 {
        return;
    }
    let terminal: Value = serde_json::from_str(terminal_payload.unwrap()).unwrap();
    let generated = terminal["generated_events"]
        .as_array()
        .unwrap()
        .iter()
        .find(|generated| {
            generated["delivery_event_json"]
                .as_str()
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                .is_some_and(|event| event["name"] == "inngest/function.finished")
        })
        .expect("terminal payload retains a function.finished event");
    let internal_id = generated["internal_id"].as_str().unwrap();
    assert_eq!(rows[0].0.as_slice(), ulid(internal_id).as_slice());
    assert_eq!(rows[0].1.as_str(), source.identity.account_id.as_str());
    assert_eq!(rows[0].2.as_str(), source.identity.env_id.as_str());
}

async fn run_injected_fault_case(point: DirectTerminalFaultPoint, already_projected: bool) {
    let store = Store::start().await;
    let db = Database::open(&store).await;
    let (source, queue) = schedule_one(&store, &db).await;
    let next_id = Arc::new(AtomicUsize::new(0));
    let identity = FixedIdentitySource {
        now_ms: source.received_at_ms.saturating_add(1000),
        next_id: next_id.clone(),
    };
    let faults = DirectTerminalFaults::default();
    faults.fail_once(point);
    let finalizer = DirectTerminalFinalizer::new(db.pool.clone(), store.connection().await)
        .with_identity_source(Arc::new(identity))
        .with_faults(faults);
    let (failed_tx, failed_rx) = oneshot::channel();
    let failed_tx = Arc::new(Mutex::new(Some(failed_tx)));
    let (done_tx, done_rx) = oneshot::channel::<Result<bool, String>>();
    let done_tx = Arc::new(Mutex::new(Some(done_tx)));
    let release = Arc::new(Notify::new());
    let first = Arc::new(AtomicBool::new(true));
    let callback_finalizer = finalizer.clone();
    let callback_release = release.clone();
    let run = move |info: native_step_state::queue_consumer::RunInfo,
                    item: native_step_state::queue_item::Item| {
        let finalizer = callback_finalizer.clone();
        let failed_tx = failed_tx.clone();
        let done_tx = done_tx.clone();
        let release = callback_release.clone();
        let first = first.clone();
        async move {
            let end = || {
                DirectTerminalEnd::Completed(TerminalOutputV1::Object(r#"{"answer":42}"#.into()))
            };
            let result = finalizer.finish_claimed(&info, &item, end()).await;
            if first.swap(false, Ordering::SeqCst) {
                let message = result
                    .as_ref()
                    .err()
                    .map(ToString::to_string)
                    .unwrap_or_else(|| "fault point did not fail".into());
                if let Some(sender) = failed_tx.lock().unwrap().take() {
                    let _ = sender.send(message);
                }
                release.notified().await;
                let replay = finalizer.finish_claimed(&info, &item, end()).await;
                if let Some(sender) = done_tx.lock().unwrap().take() {
                    let _ = sender.send(
                        replay
                            .as_ref()
                            .map(|result| result.replayed)
                            .map_err(ToString::to_string),
                    );
                }
                return replay
                    .map(|_| ())
                    .map_err(|error| RunError::new(Retry::Always, error.to_string()));
            }
            result
                .map(|_| ())
                .map_err(|error| RunError::new(Retry::Always, error.to_string()))
        }
    };
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let consumer = tokio::spawn(consume(queue, consumer_options(), run, async move {
        let _ = shutdown_rx.await;
    }));
    let message = tokio::time::timeout(Duration::from_secs(8), failed_rx)
        .await
        .expect("injected boundary was not reached")
        .unwrap();
    assert!(
        message.contains("injected direct terminal fault"),
        "{message}"
    );
    let run_id = ulid(&source.identity.run_id);
    let initial = terminal_counts(&db, &run_id, "completed", "Completed").await;
    if already_projected {
        assert_eq!((initial.0, initial.1), (1, 1));
    } else {
        assert_eq!((initial.0, initial.1, initial.2.as_deref()), (0, 0, None));
    }
    assert_direct_finish_receipt(
        &db,
        &source,
        initial.2.as_deref(),
        usize::from(already_projected),
    )
    .await;
    let mut connection = store.connection().await;
    let pending: i64 = redis::cmd("ZCARD")
        .arg("{queue}:direct:terminal:pending")
        .query_async(&mut connection)
        .await
        .unwrap();
    assert_eq!(pending, 1);

    if already_projected {
        // The same-transaction post-audit is redundant on a read-only replay,
        // but the pre-audit must still catch out-of-band corruption anywhere
        // in terminal retention storage.
        let run_bytes = ulid(&source.identity.run_id);
        let status_target: Vec<u8> = sqlx::query_scalar(
            "SELECT target_id FROM native_terminal_links
             WHERE receipt_run_id = ? AND kind = 'status' AND role = 'parent'",
        )
        .bind(run_bytes.as_slice())
        .fetch_one(&db.pool)
        .await
        .unwrap();
        let link_guard: String = sqlx::query_scalar(
            "SELECT sql FROM sqlite_master WHERE type = 'trigger'
             AND name = 'native_terminal_link_update'",
        )
        .fetch_one(&db.pool)
        .await
        .unwrap();
        sqlx::raw_sql("DROP TRIGGER native_terminal_link_update")
            .execute(&db.pool)
            .await
            .unwrap();
        let corrupted = sqlx::query(
            "UPDATE native_terminal_links SET target_id = ?
             WHERE receipt_run_id = ? AND kind = 'status' AND role = 'parent'",
        )
        .bind(vec![0_u8; 16])
        .bind(run_bytes.as_slice())
        .execute(&db.pool)
        .await
        .unwrap();
        assert_eq!(corrupted.rows_affected(), 1);
        assert!(
            finalizer.recover_pending_page(8).await.is_err(),
            "already-projected receipt replay must retain global corruption detection"
        );
        sqlx::query(
            "UPDATE native_terminal_links SET target_id = ?
             WHERE receipt_run_id = ? AND kind = 'status' AND role = 'parent'",
        )
        .bind(status_target)
        .bind(run_bytes.as_slice())
        .execute(&db.pool)
        .await
        .unwrap();
        sqlx::raw_sql(sqlx::AssertSqlSafe(link_guard))
            .execute(&db.pool)
            .await
            .unwrap();
    }

    assert_eq!(finalizer.recover_pending_page(8).await.unwrap(), 1);
    let recovered = terminal_counts(&db, &run_id, "completed", "Completed").await;
    assert_eq!((recovered.0, recovered.1), (1, 1));
    assert_direct_finish_receipt(&db, &source, recovered.2.as_deref(), 1).await;
    release.notify_one();
    assert!(
        tokio::time::timeout(Duration::from_secs(8), done_rx)
            .await
            .expect("exact terminal receipt was not replayed")
            .unwrap()
            .unwrap()
    );
    assert_eq!(next_id.load(Ordering::SeqCst), 2);
    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(4), consumer)
        .await
        .expect("native queue consumer did not stop")
        .unwrap()
        .unwrap();
    assert_eq!(
        terminal_counts(&db, &run_id, "completed", "Completed")
            .await
            .0,
        1
    );
    let final_counts = terminal_counts(&db, &run_id, "completed", "Completed").await;
    assert_direct_finish_receipt(&db, &source, final_counts.2.as_deref(), 1).await;
}

#[tokio::test]
async fn terminal_receipt_replays_after_lost_redis_and_sql_replies() {
    run_injected_fault_case(DirectTerminalFaultPoint::AfterReceiptWrite, false).await;
    run_injected_fault_case(DirectTerminalFaultPoint::AfterSqlProjection, true).await;
}

#[tokio::test]
async fn legacy_owned_run_is_rejected_before_receipt_write() {
    let store = Store::start().await;
    let db = Database::open(&store).await;
    let (source, queue) = schedule_one(&store, &db).await;
    sqlx::query("DROP TRIGGER native_run_owners_owner_guard")
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE native_run_owners SET owner = 'legacy' WHERE run_id = ?")
        .bind(&source.identity.run_id)
        .execute(&db.pool)
        .await
        .unwrap();
    let finalizer = DirectTerminalFinalizer::new(db.pool.clone(), store.connection().await);
    let (done_tx, done_rx) = oneshot::channel();
    let done_tx = Arc::new(Mutex::new(Some(done_tx)));
    let run = move |info: native_step_state::queue_consumer::RunInfo,
                    item: native_step_state::queue_item::Item| {
        let finalizer = finalizer.clone();
        let done_tx = done_tx.clone();
        async move {
            let result = finalizer
                .finish_claimed(&info, &item, DirectTerminalEnd::Cancelled)
                .await;
            if let Some(sender) = done_tx.lock().unwrap().take() {
                let _ =
                    sender.send(result.as_ref().err().is_some_and(|error| {
                        error.to_string().contains("direct terminal ownership")
                    }));
            }
            Ok(())
        }
    };
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let consumer = tokio::spawn(consume(queue, consumer_options(), run, async move {
        let _ = shutdown_rx.await;
    }));
    assert!(
        tokio::time::timeout(Duration::from_secs(8), done_rx)
            .await
            .expect("legacy owner was not checked")
            .unwrap()
    );
    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(4), consumer)
        .await
        .expect("native queue consumer did not stop")
        .unwrap()
        .unwrap();

    let mut connection = store.connection().await;
    let run_id = &source.identity.run_id;
    let receipt: Option<String> = redis::cmd("HGET")
        .arg("{queue}:direct:terminal:receipts")
        .arg(run_id)
        .query_async(&mut connection)
        .await
        .unwrap();
    assert_eq!(receipt, None);
    let pending: i64 = redis::cmd("ZCARD")
        .arg("{queue}:direct:terminal:pending")
        .query_async(&mut connection)
        .await
        .unwrap();
    assert_eq!(pending, 0);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM native_finalizations")
            .fetch_one(&db.pool)
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn mismatched_app_id_is_rejected_before_receipt_write() {
    let store = Store::start().await;
    let db = Database::open(&store).await;
    let (source, queue) = schedule_one(&store, &db).await;
    let finalizer = DirectTerminalFinalizer::new(db.pool.clone(), store.connection().await);
    let (done_tx, done_rx) = oneshot::channel();
    let done_tx = Arc::new(Mutex::new(Some(done_tx)));
    let run = move |info, mut item: native_step_state::queue_item::Item| {
        let finalizer = finalizer.clone();
        let done_tx = done_tx.clone();
        async move {
            item.identifier.app_id = "foreign-app".into();
            let result = finalizer
                .finish_claimed(&info, &item, DirectTerminalEnd::Cancelled)
                .await;
            if let Some(sender) = done_tx.lock().unwrap().take() {
                let _ =
                    sender.send(result.as_ref().err().is_some_and(|error| {
                        error.to_string().contains("retained function source")
                    }));
            }
            Ok(())
        }
    };
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let consumer = tokio::spawn(consume(queue, consumer_options(), run, async move {
        let _ = shutdown_rx.await;
    }));
    assert!(
        tokio::time::timeout(Duration::from_secs(8), done_rx)
            .await
            .expect("mismatched app ID was not checked")
            .unwrap()
    );
    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(4), consumer)
        .await
        .expect("native queue consumer did not stop")
        .unwrap()
        .unwrap();

    let mut connection = store.connection().await;
    let receipt: Option<String> = redis::cmd("HGET")
        .arg("{queue}:direct:terminal:receipts")
        .arg(&source.identity.run_id)
        .query_async(&mut connection)
        .await
        .unwrap();
    assert_eq!(receipt, None);
    let pending: i64 = redis::cmd("ZCARD")
        .arg("{queue}:direct:terminal:pending")
        .query_async(&mut connection)
        .await
        .unwrap();
    assert_eq!(pending, 0);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM native_finalizations")
            .fetch_one(&db.pool)
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn direct_sdk_start_step_sleep_complete_projects_one_terminal() {
    let calls = Arc::new(AtomicUsize::new(0));
    let (address, server) = serve_scripted_sdk(calls.clone()).await;
    let store = Store::start().await;
    let db = Database::open(&store).await;
    let (source, queue) =
        schedule_one_with_uri(&store, &db, Some(format!("http://{address}/serve"))).await;
    let executor = executor(&store).await;
    let adapter = DirectRequestAdapter::new(
        db.pool.clone(),
        executor.clone(),
        sdk_transport::sdk_http::AddressPolicy::AllowLoopback,
        b"direct-terminal-test-key",
    );
    let finalizer = DirectTerminalFinalizer::new(db.pool.clone(), store.connection().await);
    let (done_tx, done_rx) = oneshot::channel();
    let done_tx = Arc::new(Mutex::new(Some(done_tx)));
    let run = move |info: native_step_state::queue_consumer::RunInfo,
                    item: native_step_state::queue_item::Item| {
        let adapter = adapter.clone();
        let finalizer = finalizer.clone();
        let done_tx = done_tx.clone();
        async move {
            match adapter.handle(info.clone(), item.clone()).await? {
                DirectRunOutcome::NoRequest | DirectRunOutcome::Continued => Ok(()),
                DirectRunOutcome::Cancelled => {
                    let result = finalizer
                        .finish_claimed(&info, &item, DirectTerminalEnd::Cancelled)
                        .await;
                    result
                        .map(|_| ())
                        .map_err(|error| RunError::new(Retry::Always, error.to_string()))
                }
                DirectRunOutcome::Completed { output, .. } => {
                    let result = finalizer
                        .finish_claimed(
                            &info,
                            &item,
                            DirectTerminalEnd::Completed(terminal_output(output)),
                        )
                        .await;
                    if let Some(sender) = done_tx.lock().unwrap().take() {
                        let _ = sender.send(
                            result
                                .as_ref()
                                .map(|result| result.terminal.clone())
                                .map_err(ToString::to_string),
                        );
                    }
                    result
                        .map(|_| ())
                        .map_err(|error| RunError::new(Retry::Always, error.to_string()))
                }
                DirectRunOutcome::Failed { failure, .. } => {
                    let result = finalizer
                        .finish_claimed(
                            &info,
                            &item,
                            DirectTerminalEnd::Failed {
                                output: TerminalOutputV1::Absent,
                                error_json: failure_json(&failure),
                            },
                        )
                        .await;
                    if let Some(sender) = done_tx.lock().unwrap().take() {
                        let _ = sender.send(
                            result
                                .as_ref()
                                .map(|result| result.terminal.clone())
                                .map_err(ToString::to_string),
                        );
                    }
                    result
                        .map(|_| ())
                        .map_err(|error| RunError::new(Retry::Always, error.to_string()))
                }
            }
        }
    };
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let consumer = tokio::spawn(consume(queue, consumer_options(), run, async move {
        let _ = shutdown_rx.await;
    }));
    let terminal = tokio::time::timeout(Duration::from_secs(8), done_rx)
        .await
        .expect("SDK run did not finish through its sleep")
        .unwrap()
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(terminal.payload().status.as_str(), "Completed");
    assert_eq!(terminal.payload().finish_output, r#"{"done":true}"#);
    let (status, finishes, payload) = terminal_counts(
        &db,
        &ulid(&source.identity.run_id),
        "completed",
        "Completed",
    )
    .await;
    assert_eq!((status, finishes), (1, 1));
    assert_eq!(payload.unwrap().as_bytes(), terminal.as_bytes());
    let trace_status: Option<i64> =
        sqlx::query_scalar("SELECT status FROM trace_runs WHERE run_id = ?")
            .bind(&source.identity.run_id)
            .fetch_optional(&db.pool)
            .await
            .unwrap();
    assert_eq!(trace_status, Some(300));
    let spans: Vec<(String, String)> =
        sqlx::query_as("SELECT status, attributes FROM spans WHERE run_id = ?")
            .bind(&source.identity.run_id)
            .fetch_all(&db.pool)
            .await
            .unwrap();
    let step_status = spans.iter().find_map(|(status, attributes)| {
        let attributes: Value = serde_json::from_str(attributes).ok()?;
        (attributes["step.id"] == "first").then_some(status.as_str())
    });
    let sleep_status = spans.iter().find_map(|(status, attributes)| {
        let attributes: Value = serde_json::from_str(attributes).ok()?;
        (attributes["step.id"] == "nap").then_some(status.as_str())
    });
    assert_eq!(step_status, Some("Completed"));
    assert_eq!(sleep_status, Some("Completed"));
    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(4), consumer)
        .await
        .expect("native queue consumer did not stop")
        .unwrap()
        .unwrap();
    server.abort();
}

#[tokio::test]
async fn failed_terminal_projects_failed_and_finished_event_pair() {
    let store = Store::start().await;
    let db = Database::open(&store).await;
    let (source, queue) = schedule_one(&store, &db).await;
    let listener_app = uuid::Uuid::new_v4().to_string();
    let listener_id = uuid::Uuid::new_v4().to_string();
    sqlx::query(
        "INSERT INTO apps(id,name,sdk_language,sdk_version,status,checksum,url)
         VALUES(?,'failure-listener','js','3.0.0','ok','failure-listener','http://127.0.0.1:9999')",
    )
    .bind(&listener_app)
    .execute(&db.pool)
    .await
    .unwrap();
    let listener_config = serde_json::json!({
        "id": listener_id,
        "fv": 1,
        "name": "failure-listener",
        "slug": "failure-listener",
        "triggers": [
            {"event": "inngest/function.finished"},
            {"event": "inngest/function.failed"}
        ],
        "steps": [{"id": "step", "name": "step", "uri": "http://127.0.0.1:9999/handler"}]
    });
    sqlx::query("INSERT INTO functions(id,app_id,name,slug,config) VALUES(?,?,'failure-listener','failure-listener',?)")
        .bind(&listener_id)
        .bind(&listener_app)
        .bind(listener_config.to_string())
        .execute(&db.pool)
        .await
        .unwrap();

    let finalizer = DirectTerminalFinalizer::new(db.pool.clone(), store.connection().await);
    let (done_tx, done_rx) = oneshot::channel();
    let done_tx = Arc::new(Mutex::new(Some(done_tx)));
    let run = move |info: native_step_state::queue_consumer::RunInfo,
                    item: native_step_state::queue_item::Item| {
        let finalizer = finalizer.clone();
        let done_tx = done_tx.clone();
        async move {
            let result = finalizer
                .finish_claimed(
                    &info,
                    &item,
                    DirectTerminalEnd::Failed {
                        output: TerminalOutputV1::RawJson(
                            r#"{"error":{"error":"function failed","name":"Error","message":"function failed"}}"#.into(),
                        ),
                        error_json: r#"{"error":"function failed","message":"function failed","name":"Error"}"#.into(),
                    },
                )
                .await;
            let outcome = result
                .as_ref()
                .map(|result| result.terminal.clone())
                .map_err(ToString::to_string);
            if let Some(sender) = done_tx.lock().unwrap().take() {
                let _ = sender.send(outcome);
            }
            result
                .map(|_| ())
                .map_err(|error| RunError::new(Retry::Always, error.to_string()))
        }
    };
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let consumer = tokio::spawn(consume(queue, consumer_options(), run, async move {
        let _ = shutdown_rx.await;
    }));
    let terminal = tokio::time::timeout(Duration::from_secs(8), done_rx)
        .await
        .expect("failed terminal did not project")
        .unwrap()
        .unwrap();
    assert_eq!(terminal.payload().status.as_str(), "Failed");
    let generated_names = terminal
        .payload()
        .generated_events
        .iter()
        .map(|event| {
            serde_json::from_str::<Value>(&event.delivery_event_json).unwrap()["name"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        generated_names,
        [
            "inngest/function.finished".to_owned(),
            "inngest/function.failed".to_owned()
        ]
    );
    let (status, finishes, payload) =
        terminal_counts(&db, &ulid(&source.identity.run_id), "failed", "Failed").await;
    assert_eq!((status, finishes), (1, 1));
    assert_eq!(payload.unwrap().as_bytes(), terminal.as_bytes());

    let delivered: Vec<String> = sqlx::query_scalar(
        "SELECT e.event_name
         FROM native_direct_event_deliveries d
         JOIN events e ON e.rowid = d.event_rowid
         WHERE e.event_name IN ('inngest/function.finished','inngest/function.failed')
         ORDER BY e.event_name COLLATE BINARY",
    )
    .fetch_all(&db.pool)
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
    .bind(&source.identity.account_id)
    .bind(&source.identity.env_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(child_schedules, 3, "parent plus both lifecycle listeners");

    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(4), consumer)
        .await
        .expect("native queue consumer did not stop")
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn direct_start_records_finish_clock_and_cancel_during_http_wins_response() {
    let calls = Arc::new(AtomicUsize::new(0));
    let requested = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let (address, server) = serve_blocking_sdk(BlockingSdk {
        calls: calls.clone(),
        requested: requested.clone(),
        release: release.clone(),
    })
    .await;
    let store = Store::start().await;
    let db = Database::open(&store).await;
    let (source, queue) =
        schedule_one_with_uri(&store, &db, Some(format!("http://{address}/serve"))).await;
    mark_cancel_fence(&store, &source.identity.run_id).await;
    register_timeout_config(&db, &source, "87600h", "30s").await;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    sqlx::query(
        "INSERT INTO native_run_timeouts
         (run_id, function_id, account_id, start_deadline_ms, finish_ms, started_at_ms)
         VALUES (?, ?, ?, ?, ?, NULL)",
    )
    .bind(&source.identity.run_id)
    .bind(&source.identity.function_id)
    .bind(&source.identity.account_id)
    .bind(now + 60_000)
    .bind(30_000_i64)
    .execute(&db.pool)
    .await
    .unwrap();

    let adapter = DirectRequestAdapter::new(
        db.pool.clone(),
        executor(&store).await,
        sdk_transport::sdk_http::AddressPolicy::AllowLoopback,
        b"direct-terminal-test-key",
    );
    let finalizer = DirectTerminalFinalizer::new(db.pool.clone(), store.connection().await);
    let fence_connection = store.connection().await;
    let fence_source = source.clone();
    let (done_tx, done_rx) =
        oneshot::channel::<Result<native_step_state::terminal::TerminalStatus, String>>();
    let done_tx = Arc::new(Mutex::new(Some(done_tx)));
    let run = move |info: native_step_state::queue_consumer::RunInfo,
                    item: native_step_state::queue_item::Item| {
        let adapter = adapter.clone();
        let finalizer = finalizer.clone();
        let fence_connection = fence_connection.clone();
        let fence_source = fence_source.clone();
        let done_tx = done_tx.clone();
        async move {
            let result = match adapter.handle(info.clone(), item.clone()).await? {
                DirectRunOutcome::Cancelled => {
                    mark_all_cancel_fences_on_connection(fence_connection, &fence_source).await;
                    finalizer
                        .finish_claimed(&info, &item, DirectTerminalEnd::Cancelled)
                        .await
                        .map(|result| result.terminal)
                        .map_err(|error| RunError::new(Retry::Always, error.to_string()))
                }
                other => Err(RunError::new(
                    Retry::Never,
                    format!("expected a consumed cancellation, got {other:?}"),
                )),
            };
            let outcome = result
                .as_ref()
                .map(|terminal| terminal.payload().status)
                .map_err(|error| error.message.clone());
            let sender = { done_tx.lock().unwrap().take() };
            if let Some(sender) = sender {
                let _ = sender.send(outcome);
            }
            result.map(|_| ())
        }
    };
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let consumer = tokio::spawn(consume(queue, consumer_options(), run, async move {
        let _ = shutdown_rx.await;
    }));

    tokio::time::timeout(Duration::from_secs(8), requested.notified())
        .await
        .expect("SDK request did not reach blocked handler");
    let started_at: Option<i64> =
        sqlx::query_scalar("SELECT started_at_ms FROM native_run_timeouts WHERE run_id = ?")
            .bind(&source.identity.run_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert!(
        started_at.is_some(),
        "finish timeout clock must start before HTTP"
    );
    let cancel_at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    sqlx::query(
        "INSERT INTO native_pauses
         (run_id, step_id, function_id, account_id, event_name, expression, trigger_event,
          created_at_ms, expires_at_ms, state, cancel)
         VALUES (?, 'cancel:0', ?, ?, NULL, NULL, '{}', ?, ?, 'consumed', 1)",
    )
    .bind(&source.identity.run_id)
    .bind(&source.identity.function_id)
    .bind(&source.identity.account_id)
    .bind(cancel_at)
    .bind(cancel_at)
    .execute(&db.pool)
    .await
    .unwrap();
    mark_all_cancel_fences(&store, &source).await;
    release.notify_one();

    assert_eq!(
        tokio::time::timeout(Duration::from_secs(8), done_rx)
            .await
            .expect("in-flight cancellation did not finalize")
            .unwrap()
            .unwrap(),
        native_step_state::terminal::TerminalStatus::Cancelled
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let (status, finishes, _) = terminal_counts(
        &db,
        &ulid(&source.identity.run_id),
        "cancelled",
        "Cancelled",
    )
    .await;
    assert_eq!((status, finishes), (1, 1));
    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(4), consumer)
        .await
        .expect("native queue consumer did not stop")
        .unwrap()
        .unwrap();
    server.abort();
}

#[tokio::test]
async fn direct_start_timeout_cancels_before_sdk_request() {
    let calls = Arc::new(AtomicUsize::new(0));
    let (address, server) = serve_scripted_sdk(calls.clone()).await;
    let store = Store::start().await;
    let db = Database::open(&store).await;
    let (source, queue) =
        schedule_one_with_uri(&store, &db, Some(format!("http://{address}/serve"))).await;
    mark_cancel_fence(&store, &source.identity.run_id).await;
    register_timeout_config(&db, &source, "1h", "30s").await;
    sqlx::query(
        "INSERT INTO native_run_timeouts
         (run_id, function_id, account_id, start_deadline_ms, finish_ms, started_at_ms)
         VALUES (?, ?, ?, 0, 30_000, NULL)",
    )
    .bind(&source.identity.run_id)
    .bind(&source.identity.function_id)
    .bind(&source.identity.account_id)
    .execute(&db.pool)
    .await
    .unwrap();
    let adapter = DirectRequestAdapter::new(
        db.pool.clone(),
        executor(&store).await,
        sdk_transport::sdk_http::AddressPolicy::AllowLoopback,
        b"direct-terminal-test-key",
    );
    let finalizer = DirectTerminalFinalizer::new(db.pool.clone(), store.connection().await);
    let fence_connection = store.connection().await;
    let fence_source = source.clone();
    let (done_tx, done_rx) = oneshot::channel();
    let done_tx = Arc::new(Mutex::new(Some(done_tx)));
    let run = move |info: native_step_state::queue_consumer::RunInfo,
                    item: native_step_state::queue_item::Item| {
        let adapter = adapter.clone();
        let finalizer = finalizer.clone();
        let fence_connection = fence_connection.clone();
        let fence_source = fence_source.clone();
        let done_tx = done_tx.clone();
        async move {
            let result = match adapter.handle(info.clone(), item.clone()).await? {
                DirectRunOutcome::Cancelled => {
                    mark_all_cancel_fences_on_connection(fence_connection, &fence_source).await;
                    finalizer
                        .finish_claimed(&info, &item, DirectTerminalEnd::Cancelled)
                        .await
                        .map(|_| ())
                        .map_err(|error| RunError::new(Retry::Always, error.to_string()))
                }
                other => Err(RunError::new(
                    Retry::Never,
                    format!("expected start timeout cancellation, got {other:?}"),
                )),
            };
            if let Some(sender) = done_tx.lock().unwrap().take() {
                let _ = sender.send(result.is_ok());
            }
            result
        }
    };
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let consumer = tokio::spawn(consume(queue, consumer_options(), run, async move {
        let _ = shutdown_rx.await;
    }));
    assert!(
        tokio::time::timeout(Duration::from_secs(8), done_rx)
            .await
            .expect("expired start timeout was not finalized")
            .unwrap()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let (status, finishes, _) = terminal_counts(
        &db,
        &ulid(&source.identity.run_id),
        "cancelled",
        "Cancelled",
    )
    .await;
    assert_eq!((status, finishes), (1, 1));
    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(4), consumer)
        .await
        .expect("native queue consumer did not stop")
        .unwrap()
        .unwrap();
    server.abort();
}

async fn cancel_parent_with_generated_child() -> (
    Store,
    Database,
    native_step_state::schedule::ScheduleSourceV1,
    i64,
    String,
) {
    let store = Store::start().await;
    let db = Database::open(&store).await;
    let app_id = "22222222-2222-4222-a222-222222222222";
    let function_id = "33333333-3333-4333-a333-333333333333";
    sqlx::query(
        "INSERT INTO apps(id,name,sdk_language,sdk_version,status,checksum,url)
         VALUES(?,'cancel-handler','js','4.3.0','ok','fixture','http://127.0.0.1:9999')",
    )
    .bind(app_id)
    .execute(&db.pool)
    .await
    .unwrap();
    let config = serde_json::json!({
        "id": "cancel-handler",
        "fv": 1,
        "name": "cancel-handler",
        "slug": "cancel-handler",
        "triggers": [{"event": "inngest/function.cancelled"}],
        "steps": [{"id": "handler", "name": "handler", "uri": "http://127.0.0.1:9999/handler", "retries": 0}]
    });
    sqlx::query(
        "INSERT INTO functions(id,app_id,name,slug,config)
         VALUES(?,?,'cancel-handler','cancel-handler',?)",
    )
    .bind(function_id)
    .bind(app_id)
    .bind(config.to_string())
    .execute(&db.pool)
    .await
    .unwrap();
    let (source, queue) = schedule_one(&store, &db).await;
    prepare_cancel_fence(&store, &db, &source).await;
    let parent_outbox_id: i64 =
        sqlx::query_scalar("SELECT outbox_id FROM native_run_owners WHERE run_id = ?")
            .bind(&source.identity.run_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    let finalizer = DirectTerminalFinalizer::new(db.pool.clone(), store.connection().await);
    let (done_tx, done_rx) = oneshot::channel();
    let done_tx = Arc::new(Mutex::new(Some(done_tx)));
    let run = move |info, item| {
        let finalizer = finalizer.clone();
        let done_tx = done_tx.clone();
        async move {
            let result = finalizer
                .finish_claimed(&info, &item, DirectTerminalEnd::Cancelled)
                .await;
            if let Some(sender) = done_tx.lock().unwrap().take() {
                let _ = sender.send(result.as_ref().map(|_| ()).map_err(ToString::to_string));
            }
            result
                .map(|_| ())
                .map_err(|error| RunError::new(Retry::Always, error.to_string()))
        }
    };
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let consumer = tokio::spawn(consume(queue, consumer_options(), run, async move {
        let _ = shutdown_rx.await;
    }));
    tokio::time::timeout(Duration::from_secs(8), done_rx)
        .await
        .expect("cancelled parent did not reach terminal projection")
        .unwrap()
        .expect("cancelled parent terminal projection was rejected");
    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(4), consumer)
        .await
        .expect("native queue consumer did not stop")
        .unwrap()
        .unwrap();

    let (child_outbox_id, child_source): (i64, String) = sqlx::query_as(
        "SELECT id, payload FROM native_outbox
         WHERE kind = 'schedule_run' AND id <> ? ORDER BY id LIMIT 1",
    )
    .bind(parent_outbox_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let child: serde_json::Value = serde_json::from_str(&child_source).unwrap();
    let child_run_id = child["identity"]["runId"].as_str().unwrap().to_owned();
    (store, db, source, child_outbox_id, child_run_id)
}

#[tokio::test]
async fn direct_terminal_generated_child_revalidates_exact_parent_receipt() {
    let (store, db, source, child_outbox_id, child_run_id) =
        cancel_parent_with_generated_child().await;
    let connection = store.connection().await;
    let child_consumer = DirectScheduleConsumer::new(db.pool.clone(), connection.clone());
    assert_eq!(
        child_consumer.dispatch_next().await.unwrap(),
        inngest_service::schedule_dispatch::direct::DirectScheduleOutcome::Applied {
            outbox_id: child_outbox_id,
        }
    );
    let child_owner: String =
        sqlx::query_scalar("SELECT owner FROM native_run_owners WHERE outbox_id = ?")
            .bind(child_outbox_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(child_owner, "direct");
    let child_state = RunStateStore::new(connection, RunStateKeys::default());
    assert!(child_state.load_state(&child_run_id).await.is_ok());
    let parent_owner: String =
        sqlx::query_scalar("SELECT owner FROM native_run_owners WHERE run_id = ?")
            .bind(&source.identity.run_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(parent_owner, "direct");
}

#[tokio::test]
async fn completed_parent_persists_deferred_child_once_and_replays_receipt() {
    let store = Store::start().await;
    let db = Database::open(&store).await;
    let (source, queue) = schedule_one(&store, &db).await;

    let handler_app = "44444444-4444-4444-8444-444444444444";
    let handler_function = "55555555-5555-4555-8555-555555555555";
    sqlx::query(
        "INSERT INTO apps(id,name,sdk_language,sdk_version,status,checksum,url)
         VALUES(?,'defer-handler','js','4.3.0','ok','fixture','http://127.0.0.1:9999')",
    )
    .bind(handler_app)
    .execute(&db.pool)
    .await
    .unwrap();
    let handler_config = json!({
        "id": "defer-handler",
        "fv": 1,
        "name": "defer-handler",
        "slug": "defer-handler",
        "triggers": [{"event": "inngest/deferred.schedule"}],
        "steps": [{"id": "handler", "name": "handler", "uri": "http://127.0.0.1:9999/handler", "retries": 0}]
    });
    sqlx::query(
        "INSERT INTO functions(id,app_id,name,slug,config)
         VALUES(?,?,'defer-handler','defer-handler',?)",
    )
    .bind(handler_function)
    .bind(handler_app)
    .bind(handler_config.to_string())
    .execute(&db.pool)
    .await
    .unwrap();

    let state = RunStateStore::new_direct(queue.connection_clone(), RunStateKeys::default());
    assert_eq!(
        state
            .save_defer(
                &source.identity.function_id,
                &source.identity.run_id,
                "after-run-hash",
                "defer-handler",
                native_step_state::run_state::DeferStatus::AfterRun,
                native_step_state::run_state::SaveDeferPayload {
                    input: Some(br#"{"value":73}"#),
                    meta: Some(br#"{"sessions":{"tenant":"session-1"}}"#)
                },
            )
            .await
            .unwrap(),
        native_step_state::run_state::SavedDefer::Written
    );
    assert_eq!(
        state
            .save_defer(
                &source.identity.function_id,
                &source.identity.run_id,
                "aborted-hash",
                "defer-handler",
                native_step_state::run_state::DeferStatus::AfterRun,
                native_step_state::run_state::SaveDeferPayload {
                    input: Some(br#"{"value":"must-not-run"}"#),
                    meta: None
                },
            )
            .await
            .unwrap(),
        native_step_state::run_state::SavedDefer::Written
    );
    assert!(
        state
            .abort_defer(
                &source.identity.function_id,
                &source.identity.run_id,
                "aborted-hash",
            )
            .await
            .unwrap()
    );

    let finalizer = DirectTerminalFinalizer::new(db.pool.clone(), store.connection().await);
    let (done_tx, done_rx) = oneshot::channel();
    let done_tx = Arc::new(Mutex::new(Some(done_tx)));
    let run = move |info: native_step_state::queue_consumer::RunInfo,
                    item: native_step_state::queue_item::Item| {
        let finalizer = finalizer.clone();
        let done_tx = done_tx.clone();
        async move {
            let first = finalizer
                .finish_claimed(
                    &info,
                    &item,
                    DirectTerminalEnd::Completed(TerminalOutputV1::Object(
                        r#"{"parent":"done"}"#.into(),
                    )),
                )
                .await;
            let replay = finalizer
                .finish_claimed(
                    &info,
                    &item,
                    DirectTerminalEnd::Completed(TerminalOutputV1::Object(
                        r#"{"parent":"done"}"#.into(),
                    )),
                )
                .await;
            let result = first
                .as_ref()
                .map(|first| (first.terminal.as_bytes().to_vec(), first.replayed))
                .map_err(ToString::to_string)
                .and_then(|(bytes, first_replayed)| {
                    replay
                        .as_ref()
                        .map(|replay| (bytes, first_replayed, replay.replayed))
                        .map_err(ToString::to_string)
                });
            if let Some(sender) = done_tx.lock().unwrap().take() {
                let _ = sender.send(result);
            }
            replay
                .map(|_| ())
                .map_err(|error| RunError::new(Retry::Always, error.to_string()))
        }
    };
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let consumer = tokio::spawn(consume(queue, consumer_options(), run, async move {
        let _ = shutdown_rx.await;
    }));
    let (receipt, first_replayed, second_replayed) =
        tokio::time::timeout(Duration::from_secs(8), done_rx)
            .await
            .expect("parent did not reach deferred terminal projection")
            .unwrap()
            .expect("deferred terminal projection failed");
    assert!(!first_replayed);
    assert!(second_replayed);

    let parent_run = ulid(&source.identity.run_id);
    let stored_receipt: String =
        sqlx::query_scalar("SELECT payload FROM native_finalizations WHERE run_id = ?")
            .bind(parent_run.as_slice())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(stored_receipt.as_bytes(), receipt.as_slice());
    let receipt_json: Value = serde_json::from_slice(&receipt).unwrap();
    let deferred = receipt_json["deferred_events"].as_array().unwrap();
    assert_eq!(deferred.len(), 1, "aborted defer must not produce an event");
    assert_eq!(deferred[0]["generated_index"], 1);
    let delivery: Value =
        serde_json::from_str(deferred[0]["delivery_event_json"].as_str().unwrap()).unwrap();
    assert_eq!(delivery["name"], "inngest/deferred.schedule");
    assert_eq!(delivery["data"]["value"], 73);
    assert_eq!(
        delivery["data"]["_inngest"]["parent_run_id"],
        source.identity.run_id
    );
    assert_eq!(delivery["meta"]["sessions"]["tenant"], "session-1");

    let (deferred_event_id, event_data, event_user, event_meta): (
        Vec<u8>,
        String,
        String,
        Option<String>,
    ) = sqlx::query_as(
        "SELECT e.internal_id, e.event_data, e.event_user, d.event_meta
         FROM events e JOIN native_direct_event_deliveries d ON d.event_rowid=e.rowid
         WHERE e.event_name = 'inngest/deferred.schedule'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        deferred_event_id.as_slice(),
        ulid(deferred[0]["internal_id"].as_str().unwrap()).as_slice()
    );
    let event_data: Value = serde_json::from_str(&event_data).unwrap();
    assert_eq!(event_data["_inngest"]["fn_slug"], "defer-handler");
    let event_user: Value = serde_json::from_str(&event_user).unwrap();
    assert!(event_user.is_null());
    let event_meta: Value = serde_json::from_str(event_meta.as_deref().unwrap()).unwrap();
    assert_eq!(event_meta["sessions"]["tenant"], "session-1");

    let child_payload: String = sqlx::query_scalar(
        "SELECT payload FROM native_outbox WHERE kind = 'schedule_run' AND dedupe_key != ?",
    )
    .bind(format!("schedule:{}", source.identity.run_id))
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let child =
        native_step_state::schedule::ScheduleSource::from_bytes(child_payload.as_bytes()).unwrap();
    assert_eq!(child.event().unwrap().name, "inngest/deferred.schedule");
    let child_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM native_outbox WHERE kind = 'schedule_run' AND dedupe_key != ?",
    )
    .bind(format!("schedule:{}", source.identity.run_id))
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        child_count, 1,
        "receipt replay must not duplicate the child"
    );

    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(4), consumer)
        .await
        .expect("native queue consumer did not stop")
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn generated_child_rejects_parent_owner_mismatch_before_native_effects() {
    let (store, db, source, child_outbox_id, child_run_id) =
        cancel_parent_with_generated_child().await;
    sqlx::query("DROP TRIGGER native_run_owners_owner_guard")
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE native_run_owners SET owner = 'legacy' WHERE run_id = ?")
        .bind(&source.identity.run_id)
        .execute(&db.pool)
        .await
        .unwrap();
    let connection = store.connection().await;
    let state = RunStateStore::new(connection.clone(), RunStateKeys::default());
    let queue = QueueStore::new(connection.clone(), QueueKeys::default());
    let child_consumer = DirectScheduleConsumer::new(db.pool.clone(), connection);
    let outcome = child_consumer.dispatch_next().await;
    assert!(
        matches!(
            &outcome,
            Ok(inngest_service::schedule_dispatch::direct::DirectScheduleOutcome::Blocked {
                outbox_id
            }) if *outbox_id == child_outbox_id
        ) || outcome.is_err(),
        "foreign parent owner must stop child admission: {outcome:?}"
    );
    assert!(matches!(
        state.load_state(&child_run_id).await,
        Err(native_step_state::run_state::RunStateError::RunNotFound)
    ));
    assert!(
        queue
            .run_jobs(&child_run_id, &source.identity.env_id)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn generated_child_rejects_tampered_parent_link_before_native_effects() {
    let (store, db, source, child_outbox_id, child_run_id) =
        cancel_parent_with_generated_child().await;
    sqlx::query("DROP TRIGGER native_terminal_link_update")
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE native_terminal_links SET target_id = ?
         WHERE receipt_run_id = ? AND kind = 'status' AND role = 'parent'",
    )
    .bind(vec![0_u8; 16])
    .bind(ulid(&source.identity.run_id).as_slice())
    .execute(&db.pool)
    .await
    .unwrap();

    let connection = store.connection().await;
    let state = RunStateStore::new(connection.clone(), RunStateKeys::default());
    let queue = QueueStore::new(connection.clone(), QueueKeys::default());
    let child_consumer = DirectScheduleConsumer::new(db.pool.clone(), connection);
    let outcome = child_consumer.dispatch_next().await;
    assert!(
        matches!(
            &outcome,
            Ok(inngest_service::schedule_dispatch::direct::DirectScheduleOutcome::Blocked {
                outbox_id
            }) if *outbox_id == child_outbox_id
        ) || outcome.is_err(),
        "tampered parent link must stop child admission: {outcome:?}"
    );
    assert!(matches!(
        state.load_state(&child_run_id).await,
        Err(native_step_state::run_state::RunStateError::RunNotFound)
    ));
    assert!(
        queue
            .run_jobs(&child_run_id, &source.identity.env_id)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn generated_child_checks_only_its_parent_but_keeps_global_audit() {
    let (store, db, source, child_outbox_id, child_run_id) =
        cancel_parent_with_generated_child().await;
    let unrelated = [0x99_u8; 16];
    sqlx::query("INSERT INTO native_finalizations(run_id, payload) VALUES (?, 'not-json')")
        .bind(unrelated.as_slice())
        .execute(&db.pool)
        .await
        .unwrap();

    let finalizer = DirectTerminalFinalizer::new(db.pool.clone(), store.connection().await);
    let mut redis = store.connection().await;
    redis::cmd("ZADD")
        .arg("{queue}:direct:terminal:pending")
        .arg(0)
        .arg(&source.identity.run_id)
        .query_async::<i64>(&mut redis)
        .await
        .unwrap();
    assert!(
        finalizer.recover_pending_page(8).await.is_err(),
        "the global retention audit must still reject unrelated malformed storage"
    );

    let connection = store.connection().await;
    let state = RunStateStore::new(connection.clone(), RunStateKeys::default());
    let child_consumer = DirectScheduleConsumer::new(db.pool.clone(), connection);
    assert_eq!(
        child_consumer.dispatch_next().await.unwrap(),
        inngest_service::schedule_dispatch::direct::DirectScheduleOutcome::Applied {
            outbox_id: child_outbox_id,
        },
        "run-scoped source admission must not expand an unrelated malformed receipt"
    );
    assert!(state.load_state(&child_run_id).await.is_ok());
}

#[tokio::test]
async fn generated_child_rejects_tampered_parent_event_before_native_effects() {
    let (store, db, source, child_outbox_id, child_run_id) =
        cancel_parent_with_generated_child().await;
    sqlx::query("DROP TRIGGER native_terminal_event_update")
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("DROP TRIGGER native_direct_event_pending_immutable_update")
        .execute(&db.pool)
        .await
        .unwrap();
    let terminal: String =
        sqlx::query_scalar("SELECT payload FROM native_finalizations WHERE run_id = ?")
            .bind(ulid(&source.identity.run_id).as_slice())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    let terminal: Value = serde_json::from_str(&terminal).unwrap();
    let internal_id = terminal["generated_events"][0]["internal_id"]
        .as_str()
        .unwrap();
    let internal_id = ulid(internal_id);
    sqlx::query("UPDATE events SET event_data = '{\"tampered\":true}' WHERE internal_id = ?")
        .bind(internal_id.as_slice())
        .execute(&db.pool)
        .await
        .unwrap();

    let connection = store.connection().await;
    let state = RunStateStore::new(connection.clone(), RunStateKeys::default());
    let queue = QueueStore::new(connection.clone(), QueueKeys::default());
    let child_consumer = DirectScheduleConsumer::new(db.pool.clone(), connection);
    let outcome = child_consumer.dispatch_next().await;
    assert!(
        matches!(
            &outcome,
            Ok(inngest_service::schedule_dispatch::direct::DirectScheduleOutcome::Blocked {
                outbox_id
            }) if *outbox_id == child_outbox_id
        ) || outcome.is_err(),
        "tampered generated event must stop child admission: {outcome:?}"
    );
    assert!(matches!(
        state.load_state(&child_run_id).await,
        Err(native_step_state::run_state::RunStateError::RunNotFound)
    ));
    assert!(
        queue
            .run_jobs(&child_run_id, &source.identity.env_id)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn consumed_cancel_finalizes_a_blocked_active_direct_run() {
    let store = Store::start().await;
    let db = Database::open(&store).await;
    let (source, queue) = schedule_one(&store, &db).await;
    sqlx::query(
        "UPDATE native_run_status SET blocked_reason = 'direct continuation pending'
         WHERE run_id = ?",
    )
    .bind(ulid(&source.identity.run_id).as_slice())
    .execute(&db.pool)
    .await
    .unwrap();
    prepare_cancel_fence(&store, &db, &source).await;
    let finalizer = DirectTerminalFinalizer::new(db.pool.clone(), store.connection().await);
    let (done_tx, done_rx) = oneshot::channel();
    let done_tx = Arc::new(Mutex::new(Some(done_tx)));
    let run = move |info, item| {
        let finalizer = finalizer.clone();
        let done_tx = done_tx.clone();
        async move {
            let result = finalizer
                .finish_claimed(&info, &item, DirectTerminalEnd::Cancelled)
                .await
                .map(|result| result.terminal.payload().status)
                .map_err(|error| error.to_string());
            if let Some(sender) = done_tx.lock().unwrap().take() {
                let _ = sender.send(result);
            }
            Ok(())
        }
    };
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let consumer = tokio::spawn(consume(queue, consumer_options(), run, async move {
        let _ = shutdown_rx.await;
    }));
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(8), done_rx)
            .await
            .expect("blocked run did not reach cancellation finalizer")
            .unwrap()
            .unwrap(),
        native_step_state::terminal::TerminalStatus::Cancelled
    );
    let status: (String, Option<String>) =
        sqlx::query_as("SELECT status, blocked_reason FROM native_run_status WHERE run_id = ?")
            .bind(ulid(&source.identity.run_id).as_slice())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(status, ("cancelled".into(), None));
    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(4), consumer)
        .await
        .expect("native queue consumer did not stop")
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn consumed_cancel_before_start_projects_terminal_without_creating_queue_state() {
    let store = Store::start().await;
    let db = Database::open(&store).await;
    let mut schedule = ScheduleClient::connect(&store.config).await.unwrap();
    let now = schedule.server_time_ms().await.unwrap();
    let source = source(now);
    let run_id = ulid(&source.identity.run_id);
    let event_id = ulid(&source.internal_event_id);
    sqlx::query(
        "INSERT INTO function_runs(run_id,function_id,function_version,event_id,workspace_id)
         VALUES (?, ?, ?, ?, ?)",
    )
    .bind(run_id.as_slice())
    .bind(&source.identity.function_id)
    .bind(i64::from(source.function.version))
    .bind(event_id.as_slice())
    .bind(&source.identity.env_id)
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO native_run_status(run_id,function_id,event_internal_id,status)
         VALUES (?, ?, ?, 'queued')",
    )
    .bind(run_id.as_slice())
    .bind(&source.identity.function_id)
    .bind(event_id.as_slice())
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO events(internal_id,event_id,event_name,event_data,event_user,event_v,event_ts)
         VALUES (?, ?, ?, ?, ?, ?, strftime('%Y-%m-%dT%H:%M:%fZ', ? / 1000.0,'unixepoch'))",
    )
    .bind(event_id.as_slice())
    .bind(&source.event.id)
    .bind(&source.event.name)
    .bind(source.event.data.to_string())
    .bind(source.event.user.to_string())
    .bind(&source.event.v)
    .bind(source.event.ts)
    .execute(&db.pool)
    .await
    .unwrap();
    let outbox_id = sqlx::query(
        "INSERT INTO native_outbox(account_id,workspace_id,dedupe_key,kind,payload)
         VALUES (?, ?, ?, 'schedule_run', ?)",
    )
    .bind(&source.identity.account_id)
    .bind(&source.identity.env_id)
    .bind(format!("schedule:{}", source.identity.run_id))
    .bind(String::from_utf8(source.to_bytes().unwrap()).unwrap())
    .execute(&db.pool)
    .await
    .unwrap()
    .last_insert_rowid();
    prepare_cancel_fence(&store, &db, &source).await;

    let scheduler = DirectScheduleConsumer::new(db.pool.clone(), store.connection().await);
    assert_eq!(
        scheduler.dispatch_next().await.unwrap(),
        inngest_service::schedule_dispatch::direct::DirectScheduleOutcome::Applied { outbox_id }
    );

    let state = RunStateStore::new_direct(store.connection().await, RunStateKeys::default());
    assert!(matches!(
        state.load_state(&source.identity.run_id).await,
        Err(native_step_state::run_state::RunStateError::RunNotFound)
    ));
    let queue = QueueStore::new_direct(store.connection().await, QueueKeys::default());
    assert!(
        queue
            .run_jobs(&source.identity.run_id, &source.identity.env_id)
            .await
            .unwrap()
            .is_empty()
    );
    let (status, finishes, payload) = terminal_counts(&db, &run_id, "cancelled", "Cancelled").await;
    assert_eq!((status, finishes), (1, 1));
    assert_eq!(
        serde_json::from_str::<Value>(payload.as_deref().unwrap()).unwrap()["status"],
        "Cancelled"
    );

    let (trace_status, trace_started_at, trigger_ids): (i64, i64, Vec<u8>) =
        sqlx::query_as("SELECT status, started_at, trigger_ids FROM trace_runs WHERE run_id = ?")
            .bind(&source.identity.run_id)
            .fetch_one(&db.pool)
            .await
            .expect("pre-start cancellation should persist a canonical trace root");
    assert_eq!(trace_status, 500);
    assert_eq!(
        trace_started_at, 0,
        "pre-start cancellation has no SDK start"
    );
    assert_eq!(
        String::from_utf8(trigger_ids).unwrap(),
        source.internal_event_id
    );
    let (root_spans, step_spans, root_status): (i64, i64, String) = sqlx::query_as(
        "SELECT count(*),
                sum(CASE WHEN name <> 'executor.run' THEN 1 ELSE 0 END),
                max(CASE WHEN name = 'executor.run' THEN status END)
         FROM spans WHERE run_id = ?",
    )
    .bind(&source.identity.run_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        (root_spans, step_spans, root_status.as_str()),
        (1, 0, "Cancelled")
    );

    let finalizer = DirectTerminalFinalizer::new_with_keyspaces(
        db.pool.clone(),
        store.connection().await,
        QueueKeys::default(),
        RunStateKeys::default(),
        PauseKeys::default(),
    );
    let replay = finalizer
        .recover_run(&source.identity.run_id)
        .await
        .unwrap()
        .expect("terminal receipt should replay after unstarted projection");
    assert!(replay.replayed);
    let trace_count: i64 = sqlx::query_scalar("SELECT count(*) FROM trace_runs WHERE run_id = ?")
        .bind(&source.identity.run_id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(trace_count, 1);

    let gql_state = AppState::open(&Config {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        server_kind: ServerKind::Cloud,
        sqlite_path: db.path.clone(),
        signing_key: "signkey-test-dispatch".into(),
        event_keys: vec!["events".into()],
        valkey: ValkeyConfig {
            host: "127.0.0.1".into(),
            port: store.config.address.port(),
            username: None,
            password: store.config.password.clone(),
            connect_timeout: Duration::from_millis(500),
            command_timeout: Duration::from_millis(500),
            uri: None,
        },
    })
    .await
    .unwrap();
    let response = gql_state
        .router()
        .oneshot(
            Request::post("/v0/gql")
                .header("content-type", "application/json")
                .header("authorization", "Bearer signkey-test-dispatch")
                .body(Body::from(
                    json!({
                        "query": "query EventRuns($name: String!) { eventsV2(first: 40, filter: {from: \"1970-01-01T00:00:00Z\", eventNames: [$name]}) { totalCount edges { node { id runs { id status } } } } }",
                        "variables": {"name": source.event.name},
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), axum::http::StatusCode::OK);
    let response: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 1_048_576).await.unwrap()).unwrap();
    assert!(response.get("errors").is_none(), "{response}");
    let event = &response["data"]["eventsV2"]["edges"][0]["node"];
    assert_eq!(event["id"], source.internal_event_id);
    assert_eq!(event["runs"][0]["id"], source.identity.run_id);
    assert_eq!(event["runs"][0]["status"], "CANCELLED");
    gql_state.close().await;
}

#[tokio::test]
async fn start_item_wins_race_with_unstarted_cancel_terminalization() {
    let store = Store::start().await;
    let db = Database::open(&store).await;
    let mut schedule = ScheduleClient::connect(&store.config).await.unwrap();
    let now = schedule.server_time_ms().await.unwrap();
    let source = source(now);
    let run_id = ulid(&source.identity.run_id);
    let event_id = ulid(&source.internal_event_id);
    sqlx::query(
        "INSERT INTO function_runs(run_id,function_id,function_version,event_id,workspace_id)
         VALUES (?, ?, ?, ?, ?)",
    )
    .bind(run_id.as_slice())
    .bind(&source.identity.function_id)
    .bind(i64::from(source.function.version))
    .bind(event_id.as_slice())
    .bind(&source.identity.env_id)
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO native_run_status(run_id,function_id,event_internal_id,status)
         VALUES (?, ?, ?, 'queued')",
    )
    .bind(run_id.as_slice())
    .bind(&source.identity.function_id)
    .bind(event_id.as_slice())
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO events(internal_id,event_id,event_name,event_data,event_user,event_v,event_ts)
         VALUES (?, ?, ?, ?, ?, ?, strftime('%Y-%m-%dT%H:%M:%fZ', ? / 1000.0,'unixepoch'))",
    )
    .bind(event_id.as_slice())
    .bind(&source.event.id)
    .bind(&source.event.name)
    .bind(source.event.data.to_string())
    .bind(source.event.user.to_string())
    .bind(&source.event.v)
    .bind(source.event.ts)
    .execute(&db.pool)
    .await
    .unwrap();
    let outbox_id = sqlx::query(
        "INSERT INTO native_outbox(account_id,workspace_id,dedupe_key,kind,payload)
         VALUES (?, ?, ?, 'schedule_run', ?)",
    )
    .bind(&source.identity.account_id)
    .bind(&source.identity.env_id)
    .bind(format!("schedule:{}", source.identity.run_id))
    .bind(String::from_utf8(source.to_bytes().unwrap()).unwrap())
    .execute(&db.pool)
    .await
    .unwrap()
    .last_insert_rowid();

    let queue = QueueStore::new_direct(store.connection().await, QueueKeys::default());
    let item = native_step_state::queue_item::Item {
        env_id: source.identity.env_id.clone(),
        kind: native_step_state::queue_item::KIND_START.into(),
        identifier: native_step_state::run_state::Identifier {
            run_id: source.identity.run_id.clone(),
            function_id: source.identity.function_id.clone(),
            function_version: i64::from(source.function.version),
            event_id: source.internal_event_id.clone(),
            account_id: source.identity.account_id.clone(),
            env_id: source.identity.env_id.clone(),
            app_id: source.identity.app_id.clone(),
            ..Default::default()
        },
        ..Default::default()
    };
    queue.enqueue(item, now, now, None).await.unwrap();
    prepare_cancel_fence(&store, &db, &source).await;

    let scheduler = DirectScheduleConsumer::new(db.pool.clone(), store.connection().await);
    assert_eq!(
        scheduler.dispatch_next().await.unwrap(),
        inngest_service::schedule_dispatch::direct::DirectScheduleOutcome::NeedsClaim { outbox_id }
    );
    assert!(
        queue
            .run_jobs(&source.identity.run_id, &source.identity.env_id)
            .await
            .unwrap()
            .len()
            == 1
    );
    assert_eq!(
        terminal_counts(&db, &run_id, "queued", "Cancelled").await.1,
        0
    );
}

#[tokio::test]
async fn leased_run_item_projects_one_immutable_terminal_and_recovers_exact_replay() {
    let store = Store::start().await;
    let db = Database::open(&store).await;
    let (source, queue) = schedule_one(&store, &db).await;
    prepare_cancel_fence(&store, &db, &source).await;
    let finalizer = DirectTerminalFinalizer::new(db.pool.clone(), store.connection().await);
    let callback_finalizer = finalizer.clone();
    let (done_tx, done_rx) = oneshot::channel();
    let done_tx = Arc::new(std::sync::Mutex::new(Some(done_tx)));
    let run = move |info, item| {
        let finalizer = callback_finalizer.clone();
        let done_tx = done_tx.clone();
        async move {
            let result = finalizer
                .finish_claimed(&info, &item, DirectTerminalEnd::Cancelled)
                .await
                .map_err(|error| RunError::new(Retry::Always, error.to_string()));
            if let Some(sender) = done_tx.lock().unwrap().take() {
                let observed = result
                    .as_ref()
                    .map(|result| result.replayed)
                    .map_err(|error| format!("{error:?}"));
                let _ = sender.send(observed);
            }
            result.map(|_| ())
        }
    };
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let consumer = tokio::spawn(consume(queue, consumer_options(), run, async move {
        let _ = shutdown_rx.await;
    }));
    assert!(
        !tokio::time::timeout(Duration::from_secs(8), done_rx)
            .await
            .expect("direct terminal did not finish")
            .unwrap()
            .unwrap()
    );
    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(4), consumer)
        .await
        .expect("native queue consumer did not stop")
        .unwrap()
        .unwrap();

    let run_id = ulid(&source.identity.run_id);
    let (status, finishes, payload) = terminal_counts(&db, &run_id, "cancelled", "Cancelled").await;
    assert_eq!((status, finishes), (1, 1));
    let terminal: Value = serde_json::from_str(payload.as_deref().unwrap()).unwrap();
    assert_eq!(terminal["status"], "Cancelled");
    assert_eq!(terminal["attempt"].as_i64().unwrap_or(0), 0);
    assert!(
        uuid::Uuid::parse_str(
            terminal["group_id"]
                .as_str()
                .expect("terminal history group ID was not retained")
        )
        .is_ok()
    );
    let replay = finalizer
        .recover_run(&source.identity.run_id)
        .await
        .unwrap()
        .unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.terminal.as_bytes(), payload.unwrap().as_bytes());
    assert_eq!(
        terminal_counts(&db, &run_id, "cancelled", "Cancelled")
            .await
            .0,
        1
    );

    let mut connection = store.connection().await;
    let pending: i64 = redis::cmd("ZCARD")
        .arg("{queue}:direct:terminal:pending")
        .query_async(&mut connection)
        .await
        .unwrap();
    assert_eq!(pending, 0);
}

#[tokio::test]
async fn receipt_recovers_after_sql_projection_failure_without_recreating_terminal_ids() {
    let store = Store::start().await;
    let db = Database::open(&store).await;
    let (source, queue) = schedule_one(&store, &db).await;
    sqlx::raw_sql(
        "CREATE TRIGGER direct_terminal_test_fail BEFORE INSERT ON function_finishes
         BEGIN SELECT RAISE(ABORT, 'direct terminal projection fault'); END",
    )
    .execute(&db.pool)
    .await
    .unwrap();

    let finalizer = DirectTerminalFinalizer::new(db.pool.clone(), store.connection().await);
    let (failed_tx, failed_rx) = oneshot::channel();
    let failed_tx = Arc::new(std::sync::Mutex::new(Some(failed_tx)));
    let (done_tx, done_rx) = oneshot::channel();
    let done_tx = Arc::new(std::sync::Mutex::new(Some(done_tx)));
    let release = Arc::new(Notify::new());
    let callback_release = release.clone();
    let first = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let run = move |info, item| {
        let finalizer = finalizer.clone();
        let release = callback_release.clone();
        let first = first.clone();
        let failed_tx = failed_tx.clone();
        let done_tx = done_tx.clone();
        async move {
            let result = finalizer
                .finish_claimed(&info, &item, terminal_end_with_history())
                .await;
            if first.swap(false, std::sync::atomic::Ordering::SeqCst) {
                let failed = result.is_err();
                if let Some(sender) = failed_tx.lock().unwrap().take() {
                    let _ = sender.send(failed);
                }
                release.notified().await;
                let recovered = finalizer
                    .finish_claimed(&info, &item, terminal_end_with_history())
                    .await;
                if let Some(sender) = done_tx.lock().unwrap().take() {
                    let observed = recovered
                        .as_ref()
                        .map(|result| result.replayed)
                        .map_err(ToString::to_string);
                    let _ = sender.send(observed);
                }
                return recovered
                    .map(|_| ())
                    .map_err(|error| RunError::new(Retry::Always, error.to_string()));
            }
            if let Some(sender) = done_tx.lock().unwrap().take() {
                let observed = result
                    .as_ref()
                    .map(|result| result.replayed)
                    .map_err(ToString::to_string);
                let _ = sender.send(observed);
            }
            result
                .map(|_| ())
                .map_err(|error| RunError::new(Retry::Always, error.to_string()))
        }
    };
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let consumer = tokio::spawn(consume(queue, consumer_options(), run, async move {
        let _ = shutdown_rx.await;
    }));
    assert!(
        tokio::time::timeout(Duration::from_secs(8), failed_rx)
            .await
            .expect("first terminal projection did not run")
            .unwrap()
    );
    assert_eq!(
        terminal_counts(
            &db,
            &ulid(&source.identity.run_id),
            "completed",
            "Completed",
        )
        .await
        .2,
        None
    );
    let mut connection = store.connection().await;
    let pending: i64 = redis::cmd("ZCARD")
        .arg("{queue}:direct:terminal:pending")
        .query_async(&mut connection)
        .await
        .unwrap();
    assert_eq!(
        pending, 1,
        "receipt must remain recoverable after SQL failure"
    );
    sqlx::query("DROP TRIGGER direct_terminal_test_fail")
        .execute(&db.pool)
        .await
        .unwrap();
    release.notify_one();
    let replayed = tokio::time::timeout(Duration::from_secs(8), done_rx)
        .await
        .expect("saved terminal receipt was not replayed")
        .unwrap();
    assert!(
        replayed.unwrap(),
        "saved terminal should replay exact payload"
    );
    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(4), consumer)
        .await
        .expect("native queue consumer did not stop")
        .unwrap()
        .unwrap();
    let (status, finishes, payload) = terminal_counts(
        &db,
        &ulid(&source.identity.run_id),
        "completed",
        "Completed",
    )
    .await;
    assert_eq!((status, finishes), (1, 1));
    let terminal: Value = serde_json::from_str(payload.as_deref().unwrap()).unwrap();
    assert_eq!(terminal["status"], "Completed");
    assert_eq!(terminal["finish_output"], r#"{"answer":42}"#);
    let response_body = r#"[{"op":"RunComplete","data":{"done":true}}]"#;
    assert_eq!(terminal["history_result"]["output"], "");
    assert_eq!(terminal["history_result"]["raw_output"], response_body);
    let history_result: String = sqlx::query_scalar(
        "SELECT result FROM history WHERE run_id = ? AND type = 'FunctionCompleted'",
    )
    .bind(ulid(&source.identity.run_id).as_slice())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let history_result: Value = serde_json::from_str(&history_result).unwrap();
    assert_eq!(history_result["output"], "");
    assert_eq!(history_result["raw_output"], response_body);
}

fn terminal_end_with_history() -> DirectTerminalEnd {
    DirectTerminalEnd::CompletedWithHistory {
        output: TerminalOutputV1::Object(r#"{"answer":42}"#.into()),
        history_result: TerminalHistoryResultV1 {
            output: String::new(),
            raw_output: Value::String(r#"[{"op":"RunComplete","data":{"done":true}}]"#.into()),
        },
    }
}
