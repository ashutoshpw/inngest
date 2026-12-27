//! Isolated direct terminal receipt integration. The live service owner remains
//! on its existing path; this test drives one real native queue lease into the
//! lease-fenced receipt and SQL projection boundary.
mod support;

use axum::{Router, body::Bytes, extract::State, http::header, routing::post};
use inngest_service::{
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
    terminal::TerminalOutputV1,
};
use redis::aio::MultiplexedConnection;
use serde_json::Value;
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
    let mut client = ScheduleClient::connect(&store.config).await.unwrap();
    let now = client.server_time_ms().await.unwrap();
    let mut source = source(now);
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
    let (done_tx, done_rx) = oneshot::channel();
    let done_tx = Arc::new(Mutex::new(Some(done_tx)));
    let release = Arc::new(Notify::new());
    let first = Arc::new(AtomicBool::new(true));
    let callback_finalizer = finalizer.clone();
    let callback_release = release.clone();
    let run = move |info, item| {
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
        assert_eq!((initial.0, initial.1, initial.2), (0, 0, None));
    }
    let mut connection = store.connection().await;
    let pending: i64 = redis::cmd("ZCARD")
        .arg("{queue}:direct:terminal:pending")
        .query_async(&mut connection)
        .await
        .unwrap();
    assert_eq!(pending, 1);

    assert_eq!(finalizer.recover_pending_page(8).await.unwrap(), 1);
    let recovered = terminal_counts(&db, &run_id, "completed", "Completed").await;
    assert_eq!((recovered.0, recovered.1), (1, 1));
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
    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(4), consumer)
        .await
        .expect("native queue consumer did not stop")
        .unwrap()
        .unwrap();
    server.abort();
}

#[tokio::test]
async fn leased_run_item_projects_one_immutable_terminal_and_recovers_exact_replay() {
    let store = Store::start().await;
    let db = Database::open(&store).await;
    let (source, queue) = schedule_one(&store, &db).await;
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
                .finish_claimed(
                    &info,
                    &item,
                    DirectTerminalEnd::Completed(TerminalOutputV1::Object(
                        r#"{"answer":42}"#.into(),
                    )),
                )
                .await;
            if first.swap(false, std::sync::atomic::Ordering::SeqCst) {
                let failed = result.is_err();
                if let Some(sender) = failed_tx.lock().unwrap().take() {
                    let _ = sender.send(failed);
                }
                release.notified().await;
                let recovered = finalizer
                    .finish_claimed(
                        &info,
                        &item,
                        DirectTerminalEnd::Completed(TerminalOutputV1::Object(
                            r#"{"answer":42}"#.into(),
                        )),
                    )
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
}
