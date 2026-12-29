//! Direct SDK request handling through the native schedule and queue stores.
//! The registered schedule source is the only source of SDK URL/retry config.
mod support;

use axum::{
    Router,
    body::Bytes,
    extract::State,
    http::{Response, StatusCode, header},
    routing::post,
};
use base64::Engine;
use inngest_service::{
    direct_worker::{DirectRequestAdapter, DirectRunOutcome},
    executor::{Executor, direct_cancel},
    schedule_dispatch::{
        direct::DirectScheduleConsumer,
        effect_dispatch::direct_terminal::{DirectTerminalEnd, DirectTerminalFinalizer},
    },
};
use native_step_state::{
    pause_store::{Pause, PauseIdentifier, PauseKeys, PauseStore},
    queue_consumer::{ConsumerOptions, Retry, RunError, RunInfo, consume},
    queue_item::{Item, KIND_PAUSE, PayloadPauseTimeout, QueueItem},
    queue_store::{QueueKeys, QueueStore},
    run_state::{RunStateKeys, RunStateStore},
    schedule::{ScheduleClient, ScheduleSourceV1},
    terminal::{TerminalHistoryResultV1, TerminalOutputV1},
};
use redis::{
    Cmd, Pipeline, RedisFuture, Value as RedisValue,
    aio::{ConnectionLike, MultiplexedConnection},
};
use sdk_transport::sdk_http::AddressPolicy;
use serde_json::Value;
use std::{
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use support::{Database, Store, source as support_source, ulid};
use tokio::sync::{Notify, mpsc, oneshot};

type Exec = Executor<MultiplexedConnection>;

#[derive(Clone)]
struct ObserveCancelCheck {
    inner: MultiplexedConnection,
    key: String,
    first_false: Arc<AtomicBool>,
    observed: mpsc::UnboundedSender<()>,
}

impl ConnectionLike for ObserveCancelCheck {
    fn req_packed_command<'a>(&'a mut self, command: &'a Cmd) -> RedisFuture<'a, RedisValue> {
        Box::pin(async move {
            let is_target = command
                .get_packed_command()
                .windows(self.key.len())
                .any(|part| part == self.key.as_bytes());
            let reply = self.inner.req_packed_command(command).await?;
            if is_target
                && matches!(&reply, RedisValue::Int(0))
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
    ) -> RedisFuture<'a, Vec<RedisValue>> {
        self.inner.req_packed_commands(commands, offset, count)
    }

    fn get_db(&self) -> i64 {
        self.inner.get_db()
    }
}

#[derive(Clone)]
struct RetryState {
    requests: Arc<Mutex<Vec<Value>>>,
}

async fn retry_sdk(State(state): State<RetryState>, body: Bytes) -> Response<axum::body::Body> {
    let request: Value = serde_json::from_slice(&body).unwrap();
    let index = {
        let mut requests = state.requests.lock().unwrap();
        let index = requests.len();
        requests.push(request);
        index
    };
    match index {
        0 => Response::builder()
            .status(StatusCode::SERVICE_UNAVAILABLE)
            .body(axum::body::Body::empty())
            .unwrap(),
        1 => sdk_response(),
        _ => Response::builder()
            .status(StatusCode::PARTIAL_CONTENT)
            .header(header::CONTENT_TYPE, "application/json")
            .header("x-inngest-sdk", "inngest-js:v3.0.0")
            .header("x-inngest-req-version", "2")
            .body(axum::body::Body::from(
                r#"[{"op":"RunComplete","data":{"done":true}}]"#,
            ))
            .unwrap(),
    }
}

#[derive(Clone)]
struct StepErrorState {
    requests: Arc<Mutex<Vec<Value>>>,
    no_retry: bool,
}

async fn step_error_sdk(
    State(state): State<StepErrorState>,
    body: Bytes,
) -> Response<axum::body::Body> {
    let request: Value = serde_json::from_slice(&body).unwrap();
    let index = {
        let mut requests = state.requests.lock().unwrap();
        let index = requests.len();
        requests.push(request);
        index
    };
    let body = if index == 0 {
        format!(
            r#"[{{"op":"StepError","id":"flaky","name":"flaky","error":{{"name":"Error","message":"retry me","noRetry":{}}}}}]"#,
            state.no_retry
        )
    } else if index == 1 {
        r#"[{"op":"StepRun","id":"result","name":"result","data":{"ok":true}}]"#.into()
    } else {
        r#"[{"op":"RunComplete","data":{"done":true}}]"#.into()
    };
    let mut response = Response::builder()
        .status(StatusCode::PARTIAL_CONTENT)
        .header(header::CONTENT_TYPE, "application/json")
        .header("x-inngest-sdk", "inngest-js:v3.0.0")
        .header("x-inngest-req-version", "2");
    if state.no_retry {
        response = response.header("x-inngest-no-retry", "true");
    }
    response.body(axum::body::Body::from(body)).unwrap()
}

async fn invalid_wait_sdk(_body: Bytes) -> Response<axum::body::Body> {
    Response::builder()
        .status(StatusCode::PARTIAL_CONTENT)
        .header(header::CONTENT_TYPE, "application/json")
        .header("x-inngest-sdk", "inngest-js:v3.0.0")
        .header("x-inngest-req-version", "2")
        .body(axum::body::Body::from(
            r#"[{"op":"WaitForEvent","id":"bad-wait","name":"bad-wait","opts":{"if":"("}}]"#,
        ))
        .unwrap()
}

#[derive(Clone)]
struct HeldState {
    started: Arc<Mutex<Option<oneshot::Sender<()>>>>,
    released: Arc<AtomicBool>,
    release_notify: Arc<Notify>,
    finished: Arc<Notify>,
}

async fn held_sdk(State(state): State<HeldState>, _body: Bytes) -> Response<axum::body::Body> {
    if let Some(started) = state.started.lock().unwrap().take() {
        let _ = started.send(());
    }
    while !state.released.load(Ordering::Acquire) {
        state.release_notify.notified().await;
    }
    state.finished.notify_one();
    sdk_response()
}

fn sdk_response() -> Response<axum::body::Body> {
    Response::builder()
        .status(StatusCode::PARTIAL_CONTENT)
        .header(header::CONTENT_TYPE, "application/json")
        .header("x-inngest-sdk", "inngest-js:v3.0.0")
        .header("x-inngest-req-version", "2")
        .body(axum::body::Body::from(
            r#"[{"op":"StepRun","id":"result","name":"result","data":{"ok":true}}]"#,
        ))
        .unwrap()
}

async fn counted_sdk(
    State(calls): State<Arc<AtomicUsize>>,
    _body: Bytes,
) -> Response<axum::body::Body> {
    calls.fetch_add(1, Ordering::SeqCst);
    sdk_response()
}

#[derive(Clone)]
struct ObservedSdkState {
    requests: Arc<Mutex<Vec<Value>>>,
    second_request: Arc<Notify>,
}

async fn observed_step_sdk(
    State(state): State<ObservedSdkState>,
    body: Bytes,
) -> Response<axum::body::Body> {
    let request: Value = serde_json::from_slice(&body).unwrap();
    let second = {
        let mut requests = state.requests.lock().unwrap();
        requests.push(request);
        requests.len() == 2
    };
    if second {
        state.second_request.notify_one();
    }
    sdk_response()
}

#[derive(Clone)]
struct DiscoveryState {
    requests: Arc<Mutex<Vec<Value>>>,
}

async fn discovery_sdk(
    State(state): State<DiscoveryState>,
    body: Bytes,
) -> Response<axum::body::Body> {
    let request: Value = serde_json::from_slice(&body).unwrap();
    let index = {
        let mut requests = state.requests.lock().unwrap();
        let index = requests.len();
        requests.push(request);
        index
    };
    let body = if index == 0 {
        // Go admits a DiscoveryRequest without an ID and uses the prior edge
        // to schedule the next SDK invocation.
        r#"[{"op":"DiscoveryRequest"}]"#
    } else {
        r#"[{"op":"RunComplete","data":{"done":true}}]"#
    };
    Response::builder()
        .status(StatusCode::PARTIAL_CONTENT)
        .header(header::CONTENT_TYPE, "application/json")
        .header("x-inngest-sdk", "inngest-js:v3.0.0")
        .header("x-inngest-req-version", "2")
        .body(axum::body::Body::from(body))
        .unwrap()
}

#[derive(Clone)]
struct PlannedStepState {
    requests: Arc<Mutex<Vec<Value>>>,
}

async fn planned_step_sdk(
    State(state): State<PlannedStepState>,
    body: Bytes,
) -> Response<axum::body::Body> {
    let request: Value = serde_json::from_slice(&body).unwrap();
    let index = {
        let mut requests = state.requests.lock().unwrap();
        let index = requests.len();
        requests.push(request);
        index
    };
    let body = match index {
        0 => r#"[{"op":"StepPlanned","id":"child-step","name":"child step"}]"#,
        1 => r#"[{"op":"StepRun","id":"child-step","name":"child step","data":{"ok":true}}]"#,
        _ => r#"[{"op":"RunComplete","data":{"done":true}}]"#,
    };
    Response::builder()
        .status(StatusCode::PARTIAL_CONTENT)
        .header(header::CONTENT_TYPE, "application/json")
        .header("x-inngest-sdk", "inngest-js:v3.0.0")
        .header("x-inngest-req-version", "2")
        .body(axum::body::Body::from(body))
        .unwrap()
}

async fn serve(app: Router) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (address, task)
}

async fn scheduled_run(
    address: SocketAddr,
    retries: u32,
) -> (
    Store,
    Database,
    ScheduleSourceV1,
    Exec,
    QueueStore<MultiplexedConnection>,
) {
    let store = Store::start().await;
    let db = Database::open(&store).await;
    let mut client = ScheduleClient::connect(&store.config).await.unwrap();
    let now = client.server_time_ms().await.unwrap();
    let mut source = support_source(now);
    source.function.step_uri = format!("http://{address}/serve");
    source.function.retries = retries;
    let run = ulid(&source.identity.run_id);
    let event_id = ulid(&source.internal_event_id);
    sqlx::query(
        "INSERT INTO apps(id,name,sdk_language,sdk_version,status,checksum,url)
         VALUES(?, 'direct-worker-test', 'js', '3.0.0', 'ok', 'direct-worker-test', ?)",
    )
    .bind(&source.identity.app_id)
    .bind(&source.function.step_uri)
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO functions(id,app_id,name,slug,config)
         VALUES(?, ?, 'direct-worker-test', 'direct-worker-test', '{}')",
    )
    .bind(&source.identity.function_id)
    .bind(&source.identity.app_id)
    .execute(&db.pool)
    .await
    .unwrap();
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
    let consumer = DirectScheduleConsumer::new(db.pool.clone(), connection.clone());
    assert_eq!(
        consumer.dispatch_next().await.unwrap(),
        inngest_service::schedule_dispatch::direct::DirectScheduleOutcome::Applied { outbox_id }
    );
    let executor = Executor {
        state: RunStateStore::new(connection.clone(), RunStateKeys::default()),
        queue: queue.clone(),
        pauses: PauseStore::new(connection, PauseKeys::default()),
    };
    (store, db, source, executor, queue)
}

fn adapter(db: &Database, executor: Exec) -> DirectRequestAdapter<MultiplexedConnection> {
    DirectRequestAdapter::new(
        db.pool.clone(),
        executor,
        AddressPolicy::AllowLoopback,
        b"direct-worker-test-key",
    )
}

fn options() -> ConsumerOptions {
    ConsumerOptions {
        workers: 8,
        partition_workers: 2,
        poll_tick: Duration::from_millis(10),
        sequential: false,
        scavenger: false,
        retry_interval: Some(Duration::from_millis(20)),
        ..ConsumerOptions::default()
    }
}

async fn observed_executor(
    store: &Store,
    run_id: &str,
    observed: mpsc::UnboundedSender<()>,
) -> (Executor<ObserveCancelCheck>, QueueStore<ObserveCancelCheck>) {
    let connection = ObserveCancelCheck {
        inner: store.connection().await,
        key: QueueKeys::default().run_cancel_wake(run_id),
        first_false: Arc::new(AtomicBool::new(false)),
        observed,
    };
    let queue = QueueStore::new(connection.clone(), QueueKeys::default());
    let executor = Executor {
        state: RunStateStore::new(connection.clone(), RunStateKeys::default()),
        queue: queue.clone(),
        pauses: PauseStore::new(connection, PauseKeys::default()),
    };
    (executor, queue)
}

async fn insert_consumed_timeout_cancel(
    store: &Store,
    db: &Database,
    source: &ScheduleSourceV1,
    step_id: &str,
) {
    let now = chrono::Utc::now().timestamp_millis();
    sqlx::query(
        "INSERT INTO native_pauses
         (run_id, step_id, function_id, account_id, event_name, trigger_event,
          created_at_ms, expires_at_ms, state, cancel)
         VALUES (?, ?, ?, ?, NULL, '{}', ?, ?, 'consumed', 1)",
    )
    .bind(&source.identity.run_id)
    .bind(step_id)
    .bind(&source.identity.function_id)
    .bind(&source.identity.account_id)
    .bind(now)
    .bind(now + 60_000)
    .execute(&db.pool)
    .await
    .unwrap();

    let identifier = native_step_state::run_state::Identifier {
        run_id: source.identity.run_id.clone(),
        function_id: source.identity.function_id.clone(),
        account_id: source.identity.account_id.clone(),
        ..Default::default()
    };
    let connection = store.connection().await;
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

async fn wake_run_cancel(store: &Store, source: &ScheduleSourceV1) {
    let mut connection = store.connection().await;
    direct_cancel::wake_native_cancel(
        &mut connection,
        &QueueKeys::default(),
        &source.identity.function_id,
        &source.identity.account_id,
        &source.identity.run_id,
    )
    .await
    .unwrap();
}

async fn consume_source_integrity_failure(
    db: &Database,
    source: &ScheduleSourceV1,
    executor: Exec,
    queue: QueueStore<MultiplexedConnection>,
) {
    let adapter = adapter(db, executor);
    let (handled_tx, handled_rx) = oneshot::channel();
    let handled_tx = Arc::new(Mutex::new(Some(handled_tx)));
    let run = move |info, item| {
        let adapter = adapter.clone();
        let handled_tx = handled_tx.clone();
        async move {
            let result = adapter.handle(info, item).await;
            let rejected = matches!(&result, Ok(DirectRunOutcome::NoRequest));
            if let Some(sender) = handled_tx.lock().unwrap().take() {
                let _ = sender.send(rejected);
            }
            match result {
                Ok(DirectRunOutcome::NoRequest | DirectRunOutcome::Cancelled) => Ok(()),
                Ok(_) => Err(RunError::new(
                    Retry::Never,
                    "invalid schedule source reached SDK handling",
                )),
                Err(error) => Err(error),
            }
        }
    };
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let consumer = tokio::spawn(consume(queue, options(), run, async move {
        let _ = shutdown_rx.await;
    }));
    assert!(
        tokio::time::timeout(Duration::from_secs(8), handled_rx)
            .await
            .expect("invalid source item was not processed")
            .unwrap(),
        "source integrity failure was not rejected before SDK handling"
    );
    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(4), consumer)
        .await
        .expect("native queue consumer did not stop")
        .unwrap()
        .unwrap();

    let blocked: Option<String> =
        sqlx::query_scalar("SELECT blocked_reason FROM native_run_status WHERE run_id = ?")
            .bind(ulid(&source.identity.run_id).as_slice())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(blocked.as_deref(), Some("direct_queue_integrity_failure"));
}

#[tokio::test]
async fn native_consume_retries_sdk_request_using_registered_attempt_limit() {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let (address, server) = serve(Router::new().route("/serve", post(retry_sdk)).with_state(
        RetryState {
            requests: requests.clone(),
        },
    ))
    .await;
    let (_store, db, source, executor, queue) = scheduled_run(address, 1).await;
    let adapter = adapter(&db, executor.clone());
    let (finished_tx, finished_rx) = oneshot::channel::<Option<TerminalHistoryResultV1>>();
    let finished_tx = Arc::new(Mutex::new(Some(finished_tx)));
    let run = move |info, item| {
        let adapter = adapter.clone();
        let finished_tx = finished_tx.clone();
        async move {
            match adapter.handle(info, item).await? {
                DirectRunOutcome::Continued => Ok(()),
                DirectRunOutcome::Completed { history_result, .. } => {
                    if let Some(sender) = finished_tx.lock().unwrap().take() {
                        let _ = sender.send(history_result);
                    }
                    Ok(())
                }
                DirectRunOutcome::NoRequest | DirectRunOutcome::Cancelled => Ok(()),
                DirectRunOutcome::Failed { .. } => Err(RunError::new(
                    Retry::Never,
                    "test expected SDK completion after its transport retry",
                )),
            }
        }
    };
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let consumer = tokio::spawn(consume(queue, options(), run, async move {
        let _ = shutdown_rx.await;
    }));
    let history_result = tokio::time::timeout(Duration::from_secs(8), finished_rx)
        .await
        .expect("SDK request did not complete after retry")
        .unwrap();
    let history_result = history_result.expect("206 RunComplete lost its Go history output");
    assert_eq!(history_result.output, "");
    assert_eq!(
        history_result.raw_output,
        serde_json::Value::String(r#"[{"op":"RunComplete","data":{"done":true}}]"#.into())
    );
    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(4), consumer)
        .await
        .expect("native queue consumer did not stop")
        .unwrap()
        .unwrap();
    server.abort();

    let requests = requests.lock().unwrap().clone();
    assert_eq!(
        requests.len(),
        3,
        "expected the retry request and its distinct discovery successor: {requests:?}"
    );
    let first = &requests[0]["ctx"];
    let second = &requests[1]["ctx"];
    let third = &requests[2]["ctx"];
    assert_eq!(first["run_id"], source.identity.run_id);
    assert_eq!(first["step_id"], source.function.step_id);
    assert_eq!(first["attempt"], 0);
    assert_eq!(second["attempt"], 1);
    assert_eq!(first["max_attempts"], 2);
    assert_eq!(second["max_attempts"], 2);
    assert_eq!(first["job_id"], second["job_id"]);
    assert_ne!(second["job_id"], third["job_id"]);
    assert_eq!(third["attempt"], 0);
    assert_ne!(first["generation_id"], second["generation_id"]);
    assert_ne!(first["request_id"], second["request_id"]);
    let expected_qi = base64::engine::general_purpose::STANDARD
        .encode(format!("{}::", first["job_id"].as_str().unwrap()));
    assert_eq!(first["qi_id"], expected_qi);

    let steps = executor
        .state
        .load_steps(&source.identity.function_id, &source.identity.run_id)
        .await
        .unwrap();
    assert_eq!(steps["result"], br#"{"data":{"ok":true}}"#);
}

#[tokio::test]
async fn direct_discovery_history_write_failure_does_not_repeat_accepted_sdk_calls() {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let (address, server) = serve(
        Router::new()
            .route("/serve", post(discovery_sdk))
            .with_state(DiscoveryState {
                requests: requests.clone(),
            }),
    )
    .await;
    let (store, db, source, executor, queue) = scheduled_run(address, 0).await;
    let adapter = adapter(&db, executor);
    let finalizer = Arc::new(DirectTerminalFinalizer::new(
        db.pool.clone(),
        store.connection().await,
    ));
    sqlx::query(
        "CREATE TRIGGER reject_step_completed_history BEFORE INSERT ON history\n         WHEN NEW.type = 'StepCompleted' BEGIN SELECT RAISE(ABORT, 'injected history failure'); END",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    let (completed_tx, completed_rx) = oneshot::channel();
    let completed_tx = Arc::new(Mutex::new(Some(completed_tx)));
    let run = move |info: native_step_state::queue_consumer::RunInfo,
                    item: native_step_state::queue_item::Item| {
        let adapter = adapter.clone();
        let finalizer = finalizer.clone();
        let completed_tx = completed_tx.clone();
        async move {
            match adapter.handle(info.clone(), item.clone()).await? {
                DirectRunOutcome::Continued | DirectRunOutcome::NoRequest => Ok(()),
                DirectRunOutcome::Completed { output, .. } => {
                    let output = match output {
                        sdk_transport::sdk_response::ParsedOutput::Empty => TerminalOutputV1::Empty,
                        sdk_transport::sdk_response::ParsedOutput::Object(json) => {
                            TerminalOutputV1::Object(String::from_utf8_lossy(&json).into_owned())
                        }
                        sdk_transport::sdk_response::ParsedOutput::RawJson(json) => {
                            TerminalOutputV1::RawJson(String::from_utf8_lossy(&json).into_owned())
                        }
                        sdk_transport::sdk_response::ParsedOutput::Text(text) => {
                            TerminalOutputV1::Text(text)
                        }
                    };
                    finalizer
                        .finish_claimed(&info, &item, DirectTerminalEnd::Completed(output))
                        .await
                        .map_err(|error| RunError::new(Retry::Always, error.to_string()))?;
                    if let Some(sender) = completed_tx.lock().unwrap().take() {
                        let _ = sender.send(());
                    }
                    Ok(())
                }
                DirectRunOutcome::Cancelled | DirectRunOutcome::Failed { .. } => Err(
                    RunError::new(Retry::Never, "DiscoveryRequest flow ended unexpectedly"),
                ),
            }
        }
    };
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let consumer = tokio::spawn(consume(queue, options(), run, async move {
        let _ = shutdown_rx.await;
    }));
    tokio::time::timeout(Duration::from_secs(8), completed_rx)
        .await
        .expect("DiscoveryRequest did not schedule the next SDK request")
        .unwrap();
    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(4), consumer)
        .await
        .expect("native queue consumer did not stop")
        .unwrap()
        .unwrap();
    server.abort();

    {
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 2, "expected one discovery follow-up");
        assert_eq!(requests[0]["ctx"]["run_id"], source.identity.run_id);
        assert_eq!(requests[1]["ctx"]["run_id"], source.identity.run_id);
    }

    let run_bytes = ulid(&source.identity.run_id);
    let lifecycle_counts: Vec<(String, i64)> =
        sqlx::query_as("SELECT type, count(*) FROM history WHERE run_id = ? GROUP BY type")
            .bind(run_bytes.as_slice())
            .fetch_all(&db.pool)
            .await
            .unwrap();
    let count = |kind: &str| {
        lifecycle_counts
            .iter()
            .find(|(actual, _)| actual == kind)
            .map_or(0, |(_, count)| *count)
    };
    assert_eq!(count("FunctionStarted"), 1);
    assert_eq!(count("StepStarted"), 2);
    assert_eq!(count("StepCompleted"), 0);
    assert_eq!(count("FunctionCompleted"), 1);
    let idempotency_keys: Vec<String> =
        sqlx::query_scalar("SELECT DISTINCT idempotency_key FROM history WHERE run_id = ?")
            .bind(run_bytes.as_slice())
            .fetch_all(&db.pool)
            .await
            .unwrap();
    assert_eq!(idempotency_keys.len(), 1);
    assert!(
        !idempotency_keys[0].ends_with(':'),
        "V1 queue fields lost the run idempotency key"
    );
    let parents: Vec<(String, Option<String>)> = sqlx::query_as(
        r#"SELECT span_id, json_extract(attributes, '$."group.id"')
           FROM spans WHERE run_id = ? AND name = 'executor.step.discovery'
           ORDER BY start_time, span_id"#,
    )
    .bind(&source.identity.run_id)
    .fetch_all(&db.pool)
    .await
    .unwrap();
    type ExecutionSpan = (Option<String>, String, Option<String>, Option<String>);
    let executions: Vec<ExecutionSpan> = sqlx::query_as(
        r#"SELECT parent_span_id, status, output,
                  json_extract(attributes, '$."group.id"')
           FROM spans
           WHERE run_id = ? AND name = 'executor.execution'
           ORDER BY json_extract(attributes, '$."step.attempt"')"#,
    )
    .bind(&source.identity.run_id)
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert_eq!(parents.len(), 2, "each discovery group gets a parent span");
    assert_ne!(parents[0].0, parents[1].0);
    assert_ne!(parents[0].1, parents[1].1);
    assert_eq!(executions.len(), 2, "both SDK attempts are projected");
    for (parent_span_id, _, _, execution_group) in &executions {
        let parent_span_id = parent_span_id.as_deref().unwrap();
        let parent_group = parents
            .iter()
            .find(|(span_id, _)| span_id == parent_span_id)
            .map(|(_, group_id)| group_id);
        assert_eq!(parent_group, Some(execution_group));
    }
    assert!(
        executions
            .iter()
            .all(|execution| execution.1 == "Completed")
    );
    assert!(executions.iter().any(|execution| execution.2.is_none()));
    assert!(
        executions
            .iter()
            .any(|execution| execution.2.as_deref() == Some(r#"{"data":{"done":true}}"#))
    );
}

#[tokio::test]
async fn direct_step_planned_writes_scheduled_history_and_finishes() {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let (address, server) = serve(
        Router::new()
            .route("/serve", post(planned_step_sdk))
            .with_state(PlannedStepState {
                requests: requests.clone(),
            }),
    )
    .await;
    let (store, db, source, executor, queue) = scheduled_run(address, 0).await;
    let adapter = adapter(&db, executor);
    let finalizer = Arc::new(DirectTerminalFinalizer::new(
        db.pool.clone(),
        store.connection().await,
    ));
    let (completed_tx, completed_rx) = oneshot::channel();
    let completed_tx = Arc::new(Mutex::new(Some(completed_tx)));
    let run = move |info: native_step_state::queue_consumer::RunInfo,
                    item: native_step_state::queue_item::Item| {
        let adapter = adapter.clone();
        let finalizer = finalizer.clone();
        let completed_tx = completed_tx.clone();
        async move {
            match adapter.handle(info.clone(), item.clone()).await? {
                DirectRunOutcome::Continued | DirectRunOutcome::NoRequest => Ok(()),
                DirectRunOutcome::Completed { output, .. } => {
                    let output = match output {
                        sdk_transport::sdk_response::ParsedOutput::Empty => TerminalOutputV1::Empty,
                        sdk_transport::sdk_response::ParsedOutput::Object(json) => {
                            TerminalOutputV1::Object(String::from_utf8_lossy(&json).into_owned())
                        }
                        sdk_transport::sdk_response::ParsedOutput::RawJson(json) => {
                            TerminalOutputV1::RawJson(String::from_utf8_lossy(&json).into_owned())
                        }
                        sdk_transport::sdk_response::ParsedOutput::Text(text) => {
                            TerminalOutputV1::Text(text)
                        }
                    };
                    finalizer
                        .finish_claimed(&info, &item, DirectTerminalEnd::Completed(output))
                        .await
                        .map_err(|error| RunError::new(Retry::Always, error.to_string()))?;
                    if let Some(sender) = completed_tx.lock().unwrap().take() {
                        let _ = sender.send(());
                    }
                    Ok(())
                }
                DirectRunOutcome::Cancelled | DirectRunOutcome::Failed { .. } => Err(
                    RunError::new(Retry::Never, "StepPlanned flow ended unexpectedly"),
                ),
            }
        }
    };
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let consumer = tokio::spawn(consume(queue, options(), run, async move {
        let _ = shutdown_rx.await;
    }));
    tokio::time::timeout(Duration::from_secs(8), completed_rx)
        .await
        .expect("StepPlanned flow did not finish")
        .unwrap();
    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(4), consumer)
        .await
        .expect("native queue consumer did not stop")
        .unwrap()
        .unwrap();
    server.abort();

    assert_eq!(requests.lock().unwrap().len(), 3);
    let run_bytes = ulid(&source.identity.run_id);
    let scheduled: (String, String, i64, String) = sqlx::query_as(
        "SELECT step_id, step_name, attempt, group_id FROM history WHERE run_id = ? AND type = 'StepScheduled'",
    )
    .bind(run_bytes.as_slice())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(scheduled.0, source.function.step_id);
    assert_eq!(scheduled.1, "child step");
    assert_eq!(scheduled.2, 0);
    assert!(!scheduled.3.is_empty());

    let lifecycle_counts: Vec<(String, i64)> =
        sqlx::query_as("SELECT type, count(*) FROM history WHERE run_id = ? GROUP BY type")
            .bind(run_bytes.as_slice())
            .fetch_all(&db.pool)
            .await
            .unwrap();
    let count = |kind: &str| {
        lifecycle_counts
            .iter()
            .find(|(actual, _)| actual == kind)
            .map_or(0, |(_, count)| *count)
    };
    assert_eq!(count("FunctionStarted"), 1);
    assert_eq!(count("StepStarted"), 3);
    assert_eq!(count("StepCompleted"), 3);
    assert_eq!(count("FunctionCompleted"), 1);
    let terminal_payload: String =
        sqlx::query_scalar("SELECT payload FROM native_finalizations WHERE run_id = ?")
            .bind(run_bytes.as_slice())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    let terminal_payload: Value = serde_json::from_str(&terminal_payload).unwrap();
    assert_eq!(terminal_payload["attempt"].as_i64().unwrap_or(0), 0);
    assert!(
        uuid::Uuid::parse_str(
            terminal_payload["group_id"]
                .as_str()
                .expect("terminal history group ID was not retained")
        )
        .is_ok()
    );
}

#[tokio::test]
async fn consumed_singleton_cancellation_avoids_an_sdk_request() {
    let calls = Arc::new(AtomicUsize::new(0));
    let (address, server) = serve(
        Router::new()
            .route("/serve", post(counted_sdk))
            .with_state(calls.clone()),
    )
    .await;
    let (_store, db, source, executor, queue) = scheduled_run(address, 0).await;
    let now = chrono::Utc::now().timestamp_millis();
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

    let adapter = adapter(&db, executor.clone());
    let (handled_tx, handled_rx) = oneshot::channel();
    let handled_tx = Arc::new(Mutex::new(Some(handled_tx)));
    let run = move |info, item| {
        let adapter = adapter.clone();
        let handled_tx = handled_tx.clone();
        async move {
            let result = adapter.handle(info, item).await;
            if let Some(sender) = handled_tx.lock().unwrap().take() {
                let _ = sender.send(matches!(&result, Ok(DirectRunOutcome::Cancelled)));
            }
            match result? {
                DirectRunOutcome::Cancelled | DirectRunOutcome::NoRequest => Ok(()),
                other => Err(RunError::new(
                    Retry::Never,
                    format!("singleton cancellation reached the SDK: {other:?}"),
                )),
            }
        }
    };
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let consumer = tokio::spawn(consume(queue, options(), run, async move {
        let _ = shutdown_rx.await;
    }));
    assert!(
        tokio::time::timeout(Duration::from_secs(8), handled_rx)
            .await
            .expect("cancelled start was not handled")
            .unwrap(),
        "consumed singleton cancellation was not recognized before the SDK request"
    );
    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(4), consumer)
        .await
        .expect("native queue consumer did not stop")
        .unwrap()
        .unwrap();
    server.abort();

    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(
        executor
            .state
            .load_steps(&source.identity.function_id, &source.identity.run_id)
            .await
            .unwrap()
            .is_empty(),
        "cancelled start created run state before SDK admission"
    );
}

#[tokio::test]
async fn finish_timeout_cancels_an_inflight_sdk_request_without_saving_late_output() {
    let (started_tx, started_rx) = oneshot::channel();
    let released = Arc::new(AtomicBool::new(false));
    let release_notify = Arc::new(Notify::new());
    let (address, server) = serve(Router::new().route("/serve", post(held_sdk)).with_state(
        HeldState {
            started: Arc::new(Mutex::new(Some(started_tx))),
            released: released.clone(),
            release_notify: release_notify.clone(),
            finished: Arc::new(Notify::new()),
        },
    ))
    .await;
    let (store, db, source, _executor, _queue) = scheduled_run(address, 0).await;
    let (marker_seen_tx, mut marker_seen_rx) = mpsc::unbounded_channel();
    let (executor, queue) =
        observed_executor(&store, &source.identity.run_id, marker_seen_tx).await;
    let executor_for_assert = executor.clone();
    let adapter = DirectRequestAdapter::new(
        db.pool.clone(),
        executor,
        AddressPolicy::AllowLoopback,
        b"direct-worker-test-key",
    );
    let finalizer = DirectTerminalFinalizer::new(db.pool.clone(), store.connection().await);
    let (done_tx, done_rx) = oneshot::channel::<Result<bool, String>>();
    let done_tx = Arc::new(Mutex::new(Some(done_tx)));
    let callback_finalizer = finalizer.clone();
    let callback_pool = db.pool.clone();
    let callback_adapter = adapter.clone();
    let run = move |info, item| {
        let finalizer = callback_finalizer.clone();
        let pool = callback_pool.clone();
        let adapter = callback_adapter.clone();
        let done_tx = done_tx.clone();
        async move {
            let result = async {
                if direct_cancel::finalize_claimed(&pool, &finalizer, &info, &item)
                    .await
                    .map_err(|error| format!("{error:?}"))?
                    .is_some()
                {
                    return Err("cancellation finalized before the held SDK request".into());
                }
                match adapter
                    .handle(info.clone(), item.clone())
                    .await
                    .map_err(|error| format!("{error:?}"))?
                {
                    DirectRunOutcome::Cancelled => {
                        let finalized =
                            direct_cancel::finalize_claimed(&pool, &finalizer, &info, &item)
                                .await
                                .map_err(|error| format!("{error:?}"))?;
                        Ok(finalized.is_some())
                    }
                    outcome => Err(format!("expected eager cancellation, got {outcome:?}")),
                }
            }
            .await;
            if let Some(sender) = done_tx.lock().unwrap().take() {
                let _ = sender.send(result.clone());
            }
            result
                .map(|_| ())
                .map_err(|message| RunError::new(Retry::Always, message))
        }
    };
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let consumer = tokio::spawn(consume(queue, options(), run, async move {
        let _ = shutdown_rx.await;
    }));

    tokio::time::timeout(Duration::from_secs(5), started_rx)
        .await
        .expect("SDK request did not reach the held handler")
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), marker_seen_rx.recv())
        .await
        .expect("in-flight cancellation poll did not observe a false marker")
        .expect("in-flight cancellation observer closed");
    insert_consumed_timeout_cancel(&store, &db, &source, "timeout:finish").await;
    wake_run_cancel(&store, &source).await;

    assert!(
        tokio::time::timeout(Duration::from_secs(3), done_rx)
            .await
            .expect("in-flight SDK request did not cancel eagerly")
            .unwrap()
            .unwrap(),
        "target lease was not finalized from the consumed timeout pause"
    );
    released.store(true, Ordering::Release);
    release_notify.notify_one();
    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(4), consumer)
        .await
        .expect("native queue consumer did not stop after cancellation")
        .unwrap()
        .unwrap();
    server.abort();

    let run_id = ulid(&source.identity.run_id);
    let status: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM native_run_status WHERE run_id = ? AND status = 'cancelled'",
    )
    .bind(run_id.as_slice())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let finishes: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM function_finishes WHERE run_id = ? AND status = 'Cancelled'",
    )
    .bind(run_id.as_slice())
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let receipts: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_finalizations WHERE run_id = ?")
            .bind(run_id.as_slice())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!((status, finishes, receipts), (1, 1, 1));
    assert!(
        executor_for_assert
            .state
            .load_steps(&source.identity.function_id, &source.identity.run_id)
            .await
            .unwrap()
            .is_empty(),
        "late SDK output was persisted after cancellation"
    );
}

#[tokio::test]
async fn timeout_wake_bypasses_a_future_start_admission_retry() {
    let calls = Arc::new(AtomicUsize::new(0));
    let (address, server) = serve(
        Router::new()
            .route("/serve", post(counted_sdk))
            .with_state(calls.clone()),
    )
    .await;
    let (store, db, source, _executor, original_queue) = scheduled_run(address, 0).await;
    let mut jobs = original_queue
        .run_jobs(&source.identity.run_id, &source.identity.env_id)
        .await
        .unwrap();
    let start = jobs.pop().unwrap();
    let now = chrono::Utc::now().timestamp_millis();
    original_queue.requeue(start, now + 900, now).await.unwrap();

    let (marker_seen_tx, mut marker_seen_rx) = mpsc::unbounded_channel();
    let (executor, queue) =
        observed_executor(&store, &source.identity.run_id, marker_seen_tx).await;
    let adapter = DirectRequestAdapter::new(
        db.pool.clone(),
        executor,
        AddressPolicy::AllowLoopback,
        b"direct-worker-test-key",
    );
    let finalizer = DirectTerminalFinalizer::new(db.pool.clone(), store.connection().await);
    let admission_calls = Arc::new(AtomicUsize::new(0));
    let callback_admission_calls = admission_calls.clone();
    let callback_finalizer = finalizer.clone();
    let callback_pool = db.pool.clone();
    let callback_adapter = adapter.clone();
    let (done_tx, done_rx) = oneshot::channel::<Result<bool, String>>();
    let done_tx = Arc::new(Mutex::new(Some(done_tx)));
    let run = move |info, item| {
        let finalizer = callback_finalizer.clone();
        let pool = callback_pool.clone();
        let adapter = callback_adapter.clone();
        let admission_calls = callback_admission_calls.clone();
        let done_tx = done_tx.clone();
        async move {
            let result = async {
                if direct_cancel::finalize_claimed(&pool, &finalizer, &info, &item)
                    .await
                    .map_err(|error| format!("{error:?}"))?
                    .is_some()
                {
                    return Ok(true);
                }
                // This counter stands for the callback's normal admission
                // step. The queue item is parked in the same future-at state
                // used by a capacity-limited start retry.
                admission_calls.fetch_add(1, Ordering::SeqCst);
                match adapter
                    .handle(info.clone(), item.clone())
                    .await
                    .map_err(|error| format!("{error:?}"))?
                {
                    DirectRunOutcome::Cancelled => {
                        direct_cancel::finalize_claimed(&pool, &finalizer, &info, &item)
                            .await
                            .map(|result| result.is_some())
                            .map_err(|error| format!("{error:?}"))
                    }
                    outcome => Err(format!(
                        "expected queued start cancellation, got {outcome:?}"
                    )),
                }
            }
            .await;
            if let Some(sender) = done_tx.lock().unwrap().take() {
                let _ = sender.send(result.clone());
            }
            result
                .map(|_| ())
                .map_err(|message| RunError::new(Retry::Always, message))
        }
    };
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let consumer = tokio::spawn(consume(queue, options(), run, async move {
        let _ = shutdown_rx.await;
    }));

    tokio::time::timeout(Duration::from_secs(3), marker_seen_rx.recv())
        .await
        .expect("parked start did not observe its first false cancel-marker read")
        .expect("cancel-marker observer closed before lease wait");
    insert_consumed_timeout_cancel(&store, &db, &source, "timeout:start").await;
    wake_run_cancel(&store, &source).await;
    assert!(
        tokio::time::timeout(Duration::from_secs(3), done_rx)
            .await
            .expect("cancel wake did not bypass the start retry delay")
            .unwrap()
            .unwrap(),
        "start retry was not finalized from its consumed timeout pause"
    );
    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(4), consumer)
        .await
        .expect("native queue consumer did not stop after start cancellation")
        .unwrap()
        .unwrap();
    server.abort();

    assert_eq!(admission_calls.load(Ordering::SeqCst), 0);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn native_consume_retries_step_error_and_keeps_retry_trace() {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let (address, server) = serve(
        Router::new()
            .route("/serve", post(step_error_sdk))
            .with_state(StepErrorState {
                requests: requests.clone(),
                no_retry: false,
            }),
    )
    .await;
    let (_store, db, source, executor, queue) = scheduled_run(address, 1).await;
    let adapter = adapter(&db, executor.clone());
    let (handled_tx, handled_rx) = oneshot::channel();
    let handled_tx = Arc::new(Mutex::new(Some(handled_tx)));
    let run = move |info, item| {
        let adapter = adapter.clone();
        let handled_tx = handled_tx.clone();
        async move {
            match adapter.handle(info, item).await? {
                DirectRunOutcome::Continued => Ok(()),
                DirectRunOutcome::Completed { .. } => {
                    if let Some(sender) = handled_tx.lock().unwrap().take() {
                        let _ = sender.send(());
                    }
                    Ok(())
                }
                DirectRunOutcome::NoRequest | DirectRunOutcome::Cancelled => Ok(()),
                DirectRunOutcome::Failed { .. } => Err(RunError::new(
                    Retry::Never,
                    "step error retry did not complete successfully",
                )),
            }
        }
    };
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let consumer = tokio::spawn(consume(queue, options(), run, async move {
        let _ = shutdown_rx.await;
    }));
    tokio::time::timeout(Duration::from_secs(8), handled_rx)
        .await
        .expect("SDK did not retry StepError")
        .unwrap();
    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(4), consumer)
        .await
        .expect("native queue consumer did not stop")
        .unwrap()
        .unwrap();
    server.abort();

    {
        let requests = requests.lock().unwrap();
        assert_eq!(
            requests.len(),
            3,
            "StepRun after the SDK retry should schedule one distinct successor"
        );
        assert_eq!(requests[0]["ctx"]["attempt"], 0);
        assert_eq!(requests[1]["ctx"]["attempt"], 1);
        assert_eq!(requests[2]["ctx"]["attempt"], 0);
        assert_eq!(requests[0]["ctx"]["job_id"], requests[1]["ctx"]["job_id"]);
        assert_ne!(requests[1]["ctx"]["job_id"], requests[2]["ctx"]["job_id"]);
    }
    let rows: Vec<(String, String)> =
        sqlx::query_as("SELECT status, attributes FROM spans WHERE run_id = ? ORDER BY span_id")
            .bind(&source.identity.run_id)
            .fetch_all(&db.pool)
            .await
            .unwrap();
    let retry = rows.iter().find_map(|(status, raw)| {
        let attributes: Value = serde_json::from_str(raw).ok()?;
        (attributes["step.id"] == "flaky").then_some((status.as_str(), attributes))
    });
    let (status, attributes) = retry.expect("retry StepError trace was not recorded");
    assert_eq!(status, "Errored");
    assert_eq!(attributes["step.op"], "StepError");
    assert_eq!(attributes["step.attempt"], 0);
    let saved = executor
        .state
        .load_step_outputs(&source.identity.function_id, &source.identity.run_id)
        .await
        .unwrap();
    assert_eq!(
        saved.get("result").map(Vec::as_slice),
        Some(br#"{"data":{"ok":true}}"#.as_slice())
    );
}

async fn assert_step_error_is_final(retries: u32, no_retry: bool) {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let (address, server) = serve(
        Router::new()
            .route("/serve", post(step_error_sdk))
            .with_state(StepErrorState {
                requests: requests.clone(),
                no_retry,
            }),
    )
    .await;
    let (_store, db, source, executor, queue) = scheduled_run(address, retries).await;
    let adapter = adapter(&db, executor.clone());
    let (handled_tx, handled_rx) = oneshot::channel();
    let handled_tx = Arc::new(Mutex::new(Some(handled_tx)));
    let run = move |info, item| {
        let adapter = adapter.clone();
        let handled_tx = handled_tx.clone();
        async move {
            match adapter.handle(info, item).await? {
                DirectRunOutcome::Continued => {
                    if let Some(sender) = handled_tx.lock().unwrap().take() {
                        let _ = sender.send(());
                    }
                    Ok(())
                }
                DirectRunOutcome::NoRequest | DirectRunOutcome::Cancelled => Ok(()),
                DirectRunOutcome::Completed { .. } | DirectRunOutcome::Failed { .. } => Err(
                    RunError::new(Retry::Never, "final StepError did not continue discovery"),
                ),
            }
        }
    };
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let mut consumer_options = options();
    consumer_options.sequential = true;
    let consumer = tokio::spawn(consume(queue, consumer_options, run, async move {
        let _ = shutdown_rx.await;
    }));
    tokio::time::timeout(Duration::from_secs(8), handled_rx)
        .await
        .expect("final StepError was not converted to StepFailed")
        .unwrap();
    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(4), consumer)
        .await
        .expect("native queue consumer did not stop")
        .unwrap()
        .unwrap();
    server.abort();

    {
        let requests = requests.lock().unwrap();
        assert!(!requests.is_empty());
        assert!(
            requests
                .iter()
                .all(|request| request["ctx"]["attempt"] == 0),
            "final StepError unexpectedly requested an SDK retry: {requests:?}"
        );
        assert!(
            requests.len() <= 2,
            "unexpected follow-up requests: {requests:?}"
        );
        if let Some(discovery) = requests.get(1) {
            assert!(
                discovery["steps"].get("flaky").is_some(),
                "final StepError should discover with its saved output: {discovery:?}"
            );
        }
    }
    let saved = executor
        .state
        .load_step_outputs(&source.identity.function_id, &source.identity.run_id)
        .await
        .unwrap();
    assert!(saved.contains_key("flaky"));
    let rows: Vec<(String, String)> =
        sqlx::query_as("SELECT status, attributes FROM spans WHERE run_id = ? ORDER BY span_id")
            .bind(&source.identity.run_id)
            .fetch_all(&db.pool)
            .await
            .unwrap();
    let error = rows.iter().find_map(|(status, raw)| {
        let attributes: Value = serde_json::from_str(raw).ok()?;
        (attributes["step.id"] == "flaky").then_some((status.as_str(), attributes))
    });
    let (status, attributes) = error.expect("final StepError trace was not recorded");
    assert_eq!(status, "Failed");
    assert_eq!(attributes["step.op"], "StepFailed");
}

#[tokio::test]
async fn direct_step_error_non_retryable_and_exhausted_attempts_finalize_error_step() {
    assert_step_error_is_final(1, true).await;
    assert_step_error_is_final(0, false).await;
}

#[tokio::test]
async fn invalid_wait_preflight_does_not_leave_queued_trace_or_pause() {
    let (address, server) = serve(Router::new().route("/serve", post(invalid_wait_sdk))).await;
    let (_store, db, source, executor, queue) = scheduled_run(address, 0).await;
    let adapter = adapter(&db, executor);
    let (failure_tx, failure_rx) = oneshot::channel();
    let failure_tx = Arc::new(Mutex::new(Some(failure_tx)));
    let run = move |info, item| {
        let adapter = adapter.clone();
        let failure_tx = failure_tx.clone();
        async move {
            match adapter.handle(info, item).await? {
                DirectRunOutcome::Failed { failure, .. } => {
                    if let Some(sender) = failure_tx.lock().unwrap().take() {
                        let _ = sender.send(format!("{failure:?}"));
                    }
                    Ok(())
                }
                other => Err(RunError::new(
                    Retry::Never,
                    format!("invalid wait did not fail before applying: {other:?}"),
                )),
            }
        }
    };
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let consumer = tokio::spawn(consume(queue, options(), run, async move {
        let _ = shutdown_rx.await;
    }));
    let failure = tokio::time::timeout(Duration::from_secs(8), failure_rx)
        .await
        .expect("invalid wait did not fail early")
        .unwrap();
    assert!(failure.contains("InvalidExpression"), "{failure}");
    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(4), consumer)
        .await
        .expect("native queue consumer did not stop")
        .unwrap()
        .unwrap();
    server.abort();

    let pauses: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM native_pauses WHERE run_id = ? AND step_id = 'bad-wait'",
    )
    .bind(&source.identity.run_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(pauses, 0);
    let spans: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM spans WHERE run_id = ? AND json_extract(attributes, '$.step.id') = 'bad-wait'",
    )
    .bind(&source.identity.run_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(spans, 0);
}

#[tokio::test]
async fn failed_trace_projection_keeps_receipt_without_replaying_sdk_request() {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let second_request = Arc::new(Notify::new());
    let (address, server) = serve(
        Router::new()
            .route("/serve", post(observed_step_sdk))
            .with_state(ObservedSdkState {
                requests: requests.clone(),
                second_request: second_request.clone(),
            }),
    )
    .await;
    let (_store, db, source, executor, queue) = scheduled_run(address, 0).await;
    sqlx::query(
        "CREATE TRIGGER reject_direct_step_span BEFORE INSERT ON spans
         WHEN NEW.name = 'executor.step'
         BEGIN SELECT RAISE(FAIL, 'injected trace projection failure'); END",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    let adapter = adapter(&db, executor);
    let run = move |info, item| {
        let adapter = adapter.clone();
        async move {
            match adapter.handle(info, item).await? {
                DirectRunOutcome::Continued
                | DirectRunOutcome::NoRequest
                | DirectRunOutcome::Cancelled => Ok(()),
                other => Err(RunError::new(
                    Retry::Never,
                    format!(
                        "accepted SDK response did not continue after trace failure: {other:?}"
                    ),
                )),
            }
        }
    };
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let consumer = tokio::spawn(consume(queue, options(), run, async move {
        let _ = shutdown_rx.await;
    }));
    tokio::time::timeout(Duration::from_secs(8), second_request.notified())
        .await
        .expect("accepted StepRun did not reach its distinct discovery request");
    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(4), consumer)
        .await
        .expect("native queue consumer did not stop")
        .unwrap()
        .unwrap();
    server.abort();

    let requests = requests.lock().unwrap().clone();
    assert_eq!(
        requests.len(),
        2,
        "expected one distinct discovery follow-up"
    );
    assert_ne!(
        requests[0]["ctx"]["job_id"], requests[1]["ctx"]["job_id"],
        "the second SDK request must be a successor, not a replay"
    );
    assert_ne!(
        requests[0]["ctx"]["request_id"], requests[1]["ctx"]["request_id"],
        "the successor request must have its own request ID"
    );
    let pending: Vec<String> =
        sqlx::query_scalar("SELECT payload FROM native_run_trace_receipts WHERE run_id = ?")
            .bind(&source.identity.run_id)
            .fetch_all(&db.pool)
            .await
            .unwrap();
    let receipt_kinds = pending
        .iter()
        .map(|payload| serde_json::from_str::<Value>(payload).unwrap()["kind"].clone())
        .collect::<Vec<_>>();
    assert!(
        receipt_kinds.iter().any(|kind| kind == "step"),
        "failed projection must keep the accepted step receipt"
    );
    assert!(
        receipt_kinds.iter().any(|kind| kind == "execution"),
        "failed projection must keep the execution receipt"
    );
}

#[tokio::test]
async fn native_consume_keeps_claim_current_across_lease_renewal() {
    let (started_tx, started_rx) = oneshot::channel();
    let released = Arc::new(AtomicBool::new(false));
    let release_notify = Arc::new(Notify::new());
    let (address, server) = serve(Router::new().route("/serve", post(held_sdk)).with_state(
        HeldState {
            started: Arc::new(Mutex::new(Some(started_tx))),
            released: released.clone(),
            release_notify: release_notify.clone(),
            finished: Arc::new(Notify::new()),
        },
    ))
    .await;
    let (_store, db, source, executor, queue) = scheduled_run(address, 0).await;
    let adapter = adapter(&db, executor.clone());
    let (handled_tx, handled_rx) = oneshot::channel();
    let handled_tx = Arc::new(Mutex::new(Some(handled_tx)));
    let run = move |info, item| {
        let adapter = adapter.clone();
        let handled_tx = handled_tx.clone();
        async move {
            let result = adapter.handle(info, item).await;
            if let Some(sender) = handled_tx.lock().unwrap().take() {
                let _ = sender.send(matches!(&result, Ok(DirectRunOutcome::Continued)));
            }
            match result? {
                DirectRunOutcome::Continued
                | DirectRunOutcome::NoRequest
                | DirectRunOutcome::Cancelled => Ok(()),
                DirectRunOutcome::Completed { .. } | DirectRunOutcome::Failed { .. } => Err(
                    RunError::new(Retry::Never, "test expected a continued SDK response"),
                ),
            }
        }
    };
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let mut consumer_options = options();
    consumer_options.lease_duration = Duration::from_millis(200);
    let consumer = tokio::spawn(consume(queue, consumer_options, run, async move {
        let _ = shutdown_rx.await;
    }));
    tokio::time::timeout(Duration::from_secs(5), started_rx)
        .await
        .expect("SDK did not receive the native queue item")
        .unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    released.store(true, Ordering::Release);
    release_notify.notify_one();
    assert!(
        tokio::time::timeout(Duration::from_secs(5), handled_rx)
            .await
            .expect("SDK reply was not handled")
            .unwrap(),
        "a successful lease renewal was reported as lease loss"
    );
    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(4), consumer)
        .await
        .expect("native queue consumer did not stop")
        .unwrap()
        .unwrap();
    server.abort();

    let steps = executor
        .state
        .load_steps(&source.identity.function_id, &source.identity.run_id)
        .await
        .unwrap();
    assert_eq!(steps["result"], br#"{"data":{"ok":true}}"#);
}

#[tokio::test]
async fn mismatched_persisted_pause_is_durably_blocked_before_state_mutation() {
    let (_store, db, source, executor, queue) =
        scheduled_run("127.0.0.1:3000".parse().unwrap(), 0).await;
    let start = queue
        .run_jobs(&source.identity.run_id, &source.identity.env_id)
        .await
        .unwrap()
        .into_iter()
        .next()
        .unwrap();
    queue.dequeue(&start).await.unwrap();

    let mut stored_pause = Pause {
        id: "pause-for-direct-test".into(),
        workspace_id: "10000000-0000-4000-8000-000000000099".into(),
        identifier: PauseIdentifier {
            run_id: source.identity.run_id.clone(),
            function_id: source.identity.function_id.clone(),
            account_id: source.identity.account_id.clone(),
        },
        outgoing: "next".into(),
        incoming: "wait".into(),
        step_name: "wait".into(),
        opcode: Some("WaitForEvent".into()),
        expires_ms: source.received_at_ms + 60_000,
        data_key: "wait".into(),
        ..Pause::default()
    };
    executor.pauses.save(stored_pause.clone()).await.unwrap();
    stored_pause = executor
        .pauses
        .by_id(&stored_pause.id)
        .await
        .unwrap()
        .unwrap();
    let mut payload_pause = stored_pause.clone();
    payload_pause.workspace_id = source.identity.env_id.clone();
    let payload = serde_json::value::to_raw_value(&PayloadPauseTimeout {
        pause_id: payload_pause.id.clone(),
        pause: payload_pause,
    })
    .unwrap();
    let mut pause_item = start.data.clone();
    pause_item.job_id = None;
    pause_item.kind = KIND_PAUSE.into();
    pause_item.payload = Some(payload);
    let now = source.received_at_ms;
    let queued = queue.enqueue(pause_item, now, now, None).await.unwrap();
    let adapter = adapter(&db, executor.clone());
    let (handled_tx, handled_rx) = oneshot::channel();
    let handled_tx = Arc::new(Mutex::new(Some(handled_tx)));
    let run = move |info, item| {
        let adapter = adapter.clone();
        let handled_tx = handled_tx.clone();
        async move {
            let result = adapter.handle(info, item).await;
            if let Some(sender) = handled_tx.lock().unwrap().take() {
                let _ = sender.send(());
            }
            match result? {
                DirectRunOutcome::NoRequest | DirectRunOutcome::Cancelled => Ok(()),
                _ => Err(RunError::new(
                    Retry::Never,
                    "mismatched pause unexpectedly reached the SDK",
                )),
            }
        }
    };
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let consumer = tokio::spawn(consume(queue.clone(), options(), run, async move {
        let _ = shutdown_rx.await;
    }));
    tokio::time::timeout(Duration::from_secs(8), handled_rx)
        .await
        .expect("mismatched pause was not processed")
        .unwrap();
    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(4), consumer)
        .await
        .expect("native queue consumer did not stop")
        .unwrap()
        .unwrap();

    let blocked: Option<String> =
        sqlx::query_scalar("SELECT blocked_reason FROM native_run_status WHERE run_id = ?")
            .bind(ulid(&source.identity.run_id).as_slice())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(blocked.as_deref(), Some("direct_queue_integrity_failure"));
    assert!(
        executor
            .state
            .load_steps(&source.identity.function_id, &source.identity.run_id)
            .await
            .unwrap()
            .is_empty(),
        "mismatched pause wrote run state"
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM native_recovery_blocks")
            .fetch_one(&db.pool)
            .await
            .unwrap(),
        0,
        "a single run integrity failure must not block a shared queue"
    );
    assert!(matches!(
        queue.load(&queued.id).await,
        Err(native_step_state::queue_store::QueueError::ItemNotFound)
    ));
}

#[tokio::test]
async fn invalid_retained_source_is_durably_blocked_before_queue_ack() {
    let (_store, db, source, executor, queue) =
        scheduled_run("127.0.0.1:3000".parse().unwrap(), 0).await;
    sqlx::query("DROP TRIGGER native_outbox_source_immutable")
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE native_outbox SET payload = '{invalid' WHERE dedupe_key = ?")
        .bind(format!("schedule:{}", source.identity.run_id))
        .execute(&db.pool)
        .await
        .unwrap();

    let adapter = adapter(&db, executor.clone());
    let (handled_tx, handled_rx) = oneshot::channel();
    let handled_tx = Arc::new(Mutex::new(Some(handled_tx)));
    let run = move |info, item| {
        let adapter = adapter.clone();
        let handled_tx = handled_tx.clone();
        async move {
            let result = adapter.handle(info, item).await;
            if let Some(sender) = handled_tx.lock().unwrap().take() {
                let _ = sender.send(matches!(&result, Ok(DirectRunOutcome::NoRequest)));
            }
            match result? {
                DirectRunOutcome::NoRequest | DirectRunOutcome::Cancelled => Ok(()),
                _ => Err(RunError::new(
                    Retry::Never,
                    "invalid schedule source unexpectedly reached the SDK",
                )),
            }
        }
    };
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let consumer = tokio::spawn(consume(queue.clone(), options(), run, async move {
        let _ = shutdown_rx.await;
    }));
    assert!(
        tokio::time::timeout(Duration::from_secs(8), handled_rx)
            .await
            .expect("invalid source item was not processed")
            .unwrap()
    );
    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(4), consumer)
        .await
        .expect("native queue consumer did not stop")
        .unwrap()
        .unwrap();

    let blocked: Option<String> =
        sqlx::query_scalar("SELECT blocked_reason FROM native_run_status WHERE run_id = ?")
            .bind(ulid(&source.identity.run_id).as_slice())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(blocked.as_deref(), Some("direct_queue_integrity_failure"));
    assert!(
        executor
            .state
            .load_steps(&source.identity.function_id, &source.identity.run_id)
            .await
            .unwrap()
            .is_empty(),
        "invalid retained source wrote run state"
    );
}

#[tokio::test]
async fn missing_direct_run_owner_is_durably_blocked_before_sdk_handling() {
    let (_store, db, source, executor, queue) =
        scheduled_run("127.0.0.1:3000".parse().unwrap(), 0).await;
    sqlx::query("DROP TRIGGER native_run_owners_delete_guard")
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM native_run_owners WHERE run_id = ?")
        .bind(&source.identity.run_id)
        .execute(&db.pool)
        .await
        .unwrap();

    consume_source_integrity_failure(&db, &source, executor, queue).await;
}

#[tokio::test]
async fn duplicate_retained_source_is_durably_blocked_before_sdk_handling() {
    let (_store, db, source, executor, queue) =
        scheduled_run("127.0.0.1:3000".parse().unwrap(), 0).await;
    let source_payload = String::from_utf8(source.to_bytes().unwrap()).unwrap();
    sqlx::query(
        "INSERT INTO native_outbox (account_id, workspace_id, dedupe_key, kind, payload)
         VALUES (?, ?, ?, 'schedule_run', ?)",
    )
    .bind(&source.identity.account_id)
    .bind(&source.identity.env_id)
    .bind(format!("duplicate:{}", source.identity.run_id))
    .bind(source_payload)
    .execute(&db.pool)
    .await
    .unwrap();

    consume_source_integrity_failure(&db, &source, executor, queue).await;
}

#[tokio::test]
async fn native_consume_rejects_stale_queue_lease_before_sdk_handling() {
    let calls = Arc::new(AtomicUsize::new(0));
    let (address, server) = serve(
        Router::new()
            .route("/serve", post(counted_sdk))
            .with_state(calls.clone()),
    )
    .await;
    let (_store, db, source, executor, queue) = scheduled_run(address, 0).await;
    let history_before: i64 = sqlx::query_scalar("SELECT count(*) FROM history WHERE run_id = ?")
        .bind(ulid(&source.identity.run_id).as_slice())
        .fetch_one(&db.pool)
        .await
        .unwrap();
    let adapter = adapter(&db, executor.clone());
    let callback_queue = queue.clone();
    let (handled_tx, handled_rx) = oneshot::channel();
    let handled_tx = Arc::new(Mutex::new(Some(handled_tx)));
    let run = move |info: RunInfo, item: Item| {
        let adapter = adapter.clone();
        let queue = callback_queue.clone();
        let handled_tx = handled_tx.clone();
        async move {
            // Remove the just-leased item before the adapter starts, so this
            // exercises its initial current-claim check rather than a late reply.
            let mut connection = queue.connection_clone();
            let removed: i64 = redis::cmd("HDEL")
                .arg(QueueKeys::default().queue_item())
                .arg(&info.job_id)
                .query_async(&mut connection)
                .await
                .unwrap();
            let result = adapter.handle(info, item).await;
            let no_request = matches!(&result, Ok(DirectRunOutcome::NoRequest));
            if let Some(sender) = handled_tx.lock().unwrap().take() {
                let _ = sender.send((removed, no_request));
            }
            match result {
                Ok(DirectRunOutcome::NoRequest) => Ok(()),
                Ok(_) => Err(RunError::new(
                    Retry::Never,
                    "stale queue lease unexpectedly reached direct handling",
                )),
                Err(error) => Err(error),
            }
        }
    };
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let consumer = tokio::spawn(consume(queue, options(), run, async move {
        let _ = shutdown_rx.await;
    }));
    let (removed, no_request) = tokio::time::timeout(Duration::from_secs(8), handled_rx)
        .await
        .expect("native queue item was not processed")
        .unwrap();
    assert_eq!(
        removed, 1,
        "queue item must be removed before adapter handling"
    );
    assert!(
        no_request,
        "stale queue lease must be skipped without handling"
    );
    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(4), consumer)
        .await
        .expect("native queue consumer did not stop")
        .unwrap()
        .unwrap();
    server.abort();

    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "stale lease reached the SDK"
    );
    assert!(
        executor
            .state
            .load_steps(&source.identity.function_id, &source.identity.run_id)
            .await
            .unwrap()
            .is_empty(),
        "stale lease wrote response steps"
    );
    assert!(
        executor
            .state
            .load_stack(&source.identity.run_id)
            .await
            .unwrap()
            .is_empty(),
        "stale lease advanced the response stack"
    );
    let history_count: i64 = sqlx::query_scalar("SELECT count(*) FROM history WHERE run_id = ?")
        .bind(ulid(&source.identity.run_id).as_slice())
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(
        history_count, history_before,
        "stale lease wrote run history"
    );
    let blocked: Option<String> =
        sqlx::query_scalar("SELECT blocked_reason FROM native_run_status WHERE run_id = ?")
            .bind(ulid(&source.identity.run_id).as_slice())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(blocked, None, "stale lease must not block the run");
    let recovery_blocks: i64 = sqlx::query_scalar("SELECT count(*) FROM native_recovery_blocks")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(recovery_blocks, 0, "stale lease must not block the queue");
}

#[tokio::test]
async fn native_consume_discards_sdk_reply_after_queue_lease_loss() {
    let (started_tx, started_rx) = oneshot::channel();
    let released = Arc::new(AtomicBool::new(false));
    let release_notify = Arc::new(Notify::new());
    let (address, server) = serve(Router::new().route("/serve", post(held_sdk)).with_state(
        HeldState {
            started: Arc::new(Mutex::new(Some(started_tx))),
            released: released.clone(),
            release_notify: release_notify.clone(),
            finished: Arc::new(Notify::new()),
        },
    ))
    .await;
    let (store, db, source, executor, queue) = scheduled_run(address, 1).await;
    let item: QueueItem = queue
        .run_jobs(&source.identity.run_id, &source.identity.env_id)
        .await
        .unwrap()
        .into_iter()
        .next()
        .unwrap();
    let adapter = adapter(&db, executor.clone());
    let run = move |info, item| {
        let adapter = adapter.clone();
        async move {
            match adapter.handle(info, item).await? {
                DirectRunOutcome::Continued
                | DirectRunOutcome::NoRequest
                | DirectRunOutcome::Cancelled => Ok(()),
                DirectRunOutcome::Completed { .. } | DirectRunOutcome::Failed { .. } => Err(
                    RunError::new(Retry::Never, "test expected an abandoned SDK response"),
                ),
            }
        }
    };
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let mut consumer_options = options();
    consumer_options.lease_duration = Duration::from_millis(200);
    let consumer = tokio::spawn(consume(queue, consumer_options, run, async move {
        let _ = shutdown_rx.await;
    }));
    tokio::time::timeout(Duration::from_secs(5), started_rx)
        .await
        .expect("SDK did not receive the native queue item")
        .unwrap();

    let mut connection = store.connection().await;
    let deleted: i64 = redis::cmd("HDEL")
        .arg(QueueKeys::default().queue_item())
        .arg(&item.id)
        .query_async(&mut connection)
        .await
        .unwrap();
    assert_eq!(deleted, 1, "queue item must be removed to lose its lease");
    tokio::time::sleep(Duration::from_millis(300)).await;
    released.store(true, Ordering::Release);
    release_notify.notify_one();
    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(4), consumer)
        .await
        .expect("native queue consumer did not stop after lease loss")
        .unwrap()
        .unwrap();
    server.abort();

    let steps = executor
        .state
        .load_steps(&source.identity.function_id, &source.identity.run_id)
        .await
        .unwrap();
    assert!(steps.is_empty(), "late SDK response was written: {steps:?}");
    let stack = executor
        .state
        .load_stack(&source.identity.run_id)
        .await
        .unwrap();
    assert!(
        stack.is_empty(),
        "late SDK response advanced the stack: {stack:?}"
    );
}
