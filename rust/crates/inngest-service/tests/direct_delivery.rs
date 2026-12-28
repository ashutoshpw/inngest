//! End-to-end proof for durable direct event and signal receipts.
mod support;

use axum::{
    Router,
    body::Bytes,
    extract::State,
    http::{Method, StatusCode},
    response::Response,
    routing::any,
};
use inngest_service::{Config, ServiceSession, ShutdownContext, ValkeyConfig};
use native_step_state::pause_store::{PauseKeys, PauseStore};
use serde_json::{Value, json};
use sqlx::sqlite::SqlitePoolOptions;
use std::{
    sync::{
        Arc, RwLock,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};

use support::Store;

const SIGNING_KEY: &str = "signkey-direct-delivery";
const EVENT_KEY: &str = "direct-delivery-event-key";
const WORKSPACE_ID: &str = "00000000-0000-4000-b000-000000000000";
const EVENT_START: &str = "direct/delivery.event.start";
const EVENT_RESUME: &str = "direct/delivery.event.resume";
const SIGNAL_START: &str = "direct/delivery.signal.start";
const SIGNAL_ID: &str = "direct/delivery.signal";

#[derive(Clone)]
struct SdkState {
    event_calls: Arc<AtomicUsize>,
    signal_calls: Arc<AtomicUsize>,
    timeout_calls: Arc<AtomicUsize>,
    invoke_parent_calls: Arc<AtomicUsize>,
    invoke_child_calls: Arc<AtomicUsize>,
    invoke_target: Arc<RwLock<Option<String>>>,
}

async fn event_sdk(State(state): State<SdkState>, method: Method, _body: Bytes) -> Response {
    sdk_response(method, &state.event_calls, "WaitForEvent")
}

async fn signal_sdk(State(state): State<SdkState>, method: Method, _body: Bytes) -> Response {
    sdk_response(method, &state.signal_calls, "WaitForSignal")
}

async fn timeout_sdk(State(state): State<SdkState>, method: Method, _body: Bytes) -> Response {
    let response = if method == Method::GET {
        r#"{"ok":true}"#
    } else if state.timeout_calls.fetch_add(1, Ordering::SeqCst) == 0 {
        r#"[{"id":"wait","op":"WaitForEvent","name":"direct/delivery.event.resume","opts":{"timeout":"250ms"}}]"#
    } else {
        r#"[{"op":"RunComplete","data":{"done":true}}]"#
    };
    Response::builder()
        .status(if method == Method::GET {
            StatusCode::OK
        } else {
            StatusCode::PARTIAL_CONTENT
        })
        .header("content-type", "application/json")
        .header("x-inngest-sdk", "inngest-js:v3.0.0")
        .header("x-inngest-req-version", "2")
        .body(axum::body::Body::from(response))
        .unwrap()
}

async fn invalid_wait_sdk(State(state): State<SdkState>, method: Method, _body: Bytes) -> Response {
    let response = if method == Method::GET {
        r#"{"ok":true}"#
    } else {
        state.event_calls.fetch_add(1, Ordering::SeqCst);
        r#"[{"id":"wait","op":"WaitForEvent","name":"test/continue","opts":{"timeout":"30s","if":"event.data.userId === async.data.userId"}}]"#
    };
    Response::builder()
        .status(if method == Method::GET {
            StatusCode::OK
        } else {
            StatusCode::PARTIAL_CONTENT
        })
        .header("content-type", "application/json")
        .header("x-inngest-sdk", "inngest-js:v3.0.0")
        .header("x-inngest-req-version", "2")
        .body(axum::body::Body::from(response))
        .unwrap()
}

async fn invoke_parent_sdk(
    State(state): State<SdkState>,
    method: Method,
    _body: Bytes,
) -> Response {
    if method == Method::GET {
        return Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "application/json")
            .body(axum::body::Body::from(r#"{"ok":true}"#))
            .unwrap();
    }
    let response = if state.invoke_parent_calls.fetch_add(1, Ordering::SeqCst) == 0 {
        let target = state
            .invoke_target
            .read()
            .unwrap()
            .clone()
            .expect("invoke target is set before the parent run starts");
        json!([{
            "id":"invoke", "op":"InvokeFunction", "name":"call child",
            "opts":{
                "function_id":target,
                "payload":{"data":{"input":7}},
                "timeout":"30s"
            }
        }])
        .to_string()
    } else {
        r#"[{"op":"RunComplete","data":{"done":true}}]"#.into()
    };
    Response::builder()
        .status(StatusCode::PARTIAL_CONTENT)
        .header("content-type", "application/json")
        .header("x-inngest-sdk", "inngest-js:v3.0.0")
        .header("x-inngest-req-version", "2")
        .body(axum::body::Body::from(response))
        .unwrap()
}

async fn invoke_child_sdk(State(state): State<SdkState>, method: Method, _body: Bytes) -> Response {
    let response = if method == Method::GET {
        r#"{"ok":true}"#
    } else {
        state.invoke_child_calls.fetch_add(1, Ordering::SeqCst);
        r#"[{"op":"RunComplete","data":{"result":42}}]"#
    };
    Response::builder()
        .status(if method == Method::GET {
            StatusCode::OK
        } else {
            StatusCode::PARTIAL_CONTENT
        })
        .header("content-type", "application/json")
        .header("x-inngest-sdk", "inngest-js:v3.0.0")
        .header("x-inngest-req-version", "2")
        .body(axum::body::Body::from(response))
        .unwrap()
}

fn sdk_response(method: Method, calls: &AtomicUsize, opcode: &str) -> Response {
    let response = if method == Method::GET {
        r#"{"ok":true}"#
    } else if calls.fetch_add(1, Ordering::SeqCst) == 0 {
        if opcode == "WaitForEvent" {
            r#"[{"id":"wait","op":"WaitForEvent","name":"direct/delivery.event.resume","opts":{"timeout":"1h"}}]"#
        } else {
            r#"[{"id":"wait","op":"WaitForSignal","name":"direct/delivery.signal","opts":{"signal":"direct/delivery.signal","timeout":"1h"}}]"#
        }
    } else {
        r#"[{"op":"RunComplete","data":{"done":true}}]"#
    };
    Response::builder()
        .status(if method == Method::GET {
            StatusCode::OK
        } else {
            StatusCode::PARTIAL_CONTENT
        })
        .header("content-type", "application/json")
        .header("x-inngest-sdk", "inngest-js:v3.0.0")
        .header("x-inngest-req-version", "2")
        .body(axum::body::Body::from(response))
        .unwrap()
}

struct Harness {
    _store: Store,
    _dir: tempfile::TempDir,
    addr: std::net::SocketAddr,
    sdk_addr: std::net::SocketAddr,
    pool: sqlx::SqlitePool,
    event_calls: Arc<AtomicUsize>,
    signal_calls: Arc<AtomicUsize>,
    timeout_calls: Arc<AtomicUsize>,
    invoke_parent_calls: Arc<AtomicUsize>,
    invoke_child_calls: Arc<AtomicUsize>,
    invoke_target: Arc<RwLock<Option<String>>>,
    stop: tokio::sync::oneshot::Sender<()>,
    service: JoinHandle<Result<(), String>>,
    sdk: JoinHandle<()>,
}

impl Harness {
    async fn start() -> Self {
        let store = Store::start().await;
        let dir = tempfile::tempdir().unwrap();
        let sqlite = dir.path().join("direct-delivery.sqlite");
        let config = Config {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            server_kind: inngest_service::ServerKind::Cloud,
            sqlite_path: sqlite.clone(),
            signing_key: SIGNING_KEY.into(),
            event_keys: vec![EVENT_KEY.into()],
            valkey: ValkeyConfig {
                host: "127.0.0.1".into(),
                port: store.config.address.port(),
                username: None,
                password: store.config.password.clone(),
                connect_timeout: Duration::from_millis(500),
                command_timeout: Duration::from_millis(500),
                uri: None,
            },
        };

        let event_calls = Arc::new(AtomicUsize::new(0));
        let signal_calls = Arc::new(AtomicUsize::new(0));
        let timeout_calls = Arc::new(AtomicUsize::new(0));
        let invoke_parent_calls = Arc::new(AtomicUsize::new(0));
        let invoke_child_calls = Arc::new(AtomicUsize::new(0));
        let invoke_target = Arc::new(RwLock::new(None));
        let sdk_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let sdk_addr = sdk_listener.local_addr().unwrap();
        let sdk_state = SdkState {
            event_calls: event_calls.clone(),
            signal_calls: signal_calls.clone(),
            timeout_calls: timeout_calls.clone(),
            invoke_parent_calls: invoke_parent_calls.clone(),
            invoke_child_calls: invoke_child_calls.clone(),
            invoke_target: invoke_target.clone(),
        };
        let sdk = tokio::spawn(async move {
            axum::serve(
                sdk_listener,
                Router::new()
                    .route("/event", any(event_sdk))
                    .route("/signal", any(signal_sdk))
                    .route("/timeout", any(timeout_sdk))
                    .route("/invalid-wait", any(invalid_wait_sdk))
                    .route("/invoke-parent", any(invoke_parent_sdk))
                    .route("/invoke-child", any(invoke_child_sdk))
                    .with_state(sdk_state),
            )
            .await
            .unwrap();
        });

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let shutdown = ShutdownContext::new();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let mut session = ServiceSession::new_direct(shutdown);
        session.set_queue_workers(4);
        assert!(
            session
                .initialize(&config, std::future::pending())
                .await
                .unwrap()
        );
        session.start_dispatcher();
        let error = session
            .start_worker(
                &config,
                sdk_transport::sdk_http::AddressPolicy::AllowLoopback,
            )
            .unwrap_err();
        assert!(error.contains("5"), "{error}");
        session.set_queue_workers(5);
        session
            .start_worker(
                &config,
                sdk_transport::sdk_http::AddressPolicy::AllowLoopback,
            )
            .unwrap();
        let service = tokio::spawn(async move {
            session
                .serve(listener, async move {
                    let _ = stopped.await;
                })
                .await
                .unwrap();
            session.close().await
        });
        let pool = SqlitePoolOptions::new()
            .max_connections(2)
            .connect(&format!("sqlite://{}", sqlite.display()))
            .await
            .unwrap();

        Self {
            _store: store,
            _dir: dir,
            addr,
            sdk_addr,
            pool,
            event_calls,
            signal_calls,
            timeout_calls,
            invoke_parent_calls,
            invoke_child_calls,
            invoke_target,
            stop,
            service,
            sdk,
        }
    }

    async fn register(&self, function_id: &str, trigger: &str, endpoint: &str) -> String {
        let url = format!("http://{}/{endpoint}", self.sdk_addr);
        let body = json!({
            "v":"1", "url":url, "deployType":"ping", "sdk":"js:v3.0.0",
            "framework":"test", "appName":"direct-delivery",
            "functions":[{
                "id":function_id, "name":function_id, "retries":0,
                "triggers":[{"event":trigger}],
                "steps":{"step":{"id":"step", "name":"step", "runtime":{"url":url}}}
            }],
            "headers":{}, "capabilities":{}
        });
        let response = post(self.addr, "/fn/register", body).await;
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        sqlx::query_scalar("SELECT id FROM functions WHERE name = ? ORDER BY id LIMIT 1")
            .bind(function_id)
            .fetch_one(&self.pool)
            .await
            .unwrap()
    }

    async fn pause_store(&self) -> PauseStore<redis::aio::MultiplexedConnection> {
        let store_id: String =
            sqlx::query_scalar("SELECT store_id FROM native_direct_store WHERE singleton = 1")
                .fetch_one(&self.pool)
                .await
                .unwrap();
        let connection = redis::Client::open(format!(
            "redis://:{}@127.0.0.1:{}/",
            self._store.config.password,
            self._store.config.address.port()
        ))
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
        PauseStore::new(
            connection,
            PauseKeys::new(format!("rust-direct:{store_id}:state")),
        )
    }

    async fn wait_completed(&self, function_id: &str) -> String {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(12);
        loop {
            let run_bytes: Option<Vec<u8>> = sqlx::query_scalar(
                "SELECT run_id FROM native_run_status
                 WHERE function_id = ? AND status = 'completed'
                 ORDER BY rowid DESC LIMIT 1",
            )
            .bind(function_id)
            .fetch_optional(&self.pool)
            .await
            .unwrap();
            if let Some(run_bytes) = run_bytes {
                let run_bytes: [u8; 16] = run_bytes.try_into().unwrap();
                return ulid::Ulid::from_bytes(run_bytes).to_string();
            }
            if tokio::time::Instant::now() >= deadline {
                let statuses: Vec<(Vec<u8>, String, Option<String>)> = sqlx::query_as(
                    "SELECT n.run_id, n.status, n.blocked_reason FROM native_run_status n
                     WHERE n.function_id = ? ORDER BY n.rowid DESC",
                )
                .bind(function_id)
                .fetch_all(&self.pool)
                .await
                .unwrap_or_default();
                let timeouts: Vec<(String, Option<i64>)> = sqlx::query_as(
                    "SELECT run_id, started_at_ms FROM native_run_timeouts
                     WHERE function_id = ? ORDER BY rowid DESC",
                )
                .bind(function_id)
                .fetch_all(&self.pool)
                .await
                .unwrap_or_default();
                let pauses: Vec<(String, String, String, i64)> = sqlx::query_as(
                    "SELECT run_id, step_id, state, cancel FROM native_pauses
                     WHERE function_id = ? ORDER BY rowid DESC",
                )
                .bind(function_id)
                .fetch_all(&self.pool)
                .await
                .unwrap_or_default();
                let (queue_items, spans, cancel_wake) =
                    if let Some((run_bytes, _, _)) = statuses.first() {
                        if let Ok(run_bytes) = <[u8; 16]>::try_from(run_bytes.as_slice()) {
                            let run_id = ulid::Ulid::from_bytes(run_bytes).to_string();
                            let spans: Vec<(String, String)> = sqlx::query_as(
                            "SELECT status, attributes FROM spans WHERE run_id = ? ORDER BY rowid",
                        )
                        .bind(run_bytes.as_slice())
                        .fetch_all(&self.pool)
                        .await
                        .unwrap_or_default();
                            let store_id: Option<String> = sqlx::query_scalar(
                                "SELECT store_id FROM native_direct_store WHERE singleton = 1",
                            )
                            .fetch_optional(&self.pool)
                            .await
                            .unwrap_or_default();
                            if let Some(store_id) = store_id {
                                let mut connection = redis::Client::open(format!(
                                    "redis://:{}@127.0.0.1:{}/",
                                    self._store.config.password,
                                    self._store.config.address.port()
                                ))
                                .unwrap()
                                .get_multiplexed_async_connection()
                                .await
                                .unwrap();
                                let keys = native_step_state::queue_store::QueueKeys {
                                    prefix: format!("rust-direct:{store_id}:queue"),
                                };
                                let queue = native_step_state::queue_store::QueueStore::new_direct(
                                    connection.clone(),
                                    keys.clone(),
                                );
                                let cancel_wake =
                                    queue.cancel_wake_requested(&run_id).await.unwrap_or(false);
                                let jobs = queue
                                    .run_jobs(&run_id, WORKSPACE_ID)
                                    .await
                                    .unwrap_or_default();
                                let mut queue_items = Vec::with_capacity(jobs.len());
                                for job in jobs {
                                    let partition = job
                                        .queue_name
                                        .as_deref()
                                        .unwrap_or(&job.data.identifier.function_id);
                                    let ready_score: Option<f64> = redis::cmd("ZSCORE")
                                        .arg(keys.ready_queue(partition))
                                        .arg(&job.id)
                                        .query_async(&mut connection)
                                        .await
                                        .unwrap_or_default();
                                    let lease_deadline_ms = job
                                        .lease_id
                                        .as_deref()
                                        .and_then(|lease| ulid::Ulid::from_string(lease).ok())
                                        .map(|lease| lease.timestamp_ms());
                                    queue_items.push((
                                        job.data.identifier.run_id,
                                        job.id,
                                        job.data.kind,
                                        job.at_ms,
                                        ready_score,
                                        job.lease_id,
                                        lease_deadline_ms,
                                    ));
                                }
                                (queue_items, spans, cancel_wake)
                            } else {
                                (Vec::new(), spans, false)
                            }
                        } else {
                            (Vec::new(), Vec::new(), false)
                        }
                    } else {
                        (Vec::new(), Vec::new(), false)
                    };
                panic!(
                    "direct run {function_id} did not complete; statuses={statuses:?}, timeouts={timeouts:?}, pauses={pauses:?}, queue={queue_items:?}, cancel_wake={cancel_wake}, spans={spans:?}, timeout SDK calls={}",
                    self.timeout_calls.load(Ordering::SeqCst)
                );
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    }

    async fn close(self) {
        let _ = self.stop.send(());
        self.service.await.unwrap().unwrap();
        self.sdk.abort();
        self.pool.close().await;
    }
}

async fn post(addr: std::net::SocketAddr, path: &str, body: Value) -> String {
    let body = body.to_string();
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let request = format!(
        "POST {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {SIGNING_KEY}\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    response
}

async fn get(addr: std::net::SocketAddr, path: &str) -> String {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let request = format!(
        "GET {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {SIGNING_KEY}\r\n\
         Connection: close\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    response
}

fn response_json(response: &str) -> Value {
    serde_json::from_str(response.split_once("\r\n\r\n").unwrap().1).unwrap()
}

#[tokio::test]
async fn accepted_event_receipt_resumes_only_the_direct_event_wait() {
    let harness = Harness::start().await;
    const FUNCTION: &str = "10000000-0000-4000-8000-000000000101";
    let function_id = harness.register(FUNCTION, EVENT_START, "event").await;
    let started = post(
        harness.addr,
        &format!("/e/{EVENT_KEY}"),
        json!({"id":"direct-event-start","name":EVENT_START,"data":{}}),
    )
    .await;
    assert!(started.starts_with("HTTP/1.1 200"), "{started}");

    let pauses = harness.pause_store().await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let pause = loop {
        if let Some(pause) = pauses
            .by_event(WORKSPACE_ID, EVENT_RESUME)
            .await
            .unwrap()
            .into_iter()
            .next()
        {
            break pause;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "event wait was not saved (sdk calls={})",
            harness.event_calls.load(Ordering::SeqCst),
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    assert_eq!(pause.opcode.as_deref(), Some("WaitForEvent"));
    assert_eq!(pause.identifier.function_id, function_id);

    let resumed = post(
        harness.addr,
        &format!("/e/{EVENT_KEY}"),
        json!({
            "id":"direct-event-resume", "name":EVENT_RESUME,
            "data":{"matched":true}, "user":{"id":"user-1"}
        }),
    )
    .await;
    assert!(resumed.starts_with("HTTP/1.1 200"), "{resumed}");
    let run_id = harness.wait_completed(&function_id).await;
    assert_eq!(harness.event_calls.load(Ordering::SeqCst), 2);

    let receipt_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let pending: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM native_direct_event_deliveries d
             JOIN events e ON e.rowid = d.event_rowid
             WHERE e.event_id = 'direct-event-resume'",
        )
        .fetch_one(&harness.pool)
        .await
        .unwrap();
        if pending == 0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < receipt_deadline,
            "input event receipt should be acknowledged after resume"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let actions = get(harness.addr, &format!("/v0/runs/{run_id}/actions")).await;
    let actions = response_json(&actions);
    assert_eq!(actions["wait"]["name"], EVENT_RESUME);
    assert_eq!(actions["wait"]["data"]["matched"], true);
    let wait_trace: (String, String, String) = sqlx::query_as(
        r#"SELECT status, attributes, output FROM spans
           WHERE run_id = ? AND json_extract(attributes, '$."step.id"') = 'wait'
             AND json_extract(attributes, '$."step.op"') = 'WaitForEvent'"#,
    )
    .bind(&run_id)
    .fetch_one(&harness.pool)
    .await
    .unwrap();
    let wait_attributes: Value = serde_json::from_str(&wait_trace.1).unwrap();
    assert_eq!(wait_trace.0, "Completed");
    assert_eq!(wait_attributes["step.timed_out"], false);
    assert!(
        !wait_attributes["step.found_event_id"]
            .as_str()
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        serde_json::from_str::<Value>(&wait_trace.2).unwrap()["id"],
        "direct-event-resume"
    );
    harness.close().await;
}

#[tokio::test]
async fn signal_receipt_resumes_its_saved_direct_signal_pause() {
    let harness = Harness::start().await;
    const FUNCTION: &str = "10000000-0000-4000-8000-000000000102";
    let function_id = harness.register(FUNCTION, SIGNAL_START, "signal").await;
    let started = post(
        harness.addr,
        &format!("/e/{EVENT_KEY}"),
        json!({"id":"direct-signal-start","name":SIGNAL_START,"data":{}}),
    )
    .await;
    assert!(started.starts_with("HTTP/1.1 200"), "{started}");

    let pauses = harness.pause_store().await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let pause = loop {
        if let Some(pause) = pauses.by_signal_id(WORKSPACE_ID, SIGNAL_ID).await.unwrap() {
            break pause;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "signal wait was not saved (sdk calls={})",
            harness.signal_calls.load(Ordering::SeqCst),
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    assert_eq!(pause.opcode.as_deref(), Some("WaitForSignal"));
    assert_eq!(pause.identifier.function_id, function_id);

    let response = post(
        harness.addr,
        "/v1/signals",
        json!({"signal":SIGNAL_ID,"data":{"approved":true}}),
    )
    .await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    let run_id = harness.wait_completed(&function_id).await;
    assert_eq!(harness.signal_calls.load(Ordering::SeqCst), 2);

    let state: String = sqlx::query_scalar(
        "SELECT state FROM native_direct_signal_receipts WHERE run_id = ? AND signal_id = ?",
    )
    .bind(&run_id)
    .bind(SIGNAL_ID)
    .fetch_one(&harness.pool)
    .await
    .unwrap();
    assert_eq!(state, "resumed");
    let actions = get(harness.addr, &format!("/v0/runs/{run_id}/actions")).await;
    let actions = response_json(&actions);
    assert_eq!(actions["wait"]["data"]["signal"], SIGNAL_ID);
    assert_eq!(actions["wait"]["data"]["data"]["approved"], true);
    let wait_trace: (String, String, String) = sqlx::query_as(
        r#"SELECT status, attributes, output FROM spans
           WHERE run_id = ? AND json_extract(attributes, '$."step.id"') = 'wait'
             AND json_extract(attributes, '$."step.op"') = 'WaitForSignal'"#,
    )
    .bind(&run_id)
    .fetch_one(&harness.pool)
    .await
    .unwrap();
    let wait_attributes: Value = serde_json::from_str(&wait_trace.1).unwrap();
    assert_eq!(wait_trace.0, "Completed");
    assert_eq!(wait_attributes["step.timed_out"], false);
    assert_eq!(
        serde_json::from_str::<Value>(&wait_trace.2).unwrap()["data"]["signal"],
        SIGNAL_ID
    );
    harness.close().await;
}

#[tokio::test]
async fn invalid_wait_expression_persists_go_error_bytes() {
    let harness = Harness::start().await;
    const FUNCTION: &str = "10000000-0000-4000-8000-000000000106";
    let function_id = harness
        .register(FUNCTION, EVENT_START, "invalid-wait")
        .await;
    let started = post(
        harness.addr,
        &format!("/e/{EVENT_KEY}"),
        json!({"id":"direct-invalid-wait-start","name":EVENT_START,"data":{}}),
    )
    .await;
    assert!(started.starts_with("HTTP/1.1 200"), "{started}");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let run_bytes = loop {
        let run_bytes: Option<Vec<u8>> = sqlx::query_scalar(
            "SELECT run_id FROM native_run_status
             WHERE function_id = ? AND status = 'failed'
             ORDER BY rowid DESC LIMIT 1",
        )
        .bind(&function_id)
        .fetch_optional(&harness.pool)
        .await
        .unwrap();
        if let Some(run_bytes) = run_bytes {
            break run_bytes;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "invalid wait expression did not fail the direct run"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    let run_bytes: [u8; 16] = run_bytes.try_into().unwrap();
    let output: String = sqlx::query_scalar(
        "SELECT output FROM function_finishes WHERE run_id = ? AND status = 'Failed'",
    )
    .bind(run_bytes.as_slice())
    .fetch_one(&harness.pool)
    .await
    .unwrap();
    assert_eq!(
        output,
        r#"{"error":{"error":"InvalidExpression: Wait for event If expression failed to compile","name":"InvalidExpression","message":"Wait for event If expression failed to compile","stack":"error compiling expression: ERROR: \u003cinput\u003e:1:21: Syntax error: token recognition error at: '= '\n | event.data.userId === async.data.userId\n | ....................^"}}"#
    );
    assert_eq!(harness.event_calls.load(Ordering::SeqCst), 1);
    let run_id = ulid::Ulid::from_bytes(run_bytes).to_string();
    let pauses: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM native_pauses WHERE run_id = ?")
        .bind(run_id)
        .fetch_one(&harness.pool)
        .await
        .unwrap();
    assert_eq!(pauses, 0);
    harness.close().await;
}

#[tokio::test]
async fn direct_timeout_completes_the_wait_trace_after_saving_null() {
    let harness = Harness::start().await;
    const FUNCTION: &str = "10000000-0000-4000-8000-000000000103";
    let function_id = harness.register(FUNCTION, EVENT_START, "timeout").await;
    let started = post(
        harness.addr,
        &format!("/e/{EVENT_KEY}"),
        json!({"id":"direct-timeout-start","name":EVENT_START,"data":{}}),
    )
    .await;
    assert!(started.starts_with("HTTP/1.1 200"), "{started}");
    let run_id = harness.wait_completed(&function_id).await;
    assert_eq!(harness.timeout_calls.load(Ordering::SeqCst), 2);

    let wait_trace: (String, String, String) = sqlx::query_as(
        r#"SELECT status, attributes, output FROM spans
           WHERE run_id = ? AND json_extract(attributes, '$."step.id"') = 'wait'
             AND json_extract(attributes, '$."step.op"') = 'WaitForEvent'"#,
    )
    .bind(&run_id)
    .fetch_one(&harness.pool)
    .await
    .unwrap();
    let wait_attributes: Value = serde_json::from_str(&wait_trace.1).unwrap();
    assert_eq!(wait_trace.0, "Completed");
    assert_eq!(wait_attributes["step.timed_out"], true);
    assert_eq!(wait_trace.2, "null");
    harness.close().await;
}

#[tokio::test]
async fn direct_invoke_completion_resumes_parent_and_finishes_its_trace() {
    let harness = Harness::start().await;
    const CHILD: &str = "10000000-0000-4000-b000-000000000104";
    const PARENT: &str = "10000000-0000-4000-b000-000000000105";
    let child_url = format!("http://{}/invoke-child", harness.sdk_addr);
    let parent_url = format!("http://{}/invoke-parent", harness.sdk_addr);
    let registered = post(
        harness.addr,
        "/fn/register",
        json!({
            "v":"1", "deployType":"ping", "sdk":"js:v3.0.0",
            "framework":"test", "appName":"direct-delivery",
            "functions":[
                {
                    "id":CHILD, "name":CHILD, "retries":0,
                    "triggers":[{"event":"direct/delivery.invoke.child"}],
                    "steps":{"step":{"id":"step", "name":"step", "runtime":{"url":child_url}}}
                },
                {
                    "id":PARENT, "name":PARENT, "retries":0,
                    "triggers":[{"event":"direct/delivery.invoke.start"}],
                    "steps":{"step":{"id":"step", "name":"step", "runtime":{"url":parent_url}}}
                }
            ],
            "headers":{}, "capabilities":{}
        }),
    )
    .await;
    assert!(registered.starts_with("HTTP/1.1 200"), "{registered}");
    let child_function: String =
        sqlx::query_scalar("SELECT id FROM functions WHERE name = ? ORDER BY id LIMIT 1")
            .bind(CHILD)
            .fetch_one(&harness.pool)
            .await
            .unwrap();
    *harness.invoke_target.write().unwrap() = Some(child_function.clone());
    let parent_function: String =
        sqlx::query_scalar("SELECT id FROM functions WHERE name = ? ORDER BY id LIMIT 1")
            .bind(PARENT)
            .fetch_one(&harness.pool)
            .await
            .unwrap();

    let started = post(
        harness.addr,
        &format!("/e/{EVENT_KEY}"),
        json!({
            "id":"direct-invoke-start",
            "name":"direct/delivery.invoke.start",
            "data":{}
        }),
    )
    .await;
    assert!(started.starts_with("HTTP/1.1 200"), "{started}");

    let parent_run_id = harness.wait_completed(&parent_function).await;
    let child_run_id = harness.wait_completed(&child_function).await;
    assert_eq!(harness.invoke_parent_calls.load(Ordering::SeqCst), 2);
    assert_eq!(harness.invoke_child_calls.load(Ordering::SeqCst), 1);

    let correlation_id = format!("{parent_run_id}.invoke");
    let pauses = harness.pause_store().await;
    assert!(
        pauses
            .by_invoke_correlation_id(WORKSPACE_ID, &correlation_id)
            .await
            .unwrap()
            .is_none()
    );
    let invoke_trace: (String, String, String) = sqlx::query_as(
        r#"SELECT status, attributes, output FROM spans
           WHERE run_id = ? AND json_extract(attributes, '$."step.op"') = 'InvokeFunction'"#,
    )
    .bind(&parent_run_id)
    .fetch_one(&harness.pool)
    .await
    .unwrap();
    let attributes: Value = serde_json::from_str(&invoke_trace.1).unwrap();
    assert_eq!(invoke_trace.0, "Completed");
    assert_eq!(attributes["dynamic.status"], "Completed");
    assert_eq!(attributes["step.invoke.correlation_id"], correlation_id);
    assert_eq!(attributes["step.invoke.function.id"], child_function);
    assert_eq!(attributes["step.invoke.run.id"], child_run_id);
    assert!(
        !attributes["step.invoke.finish.event.id"]
            .as_str()
            .unwrap()
            .is_empty()
    );
    assert_eq!(attributes["step.wait.expired"], false);
    assert_eq!(
        serde_json::from_str::<Value>(&invoke_trace.2).unwrap(),
        json!({"data":{"result":42}})
    );
    harness.close().await;
}
