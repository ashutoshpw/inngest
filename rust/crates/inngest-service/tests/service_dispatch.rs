//! The running service drains accepted outbox rows into Valkey, runs stepless
//! functions through the worker, and stops with both.
use axum::{Router, http::HeaderMap, routing::post};
use inngest_service::{
    Config, ServiceSession, ShutdownContext, ValkeyConfig,
    executor::invoke_direct::{InvokeCompletionBridge, SqliteInvokeCompletionBridge},
};
use native_step_state::schedule::ScheduleSource;
use native_step_state::{
    pause_store::{Pause, PauseKeys, PauseStore},
    queue_store::QueueKeys,
    schedule::ScheduleSourceV1,
};
use sdk_transport::sdk_http::AddressPolicy;
use serde_json::json;
use sqlx::sqlite::SqlitePoolOptions;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Notify,
};
mod support;
use support::Store;

async fn http_post(addr: std::net::SocketAddr, path: &str, body: serde_json::Value) -> String {
    let body = body.to_string();
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let request = format!(
        "POST {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer signkey-test-service\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    response
}

#[tokio::test]
async fn service_dispatches_accepted_event_and_stops_on_shutdown() {
    let store = Store::start().await;
    let dir = tempfile::tempdir().unwrap();
    let sqlite = dir.path().join("state.sqlite");
    let config = Config {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        server_kind: inngest_service::ServerKind::Cloud,
        sqlite_path: sqlite.clone(),
        signing_key: "signkey-test-service".into(),
        event_keys: vec!["event-key".into()],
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
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let context = ShutdownContext::new();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let mut session = ServiceSession::new_auto(context.clone());
    assert!(
        session
            .initialize(&config, std::future::pending())
            .await
            .unwrap()
    );
    session.start_dispatcher();
    let service = tokio::spawn(async move {
        session
            .serve(listener, async move {
                let _ = stopped.await;
            })
            .await
            .unwrap();
        session.close().await
    });

    let url = format!("http://{addr}/serve");
    http_post(
        addr,
        "/fn/register",
        json!({"v":"1", "url":url, "deployType":"ping", "sdk":"js:v3.0.0", "framework":"test", "appName":"svc",
            "functions":[{"id":"svc-function", "name":"Svc Function", "triggers":[{"event":"svc/event"}],
                "steps":{"step":{"id":"step", "name":"step", "runtime":{"url":url}}}}],
            "headers":{}, "capabilities":{}}),
    )
    .await;
    http_post(
        addr,
        "/e/event-key",
        json!({"id":"evt-1", "name":"svc/event", "data":{}}),
    )
    .await;

    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&format!("sqlite://{}", sqlite.display()))
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let outcome: Option<String> =
            sqlx::query_scalar("SELECT outcome FROM native_outbox ORDER BY id LIMIT 1")
                .fetch_one(&pool)
                .await
                .unwrap();
        if outcome.as_deref() == Some("applied") {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "outbox row was never dispatched"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // The schedule script created the run state and queue keys.
    let mut conn = store.connection().await;
    let keys: i64 = redis::cmd("DBSIZE").query_async(&mut conn).await.unwrap();
    assert!(keys > 0);

    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), service)
        .await
        .expect("shutdown must stop the dispatch loop")
        .unwrap()
        .unwrap();
}

async fn http_get(addr: std::net::SocketAddr, path: &str) -> (String, serde_json::Value) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let request = format!(
        "GET {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer signkey-test-service\r\n\
         Connection: close\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    let status = response.lines().next().unwrap().to_owned();
    let body = response.split_once("\r\n\r\n").map_or("", |(_, b)| b);
    (status, serde_json::from_str(body).unwrap_or_default())
}

#[tokio::test]
async fn stepless_run_completes_through_worker() {
    // Stub SDK on loopback: final function result, counting signed calls.
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let stub = Router::new().route(
        "/serve",
        post(move |headers: HeaderMap| {
            let counter = counter.clone();
            async move {
                assert!(headers.contains_key("x-inngest-signature"));
                counter.fetch_add(1, Ordering::SeqCst);
                (
                    [
                        ("x-inngest-sdk", "js:v3.0.0"),
                        ("x-inngest-req-version", "1"),
                    ],
                    r#"{"hello":"world"}"#,
                )
            }
        }),
    );
    let sdk_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sdk_addr = sdk_listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(sdk_listener, stub).await.unwrap() });

    let store = Store::start().await;
    let dir = tempfile::tempdir().unwrap();
    let sqlite = dir.path().join("state.sqlite");
    let config = Config {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        server_kind: inngest_service::ServerKind::Cloud,
        sqlite_path: sqlite.clone(),
        signing_key: "signkey-test-service".into(),
        event_keys: vec!["event-key".into()],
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
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut session = ServiceSession::new_auto(ShutdownContext::new());
    assert!(
        session
            .initialize(&config, std::future::pending())
            .await
            .unwrap()
    );
    session.start_dispatcher();
    session
        .start_worker(&config, AddressPolicy::AllowLoopback)
        .unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let service = tokio::spawn(async move {
        session
            .serve(listener, async move {
                let _ = stopped.await;
            })
            .await
            .unwrap();
        session.close().await
    });

    let url = format!("http://{sdk_addr}/serve");
    http_post(
        addr,
        "/fn/register",
        json!({"v":"1", "url":url, "deployType":"ping", "sdk":"js:v3.0.0", "framework":"test", "appName":"svc",
            "functions":[{"id":"svc-function", "name":"Svc Function", "triggers":[{"event":"svc/event"}],
                "steps":{"step":{"id":"step", "name":"step", "runtime":{"url":url}}}}],
            "headers":{}, "capabilities":{}}),
    )
    .await;
    http_post(
        addr,
        "/e/event-key",
        json!({"id":"evt-1", "name":"svc/event", "data":{}}),
    )
    .await;

    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&format!("sqlite://{}", sqlite.display()))
        .await
        .unwrap();
    let payload: String = sqlx::query_scalar("SELECT payload FROM native_outbox LIMIT 1")
        .fetch_one(&pool)
        .await
        .unwrap();
    let run_id = ScheduleSourceV1::from_bytes(payload.as_bytes())
        .unwrap()
        .identity
        .run_id;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let (status, body) = http_get(addr, &format!("/native/v1/runs/{run_id}")).await;
        if status.contains("200") && body["status"] == "completed" {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "run never completed: {status} {body}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let output: String = sqlx::query_scalar("SELECT output FROM function_finishes")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&output).unwrap(),
        json!({"hello":"world"})
    );
    // Let any further poll ticks pass; the run must not be executed twice.
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), service)
        .await
        .expect("shutdown must stop the worker")
        .unwrap()
        .unwrap();
}

/// A running service wired to a stub SDK; `run_id` is the single scheduled run.
struct Harness {
    addr: std::net::SocketAddr,
    pool: sqlx::SqlitePool,
    run_id: String,
    direct_store_id: String,
    stop: tokio::sync::oneshot::Sender<()>,
    service: tokio::task::JoinHandle<Result<(), String>>,
    _store: Store,
    _dir: tempfile::TempDir,
}

impl Harness {
    async fn start(stub: Router) -> Self {
        Self::start_with(stub, None, 1).await
    }

    /// `retries` is the registered function retry count; `backoff_divisor`
    /// shrinks the default retry backoff table so tests need not wait 15s.
    async fn start_with(stub: Router, retries: Option<i64>, backoff_divisor: u32) -> Self {
        Self::start_full(
            stub,
            retries,
            backoff_divisor,
            inngest_service::DEFAULT_QUEUE_WORKERS,
        )
        .await
    }

    /// Runs retries with the service's fixed interval override.
    async fn start_with_retry_interval(stub: Router, retry_interval_seconds: u64) -> Self {
        Self::start_custom_kind_with_retry_interval(
            stub,
            None,
            1,
            inngest_service::DEFAULT_QUEUE_WORKERS,
            json!({}),
            json!({}),
            inngest_service::ServerKind::Cloud,
            Some(retry_interval_seconds),
            |_| vec![],
        )
        .await
    }

    /// `workers` bounds how many queue items execute at once.
    async fn start_full(
        stub: Router,
        retries: Option<i64>,
        backoff_divisor: u32,
        workers: usize,
    ) -> Self {
        Self::start_app(stub, retries, backoff_divisor, workers, |_| vec![]).await
    }

    /// Registers `extra(sdk_addr)` in the same app after the triggered
    /// "svc-function".
    async fn start_app(
        stub: Router,
        retries: Option<i64>,
        backoff_divisor: u32,
        workers: usize,
        extra: impl FnOnce(std::net::SocketAddr) -> Vec<serde_json::Value>,
    ) -> Self {
        Self::start_custom(
            stub,
            retries,
            backoff_divisor,
            workers,
            json!({}),
            json!({}),
            extra,
        )
        .await
    }

    /// `options` are merged into the "svc-function" registration and
    /// `trigger_data` is the data of the event that triggers it.
    async fn start_custom(
        stub: Router,
        retries: Option<i64>,
        backoff_divisor: u32,
        workers: usize,
        options: serde_json::Value,
        trigger_data: serde_json::Value,
        extra: impl FnOnce(std::net::SocketAddr) -> Vec<serde_json::Value>,
    ) -> Self {
        Self::start_custom_kind(
            stub,
            retries,
            backoff_divisor,
            workers,
            options,
            trigger_data,
            inngest_service::ServerKind::Cloud,
            extra,
        )
        .await
    }

    async fn start_dev(stub: Router) -> Self {
        Self::start_custom_kind(
            stub,
            None,
            1,
            inngest_service::DEFAULT_QUEUE_WORKERS,
            json!({}),
            serde_json::Value::Null,
            inngest_service::ServerKind::Dev,
            |_| vec![],
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn start_custom_kind(
        stub: Router,
        retries: Option<i64>,
        backoff_divisor: u32,
        workers: usize,
        options: serde_json::Value,
        trigger_data: serde_json::Value,
        server_kind: inngest_service::ServerKind,
        extra: impl FnOnce(std::net::SocketAddr) -> Vec<serde_json::Value>,
    ) -> Self {
        Self::start_custom_kind_with_retry_interval(
            stub,
            retries,
            backoff_divisor,
            workers,
            options,
            trigger_data,
            server_kind,
            None,
            extra,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn start_custom_kind_with_retry_interval(
        stub: Router,
        retries: Option<i64>,
        backoff_divisor: u32,
        workers: usize,
        options: serde_json::Value,
        trigger_data: serde_json::Value,
        server_kind: inngest_service::ServerKind,
        retry_interval_seconds: Option<u64>,
        extra: impl FnOnce(std::net::SocketAddr) -> Vec<serde_json::Value>,
    ) -> Self {
        Self::start_custom_kind_with_retry_interval_mode(
            stub,
            retries,
            backoff_divisor,
            workers,
            options,
            trigger_data,
            server_kind,
            retry_interval_seconds,
            false,
            extra,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn start_custom_kind_with_retry_interval_mode(
        stub: Router,
        retries: Option<i64>,
        backoff_divisor: u32,
        workers: usize,
        options: serde_json::Value,
        trigger_data: serde_json::Value,
        server_kind: inngest_service::ServerKind,
        retry_interval_seconds: Option<u64>,
        direct: bool,
        extra: impl FnOnce(std::net::SocketAddr) -> Vec<serde_json::Value>,
    ) -> Self {
        let sdk_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let sdk_addr = sdk_listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(sdk_listener, stub).await.unwrap() });
        let store = Store::start().await;
        let dir = tempfile::tempdir().unwrap();
        let sqlite = dir.path().join("state.sqlite");
        let config = Config {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            server_kind,
            sqlite_path: sqlite.clone(),
            signing_key: "signkey-test-service".into(),
            event_keys: vec!["event-key".into()],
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
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let context = ShutdownContext::new();
        let mut session = if direct {
            ServiceSession::new_direct(context)
        } else {
            ServiceSession::new_auto(context)
        };
        assert!(
            session
                .initialize(&config, std::future::pending())
                .await
                .unwrap()
        );
        assert!(
            session.is_direct_worker(),
            "a fresh Auto-mode service_dispatch store should select direct"
        );
        session.start_dispatcher();
        // Also fires due debounces.
        session.start_cron_scheduler();
        session.set_retry_backoff_divisor(backoff_divisor);
        if let Some(seconds) = retry_interval_seconds {
            session.set_retry_interval_seconds(seconds);
        }
        // The native scheduler needs one lane per claim category. Several
        // run-concurrency fixtures use smaller numbers as a coarse worker
        // limit, so run those at the minimum valid scanner width and assert
        // concurrency through the function limits themselves.
        session.set_queue_workers(workers.max(5));
        session
            .start_worker(&config, AddressPolicy::AllowLoopback)
            .unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let service = tokio::spawn(async move {
            session
                .serve(listener, async move {
                    let _ = stopped.await;
                })
                .await
                .unwrap();
            session.close().await
        });
        let mut function = json!({"id":"svc-function", "name":"Svc Function", "triggers":[{"event":"svc/event"}],
            "steps":{"step":{"id":"step", "name":"step", "runtime":{"url":format!("http://{sdk_addr}/serve")}}}});
        if let Some(retries) = retries {
            function["retries"] = json!(retries);
        }
        for (key, value) in options.as_object().unwrap() {
            function[key] = value.clone();
        }
        let mut functions = vec![function];
        functions.extend(extra(sdk_addr));
        let url = format!("http://{sdk_addr}/serve");
        http_post(
            addr,
            "/fn/register",
            json!({"v":"1", "url":url, "deployType":"ping", "sdk":"js:v3.0.0", "framework":"test", "appName":"svc",
                "functions":functions,
                "headers":{}, "capabilities":{}}),
        )
        .await;
        // A null `trigger_data` sends no event: for functions whose first
        // event starts no run (debounce).
        if !trigger_data.is_null() {
            http_post(
                addr,
                "/e/event-key",
                json!({"id":"evt-1", "name":"svc/event", "data":trigger_data}),
            )
            .await;
        }
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect(&format!("sqlite://{}", sqlite.display()))
            .await
            .unwrap();
        let direct_store_id: String =
            sqlx::query_scalar("SELECT store_id FROM native_direct_store WHERE singleton = 1")
                .fetch_one(&pool)
                .await
                .unwrap();
        let run_id = if trigger_data.is_null() {
            String::new()
        } else {
            let payload: String = sqlx::query_scalar("SELECT payload FROM native_outbox LIMIT 1")
                .fetch_one(&pool)
                .await
                .unwrap();
            ScheduleSourceV1::from_bytes(payload.as_bytes())
                .unwrap()
                .identity
                .run_id
        };
        Self {
            addr,
            pool,
            run_id,
            direct_store_id,
            stop,
            service,
            _store: store,
            _dir: dir,
        }
    }

    /// Waits for the native run status to reach `want`; returns the full body.
    async fn wait_status(&self, want: &str) -> serde_json::Value {
        self.wait_run_status(&self.run_id, want).await
    }

    async fn wait_run_status(&self, run_id: &str, want: &str) -> serde_json::Value {
        self.wait_run_status_with_context(run_id, want, None).await
    }

    async fn wait_run_status_with_context(
        &self,
        run_id: &str,
        want: &str,
        context: Option<&str>,
    ) -> serde_json::Value {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            let (status, body) = http_get(self.addr, &format!("/native/v1/runs/{run_id}")).await;
            if status.contains("200") && body["status"] == want {
                return body;
            }
            let queue_items = if tokio::time::Instant::now() >= deadline {
                self.run_item_details(run_id).await
            } else {
                Vec::new()
            };
            let item_timing = if tokio::time::Instant::now() >= deadline {
                self.run_item_timing_details(run_id).await
            } else {
                Vec::new()
            };
            assert!(
                tokio::time::Instant::now() < deadline,
                "run never reached {want}: {status} {body}; direct queue items: {queue_items:?}; item timing: {item_timing:?}; context: {}",
                context.unwrap_or("none")
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn finish_output(&self) -> serde_json::Value {
        let output: String = sqlx::query_scalar("SELECT output FROM function_finishes")
            .fetch_one(&self.pool)
            .await
            .unwrap();
        serde_json::from_str(&output).unwrap_or(serde_json::Value::String(output))
    }

    async fn finish_status(&self) -> String {
        sqlx::query_scalar("SELECT status FROM function_finishes")
            .fetch_one(&self.pool)
            .await
            .unwrap()
    }

    async fn function_id(&self) -> String {
        sqlx::query_scalar("SELECT id FROM functions WHERE slug = 'svc-function'")
            .fetch_one(&self.pool)
            .await
            .unwrap()
    }

    async fn trigger(&self, id: &str) -> String {
        http_post(
            self.addr,
            "/e/event-key",
            json!({"id":id, "name":"svc/event", "data":{}}),
        )
        .await;
        let payload: String = sqlx::query_scalar(
            "SELECT payload FROM native_outbox WHERE kind = 'schedule_run' ORDER BY id DESC LIMIT 1",
        )
        .fetch_one(&self.pool)
        .await
        .unwrap();
        ScheduleSourceV1::from_bytes(payload.as_bytes())
            .unwrap()
            .identity
            .run_id
    }

    async fn valkey(&self) -> redis::aio::MultiplexedConnection {
        let config = &self._store.config;
        redis::Client::open(format!("redis://:{}@{}/", config.password, config.address))
            .unwrap()
            .get_multiplexed_async_connection()
            .await
            .unwrap()
    }

    async fn shutdown(self) {
        self.stop.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), self.service)
            .await
            .expect("shutdown must stop the worker")
            .unwrap()
            .unwrap();
    }
}

const SDK_HEADERS: [(&str, &str); 2] = [
    ("x-inngest-sdk", "js:v3.0.0"),
    ("x-inngest-req-version", "1"),
];

#[tokio::test]
async fn defer_add_survives_replay_and_schedules_one_child_with_parent_link() {
    let requests: Arc<std::sync::Mutex<Vec<serde_json::Value>>> = Default::default();
    let observed = requests.clone();
    let parent_calls = Arc::new(AtomicUsize::new(0));
    let parent_counter = parent_calls.clone();
    let stub = Router::new().route(
        "/serve",
        post(move |body: axum::body::Bytes| {
            let observed = observed.clone();
            let parent_counter = parent_counter.clone();
            async move {
                use axum::response::IntoResponse;
                let request: serde_json::Value = serde_json::from_slice(&body).unwrap();
                let event_name = request["event"]["name"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned();
                observed.lock().unwrap().push(request);
                if event_name == "svc/event" {
                    if parent_counter.fetch_add(1, Ordering::SeqCst) == 0 {
                        (
                            axum::http::StatusCode::PARTIAL_CONTENT,
                            SDK_HEADERS,
                            r#"[{"id":"defer-hash","op":"DeferAdd","userland":{"id":"scheduleLater"},"opts":{"fn_slug":"defer-handler","input":{"value":73},"meta":{"sessions":{"tenant":"session-1"}}}},{"id":"parent-step","op":"StepRun","name":"parent-step","data":{"checkpoint":"saved"}}]"#,
                        )
                            .into_response()
                    } else {
                        (
                            axum::http::StatusCode::OK,
                            SDK_HEADERS,
                            r#"{"parent":"done"}"#,
                        )
                            .into_response()
                    }
                } else {
                    (axum::http::StatusCode::OK, SDK_HEADERS, r#"{"child":true}"#)
                        .into_response()
                }
            }
        }),
    );
    let harness = Harness::start_app(stub, Some(0), 1, 4, |sdk| {
        vec![json!({
            "id": "defer-handler",
            "name": "Defer Handler",
            "slug": "defer-handler",
            "triggers": [{"event": "inngest/deferred.schedule"}],
            "steps": {"step": {"id": "step", "name": "step", "runtime": {"url": format!("http://{sdk}/serve")}}}
        })]
    })
    .await;
    harness.wait_status("completed").await;

    let parent_schedule = format!("schedule:{}", harness.run_id);
    let schedules: Vec<String> = sqlx::query_scalar(
        "SELECT payload FROM native_outbox WHERE kind = 'schedule_run' ORDER BY id",
    )
    .fetch_all(&harness.pool)
    .await
    .unwrap();
    let child_source = schedules
        .iter()
        .map(|payload| native_step_state::schedule::ScheduleSource::from_bytes(payload.as_bytes()))
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
        .into_iter()
        .find(|source| {
            source.identity().run_id != harness.run_id && source.function().slug == "defer-handler"
        })
        .expect("the deferred handler child should be scheduled");
    let child_run_id = child_source.identity().run_id.clone();
    let parent_source = schedules
        .iter()
        .map(|payload| native_step_state::schedule::ScheduleSource::from_bytes(payload.as_bytes()))
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
        .into_iter()
        .find(|source| source.identity().run_id == harness.run_id)
        .expect("parent schedule remains available");
    let parent_function_slug = parent_source.function().slug.clone();
    harness.wait_run_status(&child_run_id, "completed").await;

    let (child_root_attributes, child_is_deferred): (String, i64) = sqlx::query_as(
        "SELECT attributes, is_deferred FROM spans
         WHERE run_id = ? AND name = 'executor.run' AND parent_span_id IS NULL",
    )
    .bind(&child_run_id)
    .fetch_one(&harness.pool)
    .await
    .expect("deferred child run root should be projected");
    let child_root_attributes: serde_json::Value =
        serde_json::from_str(&child_root_attributes).unwrap();
    assert_eq!(child_is_deferred, 1);
    assert_eq!(
        child_root_attributes["defer.parent_run_ids"],
        json!([harness.run_id])
    );
    assert_eq!(
        child_root_attributes["defer.parent_fn_slug"],
        parent_function_slug
    );
    let readback = graphql_data(
        harness.addr,
        format!(
            "{{ run(runID: \"{child_run_id}\") {{ deferredFrom {{ runID function {{ slug }} }} }} }}"
        ),
    )
    .await;
    assert_eq!(readback["run"]["deferredFrom"][0]["runID"], harness.run_id);
    assert_eq!(
        readback["run"]["deferredFrom"][0]["function"]["slug"],
        parent_function_slug
    );

    let parent_span: String = sqlx::query_scalar(
        "SELECT attributes FROM spans WHERE run_id = ? AND name = 'executor.defer'",
    )
    .bind(&harness.run_id)
    .fetch_one(&harness.pool)
    .await
    .expect("parent defer span should be projected");
    let parent_span: serde_json::Value = serde_json::from_str(&parent_span).unwrap();
    assert_eq!(parent_span["defer.hashed_id"], "defer-hash");
    assert_eq!(parent_span["defer.status"], "after_run");
    assert_eq!(parent_span["defer.child_run_id"], child_run_id);

    let defer_event_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM events WHERE event_name = 'inngest/deferred.schedule'",
    )
    .fetch_one(&harness.pool)
    .await
    .unwrap();
    assert_eq!(defer_event_count, 1);
    let child_outbox_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM native_outbox WHERE kind = 'schedule_run' AND dedupe_key != ?",
    )
    .bind(parent_schedule)
    .fetch_one(&harness.pool)
    .await
    .unwrap();
    assert_eq!(
        child_outbox_count, 1,
        "terminal replay must not duplicate child scheduling"
    );

    assert_eq!(parent_calls.load(Ordering::SeqCst), 2);
    {
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 3, "two parent calls and one deferred child");
        let parent_replay = requests
            .iter()
            .find(|request| {
                request["event"]["name"] == "svc/event"
                    && request["defers"].get("defer-hash").is_some()
            })
            .expect("parent replay should carry the persisted defer map");
        assert_eq!(
            parent_replay["defers"]["defer-hash"]["abortable"].as_bool(),
            Some(true)
        );
        assert_eq!(
            parent_replay["steps"]["parent-step"],
            json!({"data":{"checkpoint":"saved"}})
        );
        assert!(requests.iter().any(|request| {
            request["event"]["name"] == "inngest/deferred.schedule"
                && request["event"]["data"]["value"] == 73
        }));
    }
    harness.shutdown().await;
}

#[tokio::test]
async fn two_deferred_parents_batch_into_one_child_and_read_back_both_links() {
    let requests: Arc<std::sync::Mutex<Vec<serde_json::Value>>> = Default::default();
    let observed = requests.clone();
    let stub = Router::new().route(
        "/serve",
        post(move |body: axum::body::Bytes| {
            let observed = observed.clone();
            async move {
                use axum::response::IntoResponse;
                let request: serde_json::Value = serde_json::from_slice(&body).unwrap();
                let event_name = request["event"]["name"].as_str().unwrap_or_default();
                observed.lock().unwrap().push(request.clone());
                let is_parent_replay = request["defers"]
                    .as_object()
                    .is_some_and(|defers| defers.contains_key("defer-hash"));
                if event_name == "svc/event" && !is_parent_replay {
                    (
                        axum::http::StatusCode::PARTIAL_CONTENT,
                        SDK_HEADERS,
                        r#"[{"id":"defer-hash","op":"DeferAdd","userland":{"id":"scheduleLater"},"opts":{"fn_slug":"defer-handler","input":{"value":73},"meta":{"sessions":{"tenant":"session-1"}}}},{"id":"parent-step","op":"StepRun","name":"parent-step","data":{"checkpoint":"saved"}}]"#,
                    )
                        .into_response()
                } else if event_name == "svc/event" {
                    (axum::http::StatusCode::OK, SDK_HEADERS, r#"{"parent":"done"}"#)
                        .into_response()
                } else {
                    (axum::http::StatusCode::OK, SDK_HEADERS, r#"{"child":true}"#)
                        .into_response()
                }
            }
        }),
    );
    let harness = Harness::start_app(stub, Some(0), 1, 5, |sdk| {
        vec![json!({
            "id": "defer-handler",
            "name": "Defer Handler",
            "slug": "defer-handler",
            "triggers": [{"event": "inngest/deferred.schedule"}],
            "batchEvents": {"maxSize": 2, "timeout": "30s"},
            "steps": {"step": {"id": "step", "name": "step", "runtime": {"url": format!("http://{sdk}/serve")}}}
        })]
    })
    .await;
    let first_parent_id = harness.run_id.clone();
    harness.wait_run_status(&first_parent_id, "completed").await;

    // Let the first generated event wait in the registered child function's
    // batch, then publish another event that runs the same parent function.
    harness.send("svc/event", json!({"parent": "second"})).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let (second_parent_id, child_source) = loop {
        let payloads: Vec<String> = sqlx::query_scalar(
            "SELECT payload FROM native_outbox WHERE kind = 'schedule_run' ORDER BY rowid",
        )
        .fetch_all(&harness.pool)
        .await
        .unwrap();
        let sources = payloads
            .iter()
            .map(|payload| ScheduleSource::from_bytes(payload.as_bytes()).unwrap())
            .collect::<Vec<_>>();
        let second_parent_id = sources
            .iter()
            .find(|source| {
                source.function().slug == "svc-function"
                    && source.identity().run_id != first_parent_id
            })
            .map(|source| source.identity().run_id.clone());
        let child_source = sources
            .into_iter()
            .find(|source| source.function().slug == "defer-handler");
        if let (Some(second_parent_id), Some(child_source)) = (second_parent_id, child_source) {
            break (second_parent_id, child_source);
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "second parent and batched defer child were not scheduled"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    harness
        .wait_run_status(&second_parent_id, "completed")
        .await;
    let child_run_id = child_source.identity().run_id.clone();
    harness.wait_run_status(&child_run_id, "completed").await;

    let batch = child_source
        .internal_batch()
        .expect("deferred child source should preserve its internal batch provenance");
    let scheduled_batch = batch
        .schedule
        .batch
        .as_ref()
        .expect("the child schedule should retain both batch events");
    assert_eq!(scheduled_batch.events.len() + 1, 2);
    let member_parents = batch
        .members
        .iter()
        .map(|member| {
            member
                .provenance
                .as_ref()
                .expect("deferred batch member must have source provenance")
                .parent_run_id
                .as_str()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        member_parents,
        [first_parent_id.as_str(), second_parent_id.as_str()]
    );

    let (root_attributes, is_deferred): (String, i64) = sqlx::query_as(
        "SELECT attributes, is_deferred FROM spans
         WHERE run_id = ? AND name = 'executor.run' AND parent_span_id IS NULL",
    )
    .bind(&child_run_id)
    .fetch_one(&harness.pool)
    .await
    .expect("deferred child run root should be projected");
    let root_attributes: serde_json::Value = serde_json::from_str(&root_attributes).unwrap();
    assert_eq!(is_deferred, 1);
    assert_eq!(
        root_attributes["defer.parent_run_ids"],
        json!([first_parent_id, second_parent_id])
    );
    assert_eq!(root_attributes["defer.parent_fn_slug"], "svc-function");

    let readback = graphql_data(
        harness.addr,
        format!(
            "{{ run(runID: \"{child_run_id}\") {{ deferredFrom {{ runID function {{ slug }} }} }} }}"
        ),
    )
    .await;
    let deferred_from = readback["run"]["deferredFrom"].as_array().unwrap();
    assert_eq!(deferred_from.len(), 2);
    assert_eq!(deferred_from[0]["runID"], first_parent_id);
    assert_eq!(deferred_from[1]["runID"], second_parent_id);
    assert!(
        deferred_from
            .iter()
            .all(|parent| parent["function"]["slug"] == "svc-function")
    );

    let parent_spans: Vec<(String, String)> = sqlx::query_as(
        "SELECT run_id, attributes FROM spans WHERE name = 'executor.defer' ORDER BY start_time, span_id",
    )
    .fetch_all(&harness.pool)
    .await
    .unwrap();
    assert_eq!(parent_spans.len(), 2);
    for (run_id, attributes) in parent_spans {
        let attributes: serde_json::Value = serde_json::from_str(&attributes).unwrap();
        assert_eq!(attributes["defer.status"], "after_run");
        assert_eq!(attributes["defer.child_run_id"], child_run_id);
        assert!([first_parent_id.as_str(), second_parent_id.as_str()].contains(&run_id.as_str()));
    }

    let child_requests = requests
        .lock()
        .unwrap()
        .iter()
        .filter(|request| request["event"]["name"] == "inngest/deferred.schedule")
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(child_requests.len(), 1);
    let child_events = child_requests[0]["events"].as_array().unwrap();
    assert_eq!(child_events.len(), 2);
    assert_eq!(child_requests[0]["event"]["id"], child_events[0]["id"]);
    assert_ne!(child_events[0]["id"], child_events[1]["id"]);

    let deferred_events: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM events WHERE event_name = 'inngest/deferred.schedule'",
    )
    .fetch_one(&harness.pool)
    .await
    .unwrap();
    assert_eq!(deferred_events, 2);
    harness.shutdown().await;
}

#[tokio::test]
async fn public_batch_overflow_schedules_receipt_before_deferred_member_is_held() {
    let requests: Arc<std::sync::Mutex<Vec<serde_json::Value>>> = Default::default();
    let observed = requests.clone();
    let deferred_input = "d".repeat(38_000);
    let stub = Router::new().route(
        "/serve",
        post(move |body: axum::body::Bytes| {
            let observed = observed.clone();
            let deferred_input = deferred_input.clone();
            async move {
                use axum::response::IntoResponse;
                let request: serde_json::Value = serde_json::from_slice(&body).unwrap();
                let event_name = request["event"]["name"].as_str().unwrap_or_default();
                observed.lock().unwrap().push(request.clone());
                let is_parent_replay = request["defers"]
                    .as_object()
                    .is_some_and(|defers| defers.contains_key("defer-hash"));
                if event_name == "svc/event" && !is_parent_replay {
                    let response = json!([{
                        "id": "defer-hash",
                        "op": "DeferAdd",
                        "userland": {"id": "scheduleLater"},
                        "opts": {"fn_slug": "defer-handler", "input": {"value": deferred_input}}
                    }])
                    .to_string();
                    (
                        axum::http::StatusCode::PARTIAL_CONTENT,
                        SDK_HEADERS,
                        response,
                    )
                        .into_response()
                } else {
                    (axum::http::StatusCode::OK, SDK_HEADERS, r#"{"done":true}"#).into_response()
                }
            }
        }),
    );
    let harness = Harness::start_custom_kind_with_retry_interval_mode(
        stub,
        Some(0),
        1,
        5,
        json!({}),
        serde_json::Value::Null,
        inngest_service::ServerKind::Cloud,
        None,
        false,
        |sdk| {
            vec![json!({
                "id": "defer-handler",
                "name": "Defer Handler",
                "slug": "defer-handler",
                "triggers": [
                    {"event": "svc/public"},
                    {"event": "inngest/deferred.schedule"}
                ],
                "batchEvents": {"maxSize": 2, "timeout": "30s"},
                "steps": {"step": {"id": "step", "name": "step", "runtime": {"url": format!("http://{sdk}/serve")}}}
            })]
        },
    )
    .await;

    // Both events fit the public V1 source limit, but their combined batch
    // exceeds the 96 KiB batch limit. Appending the generated event must start
    // the prior public batch through the V1 scheduler and hold the incoming
    // generated member in a new batch.
    let public_data = "p".repeat(61_000);
    let public_data_len = public_data.len();
    harness
        .send("svc/public", json!({"payload": public_data}))
        .await;
    let batch_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let open: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM native_batches b JOIN functions f ON f.id=b.function_id WHERE f.slug='defer-handler'",
        )
        .fetch_one(&harness.pool)
        .await
        .unwrap();
        if open == 1 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < batch_deadline,
            "public event did not open a batch"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    harness.send("svc/event", json!({"parent": "first"})).await;
    let first_parent_deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    let first_parent_id = loop {
        let payloads: Vec<String> = sqlx::query_scalar(
            "SELECT payload FROM native_outbox WHERE kind='schedule_run' ORDER BY rowid",
        )
        .fetch_all(&harness.pool)
        .await
        .unwrap();
        if let Some(source) = payloads
            .iter()
            .map(|payload| ScheduleSource::from_bytes(payload.as_bytes()).unwrap())
            .find(|source| source.function().slug == "svc-function")
        {
            break source.identity().run_id.clone();
        }
        assert!(
            tokio::time::Instant::now() < first_parent_deadline,
            "first parent was not scheduled"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    harness.wait_run_status(&first_parent_id, "completed").await;

    let first_parent_bytes = ulid::Ulid::from_string(&first_parent_id)
        .unwrap()
        .to_bytes();
    let evidence: String =
        sqlx::query_scalar("SELECT match_evidence FROM native_finalizations WHERE run_id = ?")
            .bind(first_parent_bytes.as_slice())
            .fetch_one(&harness.pool)
            .await
            .unwrap();
    let evidence: serde_json::Value = serde_json::from_str(&evidence).unwrap();
    let defer_function_id: String =
        sqlx::query_scalar("SELECT id FROM functions WHERE slug = 'defer-handler'")
            .fetch_one(&harness.pool)
            .await
            .unwrap();
    let held = evidence["matches"]
        .as_array()
        .unwrap()
        .iter()
        .find(|decision| {
            decision["function_id"].as_str() == Some(defer_function_id.as_str())
                && decision["disposition"]["kind"] == "batch_started_and_held"
        })
        .unwrap_or_else(|| {
            panic!(
                "the defer handler must record its held-batch disposition: {}",
                evidence["matches"]
            )
        });
    assert_eq!(
        held["disposition"]["kind"], "batch_started_and_held",
        "unexpected deferred batch disposition: {held}"
    );
    let prior_receipt = held["disposition"]["scheduled"]
        .as_object()
        .expect("overflow must persist a real prior-batch schedule receipt");
    let prior_source =
        ScheduleSource::from_bytes(prior_receipt["source_payload"].as_str().unwrap().as_bytes())
            .unwrap();
    let ScheduleSource::PublicV1(prior_public_batch) = &prior_source else {
        panic!("the overflowed public batch must use the existing V1 scheduler")
    };
    let public_batch_facts = prior_public_batch
        .batch
        .as_ref()
        .expect("the scheduled overflow receipt must retain its public batch ID");
    assert!(public_batch_facts.events.is_empty());
    assert_eq!(prior_public_batch.event.name, "svc/public");
    assert_eq!(prior_receipt["batch_id"], public_batch_facts.id);
    let held_batch_id = held["disposition"]["held_batch_id"].as_str().unwrap();
    assert_ne!(held_batch_id, public_batch_facts.id);

    let prior_source_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let first_child_source = loop {
        let payloads: Vec<String> = sqlx::query_scalar(
            "SELECT payload FROM native_outbox WHERE kind='schedule_run' ORDER BY rowid",
        )
        .fetch_all(&harness.pool)
        .await
        .unwrap();
        if let Some(source) = payloads
            .iter()
            .map(|payload| ScheduleSource::from_bytes(payload.as_bytes()).unwrap())
            .find(|source| {
                source.function().slug == "defer-handler"
                    && source.identity().run_id == prior_source.identity().run_id
            })
        {
            break source;
        }
        assert!(
            tokio::time::Instant::now() < prior_source_deadline,
            "public overflow did not schedule its prior batch"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let ScheduleSource::PublicV1(public_batch) = &first_child_source else {
        panic!("the overflowed public batch must use the existing V1 scheduler")
    };
    let public_batch_facts = public_batch
        .batch
        .as_ref()
        .expect("the scheduled overflow receipt must retain its public batch ID");
    assert!(public_batch_facts.events.is_empty());
    assert_eq!(public_batch.event.name, "svc/public");
    assert_eq!(
        public_batch.event.data["payload"].as_str().unwrap().len(),
        public_data_len
    );
    assert_eq!(
        first_child_source.identity().run_id,
        prior_source.identity().run_id
    );

    harness.send("svc/event", json!({"parent": "second"})).await;
    let child_deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    let (second_parent_id, deferred_child_source) = loop {
        let payloads: Vec<String> = sqlx::query_scalar(
            "SELECT payload FROM native_outbox WHERE kind='schedule_run' ORDER BY rowid",
        )
        .fetch_all(&harness.pool)
        .await
        .unwrap();
        let sources = payloads
            .iter()
            .map(|payload| ScheduleSource::from_bytes(payload.as_bytes()).unwrap())
            .collect::<Vec<_>>();
        let second_parent_id = sources
            .iter()
            .find(|source| {
                source.function().slug == "svc-function"
                    && source.identity().run_id != first_parent_id
            })
            .map(|source| source.identity().run_id.clone());
        let deferred_child = sources
            .into_iter()
            .find(|source| source.function().slug == "defer-handler" && source.is_internal());
        if let (Some(parent), Some(child)) = (second_parent_id, deferred_child) {
            break (parent, child);
        }
        assert!(
            tokio::time::Instant::now() < child_deadline,
            "second parent and deferred child batch were not scheduled"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    harness
        .wait_run_status(&second_parent_id, "completed")
        .await;
    harness
        .wait_run_status(&deferred_child_source.identity().run_id, "completed")
        .await;
    let deferred_batch = deferred_child_source
        .internal_batch()
        .expect("deferred next member must be admitted through the V4 source");
    let internal_batch_id = deferred_child_source.batch_id().unwrap();
    assert_ne!(internal_batch_id, public_batch_facts.id);
    let member_parents = deferred_batch
        .members
        .iter()
        .map(|member| {
            member
                .provenance
                .as_ref()
                .expect("deferred member must carry parent provenance")
                .parent_run_id
                .as_str()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        member_parents,
        [first_parent_id.as_str(), second_parent_id.as_str()]
    );

    let child_requests = requests
        .lock()
        .unwrap()
        .iter()
        .filter(|request| request["event"]["name"] == "inngest/deferred.schedule")
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(child_requests.len(), 1);
    assert_eq!(child_requests[0]["events"].as_array().unwrap().len(), 2);
    harness.shutdown().await;
}

#[tokio::test]
async fn dev_step_limit_override_fails_before_the_next_sdk_call() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let stub = Router::new().route(
        "/serve",
        post(move || {
            let counter = counter.clone();
            async move {
                if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                    (
                        axum::http::StatusCode::PARTIAL_CONTENT,
                        SDK_HEADERS,
                        r#"[{"op":"StepRun","id":"a","name":"a","data":{"x":1}}]"#,
                    )
                } else {
                    (axum::http::StatusCode::OK, SDK_HEADERS, r#"{"done":true}"#)
                }
            }
        }),
    );
    let harness = Harness::start_dev(stub).await;
    let function_id = harness.function_id().await;
    http_post(
        harness.addr,
        &format!("/fn/step-limit?functionId={function_id}&limit=1"),
        json!({}),
    )
    .await;
    let run_id = harness.trigger("evt-step-limit").await;
    let body = harness.wait_run_status(&run_id, "failed").await;
    assert_eq!(harness.finish_status().await, "Failed");
    assert_eq!(
        body["error"],
        json!({
            "error":"function has too many steps",
            "name":"InngestErrFunctionOverflowed",
            "message":"The function run exceeded the step limit of 1 steps."
        }),
        "{body}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    harness.shutdown().await;
}

#[tokio::test]
async fn dev_state_size_limit_override_fails_before_checkpointing_output() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let stub = Router::new().route(
        "/serve",
        post(move || {
            let counter = counter.clone();
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                (
                    axum::http::StatusCode::PARTIAL_CONTENT,
                    SDK_HEADERS,
                    r#"[{"op":"StepRun","id":"a","name":"a","data":{"x":1}}]"#,
                )
            }
        }),
    );
    let harness = Harness::start_dev(stub).await;
    let function_id = harness.function_id().await;
    http_post(
        harness.addr,
        &format!("/fn/state-size-limit?functionId={function_id}&limit=1"),
        json!({}),
    )
    .await;
    let run_id = harness.trigger("evt-state-size-limit").await;
    let body = harness.wait_run_status(&run_id, "failed").await;
    assert_eq!(harness.finish_status().await, "Failed");
    assert_eq!(
        body["error"],
        json!({
            "error":"InngestErrStateOverflowed: The function run exceeded the state size limit of 1 bytes.",
            "name":"InngestErrStateOverflowed",
            "message":"The function run exceeded the state size limit of 1 bytes."
        }),
        "{body}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    harness.shutdown().await;
}

#[tokio::test]
async fn step_run_output_is_replayed_then_run_completes() {
    // Go: handleGeneratorStep saves the step output; the next execution gets
    // it in the request's steps map.
    let calls = Arc::new(AtomicUsize::new(0));
    let replay_steps = Arc::new(std::sync::Mutex::new(None));
    let (counter, seen) = (calls.clone(), replay_steps.clone());
    let stub = Router::new().route(
        "/serve",
        post(move |body: axum::body::Bytes| {
            let (counter, seen) = (counter.clone(), seen.clone());
            async move {
                let n = counter.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    return (
                        axum::http::StatusCode::PARTIAL_CONTENT,
                        SDK_HEADERS,
                        r#"[{"op":"StepRun","id":"a","name":"a","data":{"x":1}}]"#,
                    );
                }
                let request: serde_json::Value = serde_json::from_slice(&body).unwrap();
                *seen.lock().unwrap() = Some(request["steps"].clone());
                (axum::http::StatusCode::OK, SDK_HEADERS, r#"{"sum":1}"#)
            }
        }),
    );
    let harness = Harness::start(stub).await;
    let body = harness.wait_status("completed").await;
    assert_eq!(harness.finish_output().await, json!({"sum":1}));
    assert_eq!(body["output"], json!({"sum":1}), "{body}");
    assert!(body.get("error").is_none(), "{body}");
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let steps = replay_steps.lock().unwrap().clone().unwrap();
    assert_eq!(steps["a"], json!({"data":{"x":1}}), "{steps}");
    harness.shutdown().await;
}

#[tokio::test]
async fn non_retriable_sdk_failure_fails_the_run_once() {
    // Go: x-inngest-no-retry stops retries and the run finalizes as failed.
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let stub = Router::new().route(
        "/serve",
        post(move || {
            let counter = counter.clone();
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                (
                    axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                    [
                        ("x-inngest-sdk", "js:v3.0.0"),
                        ("x-inngest-req-version", "1"),
                        ("x-inngest-no-retry", "true"),
                    ],
                    r#"{"name":"Error","message":"boom"}"#,
                )
            }
        }),
    );
    let harness = Harness::start(stub).await;
    let body = harness.wait_status("failed").await;
    assert_eq!(harness.finish_status().await, "Failed");
    // Go DriverResponse.StandardError(): the SDK's name and message; `error`
    // is resp.Err, which x-inngest-no-retry sets to "NonRetriableError".
    assert_eq!(
        body["error"],
        json!({"error":"NonRetriableError","name":"Error","message":"boom"}),
        "{body}"
    );
    assert!(body.get("output").is_none(), "{body}");
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    harness.shutdown().await;
}

#[tokio::test]
async fn unsupported_opcode_fails_the_run_without_redelivery() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let stub = Router::new().route(
        "/serve",
        post(move || {
            let counter = counter.clone();
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                (
                    axum::http::StatusCode::PARTIAL_CONTENT,
                    SDK_HEADERS,
                    r#"[{"op":"SyncRunComplete","id":"sync","name":"sync"}]"#,
                )
            }
        }),
    );
    let harness = Harness::start(stub).await;
    harness.wait_status("failed").await;
    assert_eq!(harness.finish_status().await, "Failed");
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    harness.shutdown().await;
}

#[tokio::test]
async fn unknown_opcode_is_retried_until_the_attempt_limit() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let stub = Router::new().route(
        "/serve",
        post(move || {
            let counter = counter.clone();
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                (
                    axum::http::StatusCode::PARTIAL_CONTENT,
                    SDK_HEADERS,
                    r#"[{"op":"UnknownOpcode","id":"unknown","name":"unknown"}]"#,
                )
            }
        }),
    );
    // Unknown JSON generator operations are InvalidGenerator request errors,
    // which remain retryable. The large divisor shortens this retry-limit test;
    // production's default divisor remains 1.
    let harness = Harness::start_with(stub, None, 1000).await;
    harness.wait_status("failed").await;
    assert!(
        calls.load(Ordering::SeqCst) > 1,
        "unknown opcode was not retried"
    );
    assert!(
        calls.load(Ordering::SeqCst) <= 21,
        "retry limit was exceeded"
    );
    harness.shutdown().await;
}

/// Answers the first call with `first` (a step error opcode) and later calls
/// with `second`, recording each request body.
fn error_replay_stub(
    bodies: Arc<std::sync::Mutex<Vec<serde_json::Value>>>,
    first: &'static str,
    second: (
        axum::http::StatusCode,
        Vec<(&'static str, &'static str)>,
        &'static str,
    ),
) -> Router {
    use axum::response::IntoResponse;
    Router::new().route(
        "/serve",
        post(move |body: axum::body::Bytes| {
            let (bodies, second) = (bodies.clone(), second.clone());
            async move {
                let index = {
                    let mut bodies = bodies.lock().unwrap();
                    bodies.push(serde_json::from_slice(&body).unwrap());
                    bodies.len() - 1
                };
                let (status, headers, text) = if index == 0 {
                    (
                        axum::http::StatusCode::PARTIAL_CONTENT,
                        sdk_headers(),
                        first,
                    )
                } else {
                    second
                };
                let mut response = (status, text).into_response();
                for (name, value) in headers {
                    response.headers_mut().insert(name, value.parse().unwrap());
                }
                response
            }
        }),
    )
}

const STEP_ERROR_A: &str =
    r#"[{"op":"StepError","id":"a","name":"a","error":{"name":"Error","message":"bad"}}]"#;

#[tokio::test]
async fn exhausted_step_error_is_replayed_to_sdk_then_run_completes() {
    // Go: handleStepError (final attempt) -> handleStepFailed saves
    // {"error":{...}} as the step output and enqueues an edge-error item at
    // attempt 0; the SDK is called again with the error in steps.
    let bodies = Default::default();
    let stub = error_replay_stub(
        Arc::clone(&bodies),
        STEP_ERROR_A,
        (
            axum::http::StatusCode::OK,
            sdk_headers(),
            r#"{"caught":true}"#,
        ),
    );
    let harness = Harness::start_with(stub, Some(0), 1000).await;
    harness.wait_status("completed").await;
    assert_eq!(harness.finish_status().await, "Completed");
    assert_eq!(harness.finish_output().await, json!({"caught":true}));
    {
        let bodies = bodies.lock().unwrap();
        assert_eq!(bodies.len(), 2, "no retry before the error replay");
        assert_eq!(
            bodies[1]["steps"]["a"],
            json!({"error":{"name":"Error","message":"bad"}})
        );
        assert_eq!(bodies[1]["ctx"]["attempt"], 0);
    }
    harness.shutdown().await;
}

#[tokio::test]
async fn function_error_after_step_error_replay_fails_the_run() {
    // User code rethrows the step error: a non-retriable function error ends
    // the run Failed through the ordinary SDK failure path.
    let bodies = Default::default();
    let stub = error_replay_stub(
        Arc::clone(&bodies),
        STEP_ERROR_A,
        (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            vec![
                ("x-inngest-sdk", "js:v3.0.0"),
                ("x-inngest-req-version", "1"),
                ("x-inngest-no-retry", "true"),
            ],
            r#"{"name":"Error","message":"bad"}"#,
        ),
    );
    let harness = Harness::start_with(stub, Some(0), 1000).await;
    harness.wait_status("failed").await;
    assert_eq!(harness.finish_status().await, "Failed");
    tokio::time::sleep(Duration::from_secs(1)).await;
    {
        let bodies = bodies.lock().unwrap();
        assert_eq!(bodies.len(), 2);
        assert!(bodies[1]["steps"]["a"]["error"].is_object());
    }
    harness.shutdown().await;
}

#[tokio::test]
async fn step_failed_opcode_is_replayed_to_sdk_then_run_completes() {
    // Go: OpcodeStepFailed -> handleStepFailed saves the error and enqueues an
    // edge-error item; it does not fail the run. noRetry is kept in the saved
    // error (Go UserError).
    let bodies = Default::default();
    let stub = error_replay_stub(
        Arc::clone(&bodies),
        r#"[{"op":"StepFailed","id":"a","name":"a","error":{"name":"Error","message":"bad","noRetry":true}}]"#,
        (
            axum::http::StatusCode::OK,
            sdk_headers(),
            r#"{"caught":true}"#,
        ),
    );
    let harness = Harness::start(stub).await;
    harness.wait_status("completed").await;
    assert_eq!(harness.finish_output().await, json!({"caught":true}));
    {
        let bodies = bodies.lock().unwrap();
        assert_eq!(bodies.len(), 2);
        assert_eq!(
            bodies[1]["steps"]["a"],
            json!({"error":{"name":"Error","message":"bad","noRetry":true}})
        );
    }
    harness.shutdown().await;
}

/// The opcode the TS SDK sends for `step.sleep("nap", "1s")`: the hashed step
/// id, the duration as the name and no opts.
const SLEEP_NAP: &str = r#"[{"id":"1bf3a0f1c5e2e7d4a9c85d1b6a3e9d2f7c4b8a0e","op":"Sleep","name":"1s","displayName":"nap","userland":{"id":"nap"}}]"#;

#[tokio::test]
async fn sleep_opcode_delays_the_next_sdk_call_until_the_wake_time() {
    // Go: handleGeneratorSleep enqueues the post-sleep edge at now+duration;
    // the SDK then sees the sleep step as completed (null data).
    let calls: Arc<std::sync::Mutex<Vec<(u128, serde_json::Value)>>> = Default::default();
    let record = calls.clone();
    let stub = Router::new().route(
        "/serve",
        post(move |body: axum::body::Bytes| {
            let record = record.clone();
            async move {
                use axum::response::IntoResponse;
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_millis();
                let index = {
                    let mut record = record.lock().unwrap();
                    record.push((now, serde_json::from_slice(&body).unwrap()));
                    record.len() - 1
                };
                let (status, text) = if index == 0 {
                    (axum::http::StatusCode::PARTIAL_CONTENT, SLEEP_NAP)
                } else {
                    (axum::http::StatusCode::OK, r#"{"woke":true}"#)
                };
                let mut response = (status, text).into_response();
                for (name, value) in sdk_headers() {
                    response.headers_mut().insert(name, value.parse().unwrap());
                }
                response
            }
        }),
    );
    let harness = Harness::start(stub).await;
    harness.wait_status("completed").await;
    assert_eq!(harness.finish_output().await, json!({"woke":true}));
    let calls = calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 2, "the sleep must not redeliver the run");
    assert!(
        calls[1].0 - calls[0].0 >= 1000,
        "second call after {}ms, before the 1s wake time",
        calls[1].0 - calls[0].0
    );
    let sleep_id = "1bf3a0f1c5e2e7d4a9c85d1b6a3e9d2f7c4b8a0e";
    assert_eq!(calls[1].1["steps"][sleep_id], serde_json::Value::Null);
    assert_eq!(calls[1].1["ctx"]["stack"]["stack"], json!([sleep_id]));
    harness.shutdown().await;
}

#[tokio::test]
async fn invalid_sleep_duration_is_a_retryable_request_failure() {
    // Go: SleepDuration errors fail the request, which the queue retries.
    let seen: Seen = Default::default();
    let stub = recording_stub(seen.clone(), |n| {
        if n == 0 {
            (
                axum::http::StatusCode::PARTIAL_CONTENT,
                sdk_headers(),
                r#"[{"op":"Sleep","id":"nap","name":"2 minutes"}]"#,
            )
        } else {
            (axum::http::StatusCode::OK, sdk_headers(), r#"{"ok":true}"#)
        }
    });
    let harness = Harness::start_with(stub, None, 1000).await;
    harness.wait_status("completed").await;
    let attempts: Vec<i64> = seen.lock().unwrap().iter().map(|c| c.1).collect();
    assert_eq!(attempts, [0, 1]);
    harness.shutdown().await;
}

#[tokio::test]
async fn a_sleep_past_one_year_fails_the_run_at_once() {
    // Go: ErrTimeoutTooLong is in HandleResponse's shouldFailEarly list.
    for body in [
        r#"[{"op":"Sleep","id":"nap","name":"367d"}]"#,
        r#"[{"op":"StepPlanned","id":"a","name":"a"},{"op":"Sleep","id":"nap","name":"367d"}]"#,
    ] {
        let seen: Seen = Default::default();
        let stub = recording_stub(seen.clone(), move |_| {
            // Parallel planning needs request version 2.
            let headers = vec![
                ("x-inngest-sdk", "js:v3.0.0"),
                ("x-inngest-req-version", "2"),
            ];
            (axum::http::StatusCode::PARTIAL_CONTENT, headers, body)
        });
        let harness = Harness::start_with(stub, None, 1000).await;
        harness.wait_status("failed").await;
        let output = harness.finish_output().await.to_string();
        assert!(
            output.contains("InngestErrTimeoutTooLong")
                && output.contains("sleeps may last at most one year."),
            "{output}"
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(seen.lock().unwrap().len(), 1);
        harness.shutdown().await;
    }
}

/// Records each SDK call's wall-clock ms and `ctx.attempt`, then answers with
/// `respond(call_index)`.
type Seen = Arc<std::sync::Mutex<Vec<(u128, i64)>>>;
fn recording_stub<R>(seen: Seen, respond: R) -> Router
where
    R: Fn(
            usize,
        ) -> (
            axum::http::StatusCode,
            Vec<(&'static str, &'static str)>,
            &'static str,
        ) + Clone
        + Send
        + Sync
        + 'static,
{
    use axum::response::IntoResponse;
    Router::new().route(
        "/serve",
        post(move |body: axum::body::Bytes| {
            let (seen, respond) = (seen.clone(), respond.clone());
            async move {
                let request: serde_json::Value = serde_json::from_slice(&body).unwrap();
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_millis();
                let index = {
                    let mut seen = seen.lock().unwrap();
                    seen.push((now, request["ctx"]["attempt"].as_i64().unwrap()));
                    seen.len() - 1
                };
                let (status, headers, body) = respond(index);
                let mut response = (status, body).into_response();
                for (name, value) in headers {
                    response.headers_mut().insert(name, value.parse().unwrap());
                }
                response
            }
        }),
    )
}

fn sdk_headers() -> Vec<(&'static str, &'static str)> {
    SDK_HEADERS.to_vec()
}

#[tokio::test]
async fn retryable_failure_is_requeued_with_next_attempt() {
    // Go: queue process requeues a retryable error with attempt+1.
    let seen: Seen = Default::default();
    let stub = recording_stub(seen.clone(), |n| {
        if n == 0 {
            (
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                sdk_headers(),
                r#"{"name":"Error","message":"boom"}"#,
            )
        } else {
            (axum::http::StatusCode::OK, sdk_headers(), r#"{"ok":true}"#)
        }
    });
    let harness = Harness::start_with(stub, None, 1000).await;
    harness.wait_status("completed").await;
    assert_eq!(harness.finish_output().await, json!({"ok":true}));
    tokio::time::sleep(Duration::from_secs(1)).await;
    let attempts: Vec<i64> = seen.lock().unwrap().iter().map(|c| c.1).collect();
    assert_eq!(attempts, [0, 1]);
    harness.shutdown().await;
}

#[tokio::test]
async fn retries_are_exhausted_then_run_fails() {
    // retries=1 means two attempts in total; then the run is Failed.
    let seen: Seen = Default::default();
    let stub = recording_stub(seen.clone(), |_| {
        (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            sdk_headers(),
            r#"{"name":"Error","message":"boom"}"#,
        )
    });
    let harness = Harness::start_with(stub, Some(1), 1000).await;
    let body = harness.wait_status("failed").await;
    assert_eq!(harness.finish_status().await, "Failed");
    // The last attempt's error; Go resp.Err is "invalid status code: 500".
    assert_eq!(
        body["error"],
        json!({"error":"invalid status code: 500","name":"Error","message":"boom"}),
        "{body}"
    );
    tokio::time::sleep(Duration::from_secs(1)).await;
    let attempts: Vec<i64> = seen.lock().unwrap().iter().map(|c| c.1).collect();
    assert_eq!(attempts, [0, 1]);
    harness.shutdown().await;
}

#[tokio::test]
async fn step_error_opcode_is_retried_with_next_attempt() {
    // Go: handleGeneratorStepError retries the step while attempts remain.
    let seen: Seen = Default::default();
    let stub = recording_stub(seen.clone(), |n| {
        if n == 0 {
            (
                axum::http::StatusCode::PARTIAL_CONTENT,
                sdk_headers(),
                r#"[{"op":"StepError","id":"a","name":"a","error":{"name":"Error","message":"bad"}}]"#,
            )
        } else {
            (axum::http::StatusCode::OK, sdk_headers(), r#"{"ok":true}"#)
        }
    });
    let harness = Harness::start_with(stub, None, 1000).await;
    harness.wait_status("completed").await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let attempts: Vec<i64> = seen.lock().unwrap().iter().map(|c| c.1).collect();
    assert_eq!(attempts, [0, 1]);
    harness.shutdown().await;
}

#[tokio::test]
async fn fixed_retry_interval_overrides_default_backoff() {
    let seen: Seen = Default::default();
    let stub = recording_stub(seen.clone(), |n| {
        if n == 0 {
            (
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                sdk_headers(),
                r#"{"name":"Error","message":"retry"}"#,
            )
        } else {
            (axum::http::StatusCode::OK, sdk_headers(), r#"{"ok":true}"#)
        }
    });
    let harness = Harness::start_with_retry_interval(stub, 1).await;
    harness.wait_status("completed").await;
    let calls = seen.lock().unwrap().clone();
    assert_eq!(calls.len(), 2);
    let delay = calls[1].0 - calls[0].0;
    assert!(
        (1_000..5_000).contains(&delay),
        "fixed one-second retry ran after {delay}ms instead of the default backoff"
    );
    harness.shutdown().await;
}

#[tokio::test]
async fn retry_after_header_delays_the_next_attempt() {
    // Retry-After takes precedence over the fixed retry interval.
    let seen: Seen = Default::default();
    let stub = recording_stub(seen.clone(), |n| {
        if n == 0 {
            let mut headers = sdk_headers();
            headers.push(("retry-after", "2"));
            (
                axum::http::StatusCode::SERVICE_UNAVAILABLE,
                headers,
                r#"{"name":"Error","message":"later"}"#,
            )
        } else {
            (axum::http::StatusCode::OK, sdk_headers(), r#"{"ok":true}"#)
        }
    });
    let harness = Harness::start_with_retry_interval(stub, 1).await;
    harness.wait_status("completed").await;
    let calls = seen.lock().unwrap().clone();
    assert_eq!(calls.len(), 2);
    // Retry-After counts from the whole second of the failure response, so the
    // retry is never earlier than that second plus the requested delay.
    let earliest = calls[0].0 / 1000 * 1000 + 2000;
    assert!(
        calls[1].0 >= earliest,
        "retried at {} before Retry-After {earliest}",
        calls[1].0
    );
    assert!(
        calls[1].0 - calls[0].0 < 5_000,
        "retry did not use the two-second Retry-After value: {}ms",
        calls[1].0 - calls[0].0
    );
    harness.shutdown().await;
}

/// The opcode the TS SDK sends for `step.waitForEvent("wait", {event: "svc/continue",
/// timeout, if})`: the event as the name, `{timeout, if}` as opts.
fn wait_opcode(timeout: &str) -> String {
    format!(
        r#"[{{"id":"wait","op":"WaitForEvent","name":"svc/continue","opts":{{"timeout":"{timeout}","if":"event.name == 'svc/event' && async.data.ok == true"}},"userland":{{"id":"wait"}}}}]"#
    )
}

/// First call: `opcode`; later calls: the function result `{"done":true}`.
fn wait_stub(
    bodies: Arc<std::sync::Mutex<Vec<(u128, serde_json::Value)>>>,
    opcode: String,
) -> Router {
    use axum::response::IntoResponse;
    Router::new().route(
        "/serve",
        post(move |body: axum::body::Bytes| {
            let (bodies, opcode) = (bodies.clone(), opcode.clone());
            async move {
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_millis();
                let index = {
                    let mut bodies = bodies.lock().unwrap();
                    bodies.push((now, serde_json::from_slice(&body).unwrap()));
                    bodies.len() - 1
                };
                let (status, text) = if index == 0 {
                    (axum::http::StatusCode::PARTIAL_CONTENT, opcode)
                } else {
                    (axum::http::StatusCode::OK, r#"{"done":true}"#.to_owned())
                };
                let mut response = (status, text).into_response();
                for (name, value) in sdk_headers() {
                    response.headers_mut().insert(name, value.parse().unwrap());
                }
                response
            }
        }),
    )
}

impl Harness {
    async fn pause_store(&self) -> PauseStore<redis::aio::MultiplexedConnection> {
        PauseStore::new_direct(
            self._store.connection().await,
            PauseKeys::new(format!("rust-direct:{}:state", self.direct_store_id)),
        )
    }

    async fn pauses_for_run(&self, run_id: &str) -> Vec<Pause> {
        let store = self.pause_store().await;
        let mut pauses = Vec::new();
        for id in store.ids_for_run(run_id).await.unwrap() {
            if let Some(pause) = store.by_id(&id).await.unwrap() {
                pauses.push(pause);
            }
        }
        pauses
    }

    async fn has_pause(&self) -> bool {
        !self.pauses_for_run(&self.run_id).await.is_empty()
    }

    /// Waits until the run's Valkey pause exists (the opcode was handled).
    async fn wait_pause(&self) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        while !self.has_pause().await {
            assert!(
                tokio::time::Instant::now() < deadline,
                "pause never created"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn pause(&self) -> Option<Pause> {
        self.pauses_for_run(&self.run_id).await.into_iter().next()
    }

    async fn send(&self, name: &str, data: serde_json::Value) {
        http_post(
            self.addr,
            "/e/event-key",
            json!({"name": name, "data": data}),
        )
        .await;
    }
}

#[tokio::test]
async fn matching_event_resumes_the_run_with_the_event_as_step_output() {
    // Go: HandlePauses -> Resume saves the event as the step output and enqueues
    // the next edge now; the pause timeout later finds the pause consumed.
    let calls: Arc<std::sync::Mutex<Vec<(u128, serde_json::Value)>>> = Default::default();
    let harness = Harness::start(wait_stub(calls.clone(), wait_opcode("3s"))).await;
    harness.wait_pause().await;
    let sent_at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis();
    harness
        .send("svc/continue", json!({"ok": true, "n": 5}))
        .await;
    harness.wait_status("completed").await;
    assert_eq!(harness.finish_output().await, json!({"done":true}));
    assert!(!harness.has_pause().await, "resumed pause must be removed");
    {
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        let wait = &calls[1].1["steps"]["wait"];
        assert_eq!(wait["name"], "svc/continue", "{wait}");
        assert_eq!(wait["data"], json!({"ok": true, "n": 5}), "{wait}");
        assert!(wait["id"].is_string() && wait["ts"].is_number(), "{wait}");
        assert_eq!(calls[1].1["ctx"]["stack"]["stack"], json!(["wait"]));
        assert!(
            calls[1].0 - sent_at < 2_500,
            "resumed {}ms after the event, not before the 3s timeout",
            calls[1].0 - sent_at
        );
    }
    // The timeout must be a no-op once the event resumed the run.
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert_eq!(calls.lock().unwrap().len(), 2);
    harness.shutdown().await;
}

#[tokio::test]
async fn the_stored_wait_expression_holds_the_trigger_values() {
    // Go: handleGeneratorWaitForEvent interpolates `event.*` before it writes
    // the pause.
    let calls: Arc<std::sync::Mutex<Vec<(u128, serde_json::Value)>>> = Default::default();
    let harness = Harness::start(wait_stub(calls.clone(), wait_opcode("10s"))).await;
    harness.wait_pause().await;
    let stored = harness.pause().await.unwrap();
    assert_eq!(stored.expression.as_deref(), Some("async.data.ok == true"));
    harness.shutdown().await;
}

#[tokio::test]
async fn an_invalid_wait_expression_fails_the_run() {
    // Go: expressions.Validate fails to compile -> InvalidExpression, and
    // HandleResponse finalizes the run without retrying.
    let calls: Arc<std::sync::Mutex<Vec<(u128, serde_json::Value)>>> = Default::default();
    let opcode = r#"[{"id":"wait","op":"WaitForEvent","name":"svc/continue","opts":{"timeout":"10s","if":"event.data.id =="}}]"#;
    let harness = Harness::start(wait_stub(calls.clone(), opcode.to_owned())).await;
    harness.wait_status("failed").await;
    assert_eq!(harness.finish_status().await, "Failed");
    let output = harness.finish_output().await.to_string();
    assert!(
        output.contains("InvalidExpression")
            && output.contains("Wait for event If expression failed to compile"),
        "{output}"
    );
    assert_eq!(harness.run_pauses(&harness.run_id).await, 0);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(calls.lock().unwrap().len(), 1);
    harness.shutdown().await;
}

#[tokio::test]
async fn timeout_resumes_the_run_with_null_step_output() {
    // Go: the KindPause timeout item resumes with null data.
    let calls: Arc<std::sync::Mutex<Vec<(u128, serde_json::Value)>>> = Default::default();
    let harness = Harness::start(wait_stub(calls.clone(), wait_opcode("2s"))).await;
    harness.wait_status("completed").await;
    assert!(
        !harness.has_pause().await,
        "timed-out pause must be removed"
    );
    {
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[1].1["steps"]["wait"], serde_json::Value::Null);
        assert!(
            calls[1].0 - calls[0].0 >= 2_000,
            "second call after {}ms, before the 2s timeout",
            calls[1].0 - calls[0].0
        );
    }
    harness.shutdown().await;
}

#[tokio::test]
async fn non_matching_events_do_not_resume_the_run() {
    let calls: Arc<std::sync::Mutex<Vec<(u128, serde_json::Value)>>> = Default::default();
    let harness = Harness::start(wait_stub(calls.clone(), wait_opcode("4s"))).await;
    harness.wait_pause().await;
    // Different event name, then the right name with the expression false or
    // not evaluable (missing field).
    harness.send("svc/other", json!({"ok": true})).await;
    harness.send("svc/continue", json!({"ok": false})).await;
    harness.send("svc/continue", json!({})).await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(calls.lock().unwrap().len(), 1, "run resumed early");
    assert!(
        harness.has_pause().await,
        "pending pause should remain present"
    );
    // It then resumes at the timeout with null.
    harness.wait_status("completed").await;
    assert_eq!(
        calls.lock().unwrap()[1].1["steps"]["wait"],
        serde_json::Value::Null
    );
    assert!(
        !harness.has_pause().await,
        "timed-out pause must be removed"
    );
    harness.shutdown().await;
}

#[tokio::test]
async fn event_after_the_timeout_does_not_resume_again() {
    let calls: Arc<std::sync::Mutex<Vec<(u128, serde_json::Value)>>> = Default::default();
    let harness = Harness::start(wait_stub(calls.clone(), wait_opcode("1s"))).await;
    harness.wait_status("completed").await;
    harness.send("svc/continue", json!({"ok": true})).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        calls.lock().unwrap().len(),
        2,
        "late event resumed the run again"
    );
    assert!(
        !harness.has_pause().await,
        "timed-out pause must be removed"
    );
    assert_eq!(harness.finish_output().await, json!({"done":true}));
    harness.shutdown().await;
}

// Parallel steps (`Promise.all`). Go: HandleGeneratorResponse saves the pending
// step IDs and enqueues one item per planned step; the SDK is asked for each by
// `stepId`, and discovery runs once, when nothing is pending.

/// (`stepId` query value, request body) of every SDK call. "step" is discovery.
type Calls = Arc<std::sync::Mutex<Vec<(String, serde_json::Value)>>>;
/// Status, `x-inngest-no-retry`, body.
type StubReply = (u16, bool, String);

/// The first discovery returns `plan`; later ones finish the run. A planned
/// step call is answered by `step(step_id, n)`, `n` counting planned calls.
fn parallel_stub<F>(calls: Calls, plan: &'static str, step: F) -> Router
where
    F: Fn(&str, usize) -> StubReply + Clone + Send + Sync + 'static,
{
    use axum::response::IntoResponse;
    Router::new().route(
        "/serve",
        post(
            move |axum::extract::RawQuery(query): axum::extract::RawQuery,
                  body: axum::body::Bytes| {
                let (calls, step) = (calls.clone(), step.clone());
                async move {
                    let step_id = query
                        .unwrap_or_default()
                        .split('&')
                        .find_map(|pair| pair.strip_prefix("stepId=").map(str::to_owned))
                        .unwrap();
                    let (discoveries, planned) = {
                        let mut calls = calls.lock().unwrap();
                        let discoveries = calls.iter().filter(|c| c.0 == "step").count();
                        let planned = calls.len() - discoveries;
                        calls.push((step_id.clone(), serde_json::from_slice(&body).unwrap()));
                        (discoveries, planned)
                    };
                    let (status, no_retry, text) = if step_id != "step" {
                        step(&step_id, planned)
                    } else if discoveries == 0 {
                        (206, false, plan.to_owned())
                    } else {
                        (200, false, r#"{"done":true}"#.to_owned())
                    };
                    let status = axum::http::StatusCode::from_u16(status).unwrap();
                    let mut response = (status, text).into_response();
                    let headers = response.headers_mut();
                    headers.insert("x-inngest-sdk", "js:v3.0.0".parse().unwrap());
                    headers.insert("x-inngest-req-version", "2".parse().unwrap());
                    if no_retry {
                        headers.insert("x-inngest-no-retry", "true".parse().unwrap());
                    }
                    response
                }
            },
        ),
    )
}

fn step_ran(id: &str) -> StubReply {
    (
        206,
        false,
        format!(r#"[{{"op":"StepRun","id":"{id}","name":"{id}","data":"{id}-out"}}]"#),
    )
}

fn request_failed(no_retry: bool) -> StubReply {
    (500, no_retry, r#"{"error":"boom"}"#.to_owned())
}

const PLAN_AB: &str =
    r#"[{"op":"StepPlanned","id":"a","name":"a"},{"op":"StepPlanned","id":"b","name":"b"}]"#;

fn step_ids(calls: &[(String, serde_json::Value)]) -> Vec<&str> {
    calls.iter().map(|c| c.0.as_str()).collect()
}

/// The run is done and no further SDK call (a second discovery) follows.
async fn assert_completed_once(harness: &Harness, calls: &Calls, expected: usize) {
    harness.wait_status("completed").await;
    assert_eq!(harness.finish_output().await, json!({"done":true}));
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), expected, "{:?}", step_ids(&calls));
}

async fn graphql_data(addr: std::net::SocketAddr, query: String) -> serde_json::Value {
    let response = http_post(addr, "/v0/gql", json!({"query":query})).await;
    let body = response
        .split_once("\r\n\r\n")
        .map(|(_, body)| body)
        .expect("GraphQL response has HTTP headers");
    let body: serde_json::Value = serde_json::from_str(body).expect("GraphQL response is JSON");
    assert!(body.get("errors").is_none(), "{body}");
    body["data"].clone()
}

async fn assert_finish_timeout_cancelled_run(harness: &Harness, run_id: &str) {
    harness.assert_cancelled_once(run_id).await;
    let run_id_bytes = ulid::Ulid::from_string(run_id).unwrap().to_bytes();
    let finishes: Vec<String> =
        sqlx::query_scalar("SELECT status FROM function_finishes WHERE run_id = ? ORDER BY rowid")
            .bind(run_id_bytes.as_slice())
            .fetch_all(&harness.pool)
            .await
            .unwrap();
    assert_eq!(
        finishes,
        ["Cancelled"],
        "run {run_id} finalized more than once"
    );

    let data = graphql_data(
        harness.addr,
        format!("{{ runTrace(runID: \"{run_id}\") {{ runID name status }} }}"),
    )
    .await;
    let trace = &data["runTrace"];
    assert_eq!(trace["runID"], run_id);
    assert_eq!(trace["name"], "executor.run");
    assert_eq!(trace["status"], "CANCELLED");
}

async fn assert_step_trace_outputs(harness: &Harness, expected: &[(&str, &str)]) {
    let data = graphql_data(
        harness.addr,
        format!(
            "{{ runTrace(runID: \"{}\") {{ spanID status outputID childrenSpans {{ name status stepOp stepID parentSpanID outputID childrenSpans {{ name status stepOp stepID parentSpanID outputID }} }} }} }}",
            harness.run_id
        ),
    )
    .await;
    let trace = &data["runTrace"];
    assert_eq!(trace["status"], "COMPLETED");
    let children = trace["childrenSpans"]
        .as_array()
        .expect("run trace contains child spans");
    let finalization = children
        .iter()
        .find(|child| child["name"] == "Finalization")
        .unwrap_or_else(|| panic!("run trace has no finalization span: {children:?}"));
    assert_eq!(finalization["status"], "COMPLETED");
    assert_eq!(
        children
            .iter()
            .filter(|child| child["name"] == "Finalization")
            .count(),
        1,
        "{children:?}"
    );
    let step_children = children
        .iter()
        .filter(|child| child["stepID"].is_string())
        .count();
    assert_eq!(step_children, expected.len(), "{children:?}");
    let output_id = trace["outputID"]
        .as_str()
        .expect("completed run trace has a terminal output ID");
    let output = graphql_data(
        harness.addr,
        format!("{{ runTraceSpanOutputByID(outputID: \"{output_id}\") {{ data }} }}"),
    )
    .await;
    let encoded = output["runTraceSpanOutputByID"]["data"]
        .as_str()
        .expect("terminal output data is the stored JSON string");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(encoded).unwrap(),
        json!({"done":true})
    );
    let attempts = finalization["childrenSpans"]
        .as_array()
        .expect("finalization trace contains execution attempts");
    let successful_attempt = attempts
        .iter()
        .find(|attempt| attempt["status"] == "COMPLETED")
        .unwrap_or_else(|| panic!("finalization trace has no completed attempt: {attempts:?}"));
    let attempt_output_id = successful_attempt["outputID"].as_str().unwrap_or_else(|| {
        panic!("completed function attempt has no output ID: {successful_attempt:?}")
    });
    let attempt_output = graphql_data(
        harness.addr,
        format!("{{ runTraceSpanOutputByID(outputID: \"{attempt_output_id}\") {{ data }} }}"),
    )
    .await;
    let attempt_encoded = attempt_output["runTraceSpanOutputByID"]["data"]
        .as_str()
        .unwrap_or_else(|| {
            panic!("completed function attempt has no output data: {attempt_output:?}")
        });
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(attempt_encoded).unwrap(),
        json!({"done":true})
    );
    for (step_id, step_output) in expected {
        let child = children
            .iter()
            .find(|child| child["stepID"] == *step_id)
            .unwrap_or_else(|| panic!("run trace has no child for {step_id}: {children:?}"));
        assert_eq!(child["status"], "COMPLETED");
        assert_eq!(child["stepOp"], "RUN");
        assert_eq!(child["parentSpanID"], trace["spanID"]);
        let output_id = child["outputID"]
            .as_str()
            .expect("completed planned step has an output ID");
        let output = graphql_data(
            harness.addr,
            format!("{{ runTraceSpanOutputByID(outputID: \"{output_id}\") {{ data }} }}"),
        )
        .await;
        let encoded = output["runTraceSpanOutputByID"]["data"]
            .as_str()
            .expect("step output data is the stored JSON string");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(encoded).unwrap(),
            json!(step_output)
        );
    }
}

const PLAN_A: &str = r#"[{"op":"StepPlanned","id":"a","name":"a"}]"#;
const PLAN_DUPLICATE_NAME: &str =
    r#"[{"op":"StepPlanned","id":"a","name":"same"},{"op":"StepPlanned","id":"b","name":"same"}]"#;

#[tokio::test]
async fn parallel_steps_completing_out_of_order_discover_once() {
    let calls: Calls = Default::default();
    // The first planned call fails retryably, so the other step finishes first
    // and only the failed item is run again.
    let stub = parallel_stub(calls.clone(), PLAN_AB, |id, n| {
        if n == 0 {
            request_failed(false)
        } else {
            step_ran(id)
        }
    });
    let harness = Harness::start_with(stub, None, 10).await;
    assert_completed_once(&harness, &calls, 5).await;
    {
        let calls = calls.lock().unwrap();
        let ids = step_ids(&calls);
        let (first, second) = (ids[1], ids[2]);
        assert_ne!(first, second);
        assert_eq!(ids, ["step", first, second, first, "step"]);
        assert_eq!(calls[1].1["ctx"]["disable_immediate_execution"], true);
        assert_eq!(calls[1].1["ctx"]["attempt"], 0);
        assert_eq!(calls[2].1["ctx"]["attempt"], 0);
        assert_eq!(calls[3].1["ctx"]["attempt"], 1);
        assert_eq!(
            calls[3].1["steps"][second],
            json!({"data": format!("{second}-out")})
        );
        let last = &calls[4].1;
        assert_eq!(last["ctx"]["disable_immediate_execution"], false);
        assert_eq!(last["steps"]["a"], json!({"data":"a-out"}));
        assert_eq!(last["steps"]["b"], json!({"data":"b-out"}));
        assert_eq!(last["ctx"]["stack"]["stack"], json!([second, first]));
    }
    assert_step_trace_outputs(&harness, &[("a", "a-out"), ("b", "b-out")]).await;
    harness.shutdown().await;
}

#[tokio::test]
async fn single_step_planned_response_is_persisted_and_readable_from_graphql() {
    let calls: Calls = Default::default();
    let stub = parallel_stub(calls.clone(), PLAN_A, |id, _| step_ran(id));
    let harness = Harness::start(stub).await;
    assert_completed_once(&harness, &calls, 3).await;
    assert_step_trace_outputs(&harness, &[("a", "a-out")]).await;
    harness.shutdown().await;
}

#[tokio::test]
async fn same_named_step_plans_keep_independent_trace_outputs() {
    let calls: Calls = Default::default();
    let stub = parallel_stub(calls.clone(), PLAN_DUPLICATE_NAME, |id, _| step_ran(id));
    let harness = Harness::start_with(stub, None, 10).await;
    assert_completed_once(&harness, &calls, 4).await;
    assert_step_trace_outputs(&harness, &[("a", "a-out"), ("b", "b-out")]).await;
    harness.shutdown().await;
}

#[tokio::test]
async fn erroring_parallel_step_waits_for_its_siblings_before_discovery() {
    let calls: Calls = Default::default();
    // Go handleStepError: the saved error has the same pending-steps gate.
    let stub = parallel_stub(calls.clone(), PLAN_AB, |id, n| {
        if n == 0 {
            (
                206,
                true,
                format!(
                    r#"[{{"op":"StepError","id":"{id}","name":"{id}","error":{{"name":"Error","message":"bad"}}}}]"#
                ),
            )
        } else {
            step_ran(id)
        }
    });
    let harness = Harness::start(stub).await;
    assert_completed_once(&harness, &calls, 4).await;
    {
        let calls = calls.lock().unwrap();
        let ids = step_ids(&calls);
        assert_eq!((ids[0], ids[3]), ("step", "step"));
        assert_eq!(calls[3].1["steps"][ids[1]]["error"]["message"], "bad");
        assert_eq!(
            calls[3].1["steps"][ids[2]],
            json!({"data": format!("{}-out", ids[2])})
        );
    }
    harness.shutdown().await;
}

const PLAN_STEP_AND_SLEEP: &str = r#"[{"op":"StepPlanned","id":"a","name":"a"},{"op":"Sleep","id":"nap","name":"2s","opts":{"duration":"2s"}}]"#;

#[tokio::test]
async fn parallel_sleep_finishing_last_triggers_the_discovery() {
    let calls: Calls = Default::default();
    let stub = parallel_stub(calls.clone(), PLAN_STEP_AND_SLEEP, |id, _| step_ran(id));
    let started = std::time::Instant::now();
    let harness = Harness::start(stub).await;
    assert_completed_once(&harness, &calls, 3).await;
    assert!(started.elapsed() >= Duration::from_secs(2));
    {
        let calls = calls.lock().unwrap();
        assert_eq!(step_ids(&calls), ["step", "a", "step"]);
        assert_eq!(calls[2].1["steps"]["a"], json!({"data":"a-out"}));
        assert_eq!(calls[2].1["steps"]["nap"], serde_json::Value::Null);
        assert_eq!(calls[2].1["ctx"]["stack"]["stack"], json!(["a", "nap"]));
    }
    harness.shutdown().await;
}

#[tokio::test]
async fn parallel_sleep_waking_first_does_not_trigger_discovery() {
    let calls: Calls = Default::default();
    // The step's retry (15s default backoff / 4) lands after the 2s sleep.
    let stub = parallel_stub(calls.clone(), PLAN_STEP_AND_SLEEP, |id, n| {
        if n == 0 {
            request_failed(false)
        } else {
            step_ran(id)
        }
    });
    let harness = Harness::start_with(stub, None, 4).await;
    assert_completed_once(&harness, &calls, 4).await;
    {
        let calls = calls.lock().unwrap();
        assert_eq!(step_ids(&calls), ["step", "a", "a", "step"]);
        assert_eq!(calls[2].1["steps"]["nap"], serde_json::Value::Null);
        assert_eq!(calls[3].1["ctx"]["stack"]["stack"], json!(["nap", "a"]));
    }
    harness.shutdown().await;
}

fn plan_step_and_wait(timeout: &str) -> &'static str {
    format!(
        r#"[{{"op":"StepPlanned","id":"a","name":"a"}},{{"id":"wait","op":"WaitForEvent","name":"svc/continue","opts":{{"timeout":"{timeout}"}}}}]"#
    )
    .leak()
}

#[tokio::test]
async fn parallel_wait_matched_while_a_step_is_outstanding_discovers_once() {
    let calls: Calls = Default::default();
    // Step "a" fails once, so the event arrives while it is still pending.
    let stub = parallel_stub(calls.clone(), plan_step_and_wait("30s"), |id, n| {
        if n == 0 {
            request_failed(false)
        } else {
            step_ran(id)
        }
    });
    let harness = Harness::start_with(stub, None, 5).await;
    harness.wait_pause().await;
    harness.send("svc/continue", json!({"n": 5})).await;
    assert_completed_once(&harness, &calls, 4).await;
    assert!(!harness.has_pause().await, "resumed pause must be removed");
    {
        let calls = calls.lock().unwrap();
        assert_eq!(step_ids(&calls), ["step", "a", "a", "step"]);
        assert_eq!(calls[3].1["steps"]["wait"]["data"], json!({"n": 5}));
        assert_eq!(calls[3].1["steps"]["a"], json!({"data":"a-out"}));
    }
    harness.shutdown().await;
}

#[tokio::test]
async fn parallel_wait_matched_last_wakes_the_discovery() {
    let calls: Calls = Default::default();
    let stub = parallel_stub(calls.clone(), plan_step_and_wait("30s"), |id, _| {
        step_ran(id)
    });
    let harness = Harness::start(stub).await;
    harness.wait_pause().await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(calls.lock().unwrap().len(), 2, "discovery before the event");
    harness.send("svc/continue", json!({"n": 7})).await;
    assert_completed_once(&harness, &calls, 3).await;
    {
        let calls = calls.lock().unwrap();
        assert_eq!(step_ids(&calls), ["step", "a", "step"]);
        assert_eq!(calls[2].1["steps"]["wait"]["data"], json!({"n": 7}));
        assert_eq!(calls[2].1["ctx"]["disable_immediate_execution"], false);
    }
    harness.shutdown().await;
}

#[tokio::test]
async fn parallel_wait_timeout_resumes_with_null() {
    let calls: Calls = Default::default();
    let stub = parallel_stub(calls.clone(), plan_step_and_wait("2s"), |id, _| {
        step_ran(id)
    });
    let harness = Harness::start(stub).await;
    assert_completed_once(&harness, &calls, 3).await;
    assert!(
        !harness.has_pause().await,
        "timed-out pause must be removed"
    );
    assert_eq!(
        calls.lock().unwrap()[2].1["steps"]["wait"],
        serde_json::Value::Null
    );
    harness.shutdown().await;
}

/// Peak number of SDK calls in flight at once.
#[derive(Default)]
struct Overlap {
    in_flight: AtomicUsize,
    peak: AtomicUsize,
    first_entry: std::sync::Mutex<Option<tokio::time::Instant>>,
    first_arrived: tokio::sync::Notify,
    both_entered: tokio::sync::Notify,
    run_ids: std::sync::Mutex<std::collections::HashSet<String>>,
    timed_out: std::sync::atomic::AtomicBool,
}

/// Each call waits until two distinct runs are in flight, then answers with
/// `reply(step_id, discoveries_before)`. The overlap budget starts at the
/// first SDK handler entry and is shared by the test and both handlers.
fn overlap_stub<F>(calls: Calls, overlap: Arc<Overlap>, hold: Duration, reply: F) -> Router
where
    F: Fn(&str, usize) -> StubReply + Clone + Send + Sync + 'static,
{
    use axum::response::IntoResponse;
    Router::new().route(
        "/serve",
        post(
            move |axum::extract::RawQuery(query): axum::extract::RawQuery,
                  body: axum::body::Bytes| {
                let (calls, overlap, reply) = (calls.clone(), overlap.clone(), reply.clone());
                async move {
                    let entered_at = tokio::time::Instant::now();
                    let window_end = {
                        let mut first_entry = overlap.first_entry.lock().unwrap();
                        match *first_entry {
                            Some(first_entry) => first_entry + hold,
                            None => {
                                *first_entry = Some(entered_at);
                                overlap.first_arrived.notify_one();
                                entered_at + hold
                            }
                        }
                    };
                    let now = overlap.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                    overlap.peak.fetch_max(now, Ordering::SeqCst);

                    // Enable before adding the run ID so the second handler
                    // cannot notify between the count check and this wait.
                    let both_entered = overlap.both_entered.notified();
                    tokio::pin!(both_entered);
                    both_entered.as_mut().enable();
                    let step_id = query
                        .unwrap_or_default()
                        .split('&')
                        .find_map(|pair| pair.strip_prefix("stepId=").map(str::to_owned))
                        .unwrap();
                    let request: serde_json::Value = serde_json::from_slice(&body).unwrap();
                    let run_id = request["ctx"]["run_id"]
                        .as_str()
                        .expect("SDK request has a run ID")
                        .to_owned();
                    let discoveries = {
                        let mut calls = calls.lock().unwrap();
                        let discoveries = calls.iter().filter(|c| c.0 == "step").count();
                        calls.push((step_id.clone(), request));
                        discoveries
                    };
                    let distinct_runs = {
                        let mut run_ids = overlap.run_ids.lock().unwrap();
                        run_ids.insert(run_id);
                        run_ids.len()
                    };
                    if distinct_runs >= 2 {
                        overlap.both_entered.notify_waiters();
                    } else if tokio::time::timeout_at(window_end, both_entered)
                        .await
                        .is_err()
                    {
                        overlap.timed_out.store(true, Ordering::SeqCst);
                    }

                    overlap.in_flight.fetch_sub(1, Ordering::SeqCst);
                    let (status, _, text) = reply(&step_id, discoveries);
                    let status = axum::http::StatusCode::from_u16(status).unwrap();
                    let mut response = (status, text).into_response();
                    let headers = response.headers_mut();
                    headers.insert("x-inngest-sdk", "js:v3.0.0".parse().unwrap());
                    headers.insert("x-inngest-req-version", "2".parse().unwrap());
                    response
                }
            },
        ),
    )
}

async fn wait_for_first_sdk_entry(overlap: &Overlap) -> tokio::time::Instant {
    let first_arrived = overlap.first_arrived.notified();
    tokio::pin!(first_arrived);
    first_arrived.as_mut().enable();
    tokio::time::timeout(Duration::from_secs(5), first_arrived)
        .await
        .expect("first SDK handler did not enter within 5s");
    overlap
        .first_entry
        .lock()
        .unwrap()
        .expect("the first SDK handler must record its entry time")
}

async fn wait_for_two_distinct_sdk_runs(overlap: &Overlap, deadline: tokio::time::Instant) {
    loop {
        let both_entered = overlap.both_entered.notified();
        tokio::pin!(both_entered);
        both_entered.as_mut().enable();
        if overlap.run_ids.lock().unwrap().len() >= 2 {
            return;
        }
        tokio::time::timeout_at(deadline, both_entered)
            .await
            .expect("two distinct SDK runs did not enter in the original 5s window");
    }
}

async fn assert_two_sdk_runs_overlapped(harness: &Harness, calls: &Calls, overlap: &Overlap) {
    let runs = tokio::time::timeout(Duration::from_secs(5), scheduled_runs(harness))
        .await
        .expect("two runs were not scheduled within 5s");
    assert_eq!(runs.len(), 2, "exactly two runs should be scheduled");
    let scheduled: std::collections::HashSet<_> = runs.iter().cloned().collect();
    let observed = overlap.run_ids.lock().unwrap().clone();
    assert_eq!(
        observed.len(),
        2,
        "SDK entries must belong to distinct runs"
    );
    assert_eq!(
        observed, scheduled,
        "both scheduled runs must reach the SDK"
    );

    let completion_deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    for run in &runs {
        tokio::time::timeout_at(
            completion_deadline,
            harness.wait_run_status(run, "completed"),
        )
        .await
        .unwrap_or_else(|_| panic!("run {run} did not complete within 20s"));
    }
    assert!(
        !overlap.timed_out.load(Ordering::SeqCst),
        "two distinct SDK handlers did not rendezvous within 5s; run IDs: {observed:?}, peak in flight: {}",
        overlap.peak.load(Ordering::SeqCst),
    );
    assert_eq!(overlap.peak.load(Ordering::SeqCst), 2);
    assert_eq!(calls.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn sdk_calls_of_different_runs_run_concurrently() {
    // A single accepted event schedules both registrations in one intake
    // transaction, with no function concurrency options. The harness clamps
    // four configured workers to the scanner's five-worker minimum.
    let calls: Calls = Default::default();
    let overlap = Arc::new(Overlap::default());
    let stub = overlap_stub(
        calls.clone(),
        overlap.clone(),
        Duration::from_secs(5),
        |_, _| (200, false, r#"{"done":true}"#.to_owned()),
    );
    let harness = tokio::time::timeout(
        Duration::from_secs(20),
        Harness::start_app(stub, None, 1, 4, |sdk_addr| {
            vec![json!({"id":"svc-function-second", "name":"Svc Function Second", "triggers":[{"event":"svc/event"}],
                "steps":{"step":{"id":"step", "name":"step", "runtime":{"url":format!("http://{sdk_addr}/serve")}}}})]
        }),
    )
    .await
    .expect("common-scan harness setup did not finish within 20s");
    let entered_at = wait_for_first_sdk_entry(&overlap).await;
    wait_for_two_distinct_sdk_runs(&overlap, entered_at + Duration::from_secs(5)).await;
    assert_two_sdk_runs_overlapped(&harness, &calls, &overlap).await;
    harness.shutdown().await;
}

#[tokio::test]
async fn sdk_calls_of_staggered_runs_overlap_with_minimum_scanner_capacity() {
    // The scanner requires five free permits before each scan. A first claim
    // from a five-worker pool leaves four, so use six workers to let a later
    // event be found by the next scan while the first SDK call is still open.
    let calls: Calls = Default::default();
    let overlap = Arc::new(Overlap::default());
    let overlap_budget = Duration::from_secs(5);
    let stub = overlap_stub(calls.clone(), overlap.clone(), overlap_budget, |_, _| {
        (200, false, r#"{"done":true}"#.to_owned())
    });
    let harness = tokio::time::timeout(
        Duration::from_secs(20),
        Harness::start_full(stub, None, 1, 6),
    )
    .await
    .expect("staggered harness setup did not finish within 20s");
    let entered_at = wait_for_first_sdk_entry(&overlap).await;
    let window_end = entered_at + overlap_budget;
    tokio::time::timeout_at(
        window_end,
        harness.send("svc/event", json!({"second": true})),
    )
    .await
    .expect("second event send exceeded the original 5s overlap window");
    wait_for_two_distinct_sdk_runs(&overlap, window_end).await;
    assert_two_sdk_runs_overlapped(&harness, &calls, &overlap).await;
    harness.shutdown().await;
}

/// Planned (non-discovery) calls wait at a barrier until `need` of them are
/// in flight, then answer with `reply(step_id, discoveries_before)`. A call
/// that is still alone after `hold` gives up and records the timeout, so a
/// serialized worker fails the test instead of hanging it. Steps named in
/// `late` then wait `late_by` more before answering.
struct Barrier {
    need: usize,
    late: &'static [&'static str],
    late_by: Duration,
    arrived: AtomicUsize,
    in_flight: AtomicUsize,
    peak: AtomicUsize,
    timed_out: std::sync::atomic::AtomicBool,
}

impl Barrier {
    fn new(need: usize) -> Arc<Self> {
        Self::with_late(need, &[], Duration::ZERO)
    }

    fn with_late(need: usize, late: &'static [&'static str], late_by: Duration) -> Arc<Self> {
        Arc::new(Self {
            need,
            late,
            late_by,
            arrived: AtomicUsize::new(0),
            in_flight: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            timed_out: Default::default(),
        })
    }
}

fn barrier_stub<F>(calls: Calls, barrier: Arc<Barrier>, hold: Duration, reply: F) -> Router
where
    F: Fn(&str, usize) -> StubReply + Clone + Send + Sync + 'static,
{
    use axum::response::IntoResponse;
    Router::new().route(
        "/serve",
        post(
            move |axum::extract::RawQuery(query): axum::extract::RawQuery,
                  body: axum::body::Bytes| {
                let (calls, barrier, reply) = (calls.clone(), barrier.clone(), reply.clone());
                async move {
                    let step_id = query
                        .unwrap_or_default()
                        .split('&')
                        .find_map(|pair| pair.strip_prefix("stepId=").map(str::to_owned))
                        .unwrap();
                    let discoveries = {
                        let mut calls = calls.lock().unwrap();
                        let discoveries = calls.iter().filter(|c| c.0 == "step").count();
                        calls.push((step_id.clone(), serde_json::from_slice(&body).unwrap()));
                        discoveries
                    };
                    if step_id != "step" {
                        let now = barrier.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                        barrier.peak.fetch_max(now, Ordering::SeqCst);
                        barrier.arrived.fetch_add(1, Ordering::SeqCst);
                        let end = tokio::time::Instant::now() + hold;
                        while barrier.arrived.load(Ordering::SeqCst) < barrier.need {
                            if tokio::time::Instant::now() >= end {
                                barrier.timed_out.store(true, Ordering::SeqCst);
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                        if barrier.late.contains(&step_id.as_str()) {
                            tokio::time::sleep(barrier.late_by).await;
                        }
                        barrier.in_flight.fetch_sub(1, Ordering::SeqCst);
                    }
                    let (status, no_retry, text) = reply(&step_id, discoveries);
                    let status = axum::http::StatusCode::from_u16(status).unwrap();
                    let mut response = (status, text).into_response();
                    let headers = response.headers_mut();
                    headers.insert("x-inngest-sdk", "js:v3.0.0".parse().unwrap());
                    headers.insert("x-inngest-req-version", "2".parse().unwrap());
                    if no_retry {
                        headers.insert("x-inngest-no-retry", "true".parse().unwrap());
                    }
                    response
                }
            },
        ),
    )
}

const PLAN_ABC: &str = r#"[{"op":"StepPlanned","id":"a","name":"a"},{"op":"StepPlanned","id":"b","name":"b"},{"op":"StepPlanned","id":"c","name":"c"}]"#;

#[tokio::test]
async fn planned_steps_of_one_run_execute_concurrently() {
    // Go: each queue item is leased on its own, so the three items of one
    // Promise.all call their SDK at the same time. Every planned call waits
    // until all three have arrived; one worker at a time could never meet.
    let calls: Calls = Default::default();
    let barrier = Barrier::new(3);
    let stub = barrier_stub(
        calls.clone(),
        barrier.clone(),
        Duration::from_secs(10),
        |id, discoveries| match (id, discoveries) {
            ("step", 0) => (206, false, PLAN_ABC.to_owned()),
            ("step", _) => (200, false, r#"{"done":true}"#.to_owned()),
            (id, _) => step_ran(id),
        },
    );
    let harness = Harness::start_full(stub, None, 1, 4).await;
    assert_completed_once(&harness, &calls, 5).await;
    assert!(
        !barrier.timed_out.load(Ordering::SeqCst),
        "a planned step ran alone"
    );
    assert_eq!(barrier.peak.load(Ordering::SeqCst), 3);
    {
        let calls = calls.lock().unwrap();
        let mut planned = step_ids(&calls)[1..4].to_vec();
        planned.sort_unstable();
        assert_eq!(planned, ["a", "b", "c"]);
        let last = &calls[4].1;
        for id in ["a", "b", "c"] {
            assert_eq!(last["steps"][id], json!({"data": format!("{id}-out")}));
        }
    }
    harness.shutdown().await;
}

#[tokio::test]
async fn simultaneous_completion_of_the_last_two_steps_discovers_once() {
    // Go SaveStep computes hasPendingSteps atomically with the save, so when
    // both remaining steps finish at the same instant exactly one of them
    // enqueues the discovery. Both calls are released together.
    let calls: Calls = Default::default();
    let barrier = Barrier::new(2);
    let stub = barrier_stub(
        calls.clone(),
        barrier.clone(),
        Duration::from_secs(10),
        |id, discoveries| match (id, discoveries) {
            ("step", 0) => (206, false, PLAN_AB.to_owned()),
            ("step", _) => (200, false, r#"{"done":true}"#.to_owned()),
            (id, _) => step_ran(id),
        },
    );
    let harness = Harness::start_full(stub, None, 1, 4).await;
    assert_completed_once(&harness, &calls, 4).await;
    assert!(!barrier.timed_out.load(Ordering::SeqCst));
    {
        let calls = calls.lock().unwrap();
        assert_eq!(
            step_ids(&calls).iter().filter(|id| **id == "step").count(),
            2
        );
        let last = &calls[3].1;
        assert_eq!(last["steps"]["a"], json!({"data":"a-out"}));
        assert_eq!(last["steps"]["b"], json!({"data":"b-out"}));
        assert_eq!(last["ctx"]["stack"]["stack"].as_array().unwrap().len(), 2);
    }
    let mut connection = harness.valkey().await;
    let items: usize = redis::cmd("HLEN")
        .arg("{queue}:queue:item")
        .query_async(&mut connection)
        .await
        .unwrap();
    assert_eq!(items, 0);
    harness.shutdown().await;
}

#[tokio::test]
async fn failing_sibling_fails_the_run_once_and_late_siblings_do_nothing() {
    // Go: a non-retriable failure of one step finalizes the run while its
    // siblings are still executing; their late responses find the run ended
    // and change nothing (finalization is idempotent).
    let calls: Calls = Default::default();
    // "b" and "c" answer two seconds after "a" has failed the run.
    let barrier = Barrier::with_late(3, &["b", "c"], Duration::from_secs(2));
    let stub = barrier_stub(
        calls.clone(),
        barrier.clone(),
        Duration::from_secs(10),
        |id, discoveries| match (id, discoveries) {
            ("step", 0) => (206, false, PLAN_ABC.to_owned()),
            ("step", _) => (200, false, r#"{"done":true}"#.to_owned()),
            ("a", _) => request_failed(true),
            (id, _) => step_ran(id),
        },
    );
    let harness = Harness::start_full(stub, None, 1, 4).await;
    harness.wait_status("failed").await;
    assert!(!barrier.timed_out.load(Ordering::SeqCst));
    // The siblings' responses arrive after the failure; give them time to
    // be handled before checking that nothing changed.
    tokio::time::sleep(Duration::from_millis(4000)).await;
    assert_eq!(harness.finish_status().await, "Failed");
    let finishes: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM function_finishes")
        .fetch_one(&harness.pool)
        .await
        .unwrap();
    assert_eq!(finishes, 1);
    {
        let calls = calls.lock().unwrap();
        // The discovery and the three steps; no discovery after the failure.
        assert_eq!(calls.len(), 4, "{:?}", step_ids(&calls));
    }
    let mut connection = harness.valkey().await;
    let items: usize = redis::cmd("HLEN")
        .arg("{queue}:queue:item")
        .query_async(&mut connection)
        .await
        .unwrap();
    assert_eq!(items, 0);
    // The service keeps executing other runs.
    harness.send("svc/event", json!({"second": true})).await;
    let second: String =
        sqlx::query_scalar("SELECT payload FROM native_outbox ORDER BY rowid DESC LIMIT 1")
            .fetch_one(&harness.pool)
            .await
            .unwrap();
    let second = ScheduleSourceV1::from_bytes(second.as_bytes())
        .unwrap()
        .identity
        .run_id;
    harness.wait_run_status(&second, "completed").await;
    harness.shutdown().await;
}

// step.invoke. Go: handleGeneratorInvokeFunction writes a pause on
// inngest/function.finished keyed by the correlation ID and publishes
// inngest/function.invoked, which runs the target function (found by ID or
// slug); finalizeEvents emits function.finished with the correlation ID and
// the result or error, which resumes the invoking step (Pause.GetResumeData).
// The timeout fails the step with InngestInvokeTimeoutError.

/// Every SDK call: (path and stepId, wall-clock ms, request body).
type InvokeCalls = Arc<std::sync::Mutex<Vec<(String, u128, serde_json::Value)>>>;
type Reply = Arc<dyn Fn(&str, usize) -> StubReply + Send + Sync>;

#[derive(Clone)]
struct InvokeCallGate {
    call_index: usize,
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

impl InvokeCallGate {
    fn new(call_index: usize) -> Self {
        Self {
            call_index,
            entered: Arc::new(Notify::new()),
            release: Arc::new(Notify::new()),
        }
    }
}

/// "/serve" is the invoking function, "/child" the invoked one. Each is
/// answered by its closure with (stepId, index of the call to that path).
fn invoke_stub(calls: InvokeCalls, parent: Reply, child: Reply) -> Router {
    invoke_stub_with_call_gates(calls, parent, child, None, None)
}

fn invoke_stub_with_call_gates(
    calls: InvokeCalls,
    parent: Reply,
    child: Reply,
    parent_gate: Option<InvokeCallGate>,
    child_gate: Option<InvokeCallGate>,
) -> Router {
    use axum::response::IntoResponse;
    let route =
        |path: &'static str, reply: Reply, calls: InvokeCalls, gate: Option<InvokeCallGate>| {
            post(
                move |axum::extract::RawQuery(query): axum::extract::RawQuery,
                      body: axum::body::Bytes| {
                    let (calls, reply, gate) = (calls.clone(), reply.clone(), gate.clone());
                    async move {
                        let step_id = query
                            .unwrap_or_default()
                            .split('&')
                            .find_map(|pair| pair.strip_prefix("stepId=").map(str::to_owned))
                            .unwrap_or_default();
                        let now = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .unwrap()
                            .as_millis();
                        let index = {
                            let mut calls = calls.lock().unwrap();
                            let index = calls.iter().filter(|c| c.0.starts_with(path)).count();
                            calls.push((
                                format!("{path}:{step_id}"),
                                now,
                                serde_json::from_slice(&body).unwrap(),
                            ));
                            index
                        };
                        if let Some(gate) = gate.filter(|gate| index == gate.call_index) {
                            gate.entered.notify_one();
                            gate.release.notified().await;
                        }
                        let (status, no_retry, text) = reply(&step_id, index);
                        let mut response =
                            (axum::http::StatusCode::from_u16(status).unwrap(), text)
                                .into_response();
                        let headers = response.headers_mut();
                        headers.insert("x-inngest-sdk", "js:v3.0.0".parse().unwrap());
                        headers.insert("x-inngest-req-version", "2".parse().unwrap());
                        if no_retry {
                            headers.insert("x-inngest-no-retry", "true".parse().unwrap());
                        }
                        response
                    }
                },
            )
        };
    Router::new()
        .route(
            "/serve",
            route("/serve", parent, calls.clone(), parent_gate),
        )
        .route("/child", route("/child", child, calls, child_gate))
}

/// The opcode the TS SDK sends for `step.invoke("inv", {function, data, timeout})`.
fn invoke_opcode(function_id: &str, timeout: &str) -> String {
    format!(
        r#"[{{"id":"inv","op":"InvokeFunction","displayName":"inv","opts":{{"payload":{{"data":{{"n":2}}}},"function_id":"{function_id}","timeout":"{timeout}"}},"userland":{{"id":"inv"}}}}]"#
    )
}

/// The invoking function answers `first` once, then finishes with its
/// replayed `inv` step: `{"got": steps.inv}`.
fn invoker(first: String) -> Reply {
    Arc::new(move |_, n| {
        if n == 0 {
            (206, false, first.clone())
        } else {
            (200, false, r#"{"done":true}"#.to_owned())
        }
    })
}

impl Harness {
    /// Registers the invokable "svc-child" (served at /child) next to the
    /// invoking "svc-function".
    async fn start_invoke(stub: Router, child_retries: i64) -> Self {
        Self::start_app(stub, None, 1, 4, move |sdk| {
            vec![json!({"id":"svc-child", "name":"Svc Child", "retries": child_retries,
                "triggers":[{"event":"svc/child"}],
                "steps":{"step":{"id":"step", "name":"step", "runtime":{"url":format!("http://{sdk}/child")}}}})]
        })
        .await
    }

    async fn start_direct_invoke(stub: Router, child_retries: i64) -> Self {
        Self::start_custom_kind_with_retry_interval_mode(
            stub,
            None,
            1,
            5,
            json!({}),
            json!({}),
            inngest_service::ServerKind::Cloud,
            None,
            true,
            move |sdk| {
                vec![json!({"id":"svc-child", "name":"Svc Child", "retries": child_retries,
                    "triggers":[{"event":"svc/child"}],
                    "steps":{"step":{"id":"step", "name":"step", "runtime":{"url":format!("http://{sdk}/child")}}}})]
            },
        )
        .await
    }

    /// The ID of the run of "svc-child" the invoke scheduled.
    async fn child_run(&self) -> String {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            let payloads: Vec<String> = sqlx::query_scalar(
                "SELECT payload FROM native_outbox WHERE kind = 'schedule_run' ORDER BY id",
            )
            .fetch_all(&self.pool)
            .await
            .unwrap();
            if let Some(source) = payloads
                .iter()
                .map(|p| ScheduleSourceV1::from_bytes(p.as_bytes()).unwrap())
                .find(|source| source.function.slug == "svc-child")
            {
                return source.identity.run_id;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "invoked run never scheduled"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

fn path_calls(calls: &InvokeCalls, prefix: &str) -> Vec<(u128, serde_json::Value)> {
    calls
        .lock()
        .unwrap()
        .iter()
        .filter(|c| c.0.starts_with(prefix))
        .map(|c| (c.1, c.2.clone()))
        .collect()
}

#[tokio::test]
async fn invoke_resumes_the_step_with_the_invoked_run_result() {
    let calls: InvokeCalls = Default::default();
    let child: Reply = Arc::new(|_, _| (200, false, r#"{"child":4}"#.to_owned()));
    let stub = invoke_stub(
        calls.clone(),
        invoker(invoke_opcode("svc-child", "30s")),
        child,
    );
    let harness = Harness::start_invoke(stub, 0).await;
    let body = harness.wait_status("completed").await;
    assert_eq!(body["output"], json!({"done":true}), "{body}");
    let child_run = harness.child_run().await;
    harness.wait_run_status(&child_run, "completed").await;
    assert!(!harness.has_pause().await, "resumed pause must be removed");
    let parent = path_calls(&calls, "/serve");
    assert_eq!(parent.len(), 2);
    assert_eq!(parent[1].1["steps"]["inv"], json!({"data":{"child":4}}));
    assert!(
        parent[1].0 - parent[0].0 < 15_000,
        "resumed by the timeout, not the finished run"
    );
    // The invoked run's event: payload data plus the `_inngest` metadata.
    let child = path_calls(&calls, "/child");
    assert_eq!(child.len(), 1);
    let event = &child[0].1["event"];
    let correlation = format!("{}.inv", harness.run_id);
    assert_eq!(event["name"], "inngest/function.invoked", "{event}");
    assert_eq!(event["data"]["n"], json!(2), "{event}");
    let meta = &event["data"]["_inngest"];
    assert_eq!(meta["fn_id"], "svc-child", "{meta}");
    assert_eq!(meta["correlation_id"], json!(correlation), "{meta}");
    assert_eq!(meta["name"], "inv", "{meta}");
    // function.finished carries the correlation ID and the result.
    let finished: String = sqlx::query_scalar(
        "SELECT event_data FROM events WHERE event_name = 'inngest/function.finished'",
    )
    .fetch_one(&harness.pool)
    .await
    .unwrap();
    let finished: serde_json::Value = serde_json::from_str(&finished).unwrap();
    assert_eq!(finished["correlation_id"], json!(correlation), "{finished}");
    assert_eq!(finished["result"], json!({"child":4}), "{finished}");
    assert_eq!(finished["run_id"], json!(child_run), "{finished}");
    harness.shutdown().await;
}

#[tokio::test]
async fn direct_invoke_bridge_resumes_from_a_real_child_finish_event() {
    let calls: InvokeCalls = Default::default();
    let child: Reply = Arc::new(|_, _| (200, false, r#"{"child":4}"#.to_owned()));
    let parent_gate = InvokeCallGate::new(1);
    let child_gate = InvokeCallGate::new(0);
    let stub = invoke_stub_with_call_gates(
        calls.clone(),
        invoker(invoke_opcode("svc-child", "30s")),
        child,
        Some(parent_gate.clone()),
        Some(child_gate.clone()),
    );
    let harness = Harness::start_direct_invoke(stub, 0).await;
    let run_id = harness.run_id.clone();
    let child_run = harness.child_run().await;
    if tokio::time::timeout(Duration::from_secs(5), child_gate.entered.notified())
        .await
        .is_err()
    {
        child_gate.release.notify_one();
        parent_gate.release.notify_one();
        panic!("invoked child did not reach its SDK barrier");
    }

    let (account_id, env_id): (String, String) = sqlx::query_as(
        "SELECT account_id, workspace_id FROM native_outbox
         WHERE kind = 'schedule_run'
           AND json_extract(payload, '$.identity.runId') = ?",
    )
    .bind(&run_id)
    .fetch_one(&harness.pool)
    .await
    .unwrap();
    let correlation_id = format!("{run_id}.inv");
    let waiting_trace: Option<(String, String)> = sqlx::query_as(
        "SELECT status, attributes FROM spans
         WHERE run_id = ? AND json_extract(attributes, '$.\"step.op\"') = 'InvokeFunction'",
    )
    .bind(&run_id)
    .fetch_optional(&harness.pool)
    .await
    .unwrap();
    child_gate.release.notify_one();
    let (waiting_status, waiting_attributes) =
        waiting_trace.expect("direct invoke trace exists while child response is held");
    assert_eq!(waiting_status, "Invoking");
    let waiting_attributes: serde_json::Value = serde_json::from_str(&waiting_attributes).unwrap();
    assert_eq!(waiting_attributes["step.wait.expired"], false);

    harness.wait_run_status(&child_run, "completed").await;
    if tokio::time::timeout(Duration::from_secs(5), parent_gate.entered.notified())
        .await
        .is_err()
    {
        parent_gate.release.notify_one();
        panic!("parent replay did not reach its SDK barrier after child completion");
    }

    let bridge = SqliteInvokeCompletionBridge::new(harness.pool.clone());
    let completion = bridge
        .find_completion(&account_id, &env_id, &correlation_id)
        .await;
    parent_gate.release.notify_one();
    let persisted = completion
        .unwrap()
        .expect("the real child must persist its finish event");
    assert_eq!(persisted.event["data"]["result"], json!({"child":4}));
    let body = harness.wait_status("completed").await;
    assert_eq!(body["output"], json!({"done":true}), "{body}");
    let (finished_status, finished_attributes): (String, String) = sqlx::query_as(
        "SELECT status, attributes FROM spans
         WHERE run_id = ? AND json_extract(attributes, '$.\"step.op\"') = 'InvokeFunction'",
    )
    .bind(&run_id)
    .fetch_one(&harness.pool)
    .await
    .unwrap();
    assert_eq!(finished_status, "Completed");
    let finished_attributes: serde_json::Value =
        serde_json::from_str(&finished_attributes).unwrap();
    assert_eq!(finished_attributes["step.wait.expired"], false);
    assert_eq!(finished_attributes["step.invoke.run.id"], json!(child_run));
    assert!(finished_attributes["step.invoke.finish.event.id"].is_string());
    let parent_calls = path_calls(&calls, "/serve");
    assert_eq!(parent_calls.len(), 2);
    assert_eq!(
        parent_calls[1].1["steps"]["inv"],
        json!({"data":{"child":4}})
    );
    assert_eq!(path_calls(&calls, "/child").len(), 1);
    harness.shutdown().await;
}

/// What the TS SDK 4.x sends when the function throws
/// `new NonRetriableError("child boom")`: 400, x-inngest-no-retry: true and
/// the serialized error (InngestCommHandler "function-rejected").
const TS_FUNCTION_ERROR: &str = r#"{"name":"NonRetriableError","message":"child boom","stack":"NonRetriableError: child boom\n    at fn (app.mjs:197:11)","__serialized":true}"#;

#[tokio::test]
async fn failed_invoked_run_resumes_the_step_with_its_error() {
    // The SDK rethrows the step error from step.invoke; user code may catch it
    // (here the second call finishes the run). The error is the one the
    // child's SDK reported (Go: DriverResponse.StandardError()).
    let calls: InvokeCalls = Default::default();
    let child: Reply = Arc::new(|_, _| (400, true, TS_FUNCTION_ERROR.to_owned()));
    let stub = invoke_stub(
        calls.clone(),
        invoker(invoke_opcode("svc-child", "30s")),
        child,
    );
    let harness = Harness::start_invoke(stub, 0).await;
    harness.wait_status("completed").await;
    let child_run = harness.child_run().await;
    let expected = json!({
        "error": "NonRetriableError",
        "name": "NonRetriableError",
        "message": "child boom",
        "stack": "NonRetriableError: child boom\n    at fn (app.mjs:197:11)",
    });
    let child_status = harness.wait_run_status(&child_run, "failed").await;
    assert_eq!(child_status["error"], expected, "{child_status}");
    assert!(!harness.has_pause().await, "resumed pause must be removed");
    // Go finalizeEvents/functionFinishedData.setResponse: `error` is the
    // StandardError and `result` the parsed response body.
    for name in ["inngest/function.finished", "inngest/function.failed"] {
        let data: String = sqlx::query_scalar("SELECT event_data FROM events WHERE event_name = ?")
            .bind(name)
            .fetch_one(&harness.pool)
            .await
            .unwrap();
        let data: serde_json::Value = serde_json::from_str(&data).unwrap();
        assert_eq!(data["error"], expected, "{name}: {data}");
        assert_eq!(
            data["result"],
            serde_json::from_str::<serde_json::Value>(TS_FUNCTION_ERROR).unwrap(),
            "{name}: {data}"
        );
    }
    let parent = path_calls(&calls, "/serve");
    assert_eq!(parent.len(), 2);
    let step = &parent[1].1["steps"]["inv"];
    assert!(step.get("data").is_none(), "{step}");
    assert_eq!(step["error"], expected, "{step}");
    harness.shutdown().await;
}

#[tokio::test]
async fn invoke_timeout_fails_the_step_with_a_timeout_error() {
    let calls: InvokeCalls = Default::default();
    // The invoked run sleeps far longer than the invoke timeout.
    let child: Reply = Arc::new(|_, n| {
        if n == 0 {
            (
                206,
                false,
                r#"[{"op":"Sleep","id":"nap","name":"1m","opts":{"duration":"1m"}}]"#.to_owned(),
            )
        } else {
            (200, false, r#"{"late":true}"#.to_owned())
        }
    });
    let stub = invoke_stub(
        calls.clone(),
        invoker(invoke_opcode("svc-child", "2s")),
        child,
    );
    let harness = Harness::start_invoke(stub, 0).await;
    harness.wait_status("completed").await;
    assert!(
        !harness.has_pause().await,
        "timed-out pause must be removed"
    );
    let parent = path_calls(&calls, "/serve");
    assert_eq!(parent.len(), 2);
    assert!(
        parent[1].0 - parent[0].0 >= 2_000,
        "resumed after {}ms, before the 2s timeout",
        parent[1].0 - parent[0].0
    );
    assert_eq!(
        parent[1].1["steps"]["inv"],
        json!({"error":{
            "error":"InngestInvokeTimeoutError: Timed out waiting for invoked function to complete",
            "name":"InngestInvokeTimeoutError",
            "message":"Timed out waiting for invoked function to complete"}})
    );
    // The invoked run is still running; it was not cancelled.
    let (_, body) = http_get(
        harness.addr,
        &format!("/native/v1/runs/{}", harness.child_run().await),
    )
    .await;
    assert_ne!(body["status"], "completed", "{body}");
    harness.shutdown().await;
}

#[tokio::test]
async fn invoking_an_unknown_function_resumes_the_step_with_an_error() {
    // Go runner: FindInvokedFunction fails, InvokeFailHandler emits
    // function.finished with the error and the correlation ID.
    let calls: InvokeCalls = Default::default();
    let child: Reply = Arc::new(|_, _| (200, false, "{}".to_owned()));
    let stub = invoke_stub(
        calls.clone(),
        invoker(invoke_opcode("svc-missing", "30s")),
        child,
    );
    let harness = Harness::start_invoke(stub, 0).await;
    harness.wait_status("completed").await;
    let parent = path_calls(&calls, "/serve");
    assert_eq!(parent.len(), 2);
    assert_eq!(
        parent[1].1["steps"]["inv"],
        json!({"error":{"name":"Error","message":"could not find function with ID: svc-missing"}})
    );
    assert!(parent[1].0 - parent[0].0 < 15_000);
    assert!(path_calls(&calls, "/child").is_empty());
    harness.shutdown().await;
}

#[tokio::test]
async fn parallel_invoke_resumes_and_discovers_once() {
    // Promise.all([step.run("a"), step.invoke("inv")]): the invoke is parked
    // like a parallel waitForEvent; discovery runs once both are done.
    let calls: InvokeCalls = Default::default();
    let plan = r#"[{"op":"StepPlanned","id":"a","name":"a"},{"id":"inv","op":"InvokeFunction","displayName":"inv","opts":{"payload":{"data":{"n":2}},"function_id":"svc-child","timeout":"30s"}}]"#;
    let parent: Reply = Arc::new(move |step, n| match step {
        "a" => step_ran("a"),
        _ if n == 0 => (206, false, plan.to_owned()),
        _ => (200, false, r#"{"done":true}"#.to_owned()),
    });
    let child: Reply = Arc::new(|_, _| (200, false, r#"{"child":4}"#.to_owned()));
    let stub = invoke_stub(calls.clone(), parent, child);
    let harness = Harness::start_invoke(stub, 0).await;
    harness.wait_status("completed").await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let parent = path_calls(&calls, "/serve");
    let ids: Vec<&str> = parent
        .iter()
        .map(|c| c.1["ctx"]["stack"]["current"].as_str().unwrap_or(""))
        .collect();
    assert_eq!(parent.len(), 3, "{ids:?}");
    let last = &parent[2].1["steps"];
    assert_eq!(last["a"], json!({"data":"a-out"}), "{last}");
    assert_eq!(last["inv"], json!({"data":{"child":4}}), "{last}");
    harness.shutdown().await;
}

#[tokio::test]
async fn parallel_invoke_timeout_resumes_with_the_timeout_error() {
    let calls: InvokeCalls = Default::default();
    let plan = r#"[{"op":"StepPlanned","id":"a","name":"a"},{"id":"inv","op":"InvokeFunction","displayName":"inv","opts":{"payload":{"data":{}},"function_id":"svc-child","timeout":"2s"}}]"#;
    let parent: Reply = Arc::new(move |step, n| match step {
        "a" => step_ran("a"),
        _ if n == 0 => (206, false, plan.to_owned()),
        _ => (200, false, r#"{"done":true}"#.to_owned()),
    });
    let child: Reply = Arc::new(|_, _| {
        (
            206,
            false,
            r#"[{"op":"Sleep","id":"nap","name":"1m","opts":{"duration":"1m"}}]"#.to_owned(),
        )
    });
    let stub = invoke_stub(calls.clone(), parent, child);
    let harness = Harness::start_invoke(stub, 0).await;
    harness.wait_status("completed").await;
    assert!(
        !harness.has_pause().await,
        "timed-out pause must be removed"
    );
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let parent = path_calls(&calls, "/serve");
    assert_eq!(parent.len(), 3);
    assert_eq!(
        parent[2].1["steps"]["inv"]["error"]["name"],
        "InngestInvokeTimeoutError"
    );
    harness.shutdown().await;
}

// Function cancellation (`cancelOn`). Go: Schedule -> createCancellationPauses
// writes one cancel pause per `cancel` entry; HandlePauses -> executor.Cancel
// finalizes the run Cancelled when a matching event arrives: no further SDK
// calls, its queue items and pauses removed, function.finished and
// function.cancelled emitted.

/// `step.sleep("nap", "30s")`, far longer than any test waits.
const SLEEP_30S: &str = r#"[{"id":"nap","op":"Sleep","name":"30s","displayName":"nap"}]"#;

/// The TS SDK's `cancelOn: [{event: "svc/cancel", match: "data.id"}]`.
fn cancel_on_matching_id() -> serde_json::Value {
    json!({"cancel":[{"event":"svc/cancel","if":"event.data.id == async.data.id"}]})
}

impl Harness {
    async fn start_cancel(stub: Router) -> Self {
        Self::start_custom(
            stub,
            None,
            1,
            4,
            cancel_on_matching_id(),
            json!({"id":"u1"}),
            |_| vec![],
        )
        .await
    }

    async fn run_pauses(&self, run_id: &str) -> i64 {
        i64::try_from(self.pauses_for_run(run_id).await.len()).unwrap()
    }

    /// Direct cancelOn subscriptions are currently authoritative in SQLite;
    /// ordinary wait/sleep pauses are read from the direct Valkey PauseStore.
    async fn direct_cancel_pauses(&self, run_id: &str) -> i64 {
        sqlx::query_scalar(
            "SELECT count(*) FROM native_pauses WHERE run_id = ? AND cancel = 1 AND state = 'pending'",
        )
        .bind(run_id)
        .fetch_one(&self.pool)
        .await
        .unwrap()
    }

    /// Scores of the run's queue items.
    async fn run_items(&self, run_id: &str) -> Vec<(String, f64)> {
        let keys = QueueKeys {
            prefix: format!("rust-direct:{}:queue", self.direct_store_id),
        };
        redis::cmd("ZRANGE")
            .arg(keys.run_index(run_id))
            .arg(0)
            .arg(-1)
            .arg("WITHSCORES")
            .query_async(&mut self.valkey().await)
            .await
            .unwrap()
    }

    /// Atomically reads the run index and item hashes for stable queue diagnostics.
    async fn run_item_details(&self, run_id: &str) -> Vec<(String, f64, Option<String>)> {
        let keys = QueueKeys {
            prefix: format!("rust-direct:{}:queue", self.direct_store_id),
        };
        let mut connection = self.valkey().await;
        let snapshot: String = redis::cmd("EVAL")
            .arg(
                r#"
                local scored = redis.call('ZRANGE', KEYS[1], 0, -1, 'WITHSCORES')
                if #scored == 0 then
                    return '[]'
                end
                local items = {}
                for i = 1, #scored, 2 do
                    local item_id = scored[i]
                    items[#items + 1] = {
                        item_id,
                        tonumber(scored[i + 1]),
                        redis.call('HGET', KEYS[2], item_id) or cjson.null
                    }
                end
                return cjson.encode(items)
                "#,
            )
            .arg(2)
            .arg(keys.run_index(run_id))
            .arg(keys.queue_item())
            .query_async(&mut connection)
            .await
            .unwrap();
        serde_json::from_str(&snapshot).unwrap_or_else(|error| {
            panic!("Valkey queue snapshot should be valid JSON: {error}: {snapshot}")
        })
    }

    async fn run_item_timing_details(&self, run_id: &str) -> Vec<serde_json::Value> {
        self.run_item_details(run_id)
            .await
            .into_iter()
            .map(|(item_id, score_ms, bytes)| {
                let Some(bytes) = bytes else {
                    return json!({"item_id": item_id, "score_ms": score_ms, "missing": true});
                };
                let Ok(item) = serde_json::from_str::<serde_json::Value>(&bytes) else {
                    return json!({
                        "item_id": item_id,
                        "score_ms": score_ms,
                        "raw_item": bytes,
                    });
                };
                json!({
                    "item_id": item_id,
                    "score_ms": score_ms,
                    "kind": item.pointer("/data/kind"),
                    "at_ms": item.get("at"),
                    "enqueued_at_ms": item.get("eat"),
                    "run_id": item.pointer("/data/identifier/runID"),
                    "generation_id": item.get("genID"),
                    "lease_id": item.get("leaseID"),
                })
            })
            .collect()
    }

    async fn run_item_timing_diagnostics(&self, run_id: &str) -> Vec<serde_json::Value> {
        match tokio::time::timeout(Duration::from_secs(1), self.run_item_timing_details(run_id))
            .await
        {
            Ok(details) => details,
            Err(_) => vec![json!({"diagnostic_read": "timed out"})],
        }
    }

    /// Waits until the run's next item is held at least 5s in the future
    /// (the 30s sleep was handled).
    async fn wait_held(&self, run_id: &str) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as f64;
            if self
                .run_items(run_id)
                .await
                .iter()
                .any(|(_, score)| *score > now + 5_000.0)
            {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the sleep never held the run"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// (external event id, data) of every stored event named `name`.
    async fn events_named(&self, name: &str) -> Vec<(String, serde_json::Value)> {
        let rows: Vec<(String, String)> =
            sqlx::query_as("SELECT event_id, event_data FROM events WHERE event_name = ?")
                .bind(name)
                .fetch_all(&self.pool)
                .await
                .unwrap();
        rows.into_iter()
            .map(|(id, data)| (id, serde_json::from_str(&data).unwrap()))
            .collect()
    }

    /// Go finalizeEvents for a cancelled run: one function.finished and one
    /// function.cancelled (ID = run ID), status Cancelled, no result/error.
    async fn assert_cancelled_once(&self, run_id: &str) {
        let finished: Vec<_> = self
            .events_named("inngest/function.finished")
            .await
            .into_iter()
            .filter(|(_, data)| data["run_id"] == run_id)
            .collect();
        let cancelled: Vec<_> = self
            .events_named("inngest/function.cancelled")
            .await
            .into_iter()
            .filter(|(_, data)| data["run_id"] == run_id)
            .collect();
        assert_eq!((finished.len(), cancelled.len()), (1, 1));
        assert_eq!(cancelled[0].0, run_id);
        for (_, data) in finished.iter().chain(&cancelled) {
            assert_eq!(data["_inngest"], json!({"status":"Cancelled"}), "{data}");
            assert!(
                data.get("result").is_none() && data.get("error").is_none(),
                "{data}"
            );
        }
        let status: String =
            sqlx::query_scalar("SELECT status FROM function_finishes WHERE output = '{}'")
                .fetch_one(&self.pool)
                .await
                .unwrap();
        assert_eq!(status, "Cancelled");
    }
}

#[tokio::test]
async fn matching_event_cancels_a_sleeping_run() {
    let calls: Arc<std::sync::Mutex<Vec<(u128, serde_json::Value)>>> = Default::default();
    let harness = Harness::start_cancel(wait_stub(calls.clone(), SLEEP_30S.into())).await;
    let run = harness.run_id.clone();
    harness.wait_held(&run).await;
    assert_eq!(
        harness.direct_cancel_pauses(&run).await,
        1,
        "one cancel pause"
    );
    // A cancellation for another ID leaves the run alone.
    harness.send("svc/cancel", json!({"id":"u2"})).await;
    harness.send("svc/cancel", json!({"id":"u1"})).await;
    let body = harness.wait_status("cancelled").await;
    assert!(
        body.get("output").is_none() && body.get("error").is_none(),
        "{body}"
    );
    assert!(
        body["finalization_reconciled"].as_bool().is_some(),
        "{body}"
    );
    harness.assert_cancelled_once(&run).await;
    // Its held item and pauses are gone; the SDK is never called again.
    assert_eq!(harness.direct_cancel_pauses(&run).await, 0);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(harness.run_items(&run).await, vec![]);
    assert_eq!(calls.lock().unwrap().len(), 1);
    harness.shutdown().await;
}

#[tokio::test]
async fn cancellation_discards_the_result_of_an_in_flight_step() {
    // The SDK call is held until the cancel event is accepted; its StepRun
    // result must neither be saved nor continue the run.
    use axum::response::IntoResponse;
    let calls = Arc::new(AtomicUsize::new(0));
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let (seen, release) = (calls.clone(), gate.clone());
    let stub = Router::new().route(
        "/serve",
        post(move || {
            let (seen, release) = (seen.clone(), release.clone());
            async move {
                let (status, body) = if seen.fetch_add(1, Ordering::SeqCst) == 0 {
                    let _permit = release.acquire().await.unwrap();
                    (
                        axum::http::StatusCode::PARTIAL_CONTENT,
                        r#"[{"op":"StepRun","id":"a","name":"a","data":{"x":1}}]"#,
                    )
                } else {
                    (axum::http::StatusCode::OK, r#"{"done":true}"#)
                };
                let mut response = (status, body).into_response();
                for (name, value) in sdk_headers() {
                    response.headers_mut().insert(name, value.parse().unwrap());
                }
                response
            }
        }),
    );
    let harness = Harness::start_cancel(stub).await;
    let run = harness.run_id.clone();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while calls.load(Ordering::SeqCst) == 0 {
        assert!(tokio::time::Instant::now() < deadline, "SDK never called");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    harness.send("svc/cancel", json!({"id":"u1"})).await;
    harness.wait_run_status(&run, "cancelled").await;
    gate.add_permits(1);
    harness.wait_status("cancelled").await;
    harness.assert_cancelled_once(&run).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1, "the run continued");
    assert_eq!(harness.run_items(&run).await, vec![]);
    assert_eq!(harness.direct_cancel_pauses(&run).await, 0);
    harness.shutdown().await;
}

#[tokio::test]
async fn cancellation_racing_a_released_sdk_response_has_one_terminal_result() {
    use axum::response::IntoResponse;
    let calls = Arc::new(AtomicUsize::new(0));
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let (seen, release) = (calls.clone(), gate.clone());
    let stub = Router::new().route(
        "/serve",
        post(move || {
            let (seen, release) = (seen.clone(), release.clone());
            async move {
                let (status, body) = if seen.fetch_add(1, Ordering::SeqCst) == 0 {
                    let _permit = release.acquire().await.unwrap();
                    (
                        axum::http::StatusCode::PARTIAL_CONTENT,
                        r#"[{"op":"StepRun","id":"a","name":"a","data":{"x":1}}]"#,
                    )
                } else {
                    (axum::http::StatusCode::OK, r#"{"done":true}"#)
                };
                let mut response = (status, body).into_response();
                for (name, value) in sdk_headers() {
                    response.headers_mut().insert(name, value.parse().unwrap());
                }
                response
            }
        }),
    );
    let harness = Harness::start_cancel(stub).await;
    let run = harness.run_id.clone();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while calls.load(Ordering::SeqCst) == 0 {
        assert!(tokio::time::Instant::now() < deadline, "SDK never called");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Let cancellation dispatch and the SDK result race before either terminal
    // projection wins. Both paths must still converge on one durable finish.
    harness.send("svc/cancel", json!({"id":"u1"})).await;
    let cancellation_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let consumed: i64 = sqlx::query_scalar(
            "SELECT EXISTS(
                SELECT 1 FROM native_pauses
                WHERE run_id = ? AND cancel = 1 AND state = 'consumed'
            )",
        )
        .bind(&run)
        .fetch_one(&harness.pool)
        .await
        .unwrap();
        if consumed == 1 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < cancellation_deadline,
            "cancel event did not consume the direct cancellation pause"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let held_items = harness.run_item_timing_details(&run).await;
    assert_eq!(
        held_items.len(),
        1,
        "expected the held SDK request to retain one run-index item: {held_items:?}"
    );
    let held_item_id = held_items[0]["item_id"]
        .as_str()
        .expect("held SDK queue item should have an ID")
        .to_owned();
    let held_lease_id = held_items[0]["lease_id"]
        .as_str()
        .expect("held SDK queue item should retain its lease")
        .to_owned();
    assert_eq!(
        held_items[0]["run_id"].as_str(),
        Some(run.as_str()),
        "held queue item should belong to the test run: {held_items:?}"
    );

    gate.add_permits(1);
    let terminal_deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    let mut last_http_status = "no run response yet".to_owned();
    let mut last_body = json!(null);
    let terminal_status = loop {
        if tokio::time::Instant::now() >= terminal_deadline {
            let item_timing = harness.run_item_timing_diagnostics(&run).await;
            panic!(
                "run did not reach one terminal state and empty run index before deadline: {} {}; direct queue item timing: {item_timing:?}",
                last_http_status, last_body
            );
        }
        let (http_status, body) = match tokio::time::timeout_at(
            terminal_deadline,
            http_get(harness.addr, &format!("/native/v1/runs/{run}")),
        )
        .await
        {
            Ok(response) => response,
            Err(_) => {
                let item_timing = harness.run_item_timing_diagnostics(&run).await;
                panic!(
                    "run response read exceeded terminal deadline: last response {} {}; direct queue item timing: {item_timing:?}",
                    last_http_status, last_body
                );
            }
        };
        last_http_status = http_status.clone();
        last_body = body.clone();
        if http_status.contains("200")
            && matches!(body["status"].as_str(), Some("completed" | "cancelled"))
        {
            let queue_items = match tokio::time::timeout_at(
                terminal_deadline,
                harness.run_item_timing_details(&run),
            )
            .await
            {
                Ok(items) => items,
                Err(_) => {
                    let item_timing = harness.run_item_timing_diagnostics(&run).await;
                    panic!(
                        "terminal run queue snapshot exceeded deadline: {http_status} {body}; direct queue item timing: {item_timing:?}"
                    );
                }
            };
            if queue_items.is_empty() {
                assert!(
                    tokio::time::Instant::now() < terminal_deadline,
                    "run reached one terminal state and empty run index after deadline: {http_status} {body}"
                );
                break body["status"].as_str().unwrap().to_owned();
            }
            assert_eq!(
                queue_items.len(),
                1,
                "terminal run retained unexpected direct queue work: {queue_items:?}"
            );
            assert_eq!(
                queue_items[0]["item_id"].as_str(),
                Some(held_item_id.as_str()),
                "terminal run retained a different direct queue item: {queue_items:?}"
            );
            assert_eq!(
                queue_items[0]["lease_id"].as_str(),
                Some(held_lease_id.as_str()),
                "terminal run retained a different queue lease: {queue_items:?}"
            );
            assert_eq!(
                queue_items[0]["run_id"].as_str(),
                Some(run.as_str()),
                "terminal run retained work for a different run: {queue_items:?}"
            );
        }
        let _ = tokio::time::timeout_at(
            terminal_deadline,
            tokio::time::sleep(Duration::from_millis(20)),
        )
        .await;
    };
    assert!(matches!(
        terminal_status.as_str(),
        "completed" | "cancelled"
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1, "the run continued");
    let finishes: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM function_finishes")
        .fetch_one(&harness.pool)
        .await
        .unwrap();
    assert_eq!(finishes, 1, "the race must persist exactly one finish");
    assert_eq!(harness.run_items(&run).await, vec![]);
    harness.shutdown().await;
}

#[tokio::test]
async fn non_matching_cancellation_lets_the_run_finish_and_its_pause_is_removed() {
    let calls: Arc<std::sync::Mutex<Vec<(u128, serde_json::Value)>>> = Default::default();
    let sleep_2s = r#"[{"id":"nap","op":"Sleep","name":"2s","displayName":"nap"}]"#;
    let harness = Harness::start_cancel(wait_stub(calls.clone(), sleep_2s.into())).await;
    let run = harness.run_id.clone();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while calls.lock().unwrap().is_empty() {
        assert!(tokio::time::Instant::now() < deadline, "SDK never called");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // The `if` (event.data.id == async.data.id) is false for this event.
    harness.send("svc/cancel", json!({"id":"u2"})).await;
    let body = harness.wait_status("completed").await;
    assert_eq!(body["output"], json!({"done":true}), "{body}");
    assert_eq!(calls.lock().unwrap().len(), 2);
    // The finished run's cancel pause is gone; a later match is a no-op.
    assert_eq!(harness.direct_cancel_pauses(&run).await, 0);
    harness.send("svc/cancel", json!({"id":"u1"})).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        harness.wait_status("completed").await["status"],
        "completed"
    );
    assert!(
        harness
            .events_named("inngest/function.cancelled")
            .await
            .is_empty()
    );
    harness.shutdown().await;
}

#[tokio::test]
async fn cancelled_invoked_run_resumes_the_invoking_step() {
    // Go Cancel -> finalizeEvents sends the child's function.finished with its
    // correlation ID and status Cancelled but neither `result` nor `error`;
    // Pause.GetResumeData then resumes the invoke with the event itself.
    let calls: InvokeCalls = Default::default();
    let child: Reply = Arc::new(|_, n| {
        if n == 0 {
            (206, false, SLEEP_30S.to_owned())
        } else {
            (200, false, r#"{"child":1}"#.to_owned())
        }
    });
    let stub = invoke_stub(
        calls.clone(),
        invoker(invoke_opcode("svc-child", "60s")),
        child,
    );
    let harness = Harness::start_app(stub, None, 1, 4, move |sdk| {
        vec![json!({"id":"svc-child", "name":"Svc Child", "retries": 0,
            "triggers":[{"event":"svc/child"}],
            "cancel":[{"event":"svc/cancel-child"}],
            "steps":{"step":{"id":"step", "name":"step", "runtime":{"url":format!("http://{sdk}/child")}}}})]
    })
    .await;
    let child_run = harness.child_run().await;
    harness.wait_held(&child_run).await;
    harness.send("svc/cancel-child", json!({})).await;
    harness.wait_run_status(&child_run, "cancelled").await;
    let body = harness.wait_status("completed").await;
    assert_eq!(body["output"], json!({"done":true}), "{body}");
    assert_eq!(path_calls(&calls, "/child").len(), 1);
    let parent = path_calls(&calls, "/serve");
    assert_eq!(parent.len(), 2);
    let step = &parent[1].1["steps"]["inv"];
    assert_eq!(step["name"], "inngest/function.finished", "{step}");
    assert_eq!(step["data"]["run_id"], json!(child_run), "{step}");
    assert_eq!(
        step["data"]["correlation_id"],
        json!(format!("{}.inv", harness.run_id)),
        "{step}"
    );
    assert_eq!(
        step["data"]["_inngest"],
        json!({"status":"Cancelled"}),
        "{step}"
    );
    assert!(step.get("error").is_none(), "{step}");
    assert!(
        parent[1].0 - parent[0].0 < 20_000,
        "resumed by the invoke timeout, not the cancellation"
    );
    assert_eq!(harness.direct_cancel_pauses(&child_run).await, 0);
    harness.shutdown().await;
}

/// SDK calls in flight, in total and per `event.data.user`, and when each
/// call began (milliseconds since the stub started).
#[derive(Default)]
struct Flight {
    total: AtomicUsize,
    peak_total: AtomicUsize,
    completed: AtomicUsize,
    per_user: std::sync::Mutex<std::collections::HashMap<String, (usize, usize)>>,
    begun: std::sync::Mutex<Vec<(String, std::time::Instant)>>,
    started: tokio::sync::Notify,
    completed_notify: tokio::sync::Notify,
}

/// Holds every call for `hold`, then finishes the function. Records overlap.
fn flight_stub(flight: Arc<Flight>, hold: Duration) -> Router {
    Router::new().route(
        "/serve",
        post(move |body: axum::body::Bytes| {
            let flight = flight.clone();
            async move {
                let request: serde_json::Value = serde_json::from_slice(&body).unwrap();
                let user = request["event"]["data"]["user"]
                    .as_str()
                    .unwrap_or("")
                    .to_owned();
                flight
                    .begun
                    .lock()
                    .unwrap()
                    .push((user.clone(), std::time::Instant::now()));
                flight.started.notify_one();
                let total = flight.total.fetch_add(1, Ordering::SeqCst) + 1;
                flight.peak_total.fetch_max(total, Ordering::SeqCst);
                {
                    let mut users = flight.per_user.lock().unwrap();
                    let entry = users.entry(user.clone()).or_default();
                    entry.0 += 1;
                    entry.1 = entry.1.max(entry.0);
                }
                tokio::time::sleep(hold).await;
                flight.total.fetch_sub(1, Ordering::SeqCst);
                flight.per_user.lock().unwrap().get_mut(&user).unwrap().0 -= 1;
                (axum::http::StatusCode::OK, SDK_HEADERS, r#"{"done":true}"#)
            }
        }),
    )
}

/// Holds SDK-side work at an explicit release gate. The detached task survives
/// the service cancelling its HTTP future, then records completion on release.
fn gated_flight_stub(flight: Arc<Flight>, release: Arc<tokio::sync::Semaphore>) -> Router {
    Router::new().route(
        "/serve",
        post(move |body: axum::body::Bytes| {
            let (flight, release) = (flight.clone(), release.clone());
            async move {
                let request: serde_json::Value = serde_json::from_slice(&body).unwrap();
                let user = request["event"]["data"]["user"]
                    .as_str()
                    .expect("gated SDK request has a distinct event user")
                    .to_owned();
                flight
                    .begun
                    .lock()
                    .unwrap()
                    .push((user.clone(), std::time::Instant::now()));
                let total = flight.total.fetch_add(1, Ordering::SeqCst) + 1;
                flight.peak_total.fetch_max(total, Ordering::SeqCst);
                {
                    let mut users = flight.per_user.lock().unwrap();
                    let entry = users.entry(user.clone()).or_default();
                    entry.0 += 1;
                    entry.1 = entry.1.max(entry.0);
                }
                flight.started.notify_one();

                let (released, wait_for_release) = tokio::sync::oneshot::channel();
                tokio::spawn(async move {
                    release
                        .acquire()
                        .await
                        .expect("the test keeps the SDK release gate open")
                        .forget();
                    flight.total.fetch_sub(1, Ordering::SeqCst);
                    flight.per_user.lock().unwrap().get_mut(&user).unwrap().0 -= 1;
                    flight.completed.fetch_add(1, Ordering::SeqCst);
                    flight.completed_notify.notify_one();
                    let _ = released.send(());
                });
                wait_for_release
                    .await
                    .expect("the detached SDK-side task releases the HTTP handler");
                (axum::http::StatusCode::OK, SDK_HEADERS, r#"{"done":true}"#)
            }
        }),
    )
}

async fn wait_for_flight_total(flight: &Flight, expected: usize) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        if flight.total.load(Ordering::SeqCst) == expected {
            return;
        }
        tokio::time::timeout_at(deadline, flight.started.notified())
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "only {} of {expected} SDK requests entered the release gate",
                    flight.total.load(Ordering::SeqCst)
                )
            });
    }
}

async fn wait_for_flight_completions(flight: &Flight, expected: usize) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if flight.completed.load(Ordering::SeqCst) == expected {
            return;
        }
        tokio::time::timeout_at(deadline, flight.completed_notify.notified())
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "only {} of {expected} released SDK-side tasks completed",
                    flight.completed.load(Ordering::SeqCst)
                )
            });
    }
}

async fn wait_for_flight_user(flight: &Flight, user: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if flight
            .begun
            .lock()
            .unwrap()
            .iter()
            .any(|(begun, _)| begun == user)
        {
            return;
        }
        tokio::time::timeout_at(deadline, flight.started.notified())
            .await
            .unwrap_or_else(|_| panic!("SDK call for {user:?} did not start"));
    }
}

/// Run IDs of every scheduled run, oldest first.
async fn scheduled_runs(harness: &Harness) -> Vec<String> {
    sqlx::query_scalar("SELECT payload FROM native_outbox ORDER BY rowid")
        .fetch_all(&harness.pool)
        .await
        .unwrap()
        .into_iter()
        .map(|payload: String| {
            ScheduleSourceV1::from_bytes(payload.as_bytes())
                .unwrap()
                .identity
                .run_id
        })
        .collect()
}

#[tokio::test]
async fn function_concurrency_limit_serializes_runs_of_the_function() {
    // Go: a function concurrency limit of 1 leases one queue item of the
    // function at a time; the next item waits in the queue until the lease is
    // released, then runs.
    let flight: Arc<Flight> = Default::default();
    let stub = flight_stub(flight.clone(), Duration::from_millis(700));
    let harness = Harness::start_custom(
        stub,
        None,
        1,
        4,
        json!({"concurrency": 1}),
        json!({}),
        |_| vec![],
    )
    .await;
    harness.send("svc/event", json!({})).await;
    harness.send("svc/event", json!({})).await;
    let runs = scheduled_runs(&harness).await;
    assert_eq!(runs.len(), 3);
    for run in &runs {
        harness.wait_run_status(run, "completed").await;
    }
    assert_eq!(
        flight.peak_total.load(Ordering::SeqCst),
        1,
        "a limit of 1 must never run two items at once"
    );
    harness.shutdown().await;
}

#[tokio::test]
async fn priority_factor_runs_later_events_of_higher_priority_first() {
    // Go: the priority factor (seconds) is taken off the run start time that
    // scores each queue item of the function, so with the function held at one
    // concurrent item the queued run with the larger factor runs first.
    let flight: Arc<Flight> = Default::default();
    let stub = flight_stub(flight.clone(), Duration::from_millis(600));
    let harness = Harness::start_custom(
        stub,
        None,
        1,
        4,
        json!({
            "concurrency": 1,
            "priority": {"run": "event.data.tier == 'high' ? 600 : event.data.tier == 'low' ? -1 : 0"}
        }),
        json!({"user": "first"}),
        |_| vec![],
    )
    .await;
    wait_for_flight_user(&flight, "first").await;
    // `first` takes the only slot; the rest queue behind it in this order. A
    // negative factor delays the run (here by one second), as in Go.
    for (user, tier) in [("low", "low"), ("normal", "normal"), ("high", "high")] {
        let mut data = json!({"user": user, "tier": tier});
        data["user"] = json!(user);
        harness.send("svc/event", data).await;
    }
    let runs = scheduled_runs(&harness).await;
    assert_eq!(runs.len(), 4);
    for run in &runs {
        harness.wait_run_status(run, "completed").await;
    }
    let order: Vec<String> = flight
        .begun
        .lock()
        .unwrap()
        .iter()
        .map(|(user, _)| user.clone())
        .collect();
    assert_eq!(order, ["first", "high", "normal", "low"]);
    harness.shutdown().await;
}

#[tokio::test]
async fn priority_factor_carries_through_planned_steps_retries_and_sleeps() {
    // Every item of a prioritised run (start, planned steps, a retried step,
    // the post-sleep discovery) carries the factor in its identifier, and the
    // run completes exactly as without a priority.
    for factor in ["600", "-1"] {
        let calls: Calls = Default::default();
        let stub = parallel_stub(calls.clone(), PLAN_STEP_AND_SLEEP, |id, n| {
            if n == 0 {
                request_failed(false)
            } else {
                step_ran(id)
            }
        });
        let harness = Harness::start_custom(
            stub,
            None,
            4,
            4,
            json!({"priority": {"run": factor}}),
            json!({}),
            |_| vec![],
        )
        .await;
        assert_completed_once(&harness, &calls, 4).await;
        {
            let calls = calls.lock().unwrap();
            assert_eq!(
                step_ids(&calls),
                ["step", "a", "a", "step"],
                "factor {factor}"
            );
            assert_eq!(calls[3].1["steps"]["a"], json!({"data":"a-out"}));
        }
        harness.shutdown().await;
    }
}

#[tokio::test]
async fn function_concurrency_limit_of_two_runs_two_at_a_time() {
    let flight: Arc<Flight> = Default::default();
    let stub = flight_stub(flight.clone(), Duration::from_millis(700));
    let harness = Harness::start_custom(
        stub,
        None,
        1,
        8,
        json!({"concurrency": {"limit": 2}}),
        json!({}),
        |_| vec![],
    )
    .await;
    for _ in 0..3 {
        harness.send("svc/event", json!({})).await;
    }
    let runs = scheduled_runs(&harness).await;
    assert_eq!(runs.len(), 4);
    for run in &runs {
        harness.wait_run_status(run, "completed").await;
    }
    assert_eq!(flight.peak_total.load(Ordering::SeqCst), 2);
    harness.shutdown().await;
}

#[tokio::test]
async fn keyed_concurrency_limits_each_key_value_separately() {
    // Go: a custom concurrency key limits in-progress items per evaluated key.
    // Runs for the same user are serialized; runs for other users overlap.
    let flight: Arc<Flight> = Default::default();
    let stub = flight_stub(flight.clone(), Duration::from_millis(700));
    let harness = Harness::start_custom(
        stub,
        None,
        1,
        8,
        json!({"concurrency": {"limit": 1, "key": "event.data.user"}}),
        json!({"user": "a"}),
        |_| vec![],
    )
    .await;
    harness.send("svc/event", json!({"user": "a"})).await;
    harness.send("svc/event", json!({"user": "b"})).await;
    harness.send("svc/event", json!({"user": "b"})).await;
    let runs = scheduled_runs(&harness).await;
    assert_eq!(runs.len(), 4);
    for run in &runs {
        harness.wait_run_status(run, "completed").await;
    }
    let peaks: Vec<usize> = {
        let users = flight.per_user.lock().unwrap();
        vec![users["a"].1, users["b"].1]
    };
    assert_eq!(peaks, [1, 1], "same key must not overlap");
    assert_eq!(
        flight.peak_total.load(Ordering::SeqCst),
        2,
        "different keys run at once"
    );
    harness.shutdown().await;
}

/// Number of rows in `native_outbox`, i.e. runs scheduled so far, after the
/// accepted events had time to be processed.
async fn scheduled_run_count(harness: &Harness) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM native_outbox")
        .fetch_one(&harness.pool)
        .await
        .unwrap()
}

#[tokio::test]
async fn rate_limit_drops_events_over_the_limit() {
    // Go executor.schedule: a rate-limited event is accepted but starts no
    // run. One run per hour: the second and third events are dropped.
    let flight: Arc<Flight> = Default::default();
    let stub = flight_stub(flight.clone(), Duration::from_millis(10));
    let harness = Harness::start_custom(
        stub,
        None,
        1,
        4,
        json!({"rateLimit": {"limit": 1, "period": "1h"}}),
        json!({}),
        |_| vec![],
    )
    .await;
    harness.send("svc/event", json!({})).await;
    harness.send("svc/event", json!({})).await;
    let runs = scheduled_runs(&harness).await;
    assert_eq!(runs.len(), 1, "only the first event may start a run");
    harness.wait_run_status(&runs[0], "completed").await;
    let events: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM events WHERE event_name = 'svc/event'")
            .fetch_one(&harness.pool)
            .await
            .unwrap();
    assert_eq!(events, 3, "dropped events are still accepted");
    harness.shutdown().await;
}

#[tokio::test]
async fn keyed_rate_limit_applies_per_key_value() {
    // The key is evaluated per event: a second event for the same user is
    // dropped, an event for another user is not.
    let flight: Arc<Flight> = Default::default();
    let stub = flight_stub(flight.clone(), Duration::from_millis(10));
    let harness = Harness::start_custom(
        stub,
        None,
        1,
        4,
        json!({"rateLimit": {"limit": 1, "period": "1h", "key": "event.data.user"}}),
        json!({"user": "a"}),
        |_| vec![],
    )
    .await;
    harness.send("svc/event", json!({"user": "a"})).await;
    harness.send("svc/event", json!({"user": "b"})).await;
    harness.send("svc/event", json!({"user": "b"})).await;
    assert_eq!(scheduled_run_count(&harness).await, 2);
    for run in scheduled_runs(&harness).await {
        harness.wait_run_status(&run, "completed").await;
    }
    harness.shutdown().await;
}

#[tokio::test]
async fn idempotency_key_runs_the_function_once_per_key_value() {
    // Go SDKFunction.Function maps `idempotency` to a rate limit of one run per
    // 24 hours keyed by the expression: events with the same key value are
    // dropped even though their event IDs differ.
    let flight: Arc<Flight> = Default::default();
    let stub = flight_stub(flight.clone(), Duration::from_millis(10));
    let harness = Harness::start_custom(
        stub,
        None,
        1,
        4,
        json!({"idempotency": "event.data.order"}),
        json!({"order": "o1"}),
        |_| vec![],
    )
    .await;
    harness.send("svc/event", json!({"order": "o1"})).await;
    harness.send("svc/event", json!({"order": "o1"})).await;
    harness.send("svc/event", json!({"order": "o2"})).await;
    harness.send("svc/event", json!({"order": "o2"})).await;
    assert_eq!(scheduled_run_count(&harness).await, 2);
    for run in scheduled_runs(&harness).await {
        harness.wait_run_status(&run, "completed").await;
    }
    harness.shutdown().await;
}

#[tokio::test]
async fn rate_limit_allows_another_run_once_the_period_has_passed() {
    // 1 run per 2 seconds: the event after the period starts a run again.
    let flight: Arc<Flight> = Default::default();
    let stub = flight_stub(flight.clone(), Duration::from_millis(10));
    let harness = Harness::start_custom(
        stub,
        None,
        1,
        4,
        json!({"rateLimit": {"limit": 1, "period": "2s"}}),
        json!({}),
        |_| vec![],
    )
    .await;
    harness.send("svc/event", json!({})).await;
    assert_eq!(scheduled_run_count(&harness).await, 1);
    tokio::time::sleep(Duration::from_millis(2_200)).await;
    harness.send("svc/event", json!({})).await;
    assert_eq!(scheduled_run_count(&harness).await, 2);
    harness.shutdown().await;
}

#[tokio::test]
async fn throttle_delays_run_starts_instead_of_dropping_them() {
    // Go: a throttle gates the lease of start items. One start per 2 seconds
    // per key: same-user runs start 2s apart, another user's run is not held.
    let flight: Arc<Flight> = Default::default();
    let stub = flight_stub(flight.clone(), Duration::from_millis(10));
    let harness = Harness::start_custom(
        stub,
        None,
        1,
        4,
        json!({"throttle": {"limit": 1, "period": "2s", "key": "event.data.user"}}),
        json!({"user": "a"}),
        |_| vec![],
    )
    .await;
    harness.send("svc/event", json!({"user": "a"})).await;
    harness.send("svc/event", json!({"user": "b"})).await;
    let runs = scheduled_runs(&harness).await;
    assert_eq!(runs.len(), 3, "a throttle never drops events");
    for run in &runs {
        harness.wait_run_status(run, "completed").await;
    }
    let begun = flight.begun.lock().unwrap().clone();
    assert_eq!(begun.len(), 3);
    let first_a = begun.iter().find(|(user, _)| user == "a").unwrap().1;
    let second_a = begun
        .iter()
        .filter(|(user, _)| user == "a")
        .nth(1)
        .unwrap()
        .1;
    let only_b = begun.iter().find(|(user, _)| user == "b").unwrap().1;
    assert!(
        second_a.duration_since(first_a) >= Duration::from_millis(1_800),
        "the second start for the same key waits for the throttle: {:?}",
        second_a.duration_since(first_a)
    );
    assert!(
        only_b.duration_since(first_a) < Duration::from_millis(1_500),
        "another key is not throttled: {:?}",
        only_b.duration_since(first_a)
    );
    harness.shutdown().await;
}

#[tokio::test]
async fn throttle_burst_admits_extra_starts_at_once() {
    // limit 1 per 10s with burst 2: three starts go through at once.
    let flight: Arc<Flight> = Default::default();
    let stub = flight_stub(flight.clone(), Duration::from_millis(10));
    let harness = Harness::start_custom(
        stub,
        None,
        1,
        4,
        json!({"throttle": {"limit": 1, "period": "10s", "burst": 2}}),
        json!({}),
        |_| vec![],
    )
    .await;
    harness.send("svc/event", json!({})).await;
    harness.send("svc/event", json!({})).await;
    harness.send("svc/event", json!({})).await;
    let runs = scheduled_runs(&harness).await;
    assert_eq!(runs.len(), 4);
    let started = tokio::time::Instant::now();
    for run in &runs[..3] {
        harness.wait_run_status(run, "completed").await;
    }
    assert!(started.elapsed() < Duration::from_secs(8));
    // The fourth waits for the throttle.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(flight.begun.lock().unwrap().len(), 3);
    harness.shutdown().await;
}

/// Cron triggers. Go: handleCron publishes `inngest/scheduled.timer` for the
/// tick and schedules one run of the function; the SDK receives that event.
#[tokio::test]
async fn legacy_due_cron_tick_runs_once_and_keeps_go_storage_rows() {
    let bodies: Arc<std::sync::Mutex<Vec<serde_json::Value>>> = Default::default();
    let seen = bodies.clone();
    let stub = Router::new().route(
        "/serve",
        post(move |body: axum::body::Bytes| {
            let seen = seen.clone();
            async move {
                seen.lock()
                    .unwrap()
                    .push(serde_json::from_slice(&body).unwrap());
                (axum::http::StatusCode::OK, SDK_HEADERS, r#"{"done":true}"#)
            }
        }),
    );
    let sdk_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sdk_addr = sdk_listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(sdk_listener, stub).await.unwrap() });

    let store = Store::start().await;
    let dir = tempfile::tempdir().unwrap();
    let sqlite = dir.path().join("state.sqlite");
    let config = Config {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        server_kind: inngest_service::ServerKind::Cloud,
        sqlite_path: sqlite.clone(),
        signing_key: "signkey-test-service".into(),
        event_keys: vec!["event-key".into()],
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
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut session = ServiceSession::new_legacy(ShutdownContext::new());
    assert!(
        session
            .initialize(&config, std::future::pending())
            .await
            .unwrap()
    );
    assert!(
        !session.is_direct_worker(),
        "legacy storage assertions must opt into the legacy dispatcher"
    );
    session.start_dispatcher();
    session.start_cron_scheduler();
    session
        .start_worker(&config, AddressPolicy::AllowLoopback)
        .unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let service = tokio::spawn(async move {
        session
            .serve(listener, async move {
                let _ = stopped.await;
            })
            .await
            .unwrap();
        session.close().await
    });

    let url = format!("http://{sdk_addr}/serve");
    http_post(
        addr,
        "/fn/register",
        json!({"v":"1", "url":url, "deployType":"ping", "sdk":"js:v3.0.0", "framework":"test", "appName":"svc",
            "functions":[{"id":"svc-function", "name":"Svc Function", "retries": 0,
                "triggers":[{"cron":"TZ=UTC 0 3 * * *"}],
                "steps":{"step":{"id":"step", "name":"step", "runtime":{"url":url}}}}],
            "headers":{}, "capabilities":{}}),
    )
    .await;
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&format!("sqlite://{}", sqlite.display()))
        .await
        .unwrap();
    // Registration scheduled the first tick (03:00 UTC); nothing runs before it.
    let (next_at,): (i64,) = sqlx::query_as("SELECT next_at_ms FROM native_cron_schedules")
        .fetch_one(&pool)
        .await
        .unwrap();
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    assert!(next_at > now_ms && next_at - now_ms <= 24 * 3_600_000);
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    assert!(bodies.lock().unwrap().is_empty());

    // The tick falls due (the schedule is moved a minute into the past).
    let tick = (now_ms / 1_000 - 60) * 1_000;
    sqlx::query("UPDATE native_cron_schedules SET next_at_ms = ?")
        .bind(tick)
        .execute(&pool)
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let finished: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM function_finishes")
            .fetch_one(&pool)
            .await
            .unwrap();
        if finished == 1 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "cron run never completed"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // Further polls must neither fire the tick again nor run it twice.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let bodies = bodies.lock().unwrap().clone();
    assert_eq!(bodies.len(), 1, "{bodies:?}");
    let event = &bodies[0]["event"];
    assert_eq!(event["name"], "inngest/scheduled.timer");
    assert_eq!(event["data"]["cron"], "TZ=UTC 0 3 * * *");
    assert_eq!(event["data"]["scheduledAt"], event["data"]["fireAt"]);
    assert_eq!(event["ts"].as_i64().unwrap(), tick);
    let stored: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM events WHERE event_name = 'inngest/scheduled.timer'),
                (SELECT COUNT(*) FROM function_runs WHERE cron = 'TZ=UTC 0 3 * * *')",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(stored, (1, 1));
    // The cycle continues at the next 03:00 UTC.
    let (after,): (i64,) = sqlx::query_as("SELECT next_at_ms FROM native_cron_schedules")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(after, next_at);

    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), service)
        .await
        .expect("shutdown must stop the cron scheduler")
        .unwrap()
        .unwrap();
}

// onFailure. Go finalizeEvents emits `inngest/function.failed` for a failed
// run and the TS SDK registers the handler as a second function triggered by
// that event with the expression `event.data.function_id == '<function>'`.

/// "/serve" fails for good with `error`; "/failure" and "/other" record their
/// request bodies and complete.
fn failure_stub(calls: InvokeCalls, error: &'static str) -> Router {
    let fails: Reply = Arc::new(move |_, _| (400, true, error.to_owned()));
    let handler: Reply = Arc::new(|_, _| (200, false, r#"{"handled":true}"#.to_owned()));
    invoke_stub(calls, fails, handler)
}

fn failure_function(
    sdk: std::net::SocketAddr,
    id: &str,
    path: &str,
    of: &str,
) -> serde_json::Value {
    json!({"id": id, "name": id, "retries": 0,
        "triggers":[{"event":"inngest/function.failed",
            "expression": format!("event.data.function_id == '{of}'")}],
        "steps":{"step":{"id":"step", "name":"step", "runtime":{"url":format!("http://{sdk}{path}")}}}})
}

#[tokio::test]
async fn failed_run_triggers_its_on_failure_function_once() {
    let calls: InvokeCalls = Default::default();
    let stub = failure_stub(calls.clone(), r#"{"name":"Error","message":"boom"}"#);
    let harness = Harness::start_app(stub, Some(0), 1, 4, |sdk| {
        vec![
            // The handler of svc-function, and one of another function.
            failure_function(sdk, "svc-function-failure", "/child", "svc-function"),
            failure_function(sdk, "other-failure", "/other", "someone-else"),
        ]
    })
    .await;
    harness.wait_status("failed").await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while path_calls(&calls, "/child").is_empty() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "onFailure function never ran"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // Exactly one handler run, with Go's function.failed event.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let handled = path_calls(&calls, "/child");
    assert_eq!(handled.len(), 1, "{handled:?}");
    let event = &handled[0].1["event"];
    assert_eq!(event["name"], "inngest/function.failed", "{event}");
    assert_eq!(event["data"]["function_id"], "svc-function", "{event}");
    assert_eq!(event["data"]["run_id"], json!(harness.run_id), "{event}");
    assert_eq!(event["data"]["error"]["message"], "boom", "{event}");
    assert_eq!(event["data"]["event"]["name"], "svc/event", "{event}");
    assert_eq!(event["data"]["_inngest"]["status"], "Failed", "{event}");
    assert!(
        path_calls(&calls, "/other").is_empty(),
        "another function's handler ran"
    );
    // The handler's own completion emits no further lifecycle events (Go:
    // "don't recursively trigger internal finish handlers").
    let finished: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM events WHERE event_name = 'inngest/function.finished'",
    )
    .fetch_one(&harness.pool)
    .await
    .unwrap();
    assert_eq!(finished, 1);
    harness.shutdown().await;
}

#[tokio::test]
async fn completed_run_does_not_trigger_its_on_failure_function() {
    let calls: InvokeCalls = Default::default();
    let completes: Reply = Arc::new(|_, _| (200, false, r#"{"ok":true}"#.to_owned()));
    let handler: Reply = Arc::new(|_, _| (200, false, "{}".to_owned()));
    let stub = invoke_stub(calls.clone(), completes, handler);
    let harness = Harness::start_app(stub, Some(0), 1, 4, |sdk| {
        vec![failure_function(
            sdk,
            "svc-function-failure",
            "/child",
            "svc-function",
        )]
    })
    .await;
    harness.wait_status("completed").await;
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert!(path_calls(&calls, "/child").is_empty());
    harness.shutdown().await;
}

// step.waitForSignal. Go: handleGeneratorWaitForSignal writes a pause keyed by
// the signal ID and a timeout item; POST /v1/signals (executor.ResumeSignal)
// resumes it with `{"data":{"signal":<id>,"data":<payload>}}`, the timeout
// resumes it with null.

/// The opcode the TS SDK sends for `step.waitForSignal("wait", {signal, timeout})`.
fn signal_opcode(signal: &str, timeout: &str, conflict: &str) -> String {
    format!(
        r#"[{{"id":"wait","op":"WaitForSignal","name":"{signal}","displayName":"wait","opts":{{"signal":"{signal}","timeout":"{timeout}","conflict":"{conflict}"}},"userland":{{"id":"wait"}}}}]"#
    )
}

/// Every call: (wall-clock ms, request body). A run's first call answers the
/// WaitForSignal opcode, built from its trigger event's data (`signal`,
/// `timeout`, `conflict`); once the request carries the replayed `wait` step
/// the run finishes with `{"done":true}`.
fn signal_stub(calls: Arc<std::sync::Mutex<Vec<(u128, serde_json::Value)>>>) -> Router {
    use axum::response::IntoResponse;
    Router::new().route(
        "/serve",
        post(move |body: axum::body::Bytes| {
            let calls = calls.clone();
            async move {
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_millis();
                let request: serde_json::Value = serde_json::from_slice(&body).unwrap();
                calls.lock().unwrap().push((now, request.clone()));
                let data = &request["event"]["data"];
                let (status, text) = if request["steps"].get("wait").is_some() {
                    (axum::http::StatusCode::OK, r#"{"done":true}"#.to_owned())
                } else {
                    (
                        axum::http::StatusCode::PARTIAL_CONTENT,
                        signal_opcode(
                            data["signal"].as_str().unwrap_or("approve"),
                            data["timeout"].as_str().unwrap_or("30s"),
                            data["conflict"].as_str().unwrap_or(""),
                        ),
                    )
                };
                let mut response = (status, text).into_response();
                for (name, value) in sdk_headers() {
                    response.headers_mut().insert(name, value.parse().unwrap());
                }
                response
            }
        }),
    )
}

/// POST /v1/signals with the given Authorization header value (or none).
async fn send_signal(
    addr: std::net::SocketAddr,
    authorization: Option<&str>,
    body: &str,
) -> (u16, serde_json::Value) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let auth = authorization.map_or(String::new(), |value| format!("Authorization: {value}\r\n"));
    let request = format!(
        "POST /v1/signals HTTP/1.1\r\nHost: {addr}\r\n{auth}Content-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    let status = response.split(' ').nth(1).unwrap().parse().unwrap();
    let body = response.split_once("\r\n\r\n").map_or("", |(_, b)| b);
    (status, serde_json::from_str(body).unwrap_or_default())
}

impl Harness {
    async fn signal(&self, signal: &str, data: serde_json::Value) -> (u16, serde_json::Value) {
        send_signal(
            self.addr,
            Some("Bearer signkey-test-service"),
            &json!({"signal": signal, "data": data}).to_string(),
        )
        .await
    }

    /// Waits until a signal pause exists (cancel pauses exist from schedule).
    async fn wait_signal_pause(&self) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        while !self
            .pauses_for_run(&self.run_id)
            .await
            .iter()
            .any(|pause| pause.signal_id.is_some())
        {
            assert!(
                tokio::time::Instant::now() < deadline,
                "signal pause never created"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// The run's direct Valkey signal pause, if it is still pending.
    async fn signal_pause_state(&self, run_id: &str) -> Option<Pause> {
        self.pauses_for_run(run_id)
            .await
            .into_iter()
            .find(|pause| pause.signal_id.is_some())
    }
}

#[tokio::test]
async fn signal_resumes_the_run_with_the_signal_and_its_data() {
    let calls: Arc<std::sync::Mutex<Vec<(u128, serde_json::Value)>>> = Default::default();
    let harness = Harness::start_custom(
        signal_stub(calls.clone()),
        None,
        1,
        4,
        json!({}),
        json!({"signal": "approve", "timeout": "30s"}),
        |_| vec![],
    )
    .await;
    harness.wait_pause().await;
    let sent_at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis();
    // Unknown signals find nothing; so does a request without credentials.
    let (status, _) = harness.signal("other", json!({})).await;
    assert_eq!(status, 404);
    let (status, _) = send_signal(harness.addr, None, r#"{"signal":"approve"}"#).await;
    assert_eq!(status, 401);
    let (status, _) = send_signal(
        harness.addr,
        Some("Bearer signkey-test-service"),
        "not json",
    )
    .await;
    assert_eq!(status, 400);
    assert!(
        harness.has_pause().await,
        "pending pause should remain present"
    );

    let (status, body) = harness.signal("approve", json!({"ok": true, "n": 5})).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["data"]["run_id"], json!(harness.run_id), "{body}");
    harness.wait_status("completed").await;
    assert_eq!(harness.finish_output().await, json!({"done":true}));
    assert!(!harness.has_pause().await, "resumed pause must be removed");
    {
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(
            calls[1].1["steps"]["wait"],
            json!({"data": {"signal": "approve", "data": {"ok": true, "n": 5}}})
        );
        assert_eq!(calls[1].1["ctx"]["stack"]["stack"], json!(["wait"]));
        assert!(
            calls[1].0 - sent_at < 25_000,
            "resumed {}ms after the signal, not at the 30s timeout",
            calls[1].0 - sent_at
        );
    }
    // The pause is gone: a second signal finds nothing and the timeout is a no-op.
    let (status, _) = harness.signal("approve", json!({})).await;
    assert_eq!(status, 404);
    harness.shutdown().await;
}

#[tokio::test]
async fn signal_timeout_resumes_the_run_with_null() {
    let calls: Arc<std::sync::Mutex<Vec<(u128, serde_json::Value)>>> = Default::default();
    let harness = Harness::start_custom(
        signal_stub(calls.clone()),
        None,
        1,
        4,
        json!({}),
        json!({"signal": "approve", "timeout": "2s"}),
        |_| vec![],
    )
    .await;
    harness.wait_status("completed").await;
    assert!(
        !harness.has_pause().await,
        "timed-out pause must be removed"
    );
    {
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[1].1["steps"]["wait"], serde_json::Value::Null);
        assert!(
            calls[1].0 - calls[0].0 >= 2_000,
            "second call after {}ms, before the 2s timeout",
            calls[1].0 - calls[0].0
        );
    }
    // A signal after the timeout finds nothing (Go: expired pause).
    let (status, _) = harness.signal("approve", json!({})).await;
    assert_eq!(status, 404);
    assert_eq!(calls.lock().unwrap().len(), 2);
    harness.shutdown().await;
}

#[tokio::test]
async fn signal_without_data_resumes_with_null_data() {
    let calls: Arc<std::sync::Mutex<Vec<(u128, serde_json::Value)>>> = Default::default();
    let harness = Harness::start_custom(
        signal_stub(calls.clone()),
        None,
        1,
        4,
        json!({}),
        json!({"signal": "approve"}),
        |_| vec![],
    )
    .await;
    harness.wait_pause().await;
    let (status, body) = send_signal(
        harness.addr,
        Some("Bearer signkey-test-service"),
        r#"{"signal":"approve"}"#,
    )
    .await;
    assert_eq!(status, 200, "{body}");
    harness.wait_status("completed").await;
    assert_eq!(
        calls.lock().unwrap()[1].1["steps"]["wait"],
        json!({"data": {"signal": "approve", "data": null}})
    );
    harness.shutdown().await;
}

#[tokio::test]
async fn second_wait_for_a_pending_signal_fails_its_run() {
    // Go ErrSignalConflict: the run fails at once with a standard error.
    let calls: Arc<std::sync::Mutex<Vec<(u128, serde_json::Value)>>> = Default::default();
    let harness = Harness::start_custom(
        signal_stub(calls.clone()),
        Some(3),
        1,
        4,
        json!({}),
        json!({"signal": "approve"}),
        |_| vec![],
    )
    .await;
    harness.wait_pause().await;
    harness
        .send("svc/event", json!({"signal": "approve"}))
        .await;
    let runs = loop {
        let runs = scheduled_runs(&harness).await;
        if runs.len() == 2 {
            break runs;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let body = harness.wait_run_status(&runs[1], "failed").await;
    assert_eq!(
        body["error"]["message"], "Signal conflict; signal wait already exists for another run",
        "{body}"
    );
    // No retry: the conflicting run called the SDK once.
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(calls.lock().unwrap().len(), 2);
    // The first run still waits for the signal and takes it.
    assert_eq!(harness.signal_pause_state(&runs[1]).await, None);
    assert!(
        harness.has_pause().await,
        "pending pause should remain present"
    );
    let (status, body) = harness.signal("approve", json!({})).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["data"]["run_id"], json!(runs[0]));
    harness.wait_run_status(&runs[0], "completed").await;
    harness.shutdown().await;
}

#[tokio::test]
async fn replacing_wait_takes_over_the_signal() {
    // Go ReplaceSignalOnConflict: the newer wait receives the signal; the
    // superseded one keeps waiting until its own timeout.
    let calls: Arc<std::sync::Mutex<Vec<(u128, serde_json::Value)>>> = Default::default();
    let harness = Harness::start_custom(
        signal_stub(calls.clone()),
        None,
        1,
        4,
        json!({}),
        json!({"signal": "approve", "timeout": "4s"}),
        |_| vec![],
    )
    .await;
    harness.wait_pause().await;
    harness
        .send(
            "svc/event",
            json!({"signal": "approve", "timeout": "30s", "conflict": "replace"}),
        )
        .await;
    let runs = loop {
        let runs = scheduled_runs(&harness).await;
        if runs.len() == 2 {
            break runs;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while harness.signal_pause_state(&runs[1]).await.is_none() {
        assert!(tokio::time::Instant::now() < deadline, "no replacing pause");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let (status, body) = harness.signal("approve", json!({"to": "newer"})).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["data"]["run_id"], json!(runs[1]), "{body}");
    harness.wait_run_status(&runs[1], "completed").await;
    // The first run was not signalled: it times out with null.
    harness.wait_run_status(&runs[0], "completed").await;
    {
        let calls = calls.lock().unwrap();
        let waits: Vec<&serde_json::Value> = calls
            .iter()
            .filter_map(|c| c.1["steps"].get("wait"))
            .collect();
        assert!(waits.contains(&&serde_json::Value::Null), "{waits:?}");
        assert!(
            waits.contains(&&json!({"data": {"signal": "approve", "data": {"to": "newer"}}})),
            "{waits:?}"
        );
    }
    harness.shutdown().await;
}

#[tokio::test]
async fn parallel_signal_wait_resumes_and_discovers_once() {
    // A batch of a planned step and a signal wait: the signal parks like a wait.
    let calls: Calls = Default::default();
    let plan: &'static str = r#"[{"op":"StepPlanned","id":"a","name":"a"},{"id":"wait","op":"WaitForSignal","name":"approve","opts":{"signal":"approve","timeout":"30s"}}]"#;
    let stub = parallel_stub(calls.clone(), plan, |id, _| step_ran(id));
    let harness = Harness::start(stub).await;
    harness.wait_pause().await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        calls.lock().unwrap().len(),
        2,
        "discovery before the signal"
    );
    let (status, body) = harness.signal("approve", json!({"n": 7})).await;
    assert_eq!(status, 200, "{body}");
    assert_completed_once(&harness, &calls, 3).await;
    {
        let calls = calls.lock().unwrap();
        assert_eq!(step_ids(&calls), ["step", "a", "step"]);
        assert_eq!(
            calls[2].1["steps"]["wait"],
            json!({"data": {"signal": "approve", "data": {"n": 7}}})
        );
    }
    harness.shutdown().await;
}

#[tokio::test]
async fn signal_to_a_cancelled_run_finds_nothing() {
    // Go executor.Cancel deletes the run's pauses.
    let calls: Arc<std::sync::Mutex<Vec<(u128, serde_json::Value)>>> = Default::default();
    let harness = Harness::start_custom(
        signal_stub(calls.clone()),
        None,
        1,
        4,
        json!({"cancel": [{"event": "svc/cancel"}]}),
        json!({"signal": "approve"}),
        |_| vec![],
    )
    .await;
    harness.wait_signal_pause().await;
    harness.send("svc/cancel", json!({})).await;
    harness.wait_status("cancelled").await;
    let (status, _) = harness.signal("approve", json!({})).await;
    assert_eq!(status, 404);
    assert_eq!(calls.lock().unwrap().len(), 1);
    harness.shutdown().await;
}

#[tokio::test]
async fn finish_timeout_cancels_a_run_that_is_still_sleeping() {
    // Go handleEagerCancelFinishTimeout: a run that has not finished `finish`
    // after its first execution began is cancelled, even though it is only
    // waiting on a sleep.
    let calls: Arc<std::sync::Mutex<Vec<(u128, serde_json::Value)>>> = Default::default();
    let harness = Harness::start_custom(
        wait_stub(calls.clone(), SLEEP_30S.into()),
        None,
        1,
        4,
        json!({"timeouts": {"finish": "2s"}}),
        json!({}),
        |_| vec![],
    )
    .await;
    let run = harness.run_id.clone();
    harness.wait_held(&run).await;
    let began = tokio::time::Instant::now();
    harness.wait_status("cancelled").await;
    assert!(
        began.elapsed() < Duration::from_secs(10),
        "the finish timeout is 2s, the sleep 30s"
    );
    harness.assert_cancelled_once(&run).await;
    assert_eq!(calls.lock().unwrap().len(), 1);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(harness.run_items(&run).await, vec![]);
    let rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM native_run_timeouts")
        .fetch_one(&harness.pool)
        .await
        .unwrap();
    assert_eq!(rows, 0, "the run's timeouts are removed when it ends");
    harness.shutdown().await;
}

#[tokio::test]
async fn finish_timeout_cancels_ten_in_flight_runs_without_late_overwrite() {
    let flight: Arc<Flight> = Default::default();
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let harness = Harness::start_custom(
        gated_flight_stub(flight.clone(), release.clone()),
        None,
        1,
        16,
        json!({"timeouts": {"finish": "3s"}}),
        serde_json::Value::Null,
        |_| vec![],
    )
    .await;

    let event_ids: Vec<String> = (0..10)
        .map(|index| format!("finish-timeout-event-{index}"))
        .collect();
    let users: Vec<String> = (0..10)
        .map(|index| format!("finish-timeout-user-{index}"))
        .collect();
    for (event_id, user) in event_ids.iter().zip(&users) {
        http_post(
            harness.addr,
            "/e/event-key",
            json!({
                "id": event_id,
                "name": "svc/event",
                "data": {"user": user},
            }),
        )
        .await;
    }

    let runs = wait_runs(&harness, 10).await;
    assert_eq!(runs.len(), 10, "each distinct event schedules one run");
    assert_eq!(
        runs.iter().collect::<std::collections::HashSet<_>>().len(),
        10
    );
    let events = harness.events_named("svc/event").await;
    assert_eq!(events.len(), 10);
    assert_eq!(
        events
            .iter()
            .map(|(event_id, _)| event_id.clone())
            .collect::<std::collections::HashSet<_>>(),
        event_ids.iter().cloned().collect()
    );

    wait_for_flight_total(&flight, 10).await;
    let entered_users = flight
        .begun
        .lock()
        .unwrap()
        .iter()
        .map(|(user, _)| user.clone())
        .collect::<std::collections::HashSet<_>>();
    assert_eq!(entered_users, users.iter().cloned().collect());
    assert_eq!(flight.peak_total.load(Ordering::SeqCst), 10);
    for run_id in &runs {
        let run_id_bytes = ulid::Ulid::from_string(run_id).unwrap().to_bytes();
        let finish_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM function_finishes WHERE run_id = ?")
                .bind(run_id_bytes.as_slice())
                .fetch_one(&harness.pool)
                .await
                .unwrap();
        assert_eq!(
            finish_count, 0,
            "run {run_id} finalized before the gate release"
        );
    }

    let timeout_started = tokio::time::Instant::now();
    for run_id in &runs {
        harness.wait_run_status(run_id, "cancelled").await;
    }
    assert!(
        timeout_started.elapsed() < Duration::from_secs(10),
        "finish timeout cancellation took {:?}",
        timeout_started.elapsed()
    );
    for run_id in &runs {
        assert_finish_timeout_cancelled_run(&harness, run_id).await;
    }

    // Release each detached SDK-side task after its run's terminal cancellation.
    release.add_permits(10);
    wait_for_flight_completions(&flight, 10).await;
    assert_eq!(flight.total.load(Ordering::SeqCst), 0);
    for run_id in &runs {
        harness.wait_run_status(run_id, "cancelled").await;
        assert_finish_timeout_cancelled_run(&harness, run_id).await;
    }
    assert_eq!(scheduled_runs(&harness).await, runs);
    harness.shutdown().await;
}

#[tokio::test]
async fn start_timeout_cancels_a_run_queued_behind_a_concurrency_limit() {
    // Go handleEagerCancelStartTimeout: the second run cannot start within 2s
    // because the function's one slot is busy for 3.5s, so it is cancelled
    // without ever calling the SDK. The first run had started in time and is
    // not affected.
    let flight: Arc<Flight> = Default::default();
    let harness = Harness::start_custom(
        flight_stub(flight.clone(), Duration::from_millis(3500)),
        None,
        1,
        4,
        json!({"concurrency": 1, "timeouts": {"start": "2s"}}),
        json!({}),
        |_| vec![],
    )
    .await;
    harness.send("svc/event", json!({})).await;
    let runs = scheduled_runs(&harness).await;
    assert_eq!(runs.len(), 2);
    harness.wait_run_status(&runs[0], "completed").await;
    harness.wait_run_status(&runs[1], "cancelled").await;
    harness.assert_cancelled_once(&runs[1]).await;
    assert_eq!(flight.begun.lock().unwrap().len(), 1, "one SDK call only");
    harness.shutdown().await;
}

#[tokio::test]
async fn finish_timeout_does_not_affect_a_run_that_finishes_in_time() {
    let flight: Arc<Flight> = Default::default();
    let harness = Harness::start_custom(
        flight_stub(flight.clone(), Duration::from_millis(10)),
        None,
        1,
        4,
        json!({"timeouts": {"start": "1m", "finish": "1m"}}),
        json!({}),
        |_| vec![],
    )
    .await;
    harness.wait_status("completed").await;
    assert!(
        harness
            .events_named("inngest/function.cancelled")
            .await
            .is_empty()
    );
    harness.shutdown().await;
}

async fn singleton_locks(harness: &Harness) -> Vec<String> {
    sqlx::query_scalar("SELECT run_id FROM native_singletons ORDER BY singleton_key")
        .fetch_all(&harness.pool)
        .await
        .unwrap()
}

#[tokio::test]
async fn singleton_skip_drops_events_while_a_run_holds_the_lock() {
    // Go executor.schedule with Singleton mode skip: an event arriving while
    // the function's run is in progress starts no run; once it ends, the next
    // event runs.
    let flight: Arc<Flight> = Default::default();
    let harness = Harness::start_custom(
        flight_stub(flight.clone(), Duration::from_millis(1500)),
        None,
        1,
        4,
        json!({"singleton": {"mode": "skip"}}),
        json!({}),
        |_| vec![],
    )
    .await;
    let first = harness.run_id.clone();
    assert_eq!(singleton_locks(&harness).await, vec![first.clone()]);
    harness.send("svc/event", json!({})).await;
    harness.send("svc/event", json!({})).await;
    assert_eq!(scheduled_runs(&harness).await, vec![first.clone()]);
    harness.wait_run_status(&first, "completed").await;
    assert_eq!(singleton_locks(&harness).await, Vec::<String>::new());
    harness.send("svc/event", json!({})).await;
    let runs = scheduled_runs(&harness).await;
    assert_eq!(runs.len(), 2);
    harness.wait_run_status(&runs[1], "completed").await;
    assert_eq!(flight.begun.lock().unwrap().len(), 2);
    let events: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM events WHERE event_name = 'svc/event'")
            .fetch_one(&harness.pool)
            .await
            .unwrap();
    assert_eq!(events, 4, "skipped events are still accepted");
    harness.shutdown().await;
}

#[tokio::test]
async fn singleton_key_locks_each_key_value_separately() {
    let flight: Arc<Flight> = Default::default();
    let harness = Harness::start_custom(
        flight_stub(flight.clone(), Duration::from_millis(1500)),
        None,
        1,
        4,
        json!({"singleton": {"key": "event.data.user", "mode": "skip"}}),
        json!({"user": "u1"}),
        |_| vec![],
    )
    .await;
    harness.send("svc/event", json!({"user": "u1"})).await;
    harness.send("svc/event", json!({"user": "u2"})).await;
    harness.send("svc/event", json!({"user": "u2"})).await;
    let runs = scheduled_runs(&harness).await;
    assert_eq!(runs.len(), 2, "u1 and u2 each start one run");
    for run in &runs {
        harness.wait_run_status(run, "completed").await;
    }
    assert_eq!(singleton_locks(&harness).await, Vec::<String>::new());
    harness.shutdown().await;
}

#[tokio::test]
async fn singleton_cancel_cancels_the_running_instance_and_starts_the_new_one() {
    // Go SingletonModeCancel: the run holding the lock is cancelled and the
    // new event's run takes the lock.
    let calls: Arc<std::sync::Mutex<Vec<(u128, serde_json::Value)>>> = Default::default();
    let harness = Harness::start_custom(
        wait_stub(calls.clone(), SLEEP_30S.into()),
        None,
        1,
        4,
        json!({"singleton": {"mode": "cancel"}}),
        json!({}),
        |_| vec![],
    )
    .await;
    let first = harness.run_id.clone();
    harness.wait_held(&first).await;
    harness.send("svc/event", json!({})).await;
    let runs = scheduled_runs(&harness).await;
    assert_eq!(runs.len(), 2);
    let second = runs[1].clone();
    harness.wait_run_status(&first, "cancelled").await;
    harness.assert_cancelled_once(&first).await;
    // The new run replaced it as the lock owner and ran to completion (the
    // stub finishes every call after the first).
    let body = harness.wait_run_status(&second, "completed").await;
    assert_eq!(body["output"], json!({"done": true}), "{body}");
    assert_eq!(singleton_locks(&harness).await, Vec::<String>::new());
    harness.shutdown().await;
}

async fn wait_runs(harness: &Harness, count: usize) -> Vec<String> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let runs = scheduled_runs(harness).await;
        if runs.len() >= count {
            return runs;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "only {} of {count} runs were scheduled",
            runs.len()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn debounce_rows(harness: &Harness) -> (i64, i64) {
    let debounces: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM native_debounces")
        .fetch_one(&harness.pool)
        .await
        .unwrap();
    let pointers: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM native_debounce_pointers")
        .fetch_one(&harness.pool)
        .await
        .unwrap();
    (debounces, pointers)
}

#[tokio::test]
async fn debounce_runs_the_function_once_with_the_last_event() {
    // Go Debounce: each event replaces the debounced one and pushes the end of
    // the period out; the function then runs once, with the last event, after
    // the period (plus Go's 50ms buffer and 1s).
    let flight: Arc<Flight> = Default::default();
    let harness = Harness::start_custom(
        flight_stub(flight.clone(), Duration::from_millis(50)),
        None,
        1,
        4,
        json!({"debounce": {"period": "1s"}}),
        serde_json::Value::Null,
        |_| vec![],
    )
    .await;
    let started = std::time::Instant::now();
    for user in ["u1", "u2", "u3"] {
        harness.send("svc/event", json!({"user": user})).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(scheduled_runs(&harness).await.is_empty(), "no run yet");
    assert_eq!(debounce_rows(&harness).await, (1, 1));
    let runs = wait_runs(&harness, 1).await;
    // Last event at ~0.4s + 1s period + 1.05s.
    assert!(
        started.elapsed() >= Duration::from_millis(2_300),
        "{:?}",
        started.elapsed()
    );
    harness.wait_run_status(&runs[0], "completed").await;
    // Only the last event reached the function; all three were recorded.
    let begun: Vec<String> = flight
        .begun
        .lock()
        .unwrap()
        .iter()
        .map(|(user, _)| user.clone())
        .collect();
    assert_eq!(begun, vec!["u3".to_owned()]);
    assert_eq!(debounce_rows(&harness).await, (0, 0));
    let events: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM events WHERE event_name = 'svc/event'")
            .fetch_one(&harness.pool)
            .await
            .unwrap();
    assert_eq!(events, 3);
    assert_eq!(scheduled_runs(&harness).await.len(), 1);
    harness.shutdown().await;
}

#[tokio::test]
async fn debounce_key_debounces_each_key_value_separately() {
    let flight: Arc<Flight> = Default::default();
    let harness = Harness::start_custom(
        flight_stub(flight.clone(), Duration::from_millis(50)),
        None,
        1,
        4,
        json!({"debounce": {"period": "1s", "key": "event.data.user"}}),
        serde_json::Value::Null,
        |_| vec![],
    )
    .await;
    for (user, n) in [("u1", 1), ("u2", 2), ("u1", 3)] {
        harness
            .send("svc/event", json!({"user": user, "n": n}))
            .await;
    }
    assert_eq!(debounce_rows(&harness).await, (2, 2));
    let runs = wait_runs(&harness, 2).await;
    for run in &runs {
        harness.wait_run_status(run, "completed").await;
    }
    let mut data: Vec<(String, i64)> = Vec::new();
    for payload in sqlx::query_scalar::<_, String>("SELECT payload FROM native_outbox")
        .fetch_all(&harness.pool)
        .await
        .unwrap()
    {
        let source = ScheduleSourceV1::from_bytes(payload.as_bytes()).unwrap();
        data.push((
            source.event.data["user"].as_str().unwrap().to_owned(),
            source.event.data["n"].as_f64().unwrap() as i64,
        ));
    }
    data.sort();
    assert_eq!(data, vec![("u1".to_owned(), 3), ("u2".to_owned(), 2)]);
    assert_eq!(debounce_rows(&harness).await, (0, 0));
    harness.shutdown().await;
}

#[tokio::test]
async fn debounce_timeout_stops_events_from_postponing_the_run_forever() {
    // Go: the debounce's lifetime is capped by `timeout`; an event that would
    // push the end of the period past it only extends it to the timeout.
    let flight: Arc<Flight> = Default::default();
    let harness = Harness::start_custom(
        flight_stub(flight.clone(), Duration::from_millis(50)),
        None,
        1,
        4,
        json!({"debounce": {"period": "6s", "timeout": "2s"}}),
        serde_json::Value::Null,
        |_| vec![],
    )
    .await;
    let mut last_event = std::time::Instant::now();
    for _ in 0..5 {
        harness.send("svc/event", json!({"user": "u"})).await;
        last_event = std::time::Instant::now();
        tokio::time::sleep(Duration::from_millis(600)).await;
        if !scheduled_runs(&harness).await.is_empty() {
            break;
        }
    }
    let runs = wait_runs(&harness, 1).await;
    // Without the timeout the run could not start before 6s + 1.05s after the
    // last event.
    assert!(
        last_event.elapsed() < Duration::from_secs(5),
        "{:?}",
        last_event.elapsed()
    );
    harness.wait_run_status(&runs[0], "completed").await;
    harness.shutdown().await;
}

/// An SDK stub that records the `event` and `events` of each request.
fn batch_recording_stub(bodies: Arc<std::sync::Mutex<Vec<serde_json::Value>>>) -> Router {
    Router::new().route(
        "/serve",
        post(move |body: axum::body::Bytes| {
            let bodies = bodies.clone();
            async move {
                bodies
                    .lock()
                    .unwrap()
                    .push(serde_json::from_slice(&body).unwrap());
                (axum::http::StatusCode::OK, SDK_HEADERS, r#"{"done":true}"#)
            }
        }),
    )
}

fn users(request: &serde_json::Value) -> Vec<String> {
    request["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|event| event["data"]["user"].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test]
async fn a_full_batch_runs_the_function_once_with_all_its_events() {
    // Go AppendAndScheduleBatch: the event that fills the batch starts it; the
    // SDK gets every event, and `event` is the first.
    let bodies: Arc<std::sync::Mutex<Vec<serde_json::Value>>> = Default::default();
    let harness = Harness::start_custom(
        batch_recording_stub(bodies.clone()),
        None,
        1,
        4,
        json!({"batchEvents": {"maxSize": 3, "timeout": "60s"}}),
        serde_json::Value::Null,
        |_| vec![],
    )
    .await;
    harness.send("svc/event", json!({"user": "u1"})).await;
    harness.send("svc/event", json!({"user": "u2"})).await;
    assert!(
        scheduled_runs(&harness).await.is_empty(),
        "the batch is not full"
    );
    harness.send("svc/event", json!({"user": "u3"})).await;
    let runs = scheduled_runs(&harness).await;
    assert_eq!(runs.len(), 1);
    harness.wait_run_status(&runs[0], "completed").await;
    {
        let bodies = bodies.lock().unwrap();
        assert_eq!(bodies.len(), 1);
        assert_eq!(users(&bodies[0]), ["u1", "u2", "u3"]);
        assert_eq!(bodies[0]["event"]["data"]["user"], "u1");
    }
    let open: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM native_batches")
        .fetch_one(&harness.pool)
        .await
        .unwrap();
    assert_eq!(open, 0);
    let events: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM events WHERE event_name = 'svc/event'")
            .fetch_one(&harness.pool)
            .await
            .unwrap();
    assert_eq!(events, 3);
    harness.shutdown().await;
}

#[tokio::test]
async fn a_batch_runs_with_the_events_it_has_when_its_timeout_passes() {
    let bodies: Arc<std::sync::Mutex<Vec<serde_json::Value>>> = Default::default();
    let harness = Harness::start_custom(
        batch_recording_stub(bodies.clone()),
        None,
        1,
        4,
        json!({"batchEvents": {"maxSize": 10, "timeout": "2s"}}),
        serde_json::Value::Null,
        |_| vec![],
    )
    .await;
    let started = std::time::Instant::now();
    harness.send("svc/event", json!({"user": "u1"})).await;
    harness.send("svc/event", json!({"user": "u2"})).await;
    tokio::time::sleep(Duration::from_millis(1_000)).await;
    assert!(scheduled_runs(&harness).await.is_empty());
    let runs = wait_runs(&harness, 1).await;
    // The timeout counts from the first event.
    assert!(started.elapsed() >= Duration::from_millis(1_900));
    harness.wait_run_status(&runs[0], "completed").await;
    assert_eq!(users(&bodies.lock().unwrap()[0]), ["u1", "u2"]);
    // A later event starts a new batch, which a single event can also fill.
    harness.send("svc/event", json!({"user": "u3"})).await;
    let runs = wait_runs(&harness, 2).await;
    harness.wait_run_status(&runs[1], "completed").await;
    assert_eq!(users(&bodies.lock().unwrap()[1]), ["u3"]);
    harness.shutdown().await;
}

#[tokio::test]
async fn batch_key_and_condition_choose_which_events_batch_together() {
    let bodies: Arc<std::sync::Mutex<Vec<serde_json::Value>>> = Default::default();
    let harness = Harness::start_custom(
        batch_recording_stub(bodies.clone()),
        None,
        1,
        4,
        json!({"batchEvents": {
            "maxSize": 2, "timeout": "60s", "key": "event.data.user", "if": "event.data.batch == true"
        }}),
        serde_json::Value::Null,
        |_| vec![],
    )
    .await;
    harness
        .send("svc/event", json!({"user": "u1", "batch": true}))
        .await;
    harness
        .send("svc/event", json!({"user": "u2", "batch": true}))
        .await;
    // Not eligible for batching: runs at once, on its own.
    harness
        .send("svc/event", json!({"user": "solo", "batch": false}))
        .await;
    let runs = wait_runs(&harness, 1).await;
    harness.wait_run_status(&runs[0], "completed").await;
    assert_eq!(users(&bodies.lock().unwrap()[0]), ["solo"]);
    // The second u1 event fills the u1 batch; u2 is still waiting.
    harness
        .send("svc/event", json!({"user": "u1", "batch": true}))
        .await;
    let runs = wait_runs(&harness, 2).await;
    harness.wait_run_status(&runs[1], "completed").await;
    assert_eq!(users(&bodies.lock().unwrap()[1]), ["u1", "u1"]);
    let open: Vec<String> = sqlx::query_scalar("SELECT batch_key FROM native_batches")
        .fetch_all(&harness.pool)
        .await
        .unwrap();
    assert_eq!(open, ["u2"]);
    harness.shutdown().await;
}
