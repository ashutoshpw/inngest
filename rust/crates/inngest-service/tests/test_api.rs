use axum::{Router, http::HeaderMap, routing::post};
use inngest_service::{Config, ServiceSession, ShutdownContext, ValkeyConfig};
use native_step_state::schedule::ScheduleSourceV1;
use sdk_transport::sdk_http::AddressPolicy;
use serde_json::{Value, json};
use sqlx::sqlite::SqlitePoolOptions;
use std::{
    ffi::OsString,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};

mod support;
use support::Store;

struct TestMode(Option<OsString>);

impl TestMode {
    fn set(value: &str) -> Self {
        let previous = std::env::var_os("TEST_MODE");
        // This integration-test binary contains one test and uses no other
        // process-wide environment mutation while the service is running.
        unsafe { std::env::set_var("TEST_MODE", value) };
        Self(previous)
    }
}

impl Drop for TestMode {
    fn drop(&mut self) {
        match self.0.take() {
            Some(value) => unsafe { std::env::set_var("TEST_MODE", value) },
            None => unsafe { std::env::remove_var("TEST_MODE") },
        }
    }
}

struct RunningService {
    addr: std::net::SocketAddr,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    task: Option<JoinHandle<Result<(), String>>>,
}

impl RunningService {
    async fn stop(mut self) {
        self.stop.take().unwrap().send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), self.task.take().unwrap())
            .await
            .expect("service shutdown timed out")
            .unwrap()
            .unwrap();
    }
}

impl Drop for RunningService {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
    }
}

async fn start_service(store: &Store, sqlite_path: &Path, worker: bool) -> RunningService {
    let config = Config {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        server_kind: inngest_service::ServerKind::Cloud,
        sqlite_path: sqlite_path.to_path_buf(),
        signing_key: "signkey-test-api".into(),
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
    let mut session = ServiceSession::new(ShutdownContext::new());
    assert!(
        session
            .initialize(&config, std::future::pending())
            .await
            .unwrap()
    );
    if worker {
        session.start_dispatcher();
        session.start_cron_scheduler();
        session
            .start_worker(&config, AddressPolicy::AllowLoopback)
            .unwrap();
    }
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        session
            .serve(listener, async move {
                let _ = stopped.await;
            })
            .await
            .map_err(|error| error.to_string())?;
        session.close().await
    });
    RunningService {
        addr,
        stop: Some(stop),
        task: Some(task),
    }
}

async fn start_direct_dispatcher(store: &Store, sqlite_path: &Path) -> RunningService {
    let config = Config {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        server_kind: inngest_service::ServerKind::Cloud,
        sqlite_path: sqlite_path.to_path_buf(),
        signing_key: "signkey-test-api".into(),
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
    let mut session = ServiceSession::new_direct(ShutdownContext::new());
    session.set_queue_workers(5);
    assert!(
        session
            .initialize(&config, std::future::pending())
            .await
            .unwrap()
    );
    session.start_dispatcher();
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        session
            .serve(listener, async move {
                let _ = stopped.await;
            })
            .await
            .map_err(|error| error.to_string())?;
        session.close().await
    });
    RunningService {
        addr,
        stop: Some(stop),
        task: Some(task),
    }
}

async fn request(
    addr: std::net::SocketAddr,
    method: &str,
    path: &str,
    body: Option<Value>,
    signed: bool,
) -> (u16, String) {
    let body = body.map_or_else(String::new, |value| value.to_string());
    let authorization = if signed {
        "Authorization: Bearer signkey-test-api\r\n"
    } else {
        ""
    };
    let content_type = if body.is_empty() {
        ""
    } else {
        "Content-Type: application/json\r\n"
    };
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\n{authorization}{content_type}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    let status = head
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    (status, body.to_owned())
}

async fn json_request(
    addr: std::net::SocketAddr,
    method: &str,
    path: &str,
    body: Option<Value>,
    signed: bool,
) -> (u16, Value) {
    let (status, body) = request(addr, method, path, body, signed).await;
    (status, serde_json::from_str(&body).unwrap_or(Value::Null))
}

#[tokio::test]
async fn test_api_gating_responses_pause_queue_size_and_cancel() {
    let _test_mode = TestMode::set("false");
    let store = Store::start().await;
    let dir = tempfile::tempdir().unwrap();

    let disabled = start_service(&store, &dir.path().join("disabled.sqlite"), false).await;
    let (status, _) = request(disabled.addr, "GET", "/test", None, false).await;
    assert_eq!(status, 404);
    let (status, _) = request(disabled.addr, "POST", "/test/reset", None, false).await;
    assert_eq!(status, 404);
    disabled.stop().await;

    unsafe { std::env::set_var("TEST_MODE", "true") };
    let sqlite_path = dir.path().join("enabled.sqlite");
    let enabled = start_service(&store, &sqlite_path, true).await;

    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&format!("sqlite://{}", sqlite_path.display()))
        .await
        .unwrap();
    sqlx::query("CREATE TABLE reset_sentinel (value TEXT NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO reset_sentinel (value) VALUES ('preserve')")
        .execute(&pool)
        .await
        .unwrap();
    let reset_key = format!("testapi:reset-sentinel:{}", uuid::Uuid::new_v4());
    let mut redis = store.connection().await;
    let _: () = redis::cmd("SET")
        .arg(&reset_key)
        .arg("preserve")
        .query_async(&mut redis)
        .await
        .unwrap();

    for path in ["/test", "/test/"] {
        let (status, body) = request(enabled.addr, "GET", path, None, false).await;
        assert_eq!(status, 200, "{path}");
        assert_eq!(body, "OK");
    }
    let (status, body) = request(enabled.addr, "POST", "/test/function/pause", None, false).await;
    assert_eq!((status, body.as_str()), (400, "Invalid fnId"));
    let (status, body) = request(
        enabled.addr,
        "POST",
        "/test/function/pause?fnId=bad",
        None,
        false,
    )
    .await;
    assert_eq!((status, body.as_str()), (400, "Invalid fnId"));
    let (status, _) = request(
        enabled.addr,
        "GET",
        "/test/queue/function-queue-size",
        None,
        false,
    )
    .await;
    assert_eq!(status, 400);
    let (status, body) = request(
        enabled.addr,
        "GET",
        "/test/queue/function-queue-size?accountId=10000000-0000-4000-8000-000000000002&fnId=bad",
        None,
        false,
    )
    .await;
    assert_eq!((status, body.as_str()), (400, "Invalid fnId"));
    let (status, body) = request(
        enabled.addr,
        "POST",
        "/test/function/runs/cancel?accountId=bad&fnId=bad&runId=bad",
        None,
        false,
    )
    .await;
    assert_eq!((status, body.as_str()), (400, "Invalid accountId"));
    let (status, body) = request(
        enabled.addr,
        "POST",
        "/test/function/runs/cancel?accountId=10000000-0000-4000-8000-000000000002&fnId=bad&runId=bad",
        None,
        false,
    )
    .await;
    assert_eq!((status, body.as_str()), (400, "Invalid fnId"));
    let (status, body) = request(
        enabled.addr,
        "POST",
        "/test/function/runs/cancel?accountId=10000000-0000-4000-8000-000000000002&fnId=10000000-0000-4000-8000-000000000001&runId=bad",
        None,
        false,
    )
    .await;
    assert_eq!((status, body.as_str()), (400, "Invalid runId"));
    let (status, body) = request(enabled.addr, "POST", "/test/reset", None, false).await;
    assert_eq!((status, body.as_str()), (200, "ok"));
    let sql_sentinel: String = sqlx::query_scalar("SELECT value FROM reset_sentinel LIMIT 1")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(sql_sentinel, "preserve");
    let redis_sentinel: String = redis::cmd("GET")
        .arg(&reset_key)
        .query_async(&mut redis)
        .await
        .unwrap();
    assert_eq!(redis_sentinel, "preserve");
    let (status, _) = request(enabled.addr, "GET", "/test/reset", None, false).await;
    assert_eq!(status, 405);

    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let stub = Router::new().route(
        "/serve",
        post(move |_: HeaderMap| {
            let counter = counter.clone();
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                (
                    [
                        ("x-inngest-sdk", "js:v3.0.0"),
                        ("x-inngest-req-version", "1"),
                    ],
                    r#"{"ok":true}"#,
                )
            }
        }),
    );
    let sdk_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sdk_addr = sdk_listener.local_addr().unwrap();
    let sdk_task = tokio::spawn(async move { axum::serve(sdk_listener, stub).await.unwrap() });

    let (status, _) = request(
        enabled.addr,
        "POST",
        "/fn/register",
        Some(json!({
            "v":"1", "url":format!("http://{sdk_addr}/serve"), "deployType":"ping",
            "sdk":"js:v3.0.0", "framework":"test", "appName":"test-api",
            "functions":[{"id":"paused-function", "name":"Paused Function",
                "triggers":[{"event":"svc/event"}],
                "steps":{"step":{"id":"step", "name":"step", "runtime":{"url":format!("http://{sdk_addr}/serve")}}}}],
            "headers":{}, "capabilities":{}
        })),
        true,
    )
    .await;
    assert_eq!(status, 200);

    let function_id: String =
        sqlx::query_scalar("SELECT id FROM functions WHERE slug = 'paused-function'")
            .fetch_one(&pool)
            .await
            .unwrap();
    let (status, body) = request(
        enabled.addr,
        "POST",
        &format!("/test/function/pause?fnId={function_id}"),
        None,
        false,
    )
    .await;
    assert_eq!((status, body.as_str()), (200, "OK"));

    let (status, _) = request(
        enabled.addr,
        "POST",
        "/e/event-key",
        Some(json!({"id":"evt-paused", "name":"svc/event", "data":{}})),
        true,
    )
    .await;
    assert_eq!(status, 200);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let source = loop {
        let payload = sqlx::query_scalar::<_, String>(
            "SELECT payload FROM native_outbox WHERE kind = 'schedule_run' ORDER BY id DESC LIMIT 1",
        )
        .fetch_optional(&pool)
        .await
        .unwrap();
        if let Some(payload) = payload {
            break ScheduleSourceV1::from_bytes(payload.as_bytes()).unwrap();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "event was not scheduled"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    let account_id = source.identity.account_id;
    let run_id = source.identity.run_id;
    let queue_path =
        format!("/test/queue/function-queue-size?accountId={account_id}&fnId={function_id}");
    let queue_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let (status, body) = json_request(enabled.addr, "GET", &queue_path, None, false).await;
        assert_eq!(status, 200, "{body}");
        if body["count"] == 1 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < queue_deadline,
            "paused run did not remain queued: {body}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0, "paused function ran");

    let cancel_path = format!(
        "/test/function/runs/cancel?accountId={account_id}&fnId={function_id}&runId={run_id}"
    );
    let (status, body) = request(enabled.addr, "POST", &cancel_path, None, false).await;
    assert_eq!((status, body.as_str()), (200, "OK"));

    let status_deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let (status, body) = json_request(
            enabled.addr,
            "GET",
            &format!("/native/v1/runs/{run_id}"),
            None,
            true,
        )
        .await;
        if status == 200 && body["status"] == "cancelled" {
            break;
        }
        assert!(
            tokio::time::Instant::now() < status_deadline,
            "paused run was not cancelled: {status} {body}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let (status, body) = json_request(enabled.addr, "GET", &queue_path, None, false).await;
    assert_eq!(status, 200);
    assert_eq!(body["count"], 0);
    assert_eq!(calls.load(Ordering::SeqCst), 0, "cancelled run called SDK");

    enabled.stop().await;
    pool.close().await;

    // The test queue-size/cancel endpoints must use the namespace selected by
    // direct mode. Without a consumer, the scheduled item stays ready so the
    // endpoint's queue count and cancellation wake can be inspected directly.
    let direct_path = dir.path().join("direct-enabled.sqlite");
    let direct = start_direct_dispatcher(&store, &direct_path).await;
    let direct_pool = SqlitePoolOptions::new()
        .max_connections(2)
        .connect(&format!("sqlite://{}", direct_path.display()))
        .await
        .unwrap();
    let direct_url = format!("http://{sdk_addr}/serve");
    let (status, body) = request(
        direct.addr,
        "POST",
        "/fn/register",
        Some(json!({
            "v":"1", "url":direct_url, "deployType":"ping",
            "sdk":"js:v3.0.0", "framework":"test", "appName":"direct-test-api",
            "functions":[{"id":"direct-paused-function", "name":"Direct Paused Function",
                "triggers":[{"event":"svc/direct-event"}],
                "steps":{"step":{"id":"step", "name":"step", "runtime":{"url":format!("http://{sdk_addr}/serve")}}}}],
            "headers":{}, "capabilities":{}
        })),
        true,
    )
    .await;
    assert_eq!(status, 200, "{body}");
    let direct_function_id: String =
        sqlx::query_scalar("SELECT id FROM functions WHERE slug = 'direct-paused-function'")
            .fetch_one(&direct_pool)
            .await
            .unwrap();
    let (status, _) = request(
        direct.addr,
        "POST",
        "/e/event-key",
        Some(json!({"id":"evt-direct-paused", "name":"svc/direct-event", "data":{}})),
        true,
    )
    .await;
    assert_eq!(status, 200);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let direct_source = loop {
        let payload = sqlx::query_scalar::<_, String>(
            "SELECT payload FROM native_outbox WHERE kind = 'schedule_run' ORDER BY id DESC LIMIT 1",
        )
        .fetch_optional(&direct_pool)
        .await
        .unwrap();
        if let Some(payload) = payload {
            break ScheduleSourceV1::from_bytes(payload.as_bytes()).unwrap();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "direct event was not scheduled"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    let direct_account_id = direct_source.identity.account_id;
    let direct_run_id = direct_source.identity.run_id;
    let direct_queue_path = format!(
        "/test/queue/function-queue-size?accountId={direct_account_id}&fnId={direct_function_id}"
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let (status, body) =
            json_request(direct.addr, "GET", &direct_queue_path, None, false).await;
        assert_eq!(status, 200, "{body}");
        if body["count"] == 1 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "direct ready queue was not visible through test API: {body}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let (status, body) = request(
        direct.addr,
        "POST",
        &format!(
            "/test/function/runs/cancel?accountId={direct_account_id}&fnId={direct_function_id}&runId={direct_run_id}"
        ),
        None,
        false,
    )
    .await;
    assert_eq!((status, body.as_str()), (200, "OK"));

    let store_id: String =
        sqlx::query_scalar("SELECT store_id FROM native_direct_store WHERE singleton = 1")
            .fetch_one(&direct_pool)
            .await
            .unwrap();
    let queue_keys = native_step_state::queue_store::QueueKeys {
        prefix: format!("rust-direct:{store_id}:queue"),
    };
    let mut direct_redis = store.connection().await;
    let wake_exists: bool = redis::cmd("EXISTS")
        .arg(queue_keys.run_cancel_wake(&direct_run_id))
        .query_async(&mut direct_redis)
        .await
        .unwrap();
    assert!(
        wake_exists,
        "direct cancel endpoint did not write native wake"
    );
    let (status, body) = json_request(direct.addr, "GET", &direct_queue_path, None, false).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["count"], 1, "cancel wake keeps the ready item queued");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "direct test API invoked SDK"
    );
    direct.stop().await;
    direct_pool.close().await;
    sdk_task.abort();
}
