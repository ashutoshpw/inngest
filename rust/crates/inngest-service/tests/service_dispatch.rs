//! The running service drains accepted outbox rows into Valkey, runs stepless
//! functions through the worker, and stops with both.
use axum::{Router, http::HeaderMap, routing::post};
use inngest_service::{Config, ServiceSession, ShutdownContext, ValkeyConfig};
use native_step_state::schedule::ScheduleSourceV1;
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
        },
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let context = ShutdownContext::new();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let mut session = ServiceSession::new(context.clone());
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
