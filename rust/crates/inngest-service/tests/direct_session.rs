//! Opt-in ServiceSession lifecycle over one durable native keyspace.
use axum::{
    Router,
    body::Bytes,
    extract::State,
    http::{Method, StatusCode},
    routing::any,
};
use inngest_service::{Config, ServiceSession, ShutdownContext, ValkeyConfig};
use serde_json::{Value, json};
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

#[derive(Clone)]
struct ScriptState(Arc<AtomicUsize>);

async fn scripted_sdk(
    State(state): State<ScriptState>,
    method: Method,
    _body: Bytes,
) -> axum::http::Response<axum::body::Body> {
    let response = if method == Method::GET {
        r#"{"ok":true}"#
    } else {
        match state.0.fetch_add(1, Ordering::SeqCst) {
            0 => r#"[{"op":"StepRun","id":"first","name":"first","data":{"ok":true}}]"#,
            1 => r#"[{"id":"nap","op":"Sleep","name":"1s","displayName":"nap"}]"#,
            _ => r#"[{"op":"RunComplete","data":{"done":true}}]"#,
        }
    };
    axum::http::Response::builder()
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

async fn post(addr: std::net::SocketAddr, path: &str, body: Value) -> String {
    let body = body.to_string();
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let request = format!(
        "POST {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer signkey-direct-session\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    response
}

async fn get(addr: std::net::SocketAddr, path: &str) -> String {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let request = format!(
        "GET {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer signkey-direct-session\r\n\
         Connection: close\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    response
}

#[tokio::test]
async fn direct_session_runs_sdk_and_reuses_store_keyspace_after_restart() {
    let store = Store::start().await;
    let dir = tempfile::tempdir().unwrap();
    let sqlite = dir.path().join("direct-session.sqlite");
    let config = Config {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        server_kind: inngest_service::ServerKind::Cloud,
        sqlite_path: sqlite.clone(),
        signing_key: "signkey-direct-session".into(),
        event_keys: vec!["direct-event-key".into()],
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

    let calls = Arc::new(AtomicUsize::new(0));
    let served_calls = calls.clone();
    let sdk_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sdk_addr = sdk_listener.local_addr().unwrap();
    let sdk_task = tokio::spawn(async move {
        axum::serve(
            sdk_listener,
            Router::new()
                .route("/serve", any(scripted_sdk))
                .with_state(ScriptState(served_calls)),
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
    let error = session
        .start_worker(
            &config,
            sdk_transport::sdk_http::AddressPolicy::AllowLoopback,
        )
        .expect_err("a worker pool below the Go scan threshold must be rejected");
    assert!(error.contains("at least 5 workers"), "{error}");
    session.set_queue_workers(5);
    session.start_dispatcher();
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

    let url = format!("http://{sdk_addr}/serve");
    post(
        addr,
        "/fn/register",
        json!({
            "v":"1", "url":url.clone(), "deployType":"ping", "sdk":"js:v3.0.0",
            "framework":"test", "appName":"direct-session",
            "functions":[{"id":"direct-session-function", "name":"Direct Session Function",
                "retries":0, "triggers":[{"event":"direct/session.started"}],
                "steps":{"step":{"id":"step", "name":"step", "runtime":{"url":url}}}}],
            "headers":{}, "capabilities":{}
        }),
    )
    .await;
    post(
        addr,
        "/e/direct-event-key",
        json!({"id":"direct-session-event", "name":"direct/session.started", "data":{}}),
    )
    .await;

    let pool = SqlitePoolOptions::new()
        .max_connections(2)
        .connect(&format!("sqlite://{}", sqlite.display()))
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(12);
    loop {
        let status: Option<String> = sqlx::query_scalar(
            "SELECT status FROM native_run_status WHERE status = 'completed' ORDER BY rowid DESC LIMIT 1",
        )
        .fetch_optional(&pool)
        .await
        .unwrap();
        if status.is_some() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "direct SDK run did not complete"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    let run_bytes: Vec<u8> = sqlx::query_scalar(
        "SELECT run_id FROM native_run_status WHERE status = 'completed' ORDER BY rowid DESC LIMIT 1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let run_bytes: [u8; 16] = run_bytes.try_into().unwrap();
    let run_id = ulid::Ulid::from_bytes(run_bytes).to_string();
    let actions = get(addr, &format!("/v0/runs/{run_id}/actions")).await;
    let body = actions.split_once("\r\n\r\n").map_or("", |(_, body)| body);
    let actions: Value = serde_json::from_str(body).unwrap();
    assert_eq!(actions["first"], json!({"data": {"ok": true}}));
    let store_id: String =
        sqlx::query_scalar("SELECT store_id FROM native_direct_store WHERE singleton = 1")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(uuid::Uuid::parse_str(&store_id).is_ok());

    stop.send(()).unwrap();
    service.await.unwrap().unwrap();
    sdk_task.abort();

    let mut restarted = ServiceSession::new_direct(ShutdownContext::new());
    assert!(
        restarted
            .initialize(&config, std::future::pending())
            .await
            .unwrap()
    );
    let restarted_id: String =
        sqlx::query_scalar("SELECT store_id FROM native_direct_store WHERE singleton = 1")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(restarted_id, store_id);
    restarted.close().await.unwrap();
}
