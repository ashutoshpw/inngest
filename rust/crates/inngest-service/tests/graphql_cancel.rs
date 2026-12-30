//! Direct-only GraphQL cancellation uses the retained schedule authority and
//! the native cancel wake path, rather than the legacy REST status no-op.
mod support;

use axum::{Router, http::StatusCode, response::IntoResponse, routing::post as axum_post};
use inngest_service::{Config, ServiceSession, ShutdownContext, ValkeyConfig};
use serde_json::{Value, json};
use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use support::Store;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::oneshot,
};
use ulid::Ulid;

const SIGNING_KEY: &str = "signkey-graphql-cancel";
const SLEEP_STEP: &str = r#"[{"id":"1bf3a0f1c5e2e7d4a9c85d1b6a3e9d2f7c4b8a0e","op":"Sleep","name":"1h","displayName":"nap","userland":{"id":"nap"}}]"#;

async fn post(addr: SocketAddr, path: &str, body: Value) -> String {
    let body = body.to_string();
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let request = format!(
        "POST {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {SIGNING_KEY}\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.unwrap();
    String::from_utf8(response).unwrap()
}

async fn graph(addr: SocketAddr, run_id: &str) -> Value {
    let response = post(
        addr,
        "/v0/gql",
        json!({
            "query":"mutation Cancel($runID: ULID!) { cancelRun(runID: $runID) { id status } }",
            "variables":{"runID":run_id}
        }),
    )
    .await;
    let (headers, body) = response
        .split_once("\r\n\r\n")
        .expect("GraphQL response has HTTP headers");
    assert!(headers.starts_with("HTTP/1.1 200"), "{headers}");
    let body: Value = serde_json::from_str(body).expect("GraphQL response is JSON");
    assert!(body.get("errors").is_none(), "{body}");
    body["data"]["cancelRun"].clone()
}

async fn graph_rerun(addr: SocketAddr, run_id: &str) -> String {
    graph_rerun_with_debug(addr, run_id, None, None).await
}

async fn graph_rerun_with_debug(
    addr: SocketAddr,
    run_id: &str,
    debug_session_id: Option<&str>,
    debug_run_id: Option<&str>,
) -> String {
    let response = post(
        addr,
        "/v0/gql",
        json!({
            "query":"mutation Rerun($runID: ULID!, $debugSessionID: ULID, $debugRunID: ULID) { rerun(runID: $runID, debugSessionID: $debugSessionID, debugRunID: $debugRunID) }",
            "variables":{
                "runID":run_id,
                "debugSessionID":debug_session_id,
                "debugRunID":debug_run_id
            }
        }),
    )
    .await;
    let (headers, body) = response
        .split_once("\r\n\r\n")
        .expect("GraphQL response has HTTP headers");
    assert!(headers.starts_with("HTTP/1.1 200"), "{headers}");
    let body: Value = serde_json::from_str(body).expect("GraphQL response is JSON");
    assert!(body.get("errors").is_none(), "{body}");
    body["data"]["rerun"]
        .as_str()
        .expect("rerun returns a new ULID")
        .to_owned()
}

async fn graph_run_trace(addr: SocketAddr, run_id: &str) -> Value {
    let response = post(
        addr,
        "/v0/gql",
        json!({
            "query":"query RunTrace($runID: String!) { runTrace(runID: $runID) { debugSessionID debugRunID childrenSpans { debugSessionID debugRunID childrenSpans { debugSessionID debugRunID } } } }",
            "variables":{"runID":run_id}
        }),
    )
    .await;
    let (headers, body) = response
        .split_once("\r\n\r\n")
        .expect("GraphQL response has HTTP headers");
    assert!(headers.starts_with("HTTP/1.1 200"), "{headers}");
    let body: Value = serde_json::from_str(body).expect("GraphQL response is JSON");
    assert!(body.get("errors").is_none(), "{body}");
    body["data"]["runTrace"].clone()
}

async fn graph_rerun_from_step(
    addr: SocketAddr,
    run_id: &str,
    step_id: &str,
    input: Option<&str>,
) -> Value {
    let response = post(
        addr,
        "/v0/gql",
        json!({
            "query":"mutation Rerun($runID: ULID!, $fromStep: RerunFromStepInput) { rerun(runID: $runID, fromStep: $fromStep) }",
            "variables":{
                "runID":run_id,
                "fromStep":{
                    "stepID":step_id,
                    "input":input,
                }
            }
        }),
    )
    .await;
    let (headers, body) = response
        .split_once("\r\n\r\n")
        .expect("GraphQL response has HTTP headers");
    assert!(headers.starts_with("HTTP/1.1 200"), "{headers}");
    serde_json::from_str(body).expect("GraphQL response is JSON")
}

#[tokio::test]
async fn cancel_run_mutation_cancels_and_replays_a_sleeping_direct_run() {
    let calls = Arc::new(AtomicUsize::new(0));
    let sdk_calls = calls.clone();
    let sdk_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sdk_addr = sdk_listener.local_addr().unwrap();
    let sdk = tokio::spawn(async move {
        let app = Router::new().route(
            "/serve",
            axum_post(move || {
                let sdk_calls = sdk_calls.clone();
                async move {
                    sdk_calls.fetch_add(1, Ordering::SeqCst);
                    let mut response = (StatusCode::PARTIAL_CONTENT, SLEEP_STEP).into_response();
                    response
                        .headers_mut()
                        .insert("x-inngest-sdk", "js:v3.0.0".parse().unwrap());
                    response
                        .headers_mut()
                        .insert("x-inngest-req-version", "2".parse().unwrap());
                    response
                        .headers_mut()
                        .insert("content-type", "application/json".parse().unwrap());
                    response
                }
            }),
        );
        axum::serve(sdk_listener, app).await.unwrap();
    });

    let store = Store::start().await;
    let dir = tempfile::tempdir().unwrap();
    let sqlite_path = dir.path().join("graphql-cancel.sqlite");
    let config = Config {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        server_kind: inngest_service::ServerKind::Cloud,
        sqlite_path: sqlite_path.clone(),
        signing_key: SIGNING_KEY.into(),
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
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let shutdown = ShutdownContext::new();
    let mut session = ServiceSession::new_direct(shutdown);
    assert!(
        session
            .initialize(&config, std::future::pending())
            .await
            .unwrap()
    );
    session.start_dispatcher();
    session.set_queue_workers(5);
    session
        .start_worker(
            &config,
            sdk_transport::sdk_http::AddressPolicy::AllowLoopback,
        )
        .unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let service = tokio::spawn(async move {
        session
            .serve(listener, async move {
                let _ = stopped.await;
            })
            .await
            .unwrap();
        session.close().await.unwrap();
    });

    let sdk_url = format!("http://{sdk_addr}/serve");
    let registered = post(
        addr,
        "/fn/register",
        json!({
            "v":"1",
            "url":sdk_url,
            "deployType":"ping",
            "sdk":"js:v3.0.0",
            "framework":"test",
            "appName":"graphql-cancel-app",
            "functions":[{
                "id":"graphql-cancel-function",
                "name":"GraphQL Cancel Function",
                "triggers":[{"event":"graphql/cancel"}],
                "steps":{"step":{"id":"step", "name":"step", "runtime":{"url":format!("http://{sdk_addr}/serve")}}}
            }],
            "headers":{},
            "capabilities":{}
        }),
    )
    .await;
    assert!(registered.starts_with("HTTP/1.1 200"), "{registered}");
    let accepted = post(
        addr,
        "/e/event-key",
        json!({"id":"graphql-cancel-event", "name":"graphql/cancel", "data":{}}),
    )
    .await;
    assert!(accepted.starts_with("HTTP/1.1 200"), "{accepted}");

    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&format!("sqlite://{}", sqlite_path.display()))
        .await
        .unwrap();
    let run_id = tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            if calls.load(Ordering::SeqCst) == 1 {
                let bytes: Vec<u8> = sqlx::query_scalar(
                    "SELECT run_id FROM function_runs ORDER BY rowid DESC LIMIT 1",
                )
                .fetch_one(&pool)
                .await
                .unwrap();
                break Ulid::from_bytes(bytes.try_into().unwrap()).to_string();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the direct worker did not call the SDK");
    tokio::time::sleep(Duration::from_millis(100)).await;

    let cancelled = graph(addr, &run_id).await;
    assert_eq!(cancelled["id"], run_id);
    assert_eq!(cancelled["status"], "CANCELLED");
    let replayed = graph(addr, &run_id).await;
    assert_eq!(replayed["status"], "CANCELLED");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "cancel replay called the SDK"
    );

    let (finish_status, finish_count, remaining_cancel_pause): (String, i64, i64) = sqlx::query_as(
        "SELECT f.status,
                (SELECT count(*) FROM function_finishes same_run WHERE same_run.run_id = f.run_id),
                (SELECT count(*) FROM native_pauses p
                 WHERE p.run_id = ? AND p.step_id = 'cancel:graphql' AND p.cancel = 1)
         FROM function_finishes f WHERE f.run_id = ?",
    )
    .bind(&run_id)
    .bind(Ulid::from_string(&run_id).unwrap().to_bytes().as_slice())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(finish_status, "Cancelled");
    assert_eq!(
        finish_count, 1,
        "cancel replay wrote multiple finalizations"
    );
    // The consumed cancel pause is removed in the same terminal transaction.
    assert_eq!(remaining_cancel_pause, 0);

    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), service)
        .await
        .expect("direct service should stop")
        .unwrap();
    sdk.abort();
}

#[tokio::test]
async fn rerun_mutation_schedules_completed_direct_runs_and_preserves_chain_root() {
    const COMPLETE: &str = r#"[{"op":"RunComplete","data":{"done":true}}]"#;
    let calls = Arc::new(AtomicUsize::new(0));
    let sdk_calls = calls.clone();
    let sdk_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sdk_addr = sdk_listener.local_addr().unwrap();
    let sdk = tokio::spawn(async move {
        let app = Router::new().route(
            "/serve",
            axum_post(move || {
                let sdk_calls = sdk_calls.clone();
                async move {
                    sdk_calls.fetch_add(1, Ordering::SeqCst);
                    let mut response = (StatusCode::PARTIAL_CONTENT, COMPLETE).into_response();
                    response
                        .headers_mut()
                        .insert("x-inngest-sdk", "js:v3.0.0".parse().unwrap());
                    response
                        .headers_mut()
                        .insert("x-inngest-req-version", "2".parse().unwrap());
                    response
                        .headers_mut()
                        .insert("content-type", "application/json".parse().unwrap());
                    response
                }
            }),
        );
        axum::serve(sdk_listener, app).await.unwrap();
    });

    let store = Store::start().await;
    let dir = tempfile::tempdir().unwrap();
    let sqlite_path = dir.path().join("graphql-rerun.sqlite");
    let config = Config {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        server_kind: inngest_service::ServerKind::Cloud,
        sqlite_path: sqlite_path.clone(),
        signing_key: SIGNING_KEY.into(),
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
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut session = ServiceSession::new_direct(ShutdownContext::new());
    assert!(
        session
            .initialize(&config, std::future::pending())
            .await
            .unwrap()
    );
    session.start_dispatcher();
    session.set_queue_workers(5);
    session
        .start_worker(
            &config,
            sdk_transport::sdk_http::AddressPolicy::AllowLoopback,
        )
        .unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let service = tokio::spawn(async move {
        session
            .serve(listener, async move {
                let _ = stopped.await;
            })
            .await
            .unwrap();
        session.close().await.unwrap();
    });

    let sdk_url = format!("http://{sdk_addr}/serve");
    let registered = post(
        addr,
        "/fn/register",
        json!({
            "v":"1",
            "url":sdk_url,
            "deployType":"ping",
            "sdk":"js:v3.0.0",
            "framework":"test",
            "appName":"graphql-rerun-app",
            "functions":[{
                "id":"00000000-0000-4000-a000-000000000033",
                "name":"GraphQL Rerun Function",
                "triggers":[{"event":"graphql/rerun"}],
                "steps":{"step":{"id":"step", "name":"step", "runtime":{"url":format!("http://{sdk_addr}/serve")}}}
            }],
            "headers":{},
            "capabilities":{}
        }),
    )
    .await;
    assert!(registered.starts_with("HTTP/1.1 200"), "{registered}");
    let accepted = post(
        addr,
        "/e/event-key",
        json!({"id":"graphql-rerun-event", "name":"graphql/rerun", "data":{"x":1}}),
    )
    .await;
    assert!(accepted.starts_with("HTTP/1.1 200"), "{accepted}");

    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&format!("sqlite://{}", sqlite_path.display()))
        .await
        .unwrap();
    let completed = wait_completed_run(&pool, &calls, 1).await;

    let debug_session_id = Ulid::new().to_string();
    let debug_run_id = Ulid::new().to_string();
    let first_rerun = graph_rerun_with_debug(
        addr,
        &completed,
        Some(&debug_session_id),
        Some(&debug_run_id),
    )
    .await;
    assert_ne!(first_rerun, completed);
    let first_status = wait_completed_run(&pool, &calls, 2).await;
    assert_eq!(first_status, first_rerun);
    let first_payload: String =
        sqlx::query_scalar("SELECT payload FROM native_outbox WHERE dedupe_key = ?")
            .bind(format!("schedule:{first_rerun}"))
            .fetch_one(&pool)
            .await
            .unwrap();
    let first_source: Value = serde_json::from_str(&first_payload).unwrap();
    assert_eq!(first_source["v"], 3);
    assert_eq!(first_source["rerun"]["source_run_id"], completed);
    assert_eq!(first_source["rerun"]["original_run_id"], completed);
    assert_eq!(first_source["debug_session_id"], debug_session_id);
    assert_eq!(first_source["debug_run_id"], debug_run_id);
    let first_trace = graph_run_trace(addr, &first_rerun).await;
    assert_eq!(first_trace["debugSessionID"], debug_session_id);
    assert_eq!(first_trace["debugRunID"], debug_run_id);
    let child_spans = first_trace["childrenSpans"].as_array().unwrap();
    assert!(!child_spans.is_empty());
    for child in child_spans {
        assert_eq!(child["debugSessionID"], debug_session_id);
        assert_eq!(child["debugRunID"], debug_run_id);
        for nested in child["childrenSpans"].as_array().unwrap() {
            assert_eq!(nested["debugSessionID"], debug_session_id);
            assert_eq!(nested["debugRunID"], debug_run_id);
        }
    }
    let first_original: Vec<u8> =
        sqlx::query_scalar("SELECT original_run_id FROM function_runs WHERE run_id = ?")
            .bind(
                Ulid::from_string(&first_rerun)
                    .unwrap()
                    .to_bytes()
                    .as_slice(),
            )
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        Ulid::from_bytes(first_original.try_into().unwrap()).to_string(),
        completed
    );

    let second_rerun = graph_rerun(addr, &first_rerun).await;
    assert_ne!(second_rerun, first_rerun);
    let second_status = wait_completed_run(&pool, &calls, 3).await;
    assert_eq!(second_status, second_rerun);
    let second_payload: String =
        sqlx::query_scalar("SELECT payload FROM native_outbox WHERE dedupe_key = ?")
            .bind(format!("schedule:{second_rerun}"))
            .fetch_one(&pool)
            .await
            .unwrap();
    let second_source: Value = serde_json::from_str(&second_payload).unwrap();
    assert_eq!(second_source["rerun"]["source_run_id"], first_rerun);
    assert_eq!(second_source["rerun"]["original_run_id"], completed);
    assert!(second_source.get("debug_session_id").is_none());
    assert!(second_source.get("debug_run_id").is_none());
    assert_eq!(calls.load(Ordering::SeqCst), 3);

    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), service)
        .await
        .expect("direct service should stop")
        .unwrap();
    sdk.abort();
}

#[tokio::test]
async fn rerun_from_step_replays_prior_output_and_input_without_partial_missing_step_write() {
    const FIRST_STEP: &str = r#"[{"op":"StepRun","id":"step-one","name":"duplicate step name","data":{"value":"replayed"}}]"#;
    const SECOND_STEP: &str =
        r#"[{"op":"StepRun","id":"step-two","name":"duplicate step name","data":{"done":true}}]"#;
    const COMPLETE: &str = r#"[{"op":"RunComplete","data":{"done":true}}]"#;

    let calls = Arc::new(AtomicUsize::new(0));
    let requests = Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
    let sdk_calls = calls.clone();
    let sdk_requests = requests.clone();
    let sdk_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sdk_addr = sdk_listener.local_addr().unwrap();
    let sdk = tokio::spawn(async move {
        let app = Router::new().route(
            "/serve",
            axum_post(move |body: axum::body::Bytes| {
                let sdk_calls = sdk_calls.clone();
                let sdk_requests = sdk_requests.clone();
                async move {
                    sdk_requests
                        .lock()
                        .unwrap()
                        .push(serde_json::from_slice(&body).unwrap());
                    let call = sdk_calls.fetch_add(1, Ordering::SeqCst);
                    let response_body = match call {
                        0 => FIRST_STEP,
                        1 => SECOND_STEP,
                        _ => COMPLETE,
                    };
                    let mut response = (StatusCode::PARTIAL_CONTENT, response_body).into_response();
                    response
                        .headers_mut()
                        .insert("x-inngest-sdk", "js:v3.0.0".parse().unwrap());
                    response
                        .headers_mut()
                        .insert("x-inngest-req-version", "2".parse().unwrap());
                    response
                        .headers_mut()
                        .insert("content-type", "application/json".parse().unwrap());
                    response
                }
            }),
        );
        axum::serve(sdk_listener, app).await.unwrap();
    });

    let store = Store::start().await;
    let dir = tempfile::tempdir().unwrap();
    let sqlite_path = dir.path().join("graphql-rerun-from-step.sqlite");
    let config = Config {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        server_kind: inngest_service::ServerKind::Cloud,
        sqlite_path: sqlite_path.clone(),
        signing_key: SIGNING_KEY.into(),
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
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut session = ServiceSession::new_direct(ShutdownContext::new());
    assert!(
        session
            .initialize(&config, std::future::pending())
            .await
            .unwrap()
    );
    session.start_dispatcher();
    session.set_queue_workers(5);
    session
        .start_worker(
            &config,
            sdk_transport::sdk_http::AddressPolicy::AllowLoopback,
        )
        .unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let service = tokio::spawn(async move {
        session
            .serve(listener, async move {
                let _ = stopped.await;
            })
            .await
            .unwrap();
        session.close().await.unwrap();
    });

    let sdk_url = format!("http://{sdk_addr}/serve");
    let registered = post(
        addr,
        "/fn/register",
        json!({
            "v":"1",
            "url":sdk_url,
            "deployType":"ping",
            "sdk":"js:v3.0.0",
            "framework":"test",
            "appName":"graphql-rerun-from-step-app",
            "functions":[{
                "id":"00000000-0000-4000-a000-000000000034",
                "name":"GraphQL From Step Function",
                "triggers":[{"event":"graphql/rerun-from-step"}],
                "steps":{"step":{"id":"step-one", "name":"first step", "runtime":{"url":format!("http://{sdk_addr}/serve")}}}
            }],
            "headers":{},
            "capabilities":{}
        }),
    )
    .await;
    assert!(registered.starts_with("HTTP/1.1 200"), "{registered}");
    let accepted = post(
        addr,
        "/e/event-key",
        json!({"id":"graphql-rerun-from-step-event", "name":"graphql/rerun-from-step", "data":{"x":1}}),
    )
    .await;
    assert!(accepted.starts_with("HTTP/1.1 200"), "{accepted}");

    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&format!("sqlite://{}", sqlite_path.display()))
        .await
        .unwrap();
    let original = wait_completed_run(&pool, &calls, 3).await;
    let before: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM function_runs),
                (SELECT count(*) FROM native_outbox WHERE kind = 'schedule_run')",
    )
    .fetch_one(&pool)
    .await
    .unwrap();

    let missing = graph_rerun_from_step(addr, &original, "missing-step", None).await;
    assert!(missing.get("errors").is_some(), "{missing}");
    let after_missing: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM function_runs),
                (SELECT count(*) FROM native_outbox WHERE kind = 'schedule_run')",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(after_missing, before, "missing step wrote a partial rerun");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        3,
        "missing step reached the SDK"
    );

    let ambiguous = graph_rerun_from_step(addr, &original, "duplicate step name", None).await;
    assert!(ambiguous.get("errors").is_some(), "{ambiguous}");
    let after_ambiguous: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM function_runs),
                (SELECT count(*) FROM native_outbox WHERE kind = 'schedule_run')",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        after_ambiguous, before,
        "ambiguous step name wrote a partial rerun"
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        3,
        "ambiguous step reached the SDK"
    );

    let input = r#"[{"override":"from-step"}]"#;
    let rerun_response = graph_rerun_from_step(addr, &original, "step-two", Some(input)).await;
    assert!(rerun_response.get("errors").is_none(), "{rerun_response}");
    let rerun_id = rerun_response["data"]["rerun"]
        .as_str()
        .expect("fromStep rerun returns a new ULID")
        .to_owned();
    assert_ne!(rerun_id, original);
    let completed_rerun = wait_completed_run(&pool, &calls, 4).await;
    assert_eq!(completed_rerun, rerun_id);

    let payload: String =
        sqlx::query_scalar("SELECT payload FROM native_outbox WHERE dedupe_key = ?")
            .bind(format!("schedule:{rerun_id}"))
            .fetch_one(&pool)
            .await
            .unwrap();
    let source: Value = serde_json::from_str(&payload).unwrap();
    assert_eq!(source["from_step"]["step_id"], "step-two");
    assert_eq!(source["from_step"]["steps"][0]["id"], "step-one");
    assert_eq!(
        source["from_step"]["steps"][0]["data"],
        json!({"data":{"value":"replayed"}})
    );
    assert_eq!(
        source["from_step"]["input"],
        json!([{"override":"from-step"}])
    );

    {
        let captured = requests.lock().unwrap();
        assert_eq!(captured.len(), 4);
        let rerun_request = &captured[3];
        assert_eq!(rerun_request["ctx"]["run_id"], rerun_id);
        assert_eq!(rerun_request["ctx"]["step_id"], "step-one");
        assert_eq!(rerun_request["ctx"]["stack"]["stack"], json!(["step-one"]));
        assert_eq!(
            rerun_request["steps"]["step-one"],
            json!({"data":{"value":"replayed"}})
        );
        assert_eq!(
            rerun_request["steps"]["step-two"],
            json!({"input":[{"override":"from-step"}]})
        );
    }

    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), service)
        .await
        .expect("direct service should stop")
        .unwrap();
    sdk.abort();
}

async fn wait_completed_run(
    pool: &sqlx::SqlitePool,
    calls: &AtomicUsize,
    expected_calls: usize,
) -> String {
    let result = tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            if calls.load(Ordering::SeqCst) >= expected_calls {
                let bytes: Vec<u8> = sqlx::query_scalar(
                    "SELECT run_id FROM function_runs ORDER BY rowid DESC LIMIT 1",
                )
                .fetch_one(pool)
                .await
                .unwrap();
                let id = Ulid::from_bytes(bytes.try_into().unwrap());
                let status: String =
                    sqlx::query_scalar("SELECT status FROM native_run_status WHERE run_id = ?")
                        .bind(id.to_bytes().as_slice())
                        .fetch_one(pool)
                        .await
                        .unwrap();
                if status == "completed" {
                    return id.to_string();
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    match result {
        Ok(run_id) => run_id,
        Err(_) => {
            let states: Vec<(String, String, String)> = sqlx::query_as(
                "SELECT hex(fr.run_id), COALESCE(n.status, 'missing'),
                        COALESCE(n.blocked_reason, '<null>')
                 FROM function_runs fr LEFT JOIN native_run_status n ON n.run_id = fr.run_id
                 ORDER BY fr.rowid",
            )
            .fetch_all(pool)
            .await
            .unwrap_or_default();
            let outboxes: Vec<(String, String, String, String, String, String, String)> =
                sqlx::query_as(
                    "SELECT dedupe_key, kind, COALESCE(outcome, '<null>'), CAST(attempts AS TEXT),
                        COALESCE(recovery_halt, '<null>'), COALESCE(last_error, '<null>'),
                        COALESCE(prepared_sha256, '<null>')
                 FROM native_outbox WHERE kind = 'schedule_run' ORDER BY id",
                )
                .fetch_all(pool)
                .await
                .unwrap_or_default();
            panic!(
                "rerun did not complete: expected {expected_calls} SDK calls, observed {}; run states={states:?}; schedule outboxes={outboxes:?}",
                calls.load(Ordering::SeqCst)
            );
        }
    }
}
