//! End-to-end async checkpoint ingress for direct-owned queue requests.
use axum::{
    Router,
    body::Bytes,
    extract::State,
    http::{Method, StatusCode},
    routing::any,
};
use inngest_service::{Config, ServiceSession, ShutdownContext, ValkeyConfig};
use native_step_state::queue_store::QueueKeys;
use redis::{AsyncCommands, Script};
use serde_json::{Value, json};
use sqlx::sqlite::SqlitePoolOptions;
use std::{
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{net::TcpListener as TokioTcpListener, task::JoinHandle};

mod support;
use support::Store;

const SIGNING_KEY: &str = "signkey-checkpoint-api";

#[derive(Clone)]
struct CheckpointSdk {
    service_addr: SocketAddr,
    client: reqwest::Client,
    statuses: Arc<Mutex<Vec<StatusCode>>>,
    executed: Arc<AtomicUsize>,
}

async fn scripted_sdk(
    State(state): State<CheckpointSdk>,
    method: Method,
    body: Bytes,
) -> axum::http::Response<axum::body::Body> {
    if method == Method::PUT || method == Method::GET {
        return sdk_response(StatusCode::OK, "{}".into());
    }
    if method != Method::POST {
        return sdk_response(StatusCode::METHOD_NOT_ALLOWED, "{}".into());
    }
    let request: Value = match serde_json::from_slice(&body) {
        Ok(request) => request,
        Err(_) => return sdk_response(StatusCode::BAD_REQUEST, "{}".into()),
    };
    let context = &request["ctx"];
    let Some(run_id) = context["run_id"].as_str() else {
        return sdk_response(StatusCode::BAD_REQUEST, "{}".into());
    };
    let Some(function_id) = context["fn_id"].as_str() else {
        return sdk_response(StatusCode::BAD_REQUEST, "{}".into());
    };
    let Some(queue_item_ref) = context["qi_id"].as_str() else {
        return sdk_response(StatusCode::BAD_REQUEST, "{}".into());
    };
    let Some(request_id) = context["request_id"].as_str() else {
        return sdk_response(StatusCode::BAD_REQUEST, "{}".into());
    };
    let Some(generation_id) = context["generation_id"].as_i64() else {
        return sdk_response(StatusCode::BAD_REQUEST, "{}".into());
    };

    // A forged request ID for the same live job must not write state.
    let checkpoint = |request_id: &str, data: Value| {
        json!({
            "run_id": run_id,
            "fn_id": function_id,
            "qi_id": queue_item_ref,
            "request_id": request_id,
            "generation_id": generation_id,
            "steps": [{
                "op": "StepRun",
                "id": "checkpointed-step",
                "name": "checkpointed step",
                "data": data,
                "timing": {"a": 1_700_000_000_000_000_000_i64, "b": 1_000_000_i64}
            }],
            "ts": chrono::Utc::now().timestamp_millis()
        })
    };
    let url = |path: &str| format!("http://{}{path}", state.service_addr);
    let send = |path: String, payload: Value| {
        let client = state.client.clone();
        async move {
            let response = client
                .post(path)
                .bearer_auth(SIGNING_KEY)
                .header("content-type", "application/json")
                .body(payload.to_string())
                .send()
                .await?;
            let status = response.status();
            if !status.is_success() {
                eprintln!(
                    "checkpoint test request returned {status}: {}",
                    response.text().await.unwrap_or_default()
                );
            }
            Ok::<_, reqwest::Error>(status)
        }
    };

    let path = format!("/v1/checkpoint/{run_id}/async");
    let stale = match send(
        url(&path),
        checkpoint("stale-request-id", json!({"ignored": true})),
    )
    .await
    {
        Ok(status) => status,
        Err(_) => return sdk_response(StatusCode::BAD_GATEWAY, "{}".into()),
    };
    let first = match send(url(&path), checkpoint(request_id, json!({"ok": true}))).await {
        Ok(status) => status,
        Err(_) => return sdk_response(StatusCode::BAD_GATEWAY, "{}".into()),
    };
    let retry = match send(
        url(&format!("/v1/http/runs/{run_id}/async")),
        checkpoint(request_id, json!({"ok": true})),
    )
    .await
    {
        Ok(status) => status,
        Err(_) => return sdk_response(StatusCode::BAD_GATEWAY, "{}".into()),
    };
    let conflicting_retry =
        match send(url(&path), checkpoint(request_id, json!({"ok": false}))).await {
            Ok(status) => status,
            Err(_) => return sdk_response(StatusCode::BAD_GATEWAY, "{}".into()),
        };
    *state.statuses.lock().unwrap() = vec![stale, first, retry, conflicting_retry];
    state.executed.fetch_add(1, Ordering::SeqCst);
    if stale != StatusCode::CONFLICT
        || first != StatusCode::OK
        || retry != StatusCode::OK
        || conflicting_retry != StatusCode::OK
    {
        return sdk_response(StatusCode::INTERNAL_SERVER_ERROR, "{}".into());
    }
    sdk_response(
        StatusCode::PARTIAL_CONTENT,
        r#"[{"op":"RunComplete","data":{"done":true}}]"#.into(),
    )
}

fn sdk_response(status: StatusCode, body: String) -> axum::http::Response<axum::body::Body> {
    axum::http::Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .header("x-inngest-sdk", "inngest-js:v3.0.0")
        .header("x-inngest-req-version", "2")
        .body(axum::body::Body::from(body))
        .unwrap()
}

async fn post(addr: SocketAddr, path: &str, body: Value) -> StatusCode {
    reqwest::Client::new()
        .post(format!("http://{addr}{path}"))
        .bearer_auth(SIGNING_KEY)
        .header("content-type", "application/json")
        .body(body.to_string())
        .send()
        .await
        .unwrap()
        .status()
}

fn lease_id(expires_at_ms: u64) -> String {
    ulid::Ulid::from_parts(expires_at_ms, 7).to_string()
}

async fn register_fence(
    connection: &mut redis::aio::MultiplexedConnection,
    keys: &QueueKeys,
    job_id: &str,
    generation: i64,
    request_id: &str,
    lease: &str,
) -> i64 {
    let script = Script::new(include_str!("../src/checkpoint_register_dispatch.lua"));
    script
        .key(format!("{{{}}}:checkpoint:async:{job_id}", keys.prefix))
        .key(keys.queue_item())
        .arg(format!("{generation}\n{request_id}"))
        .arg(job_id)
        .arg(generation)
        .arg(lease)
        .arg("01ARZ3NDEKTSV4RRFFQ69G5FAV")
        .arg("11111111-1111-4111-8111-111111111111")
        .arg("22222222-2222-4222-8222-222222222222")
        .arg("33333333-3333-4333-8333-333333333333")
        .arg("44444444-4444-4444-8444-444444444444")
        .arg(30_000)
        .invoke_async(connection)
        .await
        .unwrap()
}

async fn validate_fence(
    connection: &mut redis::aio::MultiplexedConnection,
    keys: &QueueKeys,
    job_id: &str,
    generation: i64,
    request_id: &str,
) -> Option<String> {
    let script = Script::new(include_str!("../src/checkpoint_validate_dispatch.lua"));
    script
        .key(format!("{{{}}}:checkpoint:async:{job_id}", keys.prefix))
        .key(keys.queue_item())
        .arg(format!("{generation}\n{request_id}"))
        .arg(job_id)
        .arg(generation)
        .arg("01ARZ3NDEKTSV4RRFFQ69G5FAV")
        .arg("11111111-1111-4111-8111-111111111111")
        .arg("22222222-2222-4222-8222-222222222222")
        .arg("33333333-3333-4333-8333-333333333333")
        .arg("44444444-4444-4444-8444-444444444444")
        .invoke_async(connection)
        .await
        .unwrap()
}

async fn reset_fence(
    connection: &mut redis::aio::MultiplexedConnection,
    keys: &QueueKeys,
    job_id: &str,
    generation: i64,
    request_id: &str,
    lease: &str,
) -> i64 {
    let script = Script::new(include_str!("../src/checkpoint_reset_attempts.lua"));
    script
        .key(format!("{{{}}}:checkpoint:async:{job_id}", keys.prefix))
        .key(keys.queue_item())
        .arg(format!("{generation}\n{request_id}"))
        .arg(job_id)
        .arg(generation)
        .arg("01ARZ3NDEKTSV4RRFFQ69G5FAV")
        .arg("11111111-1111-4111-8111-111111111111")
        .arg("22222222-2222-4222-8222-222222222222")
        .arg("33333333-3333-4333-8333-333333333333")
        .arg("44444444-4444-4444-8444-444444444444")
        .arg(lease)
        .invoke_async(connection)
        .await
        .unwrap()
}

#[tokio::test]
async fn checkpoint_dispatch_takeover_and_expired_lease_are_fenced_atomically() {
    let store = Store::start().await;
    let keys = QueueKeys::default();
    let job_id = "checkpoint-fence-job";
    let generation = 9_i64;
    let identity = json!({
        "runID":"01ARZ3NDEKTSV4RRFFQ69G5FAV",
        "wID":"11111111-1111-4111-8111-111111111111",
        "aID":"22222222-2222-4222-8222-222222222222",
        "wsID":"33333333-3333-4333-8333-333333333333",
        "appID":"44444444-4444-4444-8444-444444444444"
    });
    let mut connection = store.connection().await;
    let future_lease = lease_id(chrono::Utc::now().timestamp_millis() as u64 + 60_000);
    let queue_item = |lease: &str, item_generation, attempts| {
        json!({
            "id":job_id, "genID":item_generation, "leaseID":lease,
            "wfID":"11111111-1111-4111-8111-111111111111",
            "wsID":"33333333-3333-4333-8333-333333333333",
            "data":{"wsID":"33333333-3333-4333-8333-333333333333", "identifier":identity, "atts":attempts}
        })
        .to_string()
    };
    let _: () = connection
        .hset(
            keys.queue_item(),
            job_id,
            queue_item(&future_lease, generation, 7),
        )
        .await
        .unwrap();

    assert_eq!(
        register_fence(
            &mut connection,
            &keys,
            job_id,
            generation,
            "old-request",
            &future_lease
        )
        .await,
        1
    );
    let new_generation = generation + 1;
    let new_lease = lease_id(chrono::Utc::now().timestamp_millis() as u64 + 60_000);
    let _: () = connection
        .hset(
            keys.queue_item(),
            job_id,
            queue_item(&new_lease, new_generation, 7),
        )
        .await
        .unwrap();
    assert_eq!(
        register_fence(
            &mut connection,
            &keys,
            job_id,
            new_generation,
            "new-request",
            &new_lease
        )
        .await,
        1
    );
    assert_eq!(
        register_fence(
            &mut connection,
            &keys,
            job_id,
            generation,
            "old-request",
            &future_lease
        )
        .await,
        0,
        "a delayed old callback cannot replace the new generation's fence"
    );
    assert_eq!(
        validate_fence(&mut connection, &keys, job_id, generation, "old-request").await,
        None,
        "a late callback must lose its request token after takeover"
    );
    assert_eq!(
        reset_fence(
            &mut connection,
            &keys,
            job_id,
            generation,
            "old-request",
            &future_lease
        )
        .await,
        -1
    );
    assert_eq!(
        validate_fence(
            &mut connection,
            &keys,
            job_id,
            new_generation,
            "new-request"
        )
        .await,
        Some(new_lease.clone())
    );
    let renewed_lease = lease_id(chrono::Utc::now().timestamp_millis() as u64 + 90_000);
    let _: () = connection
        .hset(
            keys.queue_item(),
            job_id,
            queue_item(&renewed_lease, new_generation, 7),
        )
        .await
        .unwrap();
    assert_eq!(
        reset_fence(
            &mut connection,
            &keys,
            job_id,
            new_generation,
            "new-request",
            &new_lease
        )
        .await,
        -1,
        "reset attempts must fence against the exact current lease"
    );
    assert_eq!(
        validate_fence(
            &mut connection,
            &keys,
            job_id,
            new_generation,
            "new-request"
        )
        .await,
        Some(renewed_lease.clone())
    );
    assert_eq!(
        reset_fence(
            &mut connection,
            &keys,
            job_id,
            new_generation,
            "new-request",
            &renewed_lease
        )
        .await,
        1
    );

    let expired_lease = lease_id(chrono::Utc::now().timestamp_millis().saturating_sub(1) as u64);
    let _: () = connection
        .hset(
            keys.queue_item(),
            job_id,
            queue_item(&expired_lease, new_generation, 7),
        )
        .await
        .unwrap();
    assert_eq!(
        register_fence(
            &mut connection,
            &keys,
            job_id,
            new_generation,
            "expired-request",
            &expired_lease
        )
        .await,
        0
    );
    assert_eq!(
        validate_fence(
            &mut connection,
            &keys,
            job_id,
            new_generation,
            "new-request"
        )
        .await,
        None
    );
    assert_eq!(
        reset_fence(
            &mut connection,
            &keys,
            job_id,
            new_generation,
            "new-request",
            &expired_lease
        )
        .await,
        -1
    );
    let item: String = connection.hget(keys.queue_item(), job_id).await.unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&item).unwrap()["data"]["atts"],
        7
    );
}

async fn stop_service(
    stop: tokio::sync::oneshot::Sender<()>,
    service: JoinHandle<Result<(), String>>,
) {
    let _ = stop.send(());
    service.await.unwrap().unwrap();
}

#[tokio::test]
async fn direct_async_checkpoint_is_fenced_idempotent_and_visible_in_readback() {
    let store = Store::start().await;
    let dir = tempfile::tempdir().unwrap();
    let sqlite = dir.path().join("checkpoint-api.sqlite");
    let config = Config {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        server_kind: inngest_service::ServerKind::Cloud,
        sqlite_path: sqlite.clone(),
        signing_key: SIGNING_KEY.into(),
        event_keys: vec!["checkpoint-event-key".into()],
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

    let listener = TokioTcpListener::bind("127.0.0.1:0").await.unwrap();
    let service_addr = listener.local_addr().unwrap();
    let shutdown = ShutdownContext::new();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let mut session = ServiceSession::new_direct(shutdown);
    session.set_queue_workers(5);
    assert!(
        session
            .initialize(&config, std::future::pending())
            .await
            .unwrap()
    );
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

    let sdk_listener = TokioTcpListener::bind("127.0.0.1:0").await.unwrap();
    let sdk_addr = sdk_listener.local_addr().unwrap();
    let statuses = Arc::new(Mutex::new(Vec::new()));
    let executed = Arc::new(AtomicUsize::new(0));
    let sdk_statuses = statuses.clone();
    let sdk_executed = executed.clone();
    let sdk_task = tokio::spawn(async move {
        axum::serve(
            sdk_listener,
            Router::new()
                .route("/serve", any(scripted_sdk))
                .with_state(CheckpointSdk {
                    service_addr,
                    client: reqwest::Client::new(),
                    statuses: sdk_statuses,
                    executed: sdk_executed,
                }),
        )
        .await
        .unwrap();
    });

    let url = format!("http://{sdk_addr}/serve");
    let registration = post(
        service_addr,
        "/fn/register",
        json!({
            "v":"1", "url":url.clone(), "deployType":"ping", "sdk":"js:v3.0.0",
            "framework":"test", "appName":"checkpoint-api",
            "functions":[{"id":"checkpoint-api-function", "name":"Checkpoint API Function",
                "retries":0, "triggers":[{"event":"checkpoint/api.started"}],
                "steps":{"step":{"id":"step", "name":"step", "runtime":{"url":url}}}}],
            "headers":{}, "capabilities":{}
        }),
    )
    .await;
    assert_eq!(registration, StatusCode::OK);
    let event = post(
        service_addr,
        "/e/checkpoint-event-key",
        json!({"id":"checkpoint-api-event", "name":"checkpoint/api.started", "data":{}}),
    )
    .await;
    assert_eq!(event, StatusCode::OK);

    let pool = SqlitePoolOptions::new()
        .max_connections(2)
        .connect(&format!("sqlite://{}", sqlite.display()))
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    let mut last_status = None;
    let (run_bytes, status): (Vec<u8>, String) = loop {
        if let Some(row) = sqlx::query_as::<_, (Vec<u8>, String)>(
            "SELECT run_id, status FROM native_run_status ORDER BY rowid DESC LIMIT 1",
        )
        .fetch_optional(&pool)
        .await
        .unwrap()
        {
            last_status = Some(row.1.clone());
            if row.1 == "completed" {
                break row;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "checkpointed direct run did not complete; last status {:?}; SDK calls {}; checkpoint statuses {:?}",
            last_status,
            executed.load(Ordering::SeqCst),
            *statuses.lock().unwrap()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(status, "completed");
    let run_id = ulid::Ulid::from_bytes(run_bytes.try_into().unwrap()).to_string();
    let response = reqwest::Client::new()
        .get(format!("http://{service_addr}/v0/runs/{run_id}/actions"))
        .bearer_auth(SIGNING_KEY)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let actions: Value = serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
    assert_eq!(actions["checkpointed-step"], json!({"data":{"ok":true}}));
    assert_eq!(executed.load(Ordering::SeqCst), 1);
    assert_eq!(
        *statuses.lock().unwrap(),
        vec![
            StatusCode::CONFLICT,
            StatusCode::OK,
            StatusCode::OK,
            StatusCode::OK
        ]
    );
    let trace_status: Option<String> = sqlx::query_scalar(
        "SELECT status FROM spans WHERE run_id = ? AND name = 'executor.step'
         AND attributes LIKE '%\"step.id\":\"checkpointed-step\"%' LIMIT 1",
    )
    .bind(&run_id)
    .fetch_optional(&pool)
    .await
    .unwrap();
    assert_eq!(trace_status.as_deref(), Some("Completed"));

    stop_service(stop, service).await;
    sdk_task.abort();
}
