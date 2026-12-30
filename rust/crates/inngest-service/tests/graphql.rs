use axum::{
    Router,
    body::{Body, Bytes},
    extract::State,
    http::{Request, Response, StatusCode, header},
    response::IntoResponse,
    routing::post,
};
use base64::Engine as _;
use inngest_service::{
    AppState, Config, ServerKind, ValkeyConfig,
    connect_gateway::{DevConnectGateway, DevConnectGatewayOptions},
    direct_worker::{DirectRequestAdapter, DirectRunOutcome},
    executor::Executor,
    schedule_dispatch::effect_dispatch::direct_terminal::{
        DirectTerminalEnd, DirectTerminalFinalizer,
    },
};
use native_step_state::{
    pause_store::{PauseKeys, PauseStore},
    queue_consumer::{ConsumerOptions, Retry, RunError, consume},
    queue_item::Item,
    queue_store::{QueueKeys, QueueStore},
    run_state::{RunStateKeys, RunStateStore},
    terminal::TerminalOutputV1,
};
use sdk_transport::sdk_http::AddressPolicy;
use serde_json::{Value, json};
use sqlx::sqlite::SqlitePoolOptions;
use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::oneshot;
use tower::ServiceExt;
use ulid::Ulid;
mod support;
use support::Store;

const SIGNING_KEY: &str = "signkey-test-graphql";
const APP_ID: &str = "00000000-0000-4000-8000-000000000001";
const FUNCTION_ID: &str = "00000000-0000-4000-8000-000000000002";
const SECOND_APP_ID: &str = "00000000-0000-4000-8000-000000000003";
const ARCHIVED_APP_ID: &str = "00000000-0000-4000-8000-000000000004";
const ARCHIVED_PARENT_FUNCTION_ID: &str = "00000000-0000-4000-8000-000000000005";
const ARCHIVED_FUNCTION_ID: &str = "00000000-0000-4000-8000-000000000006";
const DEV_UI_COREAPI: &str = include_str!("../../../../ui/apps/dev-server-ui/src/coreapi.ts");

#[tokio::test]
async fn legacy_get_event_ui_query_reads_run_fields_and_pending_queue_count() {
    let store = Store::start().await;
    let dir = tempfile::tempdir().unwrap();
    let sqlite_path = dir.path().join("graphql-legacy-event.sqlite");
    let state = AppState::open(&Config {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        server_kind: ServerKind::Cloud,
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
    })
    .await
    .unwrap();
    let db = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&format!("sqlite://{}", sqlite_path.display()))
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO apps (id, name, sdk_language, sdk_version, framework, metadata, status,
                           error, checksum, url, method, app_version)
         VALUES (?, 'legacy-event-app', 'js', 'v3.0.0', 'test', '{}', 'connected', NULL,
                 'checksum-event', 'http://localhost:3000/api/inngest', 'serve', NULL)",
    )
    .bind(APP_ID)
    .execute(&db)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO functions (id, app_id, name, slug, config)
         VALUES (?, ?, 'Legacy UI Function', 'legacy-ui-function', '{}')",
    )
    .bind(FUNCTION_ID)
    .bind(APP_ID)
    .execute(&db)
    .await
    .unwrap();

    let event_id = Ulid::from_parts(1_704_067_201_000, 11);
    let run_id = Ulid::from_parts(1_704_067_201_500, 12);
    sqlx::query(
        "INSERT INTO events
         (internal_id, account_id, workspace_id, received_at, event_id, event_name,
          event_data, event_user, event_v, event_ts)
         VALUES (?, ?, ?, '2024-01-01 00:00:01.500', 'external-ui-event',
                 'app/event.created', '{\"order\":42}', '{\"userId\":\"u-1\"}', '1',
                 '2024-01-01 00:00:01.123')",
    )
    .bind(event_id.to_bytes().as_slice())
    .bind("00000000-0000-4000-a000-000000000000")
    .bind(APP_ID)
    .execute(&db)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO function_runs
         (run_id, run_started_at, function_id, function_version, event_id, workspace_id)
         VALUES (?, '2024-01-01 00:00:02.000', ?, 1, ?, ?)",
    )
    .bind(run_id.to_bytes().as_slice())
    .bind(FUNCTION_ID)
    .bind(event_id.to_bytes().as_slice())
    .bind(APP_ID)
    .execute(&db)
    .await
    .unwrap();
    db.close().await;

    let mut connection = store.connection().await;
    let run_index = QueueKeys::default().run_index(&run_id.to_string());
    redis::cmd("ZADD")
        .arg(&run_index)
        .arg(100)
        .arg("legacy-ui-job-1")
        .arg(200)
        .arg("legacy-ui-job-2")
        .query_async::<i64>(&mut connection)
        .await
        .unwrap();

    let query = r#"query GetEvent($id: ID!) {
        event(query: {eventId: $id}) {
            id
            name
            createdAt
            status
            pendingRuns
            raw
            functionRuns {
                function { name }
                id
                status
                startedAt
                pendingSteps
                output
                waitingFor { expiryTime eventName expression }
                event { id externalID raw name createdAt payload }
                events { id externalID raw name createdAt payload }
                batchCreatedAt
                history { id type }
            }
        }
    }"#;
    let response = state
        .router()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({"query":query,"variables":{"id":event_id.to_string()}}),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let body = response_json(response).await;
    assert!(body.get("errors").is_none(), "{body}");
    let event = &body["data"]["event"];
    assert_eq!(event["id"], event_id.to_string());
    assert_eq!(event["name"], "app/event.created");
    assert_eq!(event["status"], "RUNNING");
    assert_eq!(event["pendingRuns"], 1);
    assert_eq!(event["createdAt"], "2024-01-01T00:00:01.123Z");
    assert_eq!(
        event["raw"],
        r#"{"id":"external-ui-event","name":"app/event.created","data":{"order":42},"ts":1704067201123,"v":"1","user":{"userId":"u-1"}}"#
    );
    let raw: Value = serde_json::from_str(event["raw"].as_str().unwrap()).unwrap();
    assert_eq!(raw["id"], "external-ui-event");
    assert_eq!(raw["name"], "app/event.created");
    assert_eq!(raw["data"]["order"], 42);
    assert_eq!(raw["user"]["userId"], "u-1");
    assert_eq!(event["functionRuns"].as_array().unwrap().len(), 1);
    let run = &event["functionRuns"][0];
    assert_eq!(run["function"]["name"], "Legacy UI Function");
    assert_eq!(run["id"], run_id.to_string());
    assert_eq!(run["status"], "RUNNING");
    assert_eq!(run["pendingSteps"], 2);
    assert!(
        run["startedAt"]
            .as_str()
            .unwrap()
            .contains("2024-01-01T00:00:02")
    );
    assert!(run["output"].is_null());
    assert!(run["waitingFor"].is_null());
    assert_eq!(run["event"]["id"], event_id.to_string());
    assert!(run["event"]["externalID"].is_null());
    assert!(run["event"]["raw"].is_null());
    assert_eq!(run["event"]["createdAt"], "2024-01-01T00:00:01.500Z");
    assert_eq!(run["events"].as_array().unwrap().len(), 1);
    assert!(run["events"][0]["externalID"].is_null());
    assert!(run["events"][0]["raw"].is_null());
    assert!(run["batchCreatedAt"].is_null());
    assert_eq!(run["history"], json!([]));
    state.close().await;
}

#[tokio::test]
async fn legacy_function_run_reads_batch_events_and_seeded_history() {
    let store = Store::start().await;
    let dir = tempfile::tempdir().unwrap();
    let sqlite_path = dir.path().join("graphql-legacy-run.sqlite");
    let state = AppState::open(&Config {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        server_kind: ServerKind::Cloud,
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
    })
    .await
    .unwrap();
    let db = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&format!("sqlite://{}", sqlite_path.display()))
        .await
        .unwrap();

    let event_id = Ulid::from_parts(1_704_067_201_000, 31);
    let second_event_id = Ulid::from_parts(1_704_067_202_000, 32);
    let run_id = Ulid::from_parts(1_704_067_203_000, 33);
    let batch_id = Ulid::from_parts(1_704_067_204_000, 34);
    let schedule_history_id = Ulid::from_parts(1_704_067_205_000, 35);
    let wait_history_id = Ulid::from_parts(1_704_067_206_000, 36);
    for (id, name, data) in [
        (event_id, "app/order.created", r#"{"order":42}"#),
        (second_event_id, "app/order.updated", r#"{"order":43}"#),
    ] {
        sqlx::query(
            "INSERT INTO events
             (internal_id, account_id, workspace_id, received_at, event_id, event_name,
              event_data, event_user, event_v, event_ts)
             VALUES (?, ?, ?, '2024-01-01 00:00:01.500', ?, ?, ?, '{}', '1',
                     '2024-01-01 00:00:01.123')",
        )
        .bind(id.to_bytes().as_slice())
        .bind("00000000-0000-4000-a000-000000000000")
        .bind(APP_ID)
        .bind(format!("external-{}", id))
        .bind(name)
        .bind(data)
        .execute(&db)
        .await
        .unwrap();
    }
    sqlx::query(
        "INSERT INTO function_runs
         (run_id, run_started_at, function_id, function_version, event_id, batch_id, cron,
          workspace_id)
         VALUES (?, '2024-01-01 00:00:02.000', ?, 1, ?, ?, '0 12 * * *', ?)",
    )
    .bind(run_id.to_bytes().as_slice())
    .bind(FUNCTION_ID)
    .bind(event_id.to_bytes().as_slice())
    .bind(batch_id.to_bytes().as_slice())
    .bind(APP_ID)
    .execute(&db)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO function_finishes(run_id, status, output, created_at)
         VALUES (?, 'Completed', ?, '2024-01-01 00:00:08.000')",
    )
    .bind(run_id.to_bytes().as_slice())
    .bind(r#"{"data":"done"}"#)
    .execute(&db)
    .await
    .unwrap();
    let batch_events = format!("{},{}", event_id, second_event_id);
    sqlx::query(
        "INSERT INTO event_batches(id, run_id, started_at, executed_at, event_ids)
         VALUES (?, ?, '2024-01-01 00:00:03.000', '2024-01-01 00:00:04.000', ?)",
    )
    .bind(batch_id.to_string())
    .bind(run_id.to_string())
    .bind(batch_events.as_bytes())
    .execute(&db)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO history
         (id, created_at, run_started_at, function_id, function_version, run_id, event_id,
          batch_id, idempotency_key, type, attempt, step_name, step_type, result)
         VALUES (?, '2024-01-01 00:00:02.100', '2024-01-01 00:00:02.000', ?, 1, ?, ?, ?,
                 'idem', 'FunctionScheduled', 0, NULL, NULL, NULL),
                (?, '2024-01-01 00:00:05.100', '2024-01-01 00:00:02.000', ?, 1, ?, ?, ?,
                 'idem', 'StepWaiting', 1, 'wait-for-order', 'Wait', ?)",
    )
    .bind(schedule_history_id.to_bytes().as_slice())
    .bind(FUNCTION_ID)
    .bind(run_id.to_bytes().as_slice())
    .bind(event_id.to_bytes().as_slice())
    .bind(batch_id.to_bytes().as_slice())
    .bind(wait_history_id.to_bytes().as_slice())
    .bind(FUNCTION_ID)
    .bind(run_id.to_bytes().as_slice())
    .bind(event_id.to_bytes().as_slice())
    .bind(batch_id.to_bytes().as_slice())
    .bind(r#"{"output":"{\"order\":42}","response_duration_ms":17,"sdk_language":"js","sdk_version":"v3.0.0","response_size_bytes":33}"#)
    .execute(&db)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE history SET wait_for_event = ?, wait_result = ? WHERE id = ?",
    )
    .bind(r#"{"event_name":"app/order.updated","expression":"async.data.order == event.data.order","timeout":"2024-01-01T00:10:00Z"}"#)
    .bind(format!(r#"{{"event_id":"{event_id}","timeout":false}}"#))
    .bind(wait_history_id.to_bytes().as_slice())
    .execute(&db)
    .await
    .unwrap();
    db.close().await;

    let query = r#"query LegacyRun($runID: ID!, $historyID: ULID!) {
        functionRun(query: {functionRunId: $runID}) {
            id functionID eventID status startedAt finishedAt batchID batchCreatedAt cron output
            event { id externalID raw name createdAt payload }
            events { id externalID raw name createdAt payload }
            history {
                id attempt createdAt functionVersion type stepName stepType
                waitForEvent { eventName expression timeout }
                waitResult { eventID timeout }
                result { durationMS sdkLanguage sdkVersion sizeBytes }
            }
            historyItemOutput(id: $historyID)
            waitingFor { eventName expression expiryTime }
        }
    }"#;
    let response = state
        .router()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query": query,
                "variables": {
                    "runID": run_id.to_string(),
                    "historyID": wait_history_id.to_string()
                }
            }),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let body = response_json(response).await;
    assert!(body.get("errors").is_none(), "{body}");
    let run = &body["data"]["functionRun"];
    assert_eq!(run["id"], run_id.to_string());
    assert_eq!(run["functionID"], FUNCTION_ID);
    assert_eq!(run["eventID"], event_id.to_string());
    assert_eq!(run["status"], "COMPLETED");
    assert_eq!(run["batchID"], batch_id.to_string());
    assert_eq!(run["batchCreatedAt"], "2024-01-01T00:00:04Z");
    assert_eq!(run["cron"], "0 12 * * *");
    assert_eq!(run["output"], r#"{"data":"done"}"#);
    assert_eq!(run["event"]["id"], event_id.to_string());
    assert_eq!(run["event"]["name"], "app/order.created");
    assert!(run["event"]["externalID"].is_null());
    assert!(run["event"]["raw"].is_null());
    assert_eq!(run["event"]["createdAt"], "2024-01-01T00:00:01.500Z");
    assert_eq!(run["event"]["payload"], r#"{"order":42}"#);
    assert_eq!(run["events"].as_array().unwrap().len(), 2);
    let returned_event_ids = run["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|event| event["id"].as_str().map(str::to_owned))
        .collect::<std::collections::HashSet<_>>();
    assert_eq!(
        returned_event_ids,
        [event_id.to_string(), second_event_id.to_string()]
            .into_iter()
            .collect()
    );
    assert!(
        run["events"]
            .as_array()
            .unwrap()
            .iter()
            .all(|event| event["externalID"].is_null() && event["raw"].is_null())
    );
    assert_eq!(run["history"].as_array().unwrap().len(), 2);
    assert_eq!(run["history"][0]["type"], "FunctionScheduled");
    assert_eq!(run["history"][1]["type"], "StepWaiting");
    assert_eq!(run["history"][1]["attempt"], 1);
    assert_eq!(run["history"][1]["stepType"], "Wait");
    assert_eq!(
        run["history"][1]["waitForEvent"]["eventName"],
        "app/order.updated"
    );
    assert_eq!(run["history"][1]["result"]["durationMS"], 17);
    assert_eq!(run["historyItemOutput"], r#"{"order":42}"#);
    assert!(run["waitingFor"].is_null());

    let json_null_id = Ulid::from_parts(1_704_067_207_000, 37);
    let null_output_id = Ulid::from_parts(1_704_067_208_000, 38);
    let malformed_id = Ulid::from_parts(1_704_067_209_000, 39);
    let numeric_output_id = Ulid::from_parts(1_704_067_210_000, 40);
    let null_result_id = Ulid::from_parts(1_704_067_211_000, 41);
    let missing_id = Ulid::from_parts(1_704_067_212_000, 42);
    let invoke_history_id = Ulid::from_parts(1_704_067_213_000, 43);
    let skipped_history_id = Ulid::from_parts(1_704_067_214_000, 44);
    let db = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&format!("sqlite://{}", sqlite_path.display()))
        .await
        .unwrap();
    for (id, result) in [
        (json_null_id, Some("null")),
        (null_output_id, Some(r#"{"output":null}"#)),
        (malformed_id, Some(r#"{"output":"unfinished""#)),
        (numeric_output_id, Some(r#"{"output":42}"#)),
        (null_result_id, None),
        (invoke_history_id, None),
        (skipped_history_id, None),
    ] {
        sqlx::query(
            "INSERT INTO history
             (id, created_at, run_started_at, function_id, function_version, run_id, event_id,
              idempotency_key, type, attempt, result)
             VALUES (?, '2024-01-01 00:00:09.000', '2024-01-01 00:00:02.000', ?, 1, ?, ?,
                     'history-output-case', ?, 0, ?)",
        )
        .bind(id.to_bytes().as_slice())
        .bind(FUNCTION_ID)
        .bind(run_id.to_bytes().as_slice())
        .bind(event_id.to_bytes().as_slice())
        .bind(if id == invoke_history_id {
            "StepInvoking"
        } else if id == skipped_history_id {
            "FunctionSkipped"
        } else {
            "FunctionStarted"
        })
        .bind(result)
        .execute(&db)
        .await
        .unwrap();
    }
    db.close().await;

    let output_query = r#"query HistoryOutputCases(
        $runID: ID!, $jsonNullID: ULID!, $nullOutputID: ULID!, $malformedID: ULID!,
        $numericOutputID: ULID!, $nullResultID: ULID!, $missingID: ULID!
    ) {
        functionRun(query: {functionRunId: $runID}) {
            history { type }
            jsonNull: historyItemOutput(id: $jsonNullID)
            nullOutput: historyItemOutput(id: $nullOutputID)
            malformed: historyItemOutput(id: $malformedID)
            numericOutput: historyItemOutput(id: $numericOutputID)
            nullResult: historyItemOutput(id: $nullResultID)
            missing: historyItemOutput(id: $missingID)
        }
    }"#;
    let response = state
        .router()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query": output_query,
                "variables": {
                    "runID": run_id.to_string(),
                    "jsonNullID": json_null_id.to_string(),
                    "nullOutputID": null_output_id.to_string(),
                    "malformedID": malformed_id.to_string(),
                    "numericOutputID": numeric_output_id.to_string(),
                    "nullResultID": null_result_id.to_string(),
                    "missingID": missing_id.to_string()
                }
            }),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let body = response_json(response).await;
    let run = &body["data"]["functionRun"];
    let history_types = run["history"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|item| item["type"].as_str())
        .collect::<std::collections::HashSet<_>>();
    assert!(history_types.contains("StepInvoking"));
    assert!(history_types.contains("FunctionSkipped"));
    assert_eq!(run["jsonNull"], "");
    assert_eq!(run["nullOutput"], "");
    assert!(run["malformed"].is_null());
    assert!(run["numericOutput"].is_null());
    assert!(run["nullResult"].is_null());
    assert!(run["missing"].is_null());
    let errors = body["errors"].as_array().expect("missing-item errors");
    assert_eq!(errors.len(), 2);
    assert!(errors.iter().all(|error| error["message"] == "not found"));
    state.close().await;
}

#[derive(Clone)]
struct LiveHistorySdkState {
    requests: Arc<Mutex<Vec<Value>>>,
}

const LIVE_STEP_RUN_RESPONSE: &str =
    r#"[{"op":"StepRun","id":"child-step","name":"child step","data":{"ok":true}}]"#;
const LIVE_FUNCTION_RESULT_RESPONSE: &str = r#"{"done":true}"#;

async fn live_history_sdk(State(state): State<LiveHistorySdkState>, body: Bytes) -> Response<Body> {
    tokio::time::sleep(Duration::from_millis(3)).await;
    let request: Value = serde_json::from_slice(&body).unwrap();
    let index = {
        let mut requests = state.requests.lock().unwrap();
        let index = requests.len();
        requests.push(request);
        index
    };
    let (status, response) = match index {
        0 => (
            StatusCode::PARTIAL_CONTENT,
            r#"[{"op":"StepPlanned","id":"child-step","name":"child step"}]"#,
        ),
        1 => (StatusCode::PARTIAL_CONTENT, LIVE_STEP_RUN_RESPONSE),
        _ => (StatusCode::OK, LIVE_FUNCTION_RESULT_RESPONSE),
    };
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .header("x-inngest-sdk", "inngest-js:v3.0.0")
        .header("x-inngest-req-version", "2")
        .body(Body::from(response))
        .unwrap()
}

async fn serve_live_history_sdk(app: Router) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (address, server)
}

#[derive(Clone)]
struct CreateAppSdkState {
    registration_router: Router,
    observed: Arc<Mutex<Vec<CreateAppPingRequest>>>,
}

#[derive(Clone, Debug)]
struct CreateAppPingRequest {
    method: String,
    uri: String,
    body: String,
    signature: Option<String>,
    server_kind: Option<String>,
}

async fn create_app_sdk_ping(
    State(state): State<CreateAppSdkState>,
    method: axum::http::Method,
    uri: axum::http::Uri,
    headers: axum::http::HeaderMap,
    body: Bytes,
) -> Response<Body> {
    let body_text = String::from_utf8(body.to_vec()).unwrap_or_default();
    let observed_request = CreateAppPingRequest {
        method: method.to_string(),
        uri: uri.to_string(),
        body: body_text.clone(),
        signature: headers
            .get("x-inngest-signature")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned),
        server_kind: headers
            .get("x-inngest-server-kind")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned),
    };
    state.observed.lock().unwrap().push(observed_request);

    let Ok(payload) = serde_json::from_str::<Value>(&body_text) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let Some(url) = payload.get("url").and_then(Value::as_str) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let registration = json!({
        "v":"1",
        "url":url,
        "deployType":"ping",
        "sdk":"js:v3.0.0",
        "framework":"test",
        "appName":"created-by-create-app",
        "functions":[{
            "id":"created-by-create-app-function",
            "name":"Created By Create App",
            "triggers":[{"event":"create-app/event"}],
            "steps":{"step":{"id":"step", "name":"Step", "runtime":{"url":url}}}
        }],
        "headers":{},
        "capabilities":{}
    });
    let response = state
        .registration_router
        .oneshot(request(
            "POST",
            "/fn/register",
            Some(SIGNING_KEY),
            registration,
        ))
        .await;
    match response {
        Ok(response) => response.status().into_response(),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

#[tokio::test]
async fn signed_live_workflow_history_reads_ordered_step_and_terminal_outputs() {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let (sdk_address, sdk_server) = serve_live_history_sdk(
        Router::new()
            .route("/api/inngest", post(live_history_sdk))
            .with_state(LiveHistorySdkState {
                requests: requests.clone(),
            }),
    )
    .await;
    let sdk_url = format!("http://{sdk_address}/api/inngest");
    let store = Store::start().await;
    let dir = tempfile::tempdir().unwrap();
    let sqlite_path = dir.path().join("graphql-live-history.sqlite");
    let state = AppState::open(&Config {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        server_kind: ServerKind::Cloud,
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
    })
    .await
    .unwrap();
    let router = state.router();
    let registration = router
        .clone()
        .oneshot(request(
            "POST",
            "/fn/register",
            Some(SIGNING_KEY),
            json!({
                "v":"1",
                "url":sdk_url.clone(),
                "deployType":"ping",
                "sdk":"js:v3.0.0",
                "framework":"test",
                "appName":"live-history-app",
                "functions":[{
                    "id":"live-history-function",
                    "name":"Live History Function",
                    "triggers":[{"event":"history/live"}],
                    "steps":{"step":{"id":"step", "name":"step", "runtime":{"url":sdk_url}}}
                }],
                "headers":{},
                "capabilities":{}
            }),
        ))
        .await
        .unwrap();
    assert_eq!(registration.status(), 200);

    let accepted = router
        .clone()
        .oneshot(request(
            "POST",
            "/e/event-key",
            None,
            json!({
                "id":"history-live-event",
                "name":"history/live",
                "data":{"order":73}
            }),
        ))
        .await
        .unwrap();
    assert_eq!(accepted.status(), 200);

    let db = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&format!("sqlite://{}", sqlite_path.display()))
        .await
        .unwrap();
    let run_bytes: Vec<u8> = sqlx::query_scalar("SELECT run_id FROM function_runs LIMIT 1")
        .fetch_one(&db)
        .await
        .unwrap();
    let run_id = Ulid::from_bytes(run_bytes.try_into().unwrap());
    let consumer = inngest_service::schedule_dispatch::direct::DirectScheduleConsumer::new(
        db.clone(),
        store.connection().await,
    );
    let scheduled = consumer.dispatch_next().await.unwrap();
    assert!(matches!(
        scheduled,
        inngest_service::schedule_dispatch::direct::DirectScheduleOutcome::Applied { .. }
    ));
    assert!(matches!(
        consumer.dispatch_next().await.unwrap(),
        inngest_service::schedule_dispatch::direct::DirectScheduleOutcome::Idle
    ));
    tokio::time::sleep(Duration::from_millis(3)).await;

    let connection = store.connection().await;
    let queue = QueueStore::new(connection.clone(), QueueKeys::default());
    let executor = Executor {
        state: RunStateStore::new(connection.clone(), RunStateKeys::default()),
        queue: queue.clone(),
        pauses: PauseStore::new(connection, PauseKeys::default()),
    };
    let adapter = DirectRequestAdapter::new(
        db.clone(),
        executor,
        AddressPolicy::AllowLoopback,
        SIGNING_KEY.as_bytes(),
    );
    let finalizer = Arc::new(DirectTerminalFinalizer::new(
        db.clone(),
        store.connection().await,
    ));
    let (finished_tx, finished_rx) = oneshot::channel::<Result<(), String>>();
    let finished_tx = Arc::new(Mutex::new(Some(finished_tx)));
    let run = move |info: native_step_state::queue_consumer::RunInfo, item: Item| {
        let adapter = adapter.clone();
        let finalizer = finalizer.clone();
        let finished_tx = finished_tx.clone();
        async move {
            let outcome = match adapter.handle(info.clone(), item.clone()).await {
                Ok(outcome) => outcome,
                Err(error) => {
                    if let Some(sender) = finished_tx.lock().unwrap().take() {
                        let _ = sender.send(Err(format!("{error:?}")));
                    }
                    return Err(error);
                }
            };
            match outcome {
                DirectRunOutcome::Continued | DirectRunOutcome::NoRequest => Ok(()),
                DirectRunOutcome::Completed { output, .. } => {
                    // Keep the terminal callback timestamp strictly later
                    // than the final accepted SDK response in this fixture.
                    tokio::time::sleep(Duration::from_millis(3)).await;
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
                    let result = finalizer
                        .finish_claimed(&info, &item, DirectTerminalEnd::Completed(output))
                        .await;
                    if let Some(sender) = finished_tx.lock().unwrap().take() {
                        let _ =
                            sender.send(result.as_ref().map(|_| ()).map_err(ToString::to_string));
                    }
                    result
                        .map(|_| ())
                        .map_err(|error| RunError::new(Retry::Always, error.to_string()))
                }
                DirectRunOutcome::Cancelled | DirectRunOutcome::Failed { .. } => {
                    let message = "live history SDK flow ended before completion".to_owned();
                    if let Some(sender) = finished_tx.lock().unwrap().take() {
                        let _ = sender.send(Err(message.clone()));
                    }
                    Err(RunError::new(Retry::Never, message))
                }
            }
        }
    };
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let mut consumer = tokio::spawn(consume(
        queue,
        ConsumerOptions {
            workers: 5,
            partition_workers: 1,
            poll_tick: Duration::from_millis(10),
            sequential: true,
            scavenger: false,
            retry_interval: Some(Duration::from_millis(20)),
            ..ConsumerOptions::default()
        },
        run,
        async move {
            let _ = shutdown_rx.await;
        },
    ));
    let finished = tokio::time::timeout(Duration::from_secs(8), finished_rx)
        .await
        .expect("live SDK workflow did not finish");
    let finished = match finished {
        Ok(finished) => finished,
        Err(error) => {
            let consumer_result = tokio::time::timeout(Duration::from_secs(1), &mut consumer).await;
            panic!(
                "live SDK completion channel closed ({error}); consumer result: {consumer_result:?}"
            );
        }
    };
    finished.unwrap_or_else(|error| panic!("live SDK workflow failed: {error}"));
    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(4), consumer)
        .await
        .expect("live history consumer did not stop")
        .unwrap()
        .unwrap();
    sdk_server.abort();
    assert_eq!(requests.lock().unwrap().len(), 3);

    let (scheduled_key, scheduled_function_id): (String, String) = sqlx::query_as(
        "SELECT idempotency_key, function_id FROM history WHERE run_id = ? AND type = 'FunctionScheduled'",
    )
    .bind(run_id.to_bytes().as_slice())
    .fetch_one(&db)
    .await
    .unwrap();
    assert!(scheduled_key.starts_with(&format!("{scheduled_function_id}:")));
    assert!(
        !scheduled_key.ends_with(':'),
        "V1 queue projection lost metadata idempotency"
    );
    let step_history_bytes: Vec<u8> = sqlx::query_scalar(
        "SELECT id FROM history WHERE run_id = ? AND type = 'StepCompleted' AND step_id = 'child-step' ORDER BY created_at ASC LIMIT 1",
    )
    .bind(run_id.to_bytes().as_slice())
    .fetch_one(&db)
    .await
    .unwrap();
    let step_history_id = Ulid::from_bytes(step_history_bytes.try_into().unwrap());
    let terminal_history_bytes: Vec<u8> = sqlx::query_scalar(
        "SELECT id FROM history WHERE run_id = ? AND type = 'FunctionCompleted' ORDER BY created_at DESC LIMIT 1",
    )
    .bind(run_id.to_bytes().as_slice())
    .fetch_one(&db)
    .await
    .unwrap();
    let terminal_history_id = Ulid::from_bytes(terminal_history_bytes.try_into().unwrap());
    let step_history_result: String = sqlx::query_scalar("SELECT result FROM history WHERE id = ?")
        .bind(step_history_id.to_bytes().as_slice())
        .fetch_one(&db)
        .await
        .unwrap();
    let step_history_result: Value = serde_json::from_str(&step_history_result).unwrap();
    assert_eq!(
        step_history_result["raw_output"],
        Value::String(LIVE_STEP_RUN_RESPONSE.to_owned())
    );
    let terminal_history_result: String =
        sqlx::query_scalar("SELECT result FROM history WHERE id = ?")
            .bind(terminal_history_id.to_bytes().as_slice())
            .fetch_one(&db)
            .await
            .unwrap();
    let terminal_history_result: Value = serde_json::from_str(&terminal_history_result).unwrap();
    assert_eq!(terminal_history_result["output"], r#"{"done":true}"#);
    assert_eq!(terminal_history_result["raw_output"], json!({"done":true}));
    let finish_output: String =
        sqlx::query_scalar("SELECT output FROM function_finishes WHERE run_id = ?")
            .bind(run_id.to_bytes().as_slice())
            .fetch_one(&db)
            .await
            .unwrap();

    let response = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query":"query LiveHistory($runID: ID!, $stepHistoryID: ULID!, $terminalHistoryID: ULID!) { functionRun(query: {functionRunId: $runID}) { id status output history { id type groupID attempt functionVersion stepName createdAt } stepHistoryOutput: historyItemOutput(id: $stepHistoryID) terminalHistoryOutput: historyItemOutput(id: $terminalHistoryID) } }",
                "variables":{"runID":run_id.to_string(), "stepHistoryID":step_history_id.to_string(), "terminalHistoryID":terminal_history_id.to_string()}
            }),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let body = response_json(response).await;
    assert!(body.get("errors").is_none(), "{body}");
    let run = &body["data"]["functionRun"];
    assert_eq!(run["id"], run_id.to_string());
    assert_eq!(run["status"], "COMPLETED");
    assert_eq!(run["output"], finish_output);
    assert_eq!(run["terminalHistoryOutput"], finish_output);
    assert_eq!(run["stepHistoryOutput"], r#"{"data":{"ok":true}}"#);
    let history = run["history"].as_array().expect("history list");
    let kinds = history
        .iter()
        .map(|item| item["type"].as_str().expect("history type"))
        .collect::<Vec<_>>();
    let timestamps = history
        .iter()
        .map(|item| {
            chrono::DateTime::parse_from_rfc3339(
                item["createdAt"].as_str().expect("history timestamp"),
            )
            .expect("valid history timestamp")
        })
        .collect::<Vec<_>>();
    assert!(timestamps.windows(2).all(|pair| pair[0] <= pair[1]));
    let position = |kind: &str| {
        kinds
            .iter()
            .position(|actual| *actual == kind)
            .unwrap_or_else(|| panic!("missing {kind} in history: {kinds:?}"))
    };
    let scheduled_at = position("FunctionScheduled");
    let started_at = position("FunctionStarted");
    let step_scheduled_at = position("StepScheduled");
    let step_completed_at = history
        .iter()
        .position(|item| item["type"] == "StepCompleted" && item["stepName"] == "child step")
        .expect("completed child step history");
    let completed_at = position("FunctionCompleted");
    assert!(scheduled_at < started_at);
    assert!(started_at < step_scheduled_at);
    assert!(step_scheduled_at < step_completed_at);
    assert!(step_completed_at < completed_at);
    assert_eq!(history[scheduled_at]["attempt"], 0);
    assert!(!history[scheduled_at]["groupID"].is_null());
    assert_eq!(history[step_scheduled_at]["stepName"], "child step");
    assert_eq!(history[step_completed_at]["attempt"], 0);
    assert_eq!(history[step_completed_at]["stepName"], "child step");
    assert!(!history[step_completed_at]["groupID"].is_null());
    assert_eq!(history[completed_at]["attempt"], 0);
    assert!(!history[completed_at]["groupID"].is_null());

    let response = router
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query": dev_ui_get_run_document(),
                "operationName": "GetRun",
                "variables": {"runID": run_id.to_string()}
            }),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let body = response_json(response).await;
    assert!(
        body.get("errors").is_none(),
        "authenticated UI GetRun: {body}"
    );
    assert_eq!(body["data"]["run"]["status"], "COMPLETED");
    assert_eq!(
        body["data"]["run"]["function"]["slug"],
        "live-history-function"
    );
    assert!(body["data"]["run"]["trace"].is_object());
    state.close().await;
}

#[tokio::test]
async fn app_and_function_queries_use_sqlite_and_match_the_go_client_shape() {
    let store = Store::start().await;
    let dir = tempfile::tempdir().unwrap();
    let sqlite_path = dir.path().join("graphql.sqlite");
    let state = AppState::open(&Config {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        server_kind: ServerKind::Cloud,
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
    })
    .await
    .unwrap();

    let db = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&format!("sqlite://{}", sqlite_path.display()))
        .await
        .unwrap();
    let app_metadata = json!({
        "featureObservations": json!({
            "aiMetadataExtraction": {"readinessReason": 1},
            "extendedTraces": {"readinessReason": 1}
        })
        .to_string()
    })
    .to_string();
    sqlx::query(
        "INSERT INTO apps (id, name, sdk_language, sdk_version, framework, metadata, status,
                           error, checksum, url, method, app_version)
         VALUES (?, 'graphql-app', 'js', 'v3.0.0', 'test', ?, 'connected', NULL,
                 'checksum', 'http://graphql-app-metadata.invalid/api/inngest', 'serve', 'build-2026.12')",
    )
    .bind(APP_ID)
    .bind(app_metadata)
    .execute(&db)
    .await
    .unwrap();
    let function_config = json!({
        "steps": [{
            "id": "step",
            "uri": "http://graphql-app-metadata.invalid/api/inngest?step=step",
            "retries": 8
        }],
        "triggers": [{"event": "app/order.created", "if": "event.data.ready == true"}],
        "cancel": [{
            "event": "app/order.cancelled",
            "timeout": "1h",
            "if": "event.data.cancel == true"
        }],
        "priority": {"run": "event.data.priority"},
        "batchEvents": {"maxSize": 10, "timeout": "1s", "key": "event.data.account"},
        "concurrency": [
            {"scope": "fn", "limit": 7},
            {"scope": "account", "limit": 12, "key": "event.data.account"}
        ],
        "rateLimit": {"limit": 5, "period": "1m", "key": "event.data.user"},
        "debounce": {"period": "2m", "key": "event.data.ticket"},
        "throttle": {"burst": 3, "limit": 6, "period": "30s", "key": "event.data.user"},
        "singleton": {"mode": "cancel", "key": "event.data.orderID"}
    })
    .to_string();
    sqlx::query(
        "INSERT INTO functions (id, app_id, name, slug, config)
         VALUES (?, ?, 'GraphQL Function', 'graphql-function', ?),
                (?, ?, 'GraphQL Failure Handler', 'graphql-function-failure', ?)",
    )
    .bind(FUNCTION_ID)
    .bind(APP_ID)
    .bind(&function_config)
    .bind("00000000-0000-4000-8000-000000000007")
    .bind(APP_ID)
    .bind(r#"{"steps":[{"id":"failure","uri":"http://localhost:3000/api/inngest?step=failure"}]}"#)
    .execute(&db)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO apps (id, name, sdk_language, sdk_version, framework, metadata, status,
                           error, checksum, url, method, app_version)
         VALUES (?, 'aaa-before-by-name', 'js', 'v3.0.0', 'test', '{}', 'connected', NULL,
                 'checksum-2', 'http://localhost:3001/api/inngest', 'serve', NULL),
                (?, 'archived-app', 'js', 'v3.0.0', 'test', '{}', 'connected', NULL,
                 'checksum-3', 'http://localhost:3002/api/inngest', 'serve', NULL)",
    )
    .bind(SECOND_APP_ID)
    .bind(ARCHIVED_APP_ID)
    .execute(&db)
    .await
    .unwrap();
    sqlx::query("UPDATE apps SET archived_at = '2030-01-01T00:00:00Z' WHERE id = ?")
        .bind(ARCHIVED_APP_ID)
        .execute(&db)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO functions (id, app_id, name, slug, config)
         VALUES (?, ?, 'Archived Parent Function', 'archived-parent-function', '{}'),
                (?, ?, 'Archived Function', 'archived-function', '{}')",
    )
    .bind(ARCHIVED_PARENT_FUNCTION_ID)
    .bind(ARCHIVED_APP_ID)
    .bind(ARCHIVED_FUNCTION_ID)
    .bind(APP_ID)
    .execute(&db)
    .await
    .unwrap();
    sqlx::query("UPDATE functions SET archived_at = '2030-01-01T00:00:00Z' WHERE id = ?")
        .bind(ARCHIVED_FUNCTION_ID)
        .execute(&db)
        .await
        .unwrap();

    let running_run = Ulid::new();
    let failed_run = Ulid::new();
    let completed_run = Ulid::new();
    let cancelled_run = Ulid::new();
    for run_id in [&running_run, &failed_run, &completed_run, &cancelled_run] {
        let run_bytes = run_id.to_bytes();
        let event_bytes = Ulid::new().to_bytes();
        sqlx::query(
            "INSERT INTO function_runs (run_id, function_id, function_version, event_id, workspace_id)
             VALUES (?, ?, 1, ?, ?)",
        )
        .bind(run_bytes.as_slice())
        .bind(FUNCTION_ID)
        .bind(event_bytes.as_slice())
        .bind(APP_ID)
        .execute(&db)
        .await
        .unwrap();
    }
    let overflow_output = "{\"error\":{\"error\":\"function has too many steps\",\"name\":\"InngestErrFunctionOverflowed\",\"message\":\"The function run exceeded the step limit of 1 steps.\"}}";
    for (run_id, status, output) in [
        (&failed_run, "Failed", overflow_output),
        (&completed_run, "Completed", "{\"data\":true}"),
        (&cancelled_run, "Cancelled", "{}"),
    ] {
        let run_bytes = run_id.to_bytes();
        sqlx::query(
            "INSERT INTO function_finishes (run_id, status, output)
             VALUES (?, ?, ?)",
        )
        .bind(run_bytes.as_slice())
        .bind(status)
        .bind(output)
        .execute(&db)
        .await
        .unwrap();
    }
    db.close().await;

    let router = state.router();
    let denied = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            None,
            json!({"query":"{ functions { id } }"}),
        ))
        .await
        .unwrap();
    assert_eq!(denied.status(), 401);

    let response = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query": "query AppFunctions { apps(filter: {method: SERVE}) { id externalID name functions { id name slug appID app { id externalID name } } } app(id: \"00000000-0000-4000-8000-000000000001\") { id name functions { id } } archivedApp: app(id: \"00000000-0000-4000-8000-000000000004\") { id name functions { id } } functions { id name app { id } } functionBySlug(query: { functionSlug: \"graphql-function\" }) { id name } functionByArchivedParent: functionBySlug(query: { functionSlug: \"archived-parent-function\" }) { id appID app { id } } archivedFunction: functionBySlug(query: { functionSlug: \"archived-function\" }) { id } }"
            }),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let body = response_json(response).await;
    assert!(body.get("errors").is_none(), "{body}");
    assert_eq!(body["data"]["apps"][0]["id"], APP_ID);
    assert_eq!(body["data"]["apps"][1]["id"], SECOND_APP_ID);
    assert_eq!(body["data"]["apps"][0]["externalID"], "graphql-app");
    assert_eq!(body["data"]["apps"][0]["functions"][0]["id"], FUNCTION_ID);
    assert_eq!(body["data"]["apps"][0]["functions"][0]["app"]["id"], APP_ID);
    assert_eq!(body["data"]["app"]["functions"][0]["id"], FUNCTION_ID);
    assert_eq!(body["data"]["functions"][0]["name"], "GraphQL Function");
    assert_eq!(body["data"]["functionBySlug"]["id"], FUNCTION_ID);
    assert_eq!(body["data"]["archivedApp"]["id"], ARCHIVED_APP_ID);
    assert_eq!(
        body["data"]["archivedApp"]["functions"][0]["id"],
        ARCHIVED_PARENT_FUNCTION_ID
    );
    assert_eq!(
        body["data"]["functionByArchivedParent"]["id"],
        ARCHIVED_PARENT_FUNCTION_ID
    );
    assert_eq!(
        body["data"]["functionByArchivedParent"]["app"]["id"],
        ARCHIVED_APP_ID
    );
    assert!(body["data"]["archivedFunction"].is_null());

    let metadata_response = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query": "query PersistedAppAndFunction($id: UUID!, $slug: String!) { app(id: $id) { id sdkLanguage sdkVersion framework url checksum appVersion connected functionCount autodiscovered sdkFeatureReadiness { aiMetadataExtraction { ready reason } extendedTraces { ready reason } } } functionBySlug(query: { functionSlug: $slug }) { id slug config url concurrency triggers { type value condition } failureHandler { slug } app { id name } configuration { cancellations { event timeout condition } retries { value isDefault } priority eventsBatch { maxSize timeout key } concurrency { scope limit { value isPlanLimit } key } rateLimit { limit period key } debounce { period key } throttle { burst limit period key } singleton { mode key } } } }",
                "variables": {"id": APP_ID, "slug": "graphql-function"}
            }),
        ))
        .await
        .unwrap();
    assert_eq!(metadata_response.status(), 200);
    let metadata_body = response_json(metadata_response).await;
    assert!(metadata_body.get("errors").is_none(), "{metadata_body}");
    let app = &metadata_body["data"]["app"];
    assert_eq!(app["sdkLanguage"], "js");
    assert_eq!(app["sdkVersion"], "v3.0.0");
    assert_eq!(app["framework"], "test");
    assert_eq!(
        app["url"],
        "http://graphql-app-metadata.invalid/api/inngest"
    );
    assert_eq!(app["checksum"], "checksum");
    assert_eq!(app["appVersion"], "build-2026.12");
    assert_eq!(app["connected"], true);
    assert_eq!(app["functionCount"], 2);
    assert_eq!(app["autodiscovered"], false);
    assert_eq!(
        app["sdkFeatureReadiness"]["aiMetadataExtraction"]["ready"],
        true
    );
    assert_eq!(
        app["sdkFeatureReadiness"]["aiMetadataExtraction"]["reason"],
        1
    );
    assert_eq!(app["sdkFeatureReadiness"]["extendedTraces"]["ready"], true);
    let function = &metadata_body["data"]["functionBySlug"];
    assert_eq!(function["id"], FUNCTION_ID);
    assert_eq!(function["config"], function_config);
    assert_eq!(
        function["url"],
        "http://graphql-app-metadata.invalid/api/inngest?step=step"
    );
    assert_eq!(function["concurrency"], 7);
    assert_eq!(function["triggers"][0]["type"], "EVENT");
    assert_eq!(function["triggers"][0]["value"], "app/order.created");
    assert_eq!(
        function["triggers"][0]["condition"],
        "event.data.ready == true"
    );
    assert_eq!(
        function["failureHandler"]["slug"],
        "graphql-function-failure"
    );
    assert_eq!(function["app"]["id"], APP_ID);
    assert_eq!(
        function["configuration"]["cancellations"][0]["event"],
        "app/order.cancelled"
    );
    assert_eq!(function["configuration"]["retries"]["value"], 8);
    assert_eq!(function["configuration"]["retries"]["isDefault"], false);
    assert_eq!(function["configuration"]["priority"], "event.data.priority");
    assert_eq!(function["configuration"]["eventsBatch"]["maxSize"], 10);
    assert_eq!(
        function["configuration"]["eventsBatch"]["key"],
        "event.data.account"
    );
    assert_eq!(
        function["configuration"]["concurrency"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(function["configuration"]["rateLimit"]["limit"], 5);
    assert_eq!(function["configuration"]["debounce"]["period"], "2m");
    assert_eq!(function["configuration"]["throttle"]["burst"], 3);
    assert_eq!(function["configuration"]["singleton"]["mode"], "CANCEL");

    let run_response = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query": "query RunStatuses($runningID: ID!, $failedID: ID!, $completedID: ID!, $cancelledID: ID!) { running: functionRun(query: {functionRunId: $runningID}) { status output } failed: functionRun(query: {functionRunId: $failedID}) { status output } completed: functionRun(query: {functionRunId: $completedID}) { status output } cancelled: functionRun(query: {functionRunId: $cancelledID}) { status output } }",
                "variables": {
                    "runningID": running_run.to_string(),
                    "failedID": failed_run.to_string(),
                    "completedID": completed_run.to_string(),
                    "cancelledID": cancelled_run.to_string()
                }
            }),
        ))
        .await
        .unwrap();
    let body = response_json(run_response).await;
    assert!(body.get("errors").is_none(), "{body}");
    assert_eq!(body["data"]["running"]["status"], "RUNNING");
    assert!(body["data"]["running"]["output"].is_null());
    assert_eq!(body["data"]["failed"]["status"], "FAILED");
    assert_eq!(body["data"]["failed"]["output"], overflow_output);
    assert_eq!(body["data"]["completed"]["status"], "COMPLETED");
    assert_eq!(body["data"]["completed"]["output"], "{\"data\":true}");
    assert_eq!(body["data"]["cancelled"]["status"], "CANCELLED");
    assert_eq!(body["data"]["cancelled"]["output"], "{}");

    let invalid_run_response = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query": "query Run($runID: ID!) { functionRun(query: {functionRunId: $runID}) { status output } }",
                "variables": {"runID": "not-a-ulid"}
            }),
        ))
        .await
        .unwrap();
    assert!(response_json(invalid_run_response).await["errors"].is_array());

    let connect_filter = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({"query":"{ apps(filter: {method: CONNECT}) { id } }"}),
        ))
        .await
        .unwrap();
    let body = response_json(connect_filter).await;
    assert_eq!(body["data"]["apps"], json!([]));

    let worker_connection_id = Ulid::new().to_string();
    let worker_connections = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query":"{ workerConnections(first: 10, orderBy: [], filter: {}) { edges { cursor node { id status } } pageInfo { hasNextPage hasPreviousPage startCursor endCursor } totalCount } }"
            }),
        ))
        .await
        .unwrap();
    assert_eq!(worker_connections.status(), 200);
    let worker_connections = response_json(worker_connections).await;
    assert!(
        worker_connections.get("errors").is_none(),
        "{worker_connections}"
    );
    assert_eq!(
        worker_connections["data"]["workerConnections"]["edges"],
        json!([])
    );
    assert_eq!(
        worker_connections["data"]["workerConnections"]["totalCount"],
        0
    );
    let missing_worker_connection = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query":"query WorkerConnection($id: ULID!) { workerConnection(connectionId: $id) { id } }",
                "variables":{"id":worker_connection_id}
            }),
        ))
        .await
        .unwrap();
    let missing_worker_connection = response_json(missing_worker_connection).await;
    assert!(missing_worker_connection["data"]["workerConnection"].is_null());
    assert_eq!(
        missing_worker_connection["errors"][0]["message"],
        "worker connection not found"
    );

    let get_query = router
        .clone()
        .oneshot(
            Request::get("/v0/gql?query=%7B%20__typename%20%7D")
                .header("authorization", format!("Bearer {SIGNING_KEY}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(get_query.status(), 200);
    assert_eq!(
        response_json(get_query).await["data"]["__typename"],
        "Query"
    );

    let playground = router
        .oneshot(Request::get("/v0").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(playground.status(), 200);
    let html = axum::body::to_bytes(playground.into_body(), 1_048_576)
        .await
        .unwrap();
    let html = String::from_utf8(html.to_vec()).unwrap();
    assert!(html.contains("/v0/gql"));

    state.close().await;
}

#[tokio::test]
async fn signed_worker_connection_history_is_durable_and_account_scoped() {
    let store = Store::start().await;
    let dir = tempfile::tempdir().unwrap();
    let sqlite_path = dir.path().join("graphql-connect-history.sqlite");
    let valkey = ValkeyConfig {
        host: "127.0.0.1".into(),
        port: store.config.address.port(),
        username: None,
        password: store.config.password.clone(),
        connect_timeout: Duration::from_millis(500),
        command_timeout: Duration::from_millis(500),
        uri: None,
    };
    let config = Config {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        server_kind: ServerKind::Dev,
        sqlite_path: sqlite_path.clone(),
        signing_key: SIGNING_KEY.into(),
        event_keys: vec!["event-key".into()],
        valkey: valkey.clone(),
    };
    let gateway = DevConnectGateway::bind(
        DevConnectGatewayOptions {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            public_host: None,
        },
        "http://127.0.0.1:8288".to_owned(),
    )
    .await
    .unwrap();
    let api = gateway.connect_api(SIGNING_KEY, &valkey).unwrap();
    let state = AppState::open(&config).await.unwrap().with_connect_api(api);
    let router = state.router();
    let db = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&format!("sqlite://{}", sqlite_path.display()))
        .await
        .unwrap();
    let app_id = "00000000-0000-4000-8000-0000000000a1";
    let dev_account = "00000000-0000-4000-a000-000000000000";
    let other_account = "00000000-0000-4000-a000-000000000099";
    let dev_env = "00000000-0000-4000-b000-000000000000";
    let visible_id = Ulid::new().to_string();
    let hidden_id = Ulid::new().to_string();
    let nullable_app_id = Ulid::new().to_string();
    let gateway_id = Ulid::new().to_string();
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    for (account_id, id, status, disconnected_at, reason, row_app_id) in [
        (
            dev_account,
            visible_id.as_str(),
            4,
            Some(now_ms),
            Some("client_disconnect"),
            Some(app_id),
        ),
        (
            other_account,
            hidden_id.as_str(),
            1,
            None,
            None,
            Some(app_id),
        ),
        (dev_account, nullable_app_id.as_str(), 1, None, None, None),
    ] {
        sqlx::query(
            "INSERT INTO worker_connections (
                account_id, workspace_id, app_name, app_id, id, gateway_id, instance_id,
                status, worker_ip, max_worker_concurrency, connected_at, last_heartbeat_at,
                disconnected_at, recorded_at, inserted_at, disconnect_reason, group_hash,
                sdk_lang, sdk_version, sdk_platform, sync_id, app_version, function_count,
                cpu_cores, mem_bytes, os
             ) VALUES (?, ?, 'connection-history-app', ?, ?, ?, 'instance', ?, '127.0.0.1',
                       4, ?, ?, ?, ?, ?, ?, ?, 'ts', '1.2.3', 'node', NULL, 'build-1', 1,
                       4, 4096, 'linux')",
        )
        .bind(account_id)
        .bind(dev_env)
        .bind(row_app_id)
        .bind(id)
        .bind(&gateway_id)
        .bind(status)
        .bind(now_ms - 1_000)
        .bind(now_ms)
        .bind(disconnected_at)
        .bind(now_ms)
        .bind(now_ms)
        .bind(reason)
        .bind(b"history-group".as_slice())
        .execute(&db)
        .await
        .unwrap();
    }

    let list_response = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query":"{ workerConnections(first: 10, orderBy: [], filter: {}) { totalCount edges { node { id status appID app { id } disconnectedAt disconnectReason } } } }"
            }),
        ))
        .await
        .unwrap();
    assert_eq!(list_response.status(), StatusCode::OK);
    let list = response_json(list_response).await;
    assert!(list.get("errors").is_none(), "{list}");
    assert_eq!(list["data"]["workerConnections"]["totalCount"], 2);
    let edges = list["data"]["workerConnections"]["edges"]
        .as_array()
        .unwrap();
    let visible_node = edges
        .iter()
        .find(|edge| edge["node"]["id"] == visible_id)
        .map(|edge| &edge["node"])
        .expect("visible worker connection should be present");
    assert_eq!(visible_node["status"], "DISCONNECTED");
    assert_eq!(visible_node["appID"], app_id);
    assert_eq!(visible_node["disconnectReason"], "client_disconnect");
    let nullable_node = edges
        .iter()
        .find(|edge| edge["node"]["id"] == nullable_app_id)
        .map(|edge| &edge["node"])
        .expect("worker connection with nullable app ID should be present");
    assert!(nullable_node["appID"].is_null());
    assert!(nullable_node["app"].is_null());
    assert_ne!(visible_id, hidden_id);

    let detail_response = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query":"query WorkerConnection($id: ULID!) { workerConnection(connectionId: $id) { id status disconnectedAt disconnectReason } }",
                "variables":{"id":visible_id}
            }),
        ))
        .await
        .unwrap();
    let detail = response_json(detail_response).await;
    assert!(detail.get("errors").is_none(), "{detail}");
    assert_eq!(
        detail["data"]["workerConnection"]["disconnectedAt"],
        visible_node["disconnectedAt"]
    );

    let hidden_response = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query":"query WorkerConnection($id: ULID!) { workerConnection(connectionId: $id) { id } }",
                "variables":{"id":hidden_id}
            }),
        ))
        .await
        .unwrap();
    let hidden = response_json(hidden_response).await;
    assert!(hidden["data"]["workerConnection"].is_null());
    assert_eq!(
        hidden["errors"][0]["message"],
        "worker connection not found"
    );

    let unsigned = router
        .oneshot(request(
            "POST",
            "/v0/gql",
            None,
            json!({
                "query":"{ workerConnections(first: 10, orderBy: [], filter: {}) { totalCount } }"
            }),
        ))
        .await
        .unwrap();
    assert_eq!(unsigned.status(), StatusCode::UNAUTHORIZED);
    db.close().await;
}

#[tokio::test]
async fn event_graphql_queries_match_go_filter_pagination_and_run_associations() {
    let store = Store::start().await;
    let dir = tempfile::tempdir().unwrap();
    let sqlite_path = dir.path().join("graphql-events.sqlite");
    let state = AppState::open(&Config {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        server_kind: ServerKind::Cloud,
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
    })
    .await
    .unwrap();
    let db = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&format!("sqlite://{}", sqlite_path.display()))
        .await
        .unwrap();

    sqlx::query(
        "INSERT INTO apps (id, name, sdk_language, sdk_version, framework, metadata, status,
                           error, checksum, url, method, app_version)
         VALUES (?, 'event-graphql-app', 'js', 'v3.0.0', 'test', '{}', 'connected', NULL,
                 'checksum-event', 'http://localhost:3000/api/inngest', 'serve', NULL)",
    )
    .bind(APP_ID)
    .execute(&db)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO functions (id, app_id, name, slug, config)
         VALUES (?, ?, 'Event GraphQL Function', 'event-graphql-function', '{}')",
    )
    .bind(FUNCTION_ID)
    .bind(APP_ID)
    .execute(&db)
    .await
    .unwrap();

    let first_event = Ulid::from_parts(1_704_067_201_000, 1);
    let second_event = Ulid::from_parts(1_704_067_202_000, 2);
    let internal_event = Ulid::from_parts(1_704_067_203_000, 3);
    for (id, name, external_id, event_data, event_ts, received_at) in [
        (
            first_event,
            "graphql/event.first",
            "external-first",
            r#"{"first":true}"#,
            "2024-01-01 00:00:01.123",
            "2024-01-01 00:00:01.500",
        ),
        (
            second_event,
            "graphql/event.second",
            "external-second",
            r#"{"second":true}"#,
            "2024-01-01 00:00:02.250",
            "2024-01-01 00:00:02.500",
        ),
        (
            internal_event,
            "inngest/internal",
            "internal-id",
            "{}",
            "2024-01-01 00:00:03.000",
            "2024-01-01 00:00:03.000",
        ),
    ] {
        sqlx::query(
            "INSERT INTO events
             (internal_id, account_id, workspace_id, source, source_id, received_at,
              event_id, event_name, event_data, event_user, event_v, event_ts)
             VALUES (?, ?, ?, 'test-source', 'source-id', ?, ?, ?, ?, '{}', '1', ?)",
        )
        .bind(id.to_bytes().as_slice())
        .bind("00000000-0000-4000-a000-000000000000")
        .bind(APP_ID)
        .bind(received_at)
        .bind(external_id)
        .bind(name)
        .bind(event_data)
        .bind(event_ts)
        .execute(&db)
        .await
        .unwrap();
    }

    let run_id = Ulid::from_parts(1_704_067_204_000, 4);
    sqlx::query(
        "INSERT INTO trace_runs
         (run_id, account_id, workspace_id, app_id, function_id, trace_id,
          queued_at, started_at, ended_at, status, source_id, trigger_ids,
          output, is_debounce, batch_id, cron_schedule, has_ai)
         VALUES (?, '00000000-0000-4000-a000-000000000000', ?, ?, ?, ?,
                 1704067202500, 1704067202600, 1704067202700, 300, '', ?, NULL, 0, NULL, NULL, 0)",
    )
    .bind(run_id.to_string())
    .bind(APP_ID)
    .bind(APP_ID)
    .bind(FUNCTION_ID)
    .bind(b"event-trace".as_slice())
    .bind(second_event.to_string().as_bytes())
    .execute(&db)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO function_runs
         (run_id, function_id, function_version, trigger_type, event_id, workspace_id, cron)
         VALUES (?, ?, 1, 'event', ?, ?, '0 * * * *')",
    )
    .bind(run_id.to_bytes().as_slice())
    .bind(FUNCTION_ID)
    .bind(second_event.to_bytes().as_slice())
    .bind(APP_ID)
    .execute(&db)
    .await
    .unwrap();
    let legacy_internal_id = Ulid::new();
    let legacy_event_id = Ulid::new();
    sqlx::query(
        "INSERT INTO events
         (internal_id, account_id, workspace_id, received_at, event_id, event_name,
          event_data, event_user, event_v, event_ts)
         VALUES (?, '00000000-0000-4000-a000-000000000000',
                 '00000000-0000-4000-b000-000000000000', CURRENT_TIMESTAMP,
                 ?, 'graphql/legacy', '{\"legacy\":true}', '{}', NULL, 0)",
    )
    .bind(legacy_internal_id.to_bytes().as_slice())
    .bind(legacy_event_id.to_string())
    .execute(&db)
    .await
    .unwrap();
    db.close().await;

    let router = state.router();
    let query = "query Events($after: String, $first: Int!) { eventsV2(first: $first, after: $after, filter: {from: \"2023-12-31T23:59:59Z\", until: \"2024-01-01T00:01:00Z\", eventNames: [\"graphql/event.first\", \"graphql/event.second\"]}) { edges { cursor node { id envID idempotencyKey name occurredAt receivedAt raw runs { id status function { name slug } } source { id name sourceKind } version } } totalCount pageInfo { hasNextPage hasPreviousPage startCursor endCursor } } }";
    let first_response = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({"query":query,"variables":{"after":null,"first":1}}),
        ))
        .await
        .unwrap();
    assert_eq!(first_response.status(), 200);
    let first = response_json(first_response).await;
    assert!(first.get("errors").is_none(), "{first}");
    let connection = &first["data"]["eventsV2"];
    assert_eq!(connection["totalCount"], 2);
    assert_eq!(connection["edges"].as_array().unwrap().len(), 1);
    assert_eq!(connection["pageInfo"]["hasNextPage"], true);
    assert_eq!(connection["pageInfo"]["hasPreviousPage"], false);
    let edge = &connection["edges"][0];
    assert_eq!(edge["node"]["id"], second_event.to_string());
    assert_eq!(edge["node"]["envID"], APP_ID);
    assert_eq!(edge["node"]["idempotencyKey"], "external-second");
    assert_eq!(edge["node"]["name"], "graphql/event.second");
    assert_eq!(edge["node"]["runs"][0]["id"], run_id.to_string());
    assert_eq!(edge["node"]["runs"][0]["status"], "COMPLETED");
    assert_eq!(
        edge["node"]["runs"][0]["function"]["name"],
        "Event GraphQL Function"
    );
    assert_eq!(
        edge["node"]["raw"],
        r#"{"data":{"second":true},"id":"external-second","name":"graphql/event.second","ts":1704067202250,"v":"1"}"#
    );
    let cursor = edge["cursor"].as_str().unwrap();

    let second_response = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({"query":query,"variables":{"after":cursor,"first":2}}),
        ))
        .await
        .unwrap();
    let second = response_json(second_response).await;
    assert!(second.get("errors").is_none(), "{second}");
    let connection = &second["data"]["eventsV2"];
    assert_eq!(connection["totalCount"], 2);
    assert_eq!(connection["edges"].as_array().unwrap().len(), 1);
    assert_eq!(
        connection["edges"][0]["node"]["id"],
        first_event.to_string()
    );
    assert_eq!(connection["pageInfo"]["hasNextPage"], false);
    assert_eq!(connection["pageInfo"]["hasPreviousPage"], true);

    let event_response = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query":"query Event($id: ULID!) { eventV2(id: $id) { id raw version } }",
                "variables":{"id":second_event.to_string()}
            }),
        ))
        .await
        .unwrap();
    let event = response_json(event_response).await;
    assert!(event.get("errors").is_none(), "{event}");
    assert_eq!(event["data"]["eventV2"]["id"], second_event.to_string());

    let stream_response = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query":"{ stream(query: {limit: 10}) { id trigger type createdAt inBatch runs { id cron } } }"
            }),
        ))
        .await
        .unwrap();
    assert_eq!(stream_response.status(), 200);
    let stream = response_json(stream_response).await;
    assert!(stream.get("errors").is_none(), "{stream}");
    let items = stream["data"]["stream"].as_array().unwrap();
    assert_eq!(items.len(), 3);
    let cron_item = items
        .iter()
        .find(|item| item["id"] == second_event.to_string())
        .unwrap();
    assert_eq!(cron_item["type"], "CRON");
    assert_eq!(cron_item["trigger"], "0 * * * *");
    assert_eq!(cron_item["runs"][0]["id"], run_id.to_string());
    assert_eq!(cron_item["inBatch"], false);

    let include_internal_response = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query":"{ stream(query: {limit: 10, includeInternalEvents: true}) { id } }"
            }),
        ))
        .await
        .unwrap();
    let include_internal = response_json(include_internal_response).await;
    assert!(
        include_internal.get("errors").is_none(),
        "{include_internal}"
    );
    assert_eq!(
        include_internal["data"]["stream"].as_array().unwrap().len(),
        2
    );
    assert!(
        include_internal["data"]["stream"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["id"] == internal_event.to_string())
    );

    let legacy_events_response = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query":"{ events(query: {}) { id externalID name createdAt payload raw } }"
            }),
        ))
        .await
        .unwrap();
    assert_eq!(legacy_events_response.status(), 200);
    let legacy_events = response_json(legacy_events_response).await;
    assert!(legacy_events.get("errors").is_none(), "{legacy_events}");
    let legacy_event = &legacy_events["data"]["events"][0];
    assert_eq!(legacy_event["id"], legacy_event_id.to_string());
    assert_eq!(legacy_event["name"], "graphql/legacy");
    assert_eq!(legacy_event["payload"], r#"{"legacy":true}"#);
    assert!(legacy_event["externalID"].is_null());
    assert!(legacy_event["raw"].is_null());

    state.close().await;
}

#[tokio::test]
async fn runs_list_filters_cel_and_paginates_without_collapsing_batch_runs() {
    let store = Store::start().await;
    let dir = tempfile::tempdir().unwrap();
    let sqlite_path = dir.path().join("graphql-runs.sqlite");
    let state = AppState::open(&Config {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        server_kind: ServerKind::Cloud,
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
    })
    .await
    .unwrap();
    let db = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&format!("sqlite://{}", sqlite_path.display()))
        .await
        .unwrap();

    let batch_function_id = "00000000-0000-4000-8000-000000000007";
    let account_id = "00000000-0000-4000-a000-000000000000";
    let workspace_id = "00000000-0000-4000-b000-000000000000";
    let events = [
        (
            Ulid::from_parts(1_704_067_201_000, 1),
            "runs/event",
            json!({"flag": true, "nullable": null, "idx": 1, "label": "literal output.num"}),
        ),
        (
            Ulid::from_parts(1_704_067_202_000, 2),
            "runs/event",
            json!({"flag": false, "idx": 2}),
        ),
        (
            Ulid::from_parts(1_704_067_203_000, 3),
            "runs/batch",
            json!({"idx": 0}),
        ),
        (
            Ulid::from_parts(1_704_067_204_000, 4),
            "runs/batch",
            json!({"idx": 1}),
        ),
        (
            Ulid::from_parts(1_704_067_205_000, 5),
            "runs/batch",
            json!({"idx": 2}),
        ),
        (
            Ulid::from_parts(1_704_067_206_000, 6),
            "runs/batch",
            json!({"idx": 3}),
        ),
    ];
    for (index, (id, name, data)) in events.iter().enumerate() {
        let event_id = format!("external-{index}");
        let event_ts = format!("2024-01-01 00:00:{:02}.000", index + 1);
        sqlx::query(
            "INSERT INTO events
             (internal_id, event_id, event_name, event_data, event_ts)
             VALUES (?, ?, ?, ?, ?)",
        )
        .bind(id.to_bytes().as_slice())
        .bind(event_id)
        .bind(name)
        .bind(data.to_string())
        .bind(event_ts)
        .execute(&db)
        .await
        .unwrap();
    }
    // Internal IDs can collide across tenants. The run is bound to the dev
    // tenant, so this conflicting row must not replace its legacy nullable
    // event payload during batched CEL prefetch.
    sqlx::query(
        "INSERT INTO events
         (internal_id, account_id, workspace_id, event_id, event_name, event_data, event_ts)
         VALUES (?, '11111111-1111-4111-a111-111111111111',
                 '22222222-2222-4222-a222-222222222222', 'other-tenant-event',
                 'runs/unrelated', '{\"foreign\":true}', '2024-01-01 00:00:01.000')",
    )
    .bind(events[0].0.to_bytes().as_slice())
    .execute(&db)
    .await
    .unwrap();

    let batch_one = Ulid::from_parts(1_704_067_207_000, 7);
    let batch_two = Ulid::from_parts(1_704_067_208_000, 8);
    let runs = [
        (
            Ulid::from_parts(1_704_067_210_000, 10),
            FUNCTION_ID,
            vec![events[0].0],
            Some(r#"{"num":12}"#),
            300,
            1_704_067_210_000_i64,
            None,
        ),
        (
            Ulid::from_parts(1_704_067_220_000, 11),
            FUNCTION_ID,
            vec![events[1].0],
            // This is the raw SDK response body. Go wraps it under `error`
            // when projecting the finalization span, which the CEL resolver
            // then reads from spans.output.
            Some(r#"{"message":"fail"}"#),
            400,
            1_704_067_220_000_i64,
            None,
        ),
        (
            batch_one,
            batch_function_id,
            vec![events[2].0, events[3].0],
            Some(r#"{"eventCount":2}"#),
            300,
            1_704_067_230_000_i64,
            Some(batch_one),
        ),
        (
            batch_two,
            batch_function_id,
            vec![events[4].0, events[5].0],
            Some(r#"{"eventCount":2}"#),
            300,
            1_704_067_230_000_i64,
            Some(batch_two),
        ),
    ];
    for (index, (run_id, function_id, event_ids, output, status, queued_at, batch_id)) in
        runs.iter().enumerate()
    {
        let trigger_ids = event_ids
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(",");
        let trace_id = format!("trace-{index}");
        sqlx::query(
            "INSERT INTO trace_runs
             (run_id, account_id, workspace_id, app_id, function_id, trace_id,
              queued_at, started_at, ended_at, status, source_id, trigger_ids,
              output, is_debounce, batch_id, cron_schedule, has_ai)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '', ?, ?, 0, ?, NULL, 0)",
        )
        .bind(run_id.to_string())
        .bind(account_id)
        .bind(workspace_id)
        .bind(APP_ID)
        .bind(*function_id)
        .bind(trace_id.as_bytes())
        .bind(*queued_at)
        .bind(*queued_at + 100)
        .bind(*queued_at + 200)
        .bind(*status)
        .bind(trigger_ids.as_bytes())
        .bind(output.map(|value| value.as_bytes()))
        .bind(batch_id.map(|id| id.to_bytes().to_vec()))
        .execute(&db)
        .await
        .unwrap();
        let span_id = format!("root-span-{index}");
        let span_status = if *status == 400 {
            "Failed"
        } else {
            "Completed"
        };
        let event_id_values = event_ids
            .iter()
            .map(|id| serde_json::Value::String(id.to_string()))
            .collect::<Vec<_>>();
        sqlx::query(
            "INSERT INTO spans
             (span_id, trace_id, parent_span_id, name, start_time, end_time,
              attributes, links, dynamic_span_id, account_id, app_id, function_id,
              run_id, env_id, output, status, input, event_ids)
             VALUES (?, ?, NULL, 'executor.run', ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?)",
        )
        .bind(&span_id)
        .bind(trace_id.as_bytes())
        .bind(*queued_at + 100)
        .bind(*queued_at + 200)
        .bind(json!({"_inngest.is.function.output": false}).to_string())
        .bind(&span_id)
        .bind(account_id)
        .bind(APP_ID)
        .bind(*function_id)
        .bind(run_id.to_string())
        .bind(workspace_id)
        .bind(r#"{"data":{"num":0}}"#)
        .bind(span_status)
        .bind(serde_json::Value::Array(event_id_values).to_string())
        .execute(&db)
        .await
        .unwrap();

        let output_value = output
            .and_then(|value| serde_json::from_str::<serde_json::Value>(value).ok())
            .unwrap_or(serde_json::Value::Null);
        let span_output = if *status == 400 {
            json!({"error": output_value})
        } else {
            json!({"data": output_value})
        };
        let output_span_id = format!("output-span-{index}");
        sqlx::query(
            "INSERT INTO spans
             (span_id, trace_id, parent_span_id, name, start_time, end_time,
              attributes, links, dynamic_span_id, account_id, app_id, function_id,
              run_id, env_id, output, status, input, event_ids)
             VALUES (?, ?, ?, 'Finalization', ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL)",
        )
        .bind(&output_span_id)
        .bind(trace_id.as_bytes())
        .bind(&span_id)
        .bind(*queued_at + 150)
        .bind(*queued_at + 200)
        .bind(json!({"is.function.output": true}).to_string())
        .bind(&output_span_id)
        .bind(account_id)
        .bind(APP_ID)
        .bind(*function_id)
        .bind(run_id.to_string())
        .bind(workspace_id)
        .bind(span_output.to_string())
        .bind(span_status)
        .execute(&db)
        .await
        .unwrap();
    }

    // The span reader preserves sub-millisecond root timestamps. Keep two
    // runs in the same millisecond so paging proves the cursor uses span time
    // instead of the millisecond trace_runs projection.
    sqlx::query("UPDATE spans SET start_time = ? WHERE span_id = ?")
        .bind("2024-01-01 00:00:10.100500 +0000 UTC")
        .bind("root-span-0")
        .execute(&db)
        .await
        .unwrap();
    sqlx::query("UPDATE spans SET start_time = ? WHERE span_id = ?")
        .bind("2024-01-01 00:00:10.100700 +0000 UTC")
        .bind("root-span-1")
        .execute(&db)
        .await
        .unwrap();
    sqlx::query("UPDATE spans SET end_time = ? WHERE span_id = ?")
        .bind("2024-01-01 00:00:10.200500 +0000 UTC")
        .bind("root-span-0")
        .execute(&db)
        .await
        .unwrap();
    sqlx::query("UPDATE spans SET end_time = ? WHERE span_id = ?")
        .bind("2024-01-01 00:00:10.200700 +0000 UTC")
        .bind("root-span-1")
        .execute(&db)
        .await
        .unwrap();
    // Both table timestamps tie. The CEL span path must use MAX(span.end_time)
    // for ordering and its cursor rather than the millisecond projection.
    sqlx::query("UPDATE trace_runs SET ended_at = ? WHERE run_id IN (?, ?)")
        .bind(1_704_067_210_200_i64)
        .bind(runs[0].0.to_string())
        .bind(runs[1].0.to_string())
        .execute(&db)
        .await
        .unwrap();
    db.close().await;

    let router = state.router();
    let page_query = r#"query Runs($from: Time!, $until: Time!, $first: Int!, $after: String, $functions: [UUID!]) {
        runs(first: $first, after: $after,
             orderBy: [{field: QUEUED_AT, direction: DESC}],
             filter: {from: $from, until: $until, functionIDs: $functions}) {
            edges { cursor node { id status traceID queuedAt startedAt endedAt } }
            pageInfo { startCursor endCursor hasNextPage }
            totalCount
        }
    }"#;
    let variables = |after: Option<String>, first: i32, functions: Option<Vec<&str>>| {
        json!({
            "from": "2024-01-01T00:00:00Z",
            "until": "2024-01-02T00:00:00Z",
            "first": first,
            "after": after,
            "functions": functions,
        })
    };
    let first_response = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({"query":page_query,"variables":variables(None, 2, None)}),
        ))
        .await
        .unwrap();
    let first_page = response_json(first_response).await;
    assert!(first_page.get("errors").is_none(), "{first_page}");
    let connection = &first_page["data"]["runs"];
    assert_eq!(connection["totalCount"], 4);
    assert_eq!(connection["edges"].as_array().unwrap().len(), 2);
    assert_eq!(connection["pageInfo"]["hasNextPage"], true);
    for edge in connection["edges"].as_array().unwrap() {
        assert_eq!(edge["node"]["queuedAt"], edge["node"]["startedAt"]);
    }
    assert_eq!(
        connection["pageInfo"]["startCursor"],
        connection["edges"][0]["cursor"]
    );
    let after = connection["pageInfo"]["endCursor"]
        .as_str()
        .unwrap()
        .to_owned();

    let second_response = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({"query":page_query,"variables":variables(Some(after), 2, None)}),
        ))
        .await
        .unwrap();
    let second_page = response_json(second_response).await;
    assert!(second_page.get("errors").is_none(), "{second_page}");
    let connection = &second_page["data"]["runs"];
    assert_eq!(connection["totalCount"], 4);
    assert_eq!(connection["edges"].as_array().unwrap().len(), 2);
    // The Go resolver sets hasNextPage when the current result count exactly
    // fills the requested page, so an exact final page still reports true.
    assert_eq!(connection["pageInfo"]["hasNextPage"], true);
    let after = connection["pageInfo"]["endCursor"]
        .as_str()
        .unwrap()
        .to_owned();
    let empty_response = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({"query":page_query,"variables":variables(Some(after), 2, None)}),
        ))
        .await
        .unwrap();
    let empty_page = response_json(empty_response).await;
    assert!(empty_page.get("errors").is_none(), "{empty_page}");
    assert_eq!(empty_page["data"]["runs"]["totalCount"], 4);
    assert_eq!(
        empty_page["data"]["runs"]["edges"]
            .as_array()
            .unwrap()
            .len(),
        0
    );
    assert_eq!(empty_page["data"]["runs"]["pageInfo"]["hasNextPage"], false);

    let go_cursor = base64::engine::general_purpose::STANDARD.encode(
        json!({
            "id": runs[1].0.to_string(),
            "c": {
                "start_time": {
                    "f": "start_time",
                    "v": 1_704_067_210_100_i64 * 1_000 + 700
                }
            }
        })
        .to_string(),
    );
    let go_cursor_page = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({"query":page_query,"variables":variables(Some(go_cursor), 20, None)}),
        ))
        .await
        .unwrap();
    let go_cursor_page = response_json(go_cursor_page).await;
    assert!(go_cursor_page.get("errors").is_none(), "{go_cursor_page}");
    assert_eq!(go_cursor_page["data"]["runs"]["totalCount"], 4);
    assert_eq!(
        go_cursor_page["data"]["runs"]["edges"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        go_cursor_page["data"]["runs"]["edges"][0]["node"]["id"],
        runs[0].0.to_string()
    );

    let status_filter = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query":"query Runs($from: Time!, $until: Time!, $app: [UUID!], $function: [UUID!]) { runs(first: 20, orderBy: [{field: QUEUED_AT, direction: DESC}], filter: {from: $from, until: $until, appIDs: $app, functionIDs: $function, status: [COMPLETED]}) { edges { node { id status } } totalCount } }",
                "variables":{
                    "from":"2024-01-01T00:00:00Z",
                    "until":"2024-01-02T00:00:00Z",
                    "app":[APP_ID],
                    "function":[FUNCTION_ID]
                }
            }),
        ))
        .await
        .unwrap();
    let status_filter = response_json(status_filter).await;
    assert!(status_filter.get("errors").is_none(), "{status_filter}");
    assert_eq!(status_filter["data"]["runs"]["totalCount"], 1);
    assert_eq!(
        status_filter["data"]["runs"]["edges"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    let span_until = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query":"query Runs($from: Time!, $until: Time!) { runs(first: 20, orderBy: [{field: QUEUED_AT, direction: DESC}], filter: {from: $from, until: $until}) { edges { node { id } } totalCount } }",
                "variables":{
                    "from":"2024-01-01T00:00:10.100Z",
                    "until":"2024-01-01T00:00:10.100Z"
                }
            }),
        ))
        .await
        .unwrap();
    let span_until = response_json(span_until).await;
    assert!(span_until.get("errors").is_none(), "{span_until}");
    // The Go root-span route applies inclusive start_time bounds to the exact
    // executor.run timestamp, including when CEL forces the span query path.
    assert_eq!(span_until["data"]["runs"]["totalCount"], 0);

    let span_until_exact = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query":"query Runs($from: Time!, $until: Time!) { runs(first: 20, orderBy: [{field: QUEUED_AT, direction: DESC}], filter: {from: $from, until: $until}) { edges { node { id } } totalCount } }",
                "variables":{
                    "from":"2024-01-01T00:00:10.100Z",
                    "until":"2024-01-01T00:00:10.100500Z"
                }
            }),
        ))
        .await
        .unwrap();
    let span_until_exact = response_json(span_until_exact).await;
    assert!(
        span_until_exact.get("errors").is_none(),
        "{span_until_exact}"
    );
    assert_eq!(span_until_exact["data"]["runs"]["totalCount"], 1);
    assert_eq!(
        span_until_exact["data"]["runs"]["edges"][0]["node"]["id"],
        runs[0].0.to_string()
    );

    let precise_page_query = r#"query Runs($from: Time!, $until: Time!, $after: String, $first: Int!, $functions: [UUID!]) {
        runs(first: $first, after: $after,
             orderBy: [{field: QUEUED_AT, direction: DESC}],
             filter: {from: $from, until: $until, functionIDs: $functions}) {
            edges { cursor node { id queuedAt startedAt } }
            totalCount
        }
    }"#;
    let precise_page = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query":precise_page_query,
                "variables":{
                    "from":"2024-01-01T00:00:10.100Z",
                    "until":"2024-01-01T00:00:10.101Z",
                    "after":null,
                    "first":1,
                    "functions":[FUNCTION_ID]
                }
            }),
        ))
        .await
        .unwrap();
    let precise_page = response_json(precise_page).await;
    assert!(precise_page.get("errors").is_none(), "{precise_page}");
    assert_eq!(precise_page["data"]["runs"]["totalCount"], 2);
    assert_eq!(
        precise_page["data"]["runs"]["edges"][0]["node"]["id"],
        runs[1].0.to_string()
    );
    let precise_queued_at = chrono::DateTime::parse_from_rfc3339(
        precise_page["data"]["runs"]["edges"][0]["node"]["queuedAt"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        precise_queued_at.timestamp_nanos_opt(),
        Some(1_704_067_210_100_700_000)
    );
    let precise_after = precise_page["data"]["runs"]["edges"][0]["cursor"]
        .as_str()
        .unwrap()
        .to_owned();
    let precise_second_page = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query":precise_page_query,
                "variables":{
                    "from":"2024-01-01T00:00:10.100Z",
                    "until":"2024-01-01T00:00:10.101Z",
                    "after":precise_after,
                    "first":1,
                    "functions":[FUNCTION_ID]
                }
            }),
        ))
        .await
        .unwrap();
    let precise_second_page = response_json(precise_second_page).await;
    assert!(
        precise_second_page.get("errors").is_none(),
        "{precise_second_page}"
    );
    assert_eq!(
        precise_second_page["data"]["runs"]["edges"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        precise_second_page["data"]["runs"]["edges"][0]["node"]["id"],
        runs[0].0.to_string()
    );

    let duplicate_order = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query":"query Runs($from: Time!, $until: Time!) { runs(first: 1, orderBy: [{field: QUEUED_AT, direction: ASC}, {field: QUEUED_AT, direction: DESC}], filter: {from: $from, until: $until}) { edges { node { id } } totalCount } }",
                "variables":{
                    "from":"2024-01-01T00:00:00Z",
                    "until":"2024-01-02T00:00:00Z"
                }
            }),
        ))
        .await
        .unwrap();
    let duplicate_order = response_json(duplicate_order).await;
    assert!(duplicate_order.get("errors").is_none(), "{duplicate_order}");
    assert_eq!(
        duplicate_order["data"]["runs"]["edges"][0]["node"]["id"],
        batch_one.to_string()
    );

    let table_until = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query":"query Runs($from: Time!, $until: Time!) { runs(first: 20, orderBy: [{field: ENDED_AT, direction: DESC}], filter: {from: $from, until: $until, timeField: ENDED_AT}) { edges { node { id } } totalCount } }",
                "variables":{
                    "from":"2024-01-01T00:00:00Z",
                    "until":"2024-01-01T00:00:10.200Z"
                }
            }),
        ))
        .await
        .unwrap();
    let table_until = response_json(table_until).await;
    assert!(table_until.get("errors").is_none(), "{table_until}");
    assert_eq!(table_until["data"]["runs"]["totalCount"], 0);
    assert_eq!(
        table_until["data"]["runs"]["edges"]
            .as_array()
            .unwrap()
            .len(),
        0
    );

    let ended_span_until = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query":"query Runs($from: Time!, $until: Time!, $cel: String!) { runs(first: 20, orderBy: [{field: ENDED_AT, direction: DESC}], filter: {from: $from, until: $until, timeField: ENDED_AT, query: $cel}) { edges { node { id } } totalCount } }",
                "variables":{
                    "from":"2024-01-01T00:00:10.200Z",
                    "until":"2024-01-01T00:00:10.201Z",
                    "cel":"event.name == 'runs/event'"
                }
            }),
        ))
        .await
        .unwrap();
    let ended_span_until = response_json(ended_span_until).await;
    assert!(
        ended_span_until.get("errors").is_none(),
        "{ended_span_until}"
    );
    assert_eq!(ended_span_until["data"]["runs"]["totalCount"], 2);
    assert_eq!(
        ended_span_until["data"]["runs"]["edges"][0]["node"]["id"],
        runs[1].0.to_string()
    );

    let ended_cursor_query = r#"query Runs($from: Time!, $until: Time!, $after: String) {
        runs(first: 1, after: $after,
             orderBy: [{field: ENDED_AT, direction: DESC}],
             filter: {from: $from, until: $until, timeField: ENDED_AT, query: "event.name == 'runs/event'"}) {
            edges { cursor node { id endedAt } }
            totalCount
        }
    }"#;
    let ended_cursor_page = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query":ended_cursor_query,
                "variables":{
                    "from":"2024-01-01T00:00:10.200Z",
                    "until":"2024-01-01T00:00:10.201Z",
                    "after":null
                }
            }),
        ))
        .await
        .unwrap();
    let ended_cursor_page = response_json(ended_cursor_page).await;
    assert!(
        ended_cursor_page.get("errors").is_none(),
        "{ended_cursor_page}"
    );
    assert_eq!(ended_cursor_page["data"]["runs"]["totalCount"], 2);
    assert_eq!(
        ended_cursor_page["data"]["runs"]["edges"][0]["node"]["id"],
        runs[1].0.to_string()
    );
    let ended_cursor = ended_cursor_page["data"]["runs"]["edges"][0]["cursor"]
        .as_str()
        .unwrap()
        .to_owned();
    let ended_second_page = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query":ended_cursor_query,
                "variables":{
                    "from":"2024-01-01T00:00:10.200Z",
                    "until":"2024-01-01T00:00:10.201Z",
                    "after":ended_cursor
                }
            }),
        ))
        .await
        .unwrap();
    let ended_second_page = response_json(ended_second_page).await;
    assert!(
        ended_second_page.get("errors").is_none(),
        "{ended_second_page}"
    );
    assert_eq!(
        ended_second_page["data"]["runs"]["edges"][0]["node"]["id"],
        runs[0].0.to_string()
    );

    let cel_query = r#"query Runs($from: Time!, $until: Time!, $cel: String!, $functions: [UUID!]) {
        runs(first: 20, orderBy: [{field: QUEUED_AT, direction: DESC}],
             filter: {from: $from, until: $until, functionIDs: $functions, query: $cel}) {
            edges { node { id isBatch } }
            totalCount
        }
    }"#;
    let mixed = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query":cel_query,
                "variables":{
                    "from":"2024-01-01T00:00:00Z",
                    "until":"2024-01-02T00:00:00Z",
                    "functions":[FUNCTION_ID],
                    "cel":"event.name == 'runs/event'\nevent.data.flag == true\noutput.num > 10"
                }
            }),
        ))
        .await
        .unwrap();
    let mixed = response_json(mixed).await;
    assert!(mixed.get("errors").is_none(), "{mixed}");
    assert_eq!(mixed["data"]["runs"]["totalCount"], 1);
    assert_eq!(mixed["data"]["runs"]["edges"].as_array().unwrap().len(), 1);
    assert_eq!(
        mixed["data"]["runs"]["edges"][0]["node"]["id"],
        runs[0].0.to_string()
    );

    let combined = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query":cel_query,
                "variables":{
                    "from":"2024-01-01T00:00:00Z",
                    "until":"2024-01-02T00:00:00Z",
                    "functions":[FUNCTION_ID],
                    "cel":"event.name == 'runs/event' && output.num > 10"
                }
            }),
        ))
        .await
        .unwrap();
    let combined = response_json(combined).await;
    assert!(combined.get("errors").is_none(), "{combined}");
    assert_eq!(combined["data"]["runs"]["totalCount"], 1);
    assert_eq!(
        combined["data"]["runs"]["edges"].as_array().unwrap().len(),
        1
    );

    let batch = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query":cel_query,
                "variables":{
                    "from":"2024-01-01T00:00:00Z",
                    "until":"2024-01-02T00:00:00Z",
                    "functions":[batch_function_id],
                    "cel":"event.name == 'runs/batch'\nevent.data.idx >= 0"
                }
            }),
        ))
        .await
        .unwrap();
    let batch = response_json(batch).await;
    assert!(batch.get("errors").is_none(), "{batch}");
    assert_eq!(batch["data"]["runs"]["totalCount"], 2);
    assert_eq!(batch["data"]["runs"]["edges"].as_array().unwrap().len(), 2);
    assert!(
        batch["data"]["runs"]["edges"]
            .as_array()
            .unwrap()
            .iter()
            .all(|edge| edge["node"]["isBatch"] == true)
    );

    let null_query = r#"query Runs($from: Time!, $until: Time!, $cel: String!, $functions: [UUID!]) {
        runs(first: 20, orderBy: [{field: QUEUED_AT, direction: DESC}],
             filter: {from: $from, until: $until, functionIDs: $functions, query: $cel}) {
            edges { node { id } }
            totalCount
        }
    }"#;
    for (expression, expected) in [
        ("event.data.nullable == null", 1),
        ("event.data.missing == null", 0),
        ("error.message == 'fail'", 1),
        ("event.data.label == 'literal output.num'", 1),
        // A colliding internal ID from another tenant must not satisfy CEL
        // for the dev run that retained this ID as its trigger.
        ("event.data.foreign == true", 0),
    ] {
        let response = router
            .clone()
            .oneshot(request(
                "POST",
                "/v0/gql",
                Some(SIGNING_KEY),
                json!({
                    "query":null_query,
                    "variables":{
                        "from":"2024-01-01T00:00:00Z",
                        "until":"2024-01-02T00:00:00Z",
                        "functions":[FUNCTION_ID],
                        "cel":expression
                    }
                }),
            ))
            .await
            .unwrap();
        let result = response_json(response).await;
        assert!(result.get("errors").is_none(), "{result}");
        assert_eq!(
            result["data"]["runs"]["totalCount"], expected,
            "{expression}"
        );
        assert_eq!(
            result["data"]["runs"]["edges"].as_array().unwrap().len(),
            expected as usize,
            "{expression}"
        );
    }
    let unsupported_cel = router
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query":null_query,
                "variables":{
                    "from":"2024-01-01T00:00:00Z",
                    "until":"2024-01-02T00:00:00Z",
                    "functions":[FUNCTION_ID],
                    "cel":"true"
                }
            }),
        ))
        .await
        .unwrap();
    assert!(response_json(unsupported_cel).await["errors"].is_array());
    state.close().await;
}

#[tokio::test]
async fn graphql_rejects_oversized_and_non_json_post_bodies() {
    let store = Store::start().await;
    let dir = tempfile::tempdir().unwrap();
    let state = AppState::open(&Config {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        server_kind: ServerKind::Cloud,
        sqlite_path: dir.path().join("graphql-limit.sqlite"),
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
    })
    .await
    .unwrap();

    let router = state.router();
    let oversized = router
        .clone()
        .oneshot(
            Request::post("/v0/gql")
                .header("authorization", format!("Bearer {SIGNING_KEY}"))
                .header("content-type", "application/json")
                .body(Body::from(format!(
                    "{{\"query\":\"{}\"}}",
                    "x".repeat(1_048_577)
                )))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(oversized.status(), 413);

    let unsupported = router
        .oneshot(
            Request::post("/v0/gql")
                .header("authorization", format!("Bearer {SIGNING_KEY}"))
                .header("content-type", "text/plain")
                .body(Body::from("{ functions { id } }"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unsupported.status(), 415);
    state.close().await;
}

#[tokio::test]
async fn app_delete_mutations_match_soft_delete_and_name_lookup_contract() {
    let store = Store::start().await;
    let dir = tempfile::tempdir().unwrap();
    let sqlite_path = dir.path().join("graphql-delete-app.sqlite");
    let state = AppState::open(&Config {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        server_kind: ServerKind::Cloud,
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
    })
    .await
    .unwrap();
    let db = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&format!("sqlite://{}", sqlite_path.display()))
        .await
        .unwrap();
    let first = "00000000-0000-4000-8000-000000000101";
    let second = "00000000-0000-4000-8000-000000000102";
    let archived = "00000000-0000-4000-8000-000000000103";
    let by_id = "00000000-0000-4000-8000-000000000104";
    sqlx::query(
        "INSERT INTO apps (id, name, sdk_language, sdk_version, framework, metadata, status,
                           error, checksum, url, method, app_version)
         VALUES (?, 'delete-target', 'js', 'v3.0.0', 'test', '{}', 'connected', NULL,
                 'delete-first', 'http://localhost:3001/api/inngest', 'serve', NULL),
                (?, 'other-active', 'js', 'v3.0.0', 'test', '{}', 'connected', NULL,
                 'delete-second', 'http://localhost:3002/api/inngest', 'serve', NULL),
                (?, 'already-archived', 'js', 'v3.0.0', 'test', '{}', 'connected', NULL,
                 'delete-archived', 'http://localhost:3003/api/inngest', 'serve', NULL),
                (?, 'delete-by-id', 'js', 'v3.0.0', 'test', '{}', 'connected', NULL,
                 'delete-by-id', 'http://localhost:3004/api/inngest', 'serve', NULL)",
    )
    .bind(first)
    .bind(second)
    .bind(archived)
    .bind(by_id)
    .execute(&db)
    .await
    .unwrap();
    sqlx::query("UPDATE apps SET archived_at = '2030-01-01T00:00:00Z' WHERE id = ?")
        .bind(archived)
        .execute(&db)
        .await
        .unwrap();
    db.close().await;

    let router = state.router();
    let delete_by_id = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query":"mutation DeleteApp($id: String!) { deleteApp(id: $id) }",
                "variables":{"id":by_id}
            }),
        ))
        .await
        .unwrap();
    let body = response_json(delete_by_id).await;
    assert!(body.get("errors").is_none(), "{body}");
    assert_eq!(body["data"]["deleteApp"], by_id);

    let missing_id = "00000000-0000-4000-8000-000000000105";
    let delete_missing = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query":"mutation DeleteApp($id: String!) { deleteApp(id: $id) }",
                "variables":{"id":missing_id}
            }),
        ))
        .await
        .unwrap();
    let body = response_json(delete_missing).await;
    assert!(body.get("errors").is_none(), "{body}");
    assert_eq!(body["data"]["deleteApp"], missing_id);

    let delete_by_name = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query":"mutation DeleteAppByName($name: String!) { deleteAppByName(name: $name) }",
                "variables":{"name":"delete-target"}
            }),
        ))
        .await
        .unwrap();
    let body = response_json(delete_by_name).await;
    assert!(body.get("errors").is_none(), "{body}");
    assert_eq!(body["data"]["deleteAppByName"], true);

    let delete_absent_name = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query":"mutation DeleteAppByName($name: String!) { deleteAppByName(name: $name) }",
                "variables":{"name":"not-present"}
            }),
        ))
        .await
        .unwrap();
    let body = response_json(delete_absent_name).await;
    assert!(body.get("errors").is_none(), "{body}");
    assert_eq!(body["data"]["deleteAppByName"], false);

    let delete_archived_name = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query":"mutation DeleteAppByName($name: String!) { deleteAppByName(name: $name) }",
                "variables":{"name":"already-archived"}
            }),
        ))
        .await
        .unwrap();
    let body = response_json(delete_archived_name).await;
    assert!(body.get("errors").is_none(), "{body}");
    assert_eq!(body["data"]["deleteAppByName"], false);

    let db = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&format!("sqlite://{}", sqlite_path.display()))
        .await
        .unwrap();
    let archived_at: Option<String> =
        sqlx::query_scalar("SELECT archived_at FROM apps WHERE id = ?")
            .bind(first)
            .fetch_one(&db)
            .await
            .unwrap();
    assert!(
        archived_at.is_some(),
        "first active name match was not deleted"
    );
    let second_archived_at: Option<String> =
        sqlx::query_scalar("SELECT archived_at FROM apps WHERE id = ?")
            .bind(second)
            .fetch_one(&db)
            .await
            .unwrap();
    assert!(second_archived_at.is_none(), "unrelated app was deleted");
    let existing_archived_at: Option<String> =
        sqlx::query_scalar("SELECT archived_at FROM apps WHERE id = ?")
            .bind(archived)
            .fetch_one(&db)
            .await
            .unwrap();
    assert_eq!(
        existing_archived_at.as_deref(),
        Some("2030-01-01T00:00:00Z")
    );
    let deleted_by_id: Option<String> =
        sqlx::query_scalar("SELECT archived_at FROM apps WHERE id = ?")
            .bind(by_id)
            .fetch_one(&db)
            .await
            .unwrap();
    assert!(deleted_by_id.is_some());
    state.close().await;
}

#[tokio::test]
async fn app_update_mutation_matches_url_only_returning_contract() {
    let store = Store::start().await;
    let dir = tempfile::tempdir().unwrap();
    let sqlite_path = dir.path().join("graphql-update-app.sqlite");
    let state = AppState::open(&Config {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        server_kind: ServerKind::Cloud,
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
    })
    .await
    .unwrap();
    let db = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&format!("sqlite://{}", sqlite_path.display()))
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO apps (id, name, sdk_language, sdk_version, framework, metadata, status,
                           error, checksum, url, method, app_version)
         VALUES (?, 'update-target', 'js', 'v3.0.0', 'test', '{}', 'connected', NULL,
                 'update-checksum', 'http://localhost:3001/api/inngest', 'serve', NULL)",
    )
    .bind(APP_ID)
    .execute(&db)
    .await
    .unwrap();
    db.close().await;

    let router = state.router();
    let updated = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query":"mutation UpdateApp($input: UpdateAppInput!) { updateApp(input: $input) { id name } }",
                "variables":{"input":{"id":APP_ID,"url":"relative/path"}}
            }),
        ))
        .await
        .unwrap();
    let body = response_json(updated).await;
    assert!(body.get("errors").is_none(), "{body}");
    assert_eq!(body["data"]["updateApp"]["id"], APP_ID);
    assert_eq!(body["data"]["updateApp"]["name"], "update-target");

    let db = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&format!("sqlite://{}", sqlite_path.display()))
        .await
        .unwrap();
    let stored_url: String = sqlx::query_scalar("SELECT url FROM apps WHERE id = ?")
        .bind(APP_ID)
        .fetch_one(&db)
        .await
        .unwrap();
    assert_eq!(
        stored_url, "relative/path",
        "updateApp must not normalize URLs"
    );
    db.close().await;

    let absent = router
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query":"mutation UpdateApp($input: UpdateAppInput!) { updateApp(input: $input) { id } }",
                "variables":{"input":{"id":"00000000-0000-4000-8000-000000000099","url":"http://new.example"}}
            }),
        ))
        .await
        .unwrap();
    let body = response_json(absent).await;
    assert!(body.get("errors").is_some(), "{body}");
    assert!(body["data"]["updateApp"].is_null());
    state.close().await;
}

#[tokio::test]
async fn create_app_signs_discovery_ping_and_returns_registered_app() {
    let store = Store::start().await;
    let dir = tempfile::tempdir().unwrap();
    let sqlite_path = dir.path().join("graphql-create-app.sqlite");
    let state = AppState::open(&Config {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        server_kind: ServerKind::Cloud,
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
    })
    .await
    .unwrap();
    let registration_router = state.router();
    let observed = Arc::new(Mutex::new(Vec::new()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let sdk = Router::new()
        .fallback(create_app_sdk_ping)
        .with_state(CreateAppSdkState {
            registration_router,
            observed: observed.clone(),
        });
    let sdk_server = tokio::spawn(async move { axum::serve(listener, sdk).await.unwrap() });

    let response = state
        .router()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query":"mutation CreateApp($input: CreateAppInput!) { createApp(input: $input) { id externalID name functions { slug } } }",
                "variables":{"input":{"url":format!("{address}/api/inngest")}}
            }),
        ))
        .await
        .unwrap();
    let body = response_json(response).await;
    assert!(body.get("errors").is_none(), "{body}");
    assert_eq!(body["data"]["createApp"]["name"], "created-by-create-app");
    assert_eq!(
        body["data"]["createApp"]["externalID"],
        "created-by-create-app"
    );
    assert_eq!(
        body["data"]["createApp"]["functions"][0]["slug"],
        "created-by-create-app-function"
    );

    {
        let requests = observed.lock().unwrap();
        assert_eq!(requests.len(), 1);
        let ping = &requests[0];
        assert_eq!(ping.method, "PUT");
        assert_eq!(ping.uri, "/api/inngest");
        assert_eq!(ping.server_kind.as_deref(), Some("cloud"));
        let expected_ping_url = format!("http://localhost:{}/api/inngest", address.port());
        assert_eq!(
            serde_json::from_str::<Value>(&ping.body).unwrap()["url"],
            expected_ping_url
        );
        let signature = ping.signature.as_deref().expect("signed discovery ping");
        assert!(signature.starts_with("t="));
        assert!(!signature.contains(SIGNING_KEY));
        assert!(!ping.body.contains(SIGNING_KEY));
        assert!(!ping.uri.contains(SIGNING_KEY));
    }

    sdk_server.abort();
    state.close().await;
}

#[tokio::test]
async fn create_app_ping_failure_leaves_an_unreachable_placeholder() {
    let store = Store::start().await;
    let dir = tempfile::tempdir().unwrap();
    let sqlite_path = dir.path().join("graphql-create-app-failure.sqlite");
    let state = AppState::open(&Config {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        server_kind: ServerKind::Cloud,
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
    })
    .await
    .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let sdk = Router::new().fallback(|_: axum::extract::Request| async {
        (StatusCode::UNAUTHORIZED, "").into_response()
    });
    let sdk_server = tokio::spawn(async move { axum::serve(listener, sdk).await.unwrap() });

    let response = state
        .router()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query":"mutation CreateApp($input: CreateAppInput!) { createApp(input: $input) { id } }",
                "variables":{"input":{"url":format!("http://{address}/api/inngest")}}
            }),
        ))
        .await
        .unwrap();
    let body = response_json(response).await;
    assert_eq!(body["errors"][0]["message"], "unauthorized");
    assert!(body["data"]["createApp"].is_null());

    let db = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&format!("sqlite://{}", sqlite_path.display()))
        .await
        .unwrap();
    let normalized_url = format!("http://localhost:{}/api/inngest", address.port());
    let (name, error): (String, Option<String>) =
        sqlx::query_as("SELECT name, error FROM apps WHERE url = ? AND archived_at IS NULL")
            .bind(normalized_url)
            .fetch_one(&db)
            .await
            .unwrap();
    assert_eq!(name, "");
    assert_eq!(error.as_deref(), Some("unreachable"));

    db.close().await;
    sdk_server.abort();
    state.close().await;
}

#[tokio::test]
async fn invoke_function_mutation_uses_authenticated_invocation_intake() {
    let store = Store::start().await;
    let dir = tempfile::tempdir().unwrap();
    let sqlite_path = dir.path().join("graphql-invoke-function.sqlite");
    let state = AppState::open(&Config {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        server_kind: ServerKind::Cloud,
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
    })
    .await
    .unwrap();
    let router = state.router();
    let registration = router
        .clone()
        .oneshot(request(
            "POST",
            "/fn/register",
            Some(SIGNING_KEY),
            json!({
                "v":"1",
                "url":"http://127.0.0.1:3000/api/inngest",
                "deployType":"ping",
                "sdk":"js:v3.0.0",
                "framework":"test",
                "appName":"graphql-invoke-app",
                "functions":[{
                    "id":"graphql-invoke-function",
                    "name":"GraphQL Invoke Function",
                    "triggers":[{"event":"invoke/ordinary"}],
                    "steps":{"step":{"id":"step", "name":"step", "runtime":{"url":"http://127.0.0.1:3000/api/inngest"}}}
                }],
                "headers":{},
                "capabilities":{}
            }),
        ))
        .await
        .unwrap();
    assert_eq!(registration.status(), 200);

    let session_id = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
    let debug_run_id = "01ARZ3NDEKTSV4RRFFQ69G5FAW";
    let invoked = router
        .clone()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query":"mutation Invoke($data: Map, $meta: Map, $user: Map, $session: ULID, $debugRun: ULID, $functionSlug: String!) { invokeFunction(data: $data, functionSlug: $functionSlug, meta: $meta, user: $user, debugSessionID: $session, debugRunID: $debugRun) }",
                "variables":{
                    "data":{"value":73},
                    "meta":{"sessions":{"customer":17}},
                    "user":{"name":"graph user"},
                    "session":session_id,
                    "debugRun":debug_run_id,
                    "functionSlug":"graphql-invoke-function"
                }
            }),
        ))
        .await
        .unwrap();
    let body = response_json(invoked).await;
    assert!(body.get("errors").is_none(), "{body}");
    assert_eq!(body["data"]["invokeFunction"], true);

    let db = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&format!("sqlite://{}", sqlite_path.display()))
        .await
        .unwrap();
    let (event_name, event_data, event_user): (String, String, String) = sqlx::query_as(
        "SELECT event_name, event_data, event_user FROM events
         WHERE event_name = 'inngest/function.invoked' ORDER BY received_at DESC LIMIT 1",
    )
    .fetch_one(&db)
    .await
    .unwrap();
    assert_eq!(event_name, "inngest/function.invoked");
    let event_data: Value = serde_json::from_str(&event_data).unwrap();
    let event_user: Value = serde_json::from_str(&event_user).unwrap();
    assert_eq!(event_data["value"], 73);
    assert_eq!(event_data["_inngest"]["fn_id"], "graphql-invoke-function");
    assert_eq!(event_data["_inngest"]["debug_session_id"], session_id);
    assert_eq!(event_data["_inngest"]["debug_run_id"], debug_run_id);
    assert_eq!(event_user["name"], "graph user");

    let invalid_meta = router
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query":"mutation Invoke($meta: Map, $functionSlug: String!) { invokeFunction(functionSlug: $functionSlug, meta: $meta) }",
                "variables":{"meta":{"unsupported":true},"functionSlug":"graphql-invoke-function"}
            }),
        ))
        .await
        .unwrap();
    let body = response_json(invalid_meta).await;
    assert!(body.get("errors").is_some(), "{body}");
    assert!(
        body["errors"][0]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("event meta")
    );
    state.close().await;
}

#[tokio::test]
async fn signed_run_defers_and_deferred_from_read_persisted_span_linkage() {
    let store = Store::start().await;
    let dir = tempfile::tempdir().unwrap();
    let sqlite_path = dir.path().join("graphql-defers.sqlite");
    let state = AppState::open(&Config {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        server_kind: ServerKind::Cloud,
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
    })
    .await
    .unwrap();
    let db = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&format!("sqlite://{}", sqlite_path.display()))
        .await
        .unwrap();

    sqlx::query(
        "INSERT INTO apps (id, name, sdk_language, sdk_version, framework, metadata, status,
                           error, checksum, url, method, app_version)
         VALUES (?, 'defer-linkage-app', 'js', 'v3.0.0', 'test', '{}', 'connected', NULL,
                 'defer-checksum', 'http://defer-linkage.invalid/api/inngest', 'serve', NULL)",
    )
    .bind(APP_ID)
    .execute(&db)
    .await
    .unwrap();
    for (function_id, name, slug) in [
        (FUNCTION_ID, "Parent Function", "parent-function"),
        (
            "00000000-0000-4000-8000-000000000008",
            "Deferred Child Function",
            "deferred-child-function",
        ),
        (
            "00000000-0000-4000-8000-000000000009",
            "Sibling Deferred Function",
            "sibling-deferred-function",
        ),
    ] {
        sqlx::query(
            "INSERT INTO functions (id, app_id, name, slug, config) VALUES (?, ?, ?, ?, '{}')",
        )
        .bind(function_id)
        .bind(APP_ID)
        .bind(name)
        .bind(slug)
        .execute(&db)
        .await
        .unwrap();
    }

    let parent_run = Ulid::from_parts(1_800_000_000_000, 1);
    let child_run = Ulid::from_parts(1_800_000_001_000, 2);
    let sibling_run = Ulid::from_parts(1_800_000_002_000, 3);
    let parent_function = FUNCTION_ID;
    let child_function = "00000000-0000-4000-8000-000000000008";
    let sibling_function = "00000000-0000-4000-8000-000000000009";
    for (run_id, function_id, trace_id, status) in [
        (parent_run, parent_function, "defer-parent-trace", 300_i64),
        (child_run, child_function, "defer-child-trace", 300_i64),
        (
            sibling_run,
            sibling_function,
            "defer-sibling-trace",
            100_i64,
        ),
    ] {
        sqlx::query(
            "INSERT INTO trace_runs
             (run_id, account_id, workspace_id, app_id, function_id, trace_id,
              queued_at, started_at, ended_at, status, source_id, trigger_ids,
              output, is_debounce, batch_id, cron_schedule, has_ai)
             VALUES (?, '00000000-0000-4000-a000-000000000000', ?, ?, ?, ?,
                     1800000000000, 1800000000100, 1800000000200, ?, '', ?, NULL, 0, NULL, NULL, 0)",
        )
        .bind(run_id.to_string())
        .bind(APP_ID)
        .bind(APP_ID)
        .bind(function_id)
        .bind(trace_id.as_bytes())
        .bind(status)
        .bind(run_id.to_string().as_bytes())
        .execute(&db)
        .await
        .unwrap();

        let attributes = if run_id == child_run {
            json!({
                "_inngest.is.function.output": false,
                "defer.parent_run_ids": [parent_run.to_string()],
                "defer.parent_fn_slug": "parent-function"
            })
        } else {
            json!({"_inngest.is.function.output": false})
        };
        sqlx::query(
            "INSERT INTO spans
             (span_id, trace_id, parent_span_id, name, start_time, end_time,
              attributes, links, dynamic_span_id, account_id, app_id, function_id,
              run_id, env_id, output, status, input, event_ids, is_deferred)
             VALUES (?, ?, NULL, 'executor.run', '2027-01-15 08:00:00.100',
                     '2027-01-15 08:00:00.200', ?, NULL, ?,
                     '00000000-0000-4000-a000-000000000000', ?, ?, ?, ?, NULL,
                     'Completed', NULL, NULL, ?)",
        )
        .bind(format!("root-{run_id}"))
        .bind(trace_id)
        .bind(attributes.to_string())
        .bind(format!("root-{run_id}"))
        .bind(APP_ID)
        .bind(function_id)
        .bind(run_id.to_string())
        .bind(APP_ID)
        .bind(run_id == child_run)
        .execute(&db)
        .await
        .unwrap();
    }

    for (index, operation, values) in [
        (
            1,
            "set",
            json!({"provider":"test", "model":"m1", "removed":"x", "score":1}),
        ),
        (2, "merge", json!({"model":"m2", "other":"y"})),
        (3, "delete", json!({"removed":true})),
        (4, "add", json!({"score":2})),
    ] {
        let timestamp = 170 + index * 5;
        sqlx::query(
            "INSERT INTO spans
             (span_id, trace_id, parent_span_id, name, start_time, end_time,
              attributes, links, dynamic_span_id, account_id, app_id, function_id,
              run_id, env_id, output, status, input, event_ids, is_deferred)
             VALUES (?, 'defer-child-trace', ?, 'metadata', ?, ?, ?, NULL,
                     'metadata-dynamic', '00000000-0000-4000-a000-000000000000', ?, ?, ?, ?,
                     NULL, 'Completed', NULL, NULL, NULL)",
        )
        .bind(format!("metadata-{index}"))
        .bind(format!("root-{child_run}"))
        .bind(format!("2027-01-15 08:00:00.{timestamp}"))
        .bind(format!("2027-01-15 08:00:00.{timestamp}"))
        .bind(
            json!({
                "_inngest.metadata.scope": "run",
                "_inngest.metadata.kind": "inngest.ai",
                "_inngest.metadata.op": operation,
                "_inngest.metadata.values": values.to_string()
            })
            .to_string(),
        )
        .bind(APP_ID)
        .bind(child_function)
        .bind(child_run.to_string())
        .bind(APP_ID)
        .execute(&db)
        .await
        .unwrap();
    }

    for (index, hashed_id, userland_id, function_slug, child) in [
        (
            1,
            "defer-a",
            "user-defer-child",
            "deferred-child-function",
            child_run,
        ),
        (
            2,
            "defer-b",
            "user-defer-sibling",
            "sibling-deferred-function",
            sibling_run,
        ),
    ] {
        let attributes = json!({
            "defer.hashed_id": hashed_id,
            "defer.userland_id": userland_id,
            "defer.fn_slug": function_slug,
            "defer.status": "after_run",
            "defer.child_run_id": child.to_string(),
            "defer.event_id": format!("defer-event-{index}")
        });
        sqlx::query(
            "INSERT INTO spans
             (span_id, trace_id, parent_span_id, name, start_time, end_time,
              attributes, links, dynamic_span_id, account_id, app_id, function_id,
              run_id, env_id, output, status, input, event_ids, is_deferred)
             VALUES (?, 'defer-parent-trace', ?, 'executor.defer',
                     '2027-01-15 08:00:00.150', '2027-01-15 08:00:00.150',
                     ?, NULL, ?, '00000000-0000-4000-a000-000000000000', ?, ?, ?, ?, NULL,
                     'Completed', NULL, NULL, NULL)",
        )
        .bind(format!("defer-span-{index}"))
        .bind(format!("root-{parent_run}"))
        .bind(attributes.to_string())
        .bind(format!("defer-span-{index}"))
        .bind(APP_ID)
        .bind(parent_function)
        .bind(parent_run.to_string())
        .bind(APP_ID)
        .execute(&db)
        .await
        .unwrap();
    }
    db.close().await;

    let response = state
        .router()
        .oneshot(request(
            "POST",
            "/v0/gql",
            Some(SIGNING_KEY),
            json!({
                "query": "query PersistedDefers($parent: String!, $child: String!) { parent: run(runID: $parent) { id defers { hashedDeferID userlandDeferID fnSlug status function { name slug } run { id status } } } child: run(runID: $child) { id isDeferred trace { metadata { scope kind values updatedAt } childrenSpans { name } } deferredFrom { runID function { name slug } run { id status } } siblingDefers { hashedDeferID userlandDeferID fnSlug status function { name slug } run { id status } } } }",
                "variables": {"parent": parent_run.to_string(), "child": child_run.to_string()}
            }),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let body = response_json(response).await;
    assert!(body.get("errors").is_none(), "{body}");
    assert_eq!(body["data"]["parent"]["id"], parent_run.to_string());
    assert_eq!(
        body["data"]["parent"]["defers"].as_array().unwrap().len(),
        2
    );
    assert_eq!(
        body["data"]["parent"]["defers"][0]["hashedDeferID"],
        "defer-a"
    );
    assert_eq!(
        body["data"]["parent"]["defers"][0]["userlandDeferID"],
        "user-defer-child"
    );
    assert_eq!(body["data"]["parent"]["defers"][0]["status"], "SCHEDULED");
    assert_eq!(
        body["data"]["parent"]["defers"][0]["function"]["slug"],
        "deferred-child-function"
    );
    assert_eq!(
        body["data"]["parent"]["defers"][0]["run"]["id"],
        child_run.to_string()
    );
    assert_eq!(
        body["data"]["parent"]["defers"][1]["run"]["id"],
        sibling_run.to_string()
    );
    assert_eq!(body["data"]["child"]["isDeferred"], true);
    assert_eq!(
        body["data"]["child"]["trace"]["metadata"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        body["data"]["child"]["trace"]["metadata"][0]["scope"],
        "run"
    );
    assert_eq!(
        body["data"]["child"]["trace"]["metadata"][0]["kind"],
        "inngest.ai"
    );
    assert_eq!(
        body["data"]["child"]["trace"]["metadata"][0]["values"]["provider"],
        "test"
    );
    assert_eq!(
        body["data"]["child"]["trace"]["metadata"][0]["values"]["model"],
        "m2"
    );
    assert_eq!(
        body["data"]["child"]["trace"]["metadata"][0]["values"]["other"],
        "y"
    );
    assert!(
        body["data"]["child"]["trace"]["metadata"][0]["values"]
            .get("removed")
            .is_none()
    );
    assert_eq!(
        body["data"]["child"]["trace"]["metadata"][0]["values"]["score"].as_f64(),
        Some(3.0)
    );
    assert_eq!(
        body["data"]["child"]["trace"]["metadata"][0]["updatedAt"],
        "2027-01-15T08:00:00.190Z"
    );
    assert_eq!(
        body["data"]["child"]["trace"]["childrenSpans"]
            .as_array()
            .unwrap()
            .len(),
        0
    );
    assert_eq!(
        body["data"]["child"]["deferredFrom"][0]["runID"],
        parent_run.to_string()
    );
    assert_eq!(
        body["data"]["child"]["deferredFrom"][0]["function"]["slug"],
        "parent-function"
    );
    assert_eq!(
        body["data"]["child"]["deferredFrom"][0]["run"]["id"],
        parent_run.to_string()
    );
    assert_eq!(
        body["data"]["child"]["siblingDefers"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        body["data"]["child"]["siblingDefers"][0]["hashedDeferID"],
        "defer-b"
    );
    assert_eq!(
        body["data"]["child"]["siblingDefers"][0]["run"]["id"],
        sibling_run.to_string()
    );
    state.close().await;
}

fn request(method: &str, uri: &str, auth: Option<&str>, body: Value) -> Request<Body> {
    let mut request = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json");
    if let Some(auth) = auth {
        request = request.header("authorization", format!("Bearer {auth}"));
    }
    request.body(Body::from(body.to_string())).unwrap()
}

fn dev_ui_get_run_document() -> String {
    fn block<'a>(source: &'a str, symbol: &str) -> &'a str {
        let marker = format!("export const {symbol} = gql`");
        let start = source
            .find(&marker)
            .unwrap_or_else(|| panic!("missing dev UI GraphQL block {symbol}"))
            + marker.len();
        let document = &source[start..];
        let end = document
            .find('`')
            .unwrap_or_else(|| panic!("unterminated dev UI GraphQL block {symbol}"));
        &document[..end]
    }

    format!(
        "{}\n{}",
        block(DEV_UI_COREAPI, "GET_RUN"),
        block(DEV_UI_COREAPI, "TRACE_DETAILS_FRAGMENT")
    )
}

async fn response_json(response: axum::response::Response) -> Value {
    let bytes = axum::body::to_bytes(response.into_body(), 1_048_576)
        .await
        .unwrap();
    serde_json::from_slice(&bytes).unwrap()
}
