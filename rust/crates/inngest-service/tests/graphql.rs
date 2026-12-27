use axum::{body::Body, http::Request};
use inngest_service::{AppState, Config, ServerKind, ValkeyConfig};
use native_step_state::queue_store::QueueKeys;
use serde_json::{Value, json};
use sqlx::sqlite::SqlitePoolOptions;
use std::time::Duration;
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
    sqlx::query(
        "INSERT INTO apps (id, name, sdk_language, sdk_version, framework, metadata, status,
                           error, checksum, url, method, app_version)
         VALUES (?, 'graphql-app', 'js', 'v3.0.0', 'test', '{}', 'connected', NULL,
                 'checksum', 'http://localhost:3000/api/inngest', 'serve', NULL)",
    )
    .bind(APP_ID)
    .execute(&db)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO functions (id, app_id, name, slug, config)
         VALUES (?, ?, 'GraphQL Function', 'graphql-function', '{}')",
    )
    .bind(FUNCTION_ID)
    .bind(APP_ID)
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

async fn response_json(response: axum::response::Response) -> Value {
    let bytes = axum::body::to_bytes(response.into_body(), 1_048_576)
        .await
        .unwrap();
    serde_json::from_slice(&bytes).unwrap()
}
