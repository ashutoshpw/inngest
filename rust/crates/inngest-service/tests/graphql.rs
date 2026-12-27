use axum::{body::Body, http::Request};
use inngest_service::{AppState, Config, ServerKind, ValkeyConfig};
use serde_json::{Value, json};
use sqlx::sqlite::SqlitePoolOptions;
use std::time::Duration;
use tower::ServiceExt;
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
