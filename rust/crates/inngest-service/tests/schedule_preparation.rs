//! Actual HTTP intake -> durable SQL witness boundary, with authenticated Valkey
//! for topology and TIME. This does not execute EVAL or activate a consumer.
use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use inngest_service::{
    AppState, Config, ValkeyConfig,
    schedule_dispatch::{PrepareError, PrepareResult, prepare_next},
};
use native_step_state::schedule::{ScheduleClient, ScheduleSourceV1, ScheduleStoreConfig};
use serde_json::{Value, json};
use sqlx::{SqlitePool, sqlite::SqlitePoolOptions};
use std::{
    net::{SocketAddr, TcpListener},
    path::PathBuf,
    process::{Child, Command, Stdio},
    time::Duration,
};
use tower::ServiceExt;

struct Store {
    child: Child,
    _dir: tempfile::TempDir,
    address: SocketAddr,
    password: String,
}
impl Drop for Store {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
impl Store {
    async fn start() -> (Self, ScheduleClient) {
        let directory = tempfile::tempdir().unwrap();
        let socket = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = socket.local_addr().unwrap();
        drop(socket);
        let password = uuid::Uuid::new_v4().to_string();
        let binary = std::env::var_os("NATIVE_SCHEDULE_VALKEY")
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                PathBuf::from("/home/ashutosh/.cache/valkey-8.0.11/source/src/valkey-server")
            });
        let child = Command::new(binary)
            .args([
                "--bind",
                "127.0.0.1",
                "--port",
                &address.port().to_string(),
                "--requirepass",
                &password,
                "--appendonly",
                "yes",
                "--appendfsync",
                "always",
                "--save",
                "",
                "--dir",
                directory.path().to_str().unwrap(),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let store = Self {
            child,
            _dir: directory,
            address,
            password,
        };
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            match ScheduleClient::connect(&store.config()).await {
                Ok(client) => return (store, client),
                Err(_) if tokio::time::Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(10)).await
                }
                Err(error) => panic!("isolated Valkey startup failed: {error}"),
            }
        }
    }
    fn config(&self) -> ScheduleStoreConfig {
        ScheduleStoreConfig {
            address: self.address,
            username: None,
            password: self.password.clone(),
            uri: None,
        }
    }
    async fn keys(&self) -> i64 {
        let client =
            redis::Client::open(format!("redis://:{}@{}/", self.password, self.address)).unwrap();
        let mut connection = client.get_multiplexed_async_connection().await.unwrap();
        redis::cmd("DBSIZE")
            .query_async::<i64>(&mut connection)
            .await
            .unwrap()
    }
}
async fn post(state: &AppState, path: &str, body: Value) -> Value {
    let response = state
        .router()
        .oneshot(
            Request::post(path)
                .header("authorization", "Bearer signkey-test-prepare")
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    serde_json::from_slice(&to_bytes(response.into_body(), 1_048_576).await.unwrap()).unwrap()
}
async fn newest(pool: &SqlitePool) -> (i64, ScheduleSourceV1) {
    let (id, payload): (i64, String) =
        sqlx::query_as("SELECT id,payload FROM native_outbox ORDER BY id DESC LIMIT 1")
            .fetch_one(pool)
            .await
            .unwrap();
    (
        id,
        ScheduleSourceV1::from_bytes(payload.as_bytes()).unwrap(),
    )
}

#[tokio::test]
async fn http_source_preparation_reuses_durable_bytes_and_blocks_wrong_source() {
    let (store, mut client) = Store::start().await;
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("state.sqlite");
    let state = AppState::open(&Config {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        server_kind: inngest_service::ServerKind::Cloud,
        sqlite_path: database.clone(),
        signing_key: "signkey-test-prepare".to_owned(),
        event_keys: vec!["event-key".to_owned()],
        valkey: ValkeyConfig {
            host: "127.0.0.1".to_owned(),
            port: store.address.port(),
            username: None,
            password: store.password.clone(),
            connect_timeout: Duration::from_millis(500),
            command_timeout: Duration::from_millis(500),
            uri: None,
        },
    })
    .await
    .unwrap();
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect(&format!("sqlite://{}", database.display()))
        .await
        .unwrap();
    post(&state, "/fn/register", json!({"v":"1", "url":"http://localhost:3000/serve", "deployType":"ping", "sdk":"js:v3.0.0", "framework":"test", "appName":"prepare",
        "functions":[{"id":"prepare-function", "name":"Prepare Function", "triggers":[{"event":"prepare/event"}],
            "steps":{"step":{"id":"step", "name":"step", "runtime":{"url":"http://localhost:3000/serve"}}}}], "headers":{}, "capabilities":{}})).await;
    post(
        &state,
        "/e/event-key",
        json!({"id":"first", "name":"prepare/event", "data":{"v":1}}),
    )
    .await;
    let (first_id, first_source) = newest(&pool).await;
    let first = match prepare_next(&pool, &mut client).await.unwrap() {
        PrepareResult::Ready(value) => value,
        _ => panic!("missing ready witness"),
    };
    let (bytes, digest): (String, String) =
        sqlx::query_as("SELECT prepared_payload,prepared_sha256 FROM native_outbox WHERE id=?")
            .bind(first_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(first.witness().as_bytes(), bytes.as_bytes());
    assert_eq!(first.witness().digest(), digest);
    assert_eq!(first.witness().run_id(), first_source.identity.run_id);
    assert!(matches!(
        prepare_next(&pool, &mut client).await.unwrap(),
        PrepareResult::Idle
    ));

    // Model restart after successful durable preparation. The next claimant
    // must use this existing recipe, including every generated group/time byte.
    post(
        &state,
        "/e/event-key",
        json!({"id":"second", "name":"prepare/event", "data":{"v":2}}),
    )
    .await;
    let (second_id, second_source) = newest(&pool).await;
    let pinned = native_step_state::schedule::prepare(
        &second_source,
        client.server_time_ms().await.unwrap(),
    )
    .unwrap();
    sqlx::query("UPDATE native_outbox SET prepared_payload=?,prepared_sha256=?,claim_token='00000000-0000-4000-8000-000000000001',claim_until_ms=315532800000 WHERE id=?")
        .bind(std::str::from_utf8(pinned.as_bytes()).unwrap())
        .bind(pinned.digest())
        .bind(second_id)
        .execute(&pool)
        .await
        .unwrap();
    let second = match prepare_next(&pool, &mut client).await.unwrap() {
        PrepareResult::Ready(value) => value,
        _ => panic!("missing recovered witness"),
    };
    assert_eq!(second.witness().as_bytes(), pinned.as_bytes());

    sqlx::query("INSERT INTO native_outbox(account_id,workspace_id,dedupe_key,kind,payload) VALUES ('legacy','legacy','old','schedule_run','{}')").execute(&pool).await.unwrap();
    assert!(matches!(
        prepare_next(&pool, &mut client).await.unwrap(),
        PrepareResult::UnsupportedSource
    ));
    let old: (String, String) =
        sqlx::query_as("SELECT payload,outcome FROM native_outbox WHERE dedupe_key='old'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(old, ("{}".to_owned(), "blocked".to_owned()));

    post(
        &state,
        "/e/event-key",
        json!({"id":"third", "name":"prepare/event", "data":{"v":3}}),
    )
    .await;
    let (third_id, _) = newest(&pool).await;
    // A structurally valid, correctly hashed witness for another source is an
    // invariant failure. Matching its own hash alone cannot authorize this run.
    sqlx::query("UPDATE native_outbox SET prepared_payload=?,prepared_sha256=?,claim_token='00000000-0000-4000-8000-000000000001',claim_until_ms=315532800000 WHERE id=?")
        .bind(std::str::from_utf8(pinned.as_bytes()).unwrap())
        .bind(pinned.digest())
        .bind(third_id)
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(
        prepare_next(&pool, &mut client).await,
        Err(PrepareError::Invariant)
    ));
    let blocks: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM native_recovery_blocks")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(blocks, 2);
    assert!(matches!(
        prepare_next(&pool, &mut client).await.unwrap(),
        PrepareResult::Idle
    ));
    assert_eq!(
        store.keys().await,
        0,
        "preparation performed a Valkey effect"
    );
    pool.close().await;
    state.close().await;
}
