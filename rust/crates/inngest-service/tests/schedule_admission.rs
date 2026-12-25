//! Actual HTTP intake -> durable SQL witness boundary, with authenticated Valkey
//! for topology and TIME. This does not execute EVAL or activate a consumer.
use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use inngest_service::{
    AppState, Config, ValkeyConfig,
    schedule_dispatch::{PrepareResult, prepare_next},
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
async fn post(state: &AppState, path: &str, body: Value) -> (StatusCode, Value) {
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
    let status = response.status();
    let body = to_bytes(response.into_body(), 1_048_576).await.unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}
// All intake-owned tables are in the same file-backed transaction. One static
// statement observes their row counts at one SQLite snapshot.
async fn snapshot(pool: &SqlitePool) -> (i64, i64, i64, i64, i64, i64, i64) {
    sqlx::query_as(
        "SELECT (SELECT count(*) FROM events),
        (SELECT count(*) FROM function_runs),
        (SELECT count(*) FROM native_run_status),
        (SELECT count(*) FROM native_outbox),
        (SELECT count(*) FROM native_function_event_dedupe),
        (SELECT count(*) FROM native_recovery_blocks),
        (SELECT count(*) FROM native_finalizations)",
    )
    .fetch_one(pool)
    .await
    .unwrap()
}

#[tokio::test]
async fn http_rejects_unpreparable_sources_before_commit_and_prepares_positive_controls() {
    let (store, mut client) = Store::start().await;
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("state.sqlite");
    let state = AppState::open(&Config {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        server_kind: inngest_service::ServerKind::Cloud,
        sqlite_path: database.clone(),
        signing_key: "signkey-test-prepare".into(),
        event_keys: vec!["event-key".into()],
        valkey: ValkeyConfig {
            host: "127.0.0.1".into(),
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
    let registration = json!({"v":"1", "url":"http://localhost:3000/serve", "deployType":"ping", "sdk":"js:v3.0.0", "framework":"test", "appName":"prepare", "functions":[{"id":"prepare-function", "name":"Prepare Function", "triggers":[{"event":"prepare/event"}], "steps":{"step":{"id":"step", "name":"step", "runtime":{"url":"http://localhost:3000/serve"}}}}], "headers":{}, "capabilities":{}});
    assert_eq!(
        post(&state, "/fn/register", registration).await.0,
        StatusCode::OK
    );
    let mut failures = vec![];
    // Review's six HTTP bodies: the rejected bodies are all smaller than the
    // transport limit and pass Go event validation. 501 denotes the M4 bounded
    // native storage profile, with the entire intake transaction rolled back.
    for (name, data, id, admit, go_bytes) in [
        (
            "plain_control",
            json!({"v":"x".repeat(60000)}),
            "plain".into(),
            true,
            60074,
        ),
        (
            "html_data_43000",
            json!({"v":"<".repeat(43000)}),
            "h43".into(),
            true,
            258072,
        ),
        (
            "numeric_normalization",
            json!({"v":vec![1e-6;9000]}),
            "numbers".into(),
            true,
            81075,
        ),
        (
            "html_data_44000",
            json!({"v":"<".repeat(44000)}),
            "h44".into(),
            false,
            264072,
        ),
        ("html_id_15000", json!({}), "<".repeat(15000), false, 90063),
        ("html_id_30000", json!({}), ">".repeat(30000), false, 180063),
    ] {
        let before = snapshot(&pool).await;
        let (status, body) = post(
            &state,
            "/e/event-key",
            json!({"id":id,"name":"prepare/event","data":data}),
        )
        .await;
        if admit {
            assert_eq!(status, StatusCode::OK, "{name}: {body}");
            let payload: String =
                sqlx::query_scalar("SELECT payload FROM native_outbox ORDER BY id DESC LIMIT 1")
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            let source = ScheduleSourceV1::from_bytes(payload.as_bytes()).unwrap();
            let witness = native_step_state::schedule::prepare(
                &source,
                client.server_time_ms().await.unwrap(),
            )
            .unwrap();
            // Fixed 13-digit ts means these actual Go oracle sizes also apply
            // to the public route's normalized current timestamp.
            assert_eq!(witness.events().len(), go_bytes, "{name}");
            assert!(matches!(
                prepare_next(&pool, &mut client).await.unwrap(),
                PrepareResult::Ready(_)
            ));
        } else {
            if status != StatusCode::NOT_IMPLEMENTED {
                failures.push(format!("{name}: expected 501, got {status}: {body}"));
            }
            if before != snapshot(&pool).await {
                failures.push(format!("{name}: intake rows changed"));
            }
        }
    }
    assert_eq!(
        store.keys().await,
        0,
        "admission/preparation performed Valkey effects"
    );
    pool.close().await;
    state.close().await;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
