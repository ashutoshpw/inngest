//! Native HTTP read-contract tests. Intake and block writers execute for real;
//! running/terminal SQL fixtures do NOT prove runtime completion or T4.
use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use inngest_service::{
    AppState, Config, ValkeyConfig,
    schedule_store::{self, CasResult, OutcomeEvidence},
};
use native_step_state::schedule::{ScheduleClient, ScheduleSourceV1, ScheduleStoreConfig};
use native_step_state::{
    operation::{SourceAuthority, SourceFacts},
    terminal::{
        PinnedEventIdentityV1, TerminalBinding, TerminalInputV1, TerminalOutputV1, TerminalPayload,
        TerminalStatus,
    },
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::{Connection, Row, SqlitePool, sqlite::SqlitePoolOptions};
use std::{
    collections::BTreeMap,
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
}

struct Fixture {
    state: AppState,
    pool: SqlitePool,
    client: ScheduleClient,
    store: Store,
    _dir: tempfile::TempDir,
    sdk: TcpListener,
}

impl Fixture {
    async fn new() -> Self {
        let (store, client) = Store::start().await;
        let directory = tempfile::tempdir().unwrap();
        let database = directory.path().join("state.sqlite");
        let sdk = TcpListener::bind("127.0.0.1:0").unwrap();
        sdk.set_nonblocking(true).unwrap();
        let state = AppState::open(&Config {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            server_kind: inngest_service::ServerKind::Cloud,
            sqlite_path: database.clone(),
            signing_key: "signkey-test-status".to_owned(),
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
        let fixture = Self {
            state,
            pool,
            client,
            store,
            _dir: directory,
            sdk,
        };
        let url = format!("http://{}/serve", fixture.sdk.local_addr().unwrap());
        fixture.post("/fn/register", json!({"v":"1", "url":url, "deployType":"ping", "sdk":"js:v3.0.0", "framework":"test", "appName":"status",
            "functions":[{"id":"status-function", "name":"Status Function", "triggers":[{"event":"status/event"}],
                "steps":{"step":{"id":"step", "name":"step", "runtime":{"url":url}}}}], "headers":{}, "capabilities":{}})).await;
        fixture
    }

    async fn post(&self, path: &str, body: Value) -> Value {
        let response = self
            .state
            .router()
            .oneshot(
                Request::post(path)
                    .header("authorization", "Bearer signkey-test-status")
                    .header("content-type", "application/json")
                    // Same internal BLOB across distinct accepted requests is permitted.
                    .header("x-inngest-event-id-seed", "1743130137367,eii2YKXRVTJPuA==")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let bytes = to_bytes(response.into_body(), 1_048_576).await.unwrap();
        assert_eq!(
            status,
            StatusCode::OK,
            "{}",
            String::from_utf8_lossy(&bytes)
        );
        serde_json::from_slice(&bytes).unwrap()
    }

    async fn intake(&self, id: &str) -> ScheduleSourceV1 {
        let accepted = self
            .post(
                "/e/event-key",
                json!({"id":id, "name":"status/event", "data":{"id":id}}),
            )
            .await;
        let payload: String =
            sqlx::query_scalar("SELECT payload FROM native_outbox ORDER BY id DESC LIMIT 1")
                .fetch_one(&self.pool)
                .await
                .unwrap();
        let source = ScheduleSourceV1::from_bytes(payload.as_bytes()).unwrap();
        assert_eq!(source.internal_event_id, accepted["ids"][0]);
        source
    }

    async fn get(&self, run: &str, auth: Option<&str>) -> (StatusCode, Value) {
        let mut request = Request::get(format!("/native/v1/runs/{run}"));
        if let Some(auth) = auth {
            request = request.header("authorization", auth);
        }
        let response = self
            .state
            .router()
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let bytes = to_bytes(response.into_body(), 1_048_576).await.unwrap();
        let body = serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| json!(String::from_utf8_lossy(&bytes)));
        (status, body)
    }

    async fn read(&self, source: &ScheduleSourceV1) -> Value {
        let before = database_rows(&self.pool).await;
        let (status, body) = self
            .get(&source.identity.run_id, Some("Bearer signkey-test-status"))
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        // Eight base fields, plus `output` (completed) or `error` (failed).
        let terminal = matches!(body["status"].as_str(), Some("completed" | "failed"));
        assert_eq!(body.as_object().unwrap().len(), 8 + usize::from(terminal));
        assert_eq!(body["run_id"], source.identity.run_id);
        assert_eq!(body["function_id"], source.identity.function_id);
        assert_eq!(body["event_internal_id"], source.internal_event_id);
        assert!(!body["updated_at"].as_str().unwrap().is_empty());
        assert_eq!(
            database_rows(&self.pool).await,
            before,
            "GET mutated SQL rows"
        );
        assert_eq!(
            self.sdk.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock,
            "GET contacted SDK"
        );
        body
    }

    async fn unavailable(&self, source: &ScheduleSourceV1) {
        let before = database_rows(&self.pool).await;
        let (status, body) = self
            .get(&source.identity.run_id, Some("Bearer signkey-test-status"))
            .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        assert_eq!(
            body,
            json!({"code":"unavailable", "message":"native run status is unavailable"})
        );
        assert_eq!(database_rows(&self.pool).await, before);
        assert_eq!(
            self.sdk.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }

    fn stop_valkey(&mut self) {
        self.store.child.kill().unwrap();
        self.store.child.wait().unwrap();
    }

    async fn close(self) {
        self.pool.close().await;
        self.state.close().await;
    }
}

/// The corruption cases below need to represent states that production writes
/// cannot create. Drop only this fixture database's guards before injecting
/// those states; each fixture is discarded immediately after the read check.
async fn disable_integrity_triggers(pool: &SqlitePool, tables: &[&str]) {
    for table in tables {
        let names: Vec<String> = sqlx::query_scalar(
            "SELECT name FROM sqlite_schema WHERE type = 'trigger' AND tbl_name = ?",
        )
        .bind(table)
        .fetch_all(pool)
        .await
        .unwrap();
        for name in names {
            let quoted_name = name.replace('"', "\"\"");
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "DROP TRIGGER \"{quoted_name}\""
            )))
            .execute(pool)
            .await
            .unwrap();
        }
    }
}

// Compare every persisted row, including the Go and native migration ledgers.
// Type tags and hex preserve BLOBs, NULL and even deliberately invalid UTF-8.
async fn database_rows(pool: &SqlitePool) -> BTreeMap<String, Vec<String>> {
    let names: Vec<String> =
        sqlx::query_scalar("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")
            .fetch_all(pool)
            .await
            .unwrap();
    let mut snapshot = BTreeMap::new();
    for name in names {
        let quoted = format!("\"{}\"", name.replace('"', "\"\""));
        let columns = sqlx::query("SELECT name FROM pragma_table_info(?)")
            .bind(&name)
            .fetch_all(pool)
            .await
            .unwrap();
        let values: Vec<String> = columns
            .iter()
            .map(|column| {
                let name: String = column.get("name");
                format!(
                    "typeof(\"{0}\") || ' : ' || hex(CAST(\"{0}\" AS BLOB))",
                    name.replace('"', "\"\"")
                )
            })
            .collect();
        // Identifiers come only from this test database and are double-quote escaped.
        let mut rows: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT json_array({}) FROM {quoted}",
            values.join(",")
        )))
        .fetch_all(pool)
        .await
        .unwrap();
        rows.sort();
        snapshot.insert(name, rows);
    }
    snapshot
}

#[tokio::test]
async fn authenticated_intake_read_is_pinned_read_only_and_network_independent() {
    let mut fixture = Fixture::new().await;
    let first = fixture.intake("first").await;
    let second = fixture.intake("second").await;
    assert_ne!(first.identity.run_id, second.identity.run_id);
    assert_eq!(first.internal_event_id, second.internal_event_id);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM events")
            .fetch_one(&fixture.pool)
            .await
            .unwrap(),
        2
    );
    for auth in [None, Some("Bearer wrong")] {
        assert_eq!(
            fixture.get(&first.identity.run_id, auth).await.0,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            fixture.get("malformed", auth).await.0,
            StatusCode::UNAUTHORIZED
        );
    }
    for malformed in [
        "bad",
        "81JQDAE4RQF8MBCR55T5AK4KXS",
        "01jqdae4rqf8mbcr55t5ak4kxs",
        "01JQDAE4RQF8MBCR55T5AK4KXI",
    ] {
        assert_eq!(
            fixture
                .get(malformed, Some("Bearer signkey-test-status"))
                .await
                .0,
            StatusCode::BAD_REQUEST
        );
    }
    assert_eq!(
        fixture
            .get(
                "00000000000000000000000000",
                Some("Bearer signkey-test-status")
            )
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    // This is mutable registration, not the retained source's function version.
    sqlx::query("UPDATE functions SET config='{}'")
        .execute(&fixture.pool)
        .await
        .unwrap();
    fixture.stop_valkey();
    for source in [&first, &second] {
        let body = fixture.read(source).await;
        assert_eq!(body["status"], "queued");
        assert_eq!(body["schedule_outcome"], Value::Null);
        assert_eq!(body["blocked_reason"], Value::Null);
        assert_eq!(body["finalization_reconciled"], false);
    }
    fixture.close().await;
}

#[tokio::test]
async fn existing_policy_writers_expose_blocks_without_inventing_user_failure() {
    for mode in ["outbox", "halt", "native", "global_halt"] {
        let mut fixture = Fixture::new().await;
        let source = fixture.intake(mode).await;
        let now = fixture.client.server_time_ms().await.unwrap();
        let reason = match mode {
            "outbox" => {
                let claim = schedule_store::claim_next(&fixture.pool, now)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    schedule_store::record_outcome(
                        &fixture.pool,
                        &claim,
                        now,
                        OutcomeEvidence::KnownNoEffects {
                            reason: "schedule_policy_refused"
                        }
                    )
                    .await
                    .unwrap(),
                    CasResult::Written
                );
                "schedule_policy_refused"
            }
            "halt" => {
                let claim = schedule_store::claim_next(&fixture.pool, now)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    schedule_store::halt_recovery(&fixture.pool, &claim, now, "receipt_conflict")
                        .await
                        .unwrap(),
                    CasResult::Written
                );
                "receipt_conflict"
            }
            "global_halt" => {
                let second = fixture.intake("halted-other").await;
                let claim = schedule_store::claim_next(&fixture.pool, now)
                    .await
                    .unwrap()
                    .unwrap();
                // Claim the first run, observe the second: global scheduler halt.
                assert_eq!(
                    schedule_store::halt_recovery(&fixture.pool, &claim, now, "receipt_conflict")
                        .await
                        .unwrap(),
                    CasResult::Written
                );
                fixture.stop_valkey();
                let body = fixture.read(&second).await;
                assert_eq!(body["blocked_reason"], "native_recovery_halted");
                assert_eq!(body["status"], "queued");
                assert_eq!(body["schedule_outcome"], Value::Null);
                fixture.close().await;
                continue;
            }
            _ => {
                schedule_store::block_resources(
                    &fixture.pool,
                    "unrelated-run-key",
                    "{queue}:queue:item",
                    "partial_effect",
                )
                .await
                .unwrap();
                "native_recovery_blocked"
            }
        };
        fixture.stop_valkey();
        let body = fixture.read(&source).await;
        assert_eq!(body["status"], "queued");
        assert_eq!(
            body["schedule_outcome"],
            if mode == "outbox" {
                json!("blocked")
            } else {
                Value::Null
            }
        );
        assert_eq!(body["blocked_reason"], reason);
        assert_eq!(body["finalization_reconciled"], false);
        fixture.close().await;
    }
}

// These snapshots are read from physical SQL rows; they do not attest native execution.
fn ordered(fields: &[(&str, Value)]) -> String {
    format!(
        "{{{}}}",
        fields
            .iter()
            .map(|(k, v)| format!("{}:{}", serde_json::to_string(k).unwrap(), v))
            .collect::<Vec<_>>()
            .join(",")
    )
}
fn row_snapshot(row: &sqlx::sqlite::SqliteRow, columns: &[(&str, &str)]) -> String {
    let values: Vec<Value> = columns
        .iter()
        .map(|(name, ty)| match *ty {
            "blob" => json!(row.get::<Option<Vec<u8>>, _>(*name)),
            "int" => json!(row.get::<Option<i64>, _>(*name)),
            _ => json!(row.get::<Option<String>, _>(*name)),
        })
        .collect();
    let mut fields = vec![("rowid", json!(row.get::<i64, _>("rowid")))];
    fields.extend(
        columns
            .iter()
            .zip(values.iter())
            .map(|((name, _), v)| (*name, v.clone())),
    );
    fields.push(("original_row_json", json!(Value::Array(values).to_string())));
    ordered(&fields)
}
const RUN_COLS: &[(&str, &str)] = &[
    ("run_id", "blob"),
    ("run_started_at", "text"),
    ("function_id", "text"),
    ("function_version", "int"),
    ("trigger_type", "text"),
    ("event_id", "blob"),
    ("batch_id", "blob"),
    ("original_run_id", "blob"),
    ("cron", "text"),
    ("workspace_id", "text"),
];
const EVENT_COLS: &[(&str, &str)] = &[
    ("internal_id", "blob"),
    ("account_id", "text"),
    ("workspace_id", "text"),
    ("source", "text"),
    ("source_id", "text"),
    ("received_at", "text"),
    ("event_id", "text"),
    ("event_name", "text"),
    ("event_data", "text"),
    ("event_user", "text"),
    ("event_v", "text"),
    ("event_ts", "text"),
];
fn ulid_bytes(s: &str) -> Vec<u8> {
    let mut n = 0u128;
    for c in s.bytes() {
        let digit = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ"
            .iter()
            .position(|x| *x == c)
            .unwrap() as u128;
        n = n.checked_mul(32).unwrap().checked_add(digit).unwrap();
    }
    n.to_be_bytes().to_vec()
}
fn finished_ulid(sequence: usize) -> String {
    let mut n = ((1893456000000u128) << 80) | sequence as u128;
    let alphabet = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    let mut bytes = [b'0'; 26];
    for i in (0..26).rev() {
        bytes[i] = alphabet[(n & 31) as usize];
        n >>= 5;
    }
    String::from_utf8(bytes.to_vec()).unwrap()
}
async fn terminal_fixture(
    f: &Fixture,
    source: &ScheduleSourceV1,
    status: &str,
    reconciled: bool,
    index: usize,
) {
    let run = sqlx::query("SELECT rowid,* FROM function_runs ORDER BY rowid DESC LIMIT 1")
        .fetch_one(&f.pool)
        .await
        .unwrap();
    let run_id: Vec<u8> = run.get("run_id");
    let event_id: Vec<u8> = run.get("event_id");
    let parent_event =
        sqlx::query("SELECT rowid,* FROM events WHERE internal_id=? ORDER BY rowid DESC LIMIT 1")
            .bind(&event_id)
            .fetch_one(&f.pool)
            .await
            .unwrap();
    let outbox = sqlx::query("SELECT id,payload FROM native_outbox WHERE dedupe_key=?")
        .bind(format!("schedule:{}", source.identity.run_id))
        .fetch_one(&f.pool)
        .await
        .unwrap();
    let outbox_id: i64 = outbox.get("id");
    let source_payload: String = outbox.get("payload");
    let witness = native_step_state::schedule::prepare(source, source.received_at_ms).unwrap();
    sqlx::query("UPDATE native_outbox SET prepared_payload=?,prepared_sha256=? WHERE id=?")
        .bind(std::str::from_utf8(witness.as_bytes()).unwrap())
        .bind(witness.digest())
        .bind(outbox_id)
        .execute(&f.pool)
        .await
        .unwrap();
    let facts = SourceFacts {
        authority: SourceAuthority::Schedule { outbox_id },
        run_id: run_id.clone().try_into().unwrap(),
        source_sha256: format!("{:x}", Sha256::digest(source_payload.as_bytes())),
        source_payload,
        schedule_sha256: witness.digest().into(),
    };
    let binding = TerminalBinding::from_data(facts, witness.metadata()["id"].clone()).unwrap();
    let failed = status == "failed";
    let pins = (0..if failed { 2 } else { 1 })
        .map(|i| PinnedEventIdentityV1 {
            external_id: if i == 1 {
                source.identity.run_id.clone()
            } else {
                finished_ulid(index * 2 + i)
            },
            internal_id: format!("01HF7YATZ80000000000001{:03}", index * 2 + i),
        })
        .collect();
    let terminal = TerminalPayload::new(
        &binding,
        TerminalInputV1 {
            status: if failed {
                TerminalStatus::Failed
            } else {
                TerminalStatus::Completed
            },
            finished_at_ms: 1893456000000,
            finished_at: "2030-01-01T00:00:00.000Z".into(),
            output: TerminalOutputV1::Text("fixture output".into()),
            error_json: None,
            pinned_ids: pins,
            attempt: 0,
            group_id: None,
            history_result: None,
        },
    )
    .unwrap();
    sqlx::query("INSERT INTO native_finalizations(run_id,payload) VALUES(?,?)")
        .bind(&run_id)
        .bind(std::str::from_utf8(terminal.as_bytes()).unwrap())
        .execute(&f.pool)
        .await
        .unwrap();
    let payload = terminal.payload();
    let finish=sqlx::query("INSERT INTO function_finishes(run_id,status,output,completed_step_count,created_at) VALUES(?,?,?,0,?)").bind(&run_id).bind(payload.status.as_str()).bind(&payload.finish_output).bind(&payload.finished_at).execute(&f.pool).await.unwrap().last_insert_rowid();
    let mut links = vec![
        ("source", "parent".into(), Some(outbox_id), None),
        ("status", "parent".into(), None, Some(run_id.clone())),
        (
            "run",
            "parent".into(),
            Some(run.get("rowid")),
            Some(run_id.clone()),
        ),
        (
            "event",
            "parent".into(),
            Some(parent_event.get("rowid")),
            Some(event_id),
        ),
        (
            "finish",
            "finish".into(),
            Some(finish),
            Some(run_id.clone()),
        ),
    ];
    let function = sqlx::query("SELECT id,app_id,config FROM functions WHERE id=?")
        .bind(&source.identity.function_id)
        .fetch_one(&f.pool)
        .await
        .unwrap();
    let config: String = function.get("config");
    let config_value: Value = serde_json::from_str(&config).unwrap();
    assert_eq!(config_value["triggers"], json!([{"event": "status/event"}]));
    assert_eq!(config_value["fv"], json!(source.function.version));
    let mut generated = Vec::new();
    let mut matches = Vec::new();
    for event in &payload.generated_events {
        let id = ulid_bytes(&event.internal_id);
        let delivery: Value = serde_json::from_str(&event.delivery_event_json).unwrap();
        assert_ne!(delivery["name"], json!("status/event"));
        let event_rowid=sqlx::query("INSERT INTO events(internal_id,event_id,event_name,event_data,event_user,event_v,event_ts) VALUES(?,?,?,?,?,?,?)").bind(&id).bind(&event.external_id).bind(delivery["name"].as_str().unwrap()).bind(&event.sql_data_json).bind(&event.sql_user_json).bind(delivery["v"].as_str()).bind("2030-01-01T00:00:00.000Z").execute(&f.pool).await.unwrap().last_insert_rowid();
        let row = sqlx::query("SELECT rowid,* FROM events WHERE rowid=?")
            .bind(event_rowid)
            .fetch_one(&f.pool)
            .await
            .unwrap();
        let base = row_snapshot(&row, EVENT_COLS);
        generated.push(format!(
            "{{\"generated_index\":{},\"publication_json\":{},\"delivery_event_json\":{},{}",
            event.generated_index,
            json!(event.publication_json),
            json!(event.delivery_event_json),
            &base[1..]
        ));
        links.push((
            "event",
            format!("generated:{}", event.generated_index),
            Some(event_rowid),
            Some(id),
        ));
        matches.push(ordered(&[
            ("generated_index", json!(event.generated_index)),
            ("function_id", json!(function.get::<String, _>("id"))),
            ("app_id", json!(function.get::<Option<String>, _>("app_id"))),
            ("function_version", json!(source.function.version)),
            (
                "configuration_sha256",
                json!(format!("{:x}", Sha256::digest(config.as_bytes()))),
            ),
            ("matching_trigger_indices", json!([])),
            (
                "disposition",
                json!({"kind":"skipped","reason":"no matching trigger"}),
            ),
        ]));
    }
    for (kind, role, rowid, id) in links {
        sqlx::query("INSERT INTO native_terminal_links(receipt_run_id,kind,role,target_rowid,target_id) VALUES(?,?,?,?,?)").bind(&run_id).bind(kind).bind(role).bind(rowid).bind(id).execute(&f.pool).await.unwrap();
    }
    let finish_evidence = ordered(&[
        ("rowid", json!(finish)),
        ("run_id", json!(run_id)),
        ("status", json!(payload.status.as_str())),
        ("completed_step_count", json!(0)),
        ("created_at", json!(payload.finished_at)),
        ("output", json!(payload.finish_output)),
    ]);
    let evidence = format!(
        "{{\"v\":1,\"terminal_sha256\":{},\"parent_run\":{},\"parent_event\":{},\"finish\":{},\"generated_events\":[{}],\"matches\":[{}]}}",
        json!(terminal.digest()),
        row_snapshot(&run, RUN_COLS),
        row_snapshot(&parent_event, EVENT_COLS),
        finish_evidence,
        generated.join(","),
        matches.join(",")
    );
    sqlx::query("UPDATE native_finalizations SET match_evidence=? WHERE run_id=?")
        .bind(evidence)
        .bind(&run_id)
        .execute(&f.pool)
        .await
        .unwrap();
    if reconciled {
        sqlx::query(
            "UPDATE native_finalizations SET reconciled_at='2026-10-28 12:35:00' WHERE run_id=?",
        )
        .bind(&run_id)
        .execute(&f.pool)
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn running_and_terminal_projection_read_contract_not_runtime_execution() {
    for (index, (status, outcome, receipt, reconciled)) in [
        ("running", Some("applied"), false, false),
        ("running", None, false, false), // consumer may progress before schedule reconciliation
        ("completed", Some("applied"), true, false),
        ("failed", Some("applied"), true, false),
        ("completed", None, true, true),
        ("failed", Some("applied"), true, true),
    ]
    .into_iter()
    .enumerate()
    {
        let fixture = Fixture::new().await;
        let source = fixture.intake(&format!("projection-{index}")).await;
        // SQL projection fixture: future runtime/finalization writers are absent.
        sqlx::query("UPDATE native_run_status SET status=?, updated_at='2026-10-28 12:34:56' WHERE function_id=? AND run_id=(SELECT run_id FROM function_runs ORDER BY rowid DESC LIMIT 1)")
            .bind(status).bind(&source.identity.function_id).execute(&fixture.pool).await.unwrap();
        sqlx::query("UPDATE native_outbox SET outcome=?,completed_at=CASE WHEN ? IS NOT NULL THEN '2026-10-28 12:34:56' END WHERE dedupe_key=?")
            .bind(outcome).bind(outcome).bind(format!("schedule:{}", source.identity.run_id)).execute(&fixture.pool).await.unwrap();
        if receipt {
            terminal_fixture(&fixture, &source, status, reconciled, index).await;
        }
        let body = fixture.read(&source).await;
        assert_eq!(body["status"], status);
        assert_eq!(body["schedule_outcome"], json!(outcome));
        assert_eq!(body["updated_at"], "2026-10-28 12:34:56");
        assert_eq!(body["finalization_reconciled"], reconciled);
        match status {
            "completed" => {
                assert_eq!(body["output"], "fixture output");
                assert!(body.get("error").is_none());
            }
            "failed" => {
                assert_eq!(body["error"], "fixture output");
                assert!(body.get("output").is_none());
            }
            _ => assert!(body.get("output").is_none() && body.get("error").is_none()),
        }
        fixture.close().await;
    }
    let mut fixture = Fixture::new().await;
    let source = fixture.intake("native-block-projection").await;
    sqlx::query("UPDATE native_run_status SET status='running',blocked_reason='native_owner_fenced' WHERE run_id=(SELECT run_id FROM function_runs ORDER BY rowid DESC LIMIT 1)").execute(&fixture.pool).await.unwrap();
    fixture.stop_valkey();
    let body = fixture.read(&source).await;
    assert_eq!(body["status"], "running");
    assert_eq!(body["blocked_reason"], "native_owner_fenced");
    assert_eq!(body["finalization_reconciled"], false);
    fixture.close().await;
}

#[tokio::test]
async fn corrupt_associations_and_conflicting_projection_states_fail_closed() {
    {
        let fixture = Fixture::new().await;
        let source = fixture.intake("premature-t4").await;
        sqlx::query("INSERT INTO native_finalizations(run_id,payload) SELECT run_id,'opaque' FROM native_run_status").execute(&fixture.pool).await.unwrap();
        let rejected =
            sqlx::query("UPDATE native_finalizations SET reconciled_at=CURRENT_TIMESTAMP")
                .execute(&fixture.pool)
                .await;
        assert!(
            rejected
                .unwrap_err()
                .to_string()
                .contains("terminal receipt identity and reconciliation are immutable")
        );
        let receipt: (Option<String>, Option<String>) =
            sqlx::query_as("SELECT match_evidence,reconciled_at FROM native_finalizations")
                .fetch_one(&fixture.pool)
                .await
                .unwrap();
        assert_eq!(receipt, (None, None));
        fixture.unavailable(&source).await;
        fixture.close().await;
    }
    for (name, corruption) in [
        (
            "native event storage",
            "UPDATE native_run_status SET event_internal_id=CAST(event_internal_id AS TEXT)",
        ),
        (
            "native event identity",
            "UPDATE native_run_status SET event_internal_id=zeroblob(16)",
        ),
        (
            "legacy event storage",
            "UPDATE function_runs SET event_id=CAST(event_id AS TEXT)",
        ),
        (
            "legacy event identity",
            "UPDATE function_runs SET event_id=zeroblob(16)",
        ),
        (
            "legacy function",
            "UPDATE function_runs SET function_id='other'",
        ),
        (
            "legacy version",
            "UPDATE function_runs SET function_version=999",
        ),
        (
            "legacy workspace",
            "UPDATE function_runs SET workspace_id='other'",
        ),
        (
            "duplicate legacy association",
            "INSERT INTO function_runs SELECT * FROM function_runs",
        ),
        ("missing queued association", "DELETE FROM function_runs"),
        (
            "missing applied association",
            "UPDATE native_outbox SET outcome='applied',completed_at=CURRENT_TIMESTAMP; DELETE FROM function_runs",
        ),
        (
            "skipped without outcome",
            "UPDATE native_run_status SET status='skipped'; DELETE FROM function_runs",
        ),
        (
            "outcome skipped with queued status",
            "UPDATE native_outbox SET outcome='skipped',completed_at=CURRENT_TIMESTAMP",
        ),
        (
            "blocked cannot be completed",
            "UPDATE native_outbox SET outcome='blocked',completed_at=CURRENT_TIMESTAMP; UPDATE native_run_status SET status='completed'",
        ),
        (
            "unreconciled outcome",
            "UPDATE native_outbox SET outcome='applied'",
        ),
        (
            "completed without outcome",
            "UPDATE native_outbox SET completed_at=CURRENT_TIMESTAMP",
        ),
        (
            "invalid status",
            "UPDATE native_run_status SET status='blocked'",
        ),
        (
            "missing source is not adoption",
            "DELETE FROM native_outbox",
        ),
    ] {
        let fixture = Fixture::new().await;
        let source = fixture.intake(name).await;
        disable_integrity_triggers(
            &fixture.pool,
            &[
                "native_run_status",
                "function_runs",
                "native_outbox",
                "native_run_owners",
            ],
        )
        .await;
        if name == "missing source is not adoption" {
            sqlx::query("DELETE FROM native_run_owners")
                .execute(&fixture.pool)
                .await
                .unwrap();
        }
        sqlx::raw_sql(corruption)
            .execute(&fixture.pool)
            .await
            .unwrap();
        fixture.unavailable(&source).await;
        fixture.close().await;
    }
}

#[tokio::test]
async fn retained_source_cannot_be_deleted_while_owner_exists() {
    let fixture = Fixture::new().await;
    let source = fixture.intake("retained-write-guard").await;

    let source_delete = sqlx::query("DELETE FROM native_outbox WHERE kind = 'schedule_run'")
        .execute(&fixture.pool)
        .await;
    assert!(
        source_delete.is_err(),
        "direct owner source must be retained"
    );

    // The failed write leaves canonical rows intact and readable.
    fixture.read(&source).await;
    fixture.close().await;
}

#[tokio::test]
async fn unavailable_sql_is_redacted_and_reads_have_a_deadline() {
    let fixture = Fixture::new().await;
    let source = fixture.intake("sql-failure").await;
    fixture.state.clone().close().await;
    // Switching to rollback journal gives an actual exclusive writer lock that
    // blocks readers; WAL writer activity would not exercise this failure mode.
    sqlx::query("PRAGMA journal_mode=DELETE")
        .execute(&fixture.pool)
        .await
        .unwrap();
    let mut writer = fixture.pool.acquire().await.unwrap();
    let tx = writer.begin_with("BEGIN EXCLUSIVE").await.unwrap();
    let start = std::time::Instant::now();
    let (status, body) = fixture
        .get(&source.identity.run_id, Some("Bearer signkey-test-status"))
        .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert!(start.elapsed() < Duration::from_secs(2));
    tx.rollback().await.unwrap();
    drop(writer);
    sqlx::query("DROP TABLE native_finalizations")
        .execute(&fixture.pool)
        .await
        .unwrap();
    fixture.unavailable(&source).await;
    fixture.close().await;
}

#[tokio::test]
async fn retained_source_binding_corruption_fails_closed() {
    for case in [
        "run",
        "function",
        "event",
        "account",
        "workspace",
        "kind",
        "version",
        "oversize",
    ] {
        let fixture = Fixture::new().await;
        let source = fixture.intake(case).await;
        disable_integrity_triggers(&fixture.pool, &["native_outbox", "native_run_owners"]).await;
        sqlx::query("DELETE FROM native_run_owners")
            .execute(&fixture.pool)
            .await
            .unwrap();
        let mut retained = serde_json::to_value(&source).unwrap();
        match case {
            "run" => retained["identity"]["run_id"] = json!("01JQDAE4RQF8MBCR55T5AK4KXS"),
            "function" => {
                retained["identity"]["function_id"] = json!("00000000-0000-4000-8000-000000000001")
            }
            "event" => retained["internal_event_id"] = json!("01JQDAE4RQF8MBCR55T5AK4KXT"),
            "version" => retained["v"] = json!(99),
            _ => (),
        }
        let payload = if case == "oversize" {
            "x".repeat(131_073)
        } else {
            retained.to_string()
        };
        // Corrupt retained read projections, not an alternate runtime writer.
        // Integrity guards are disabled only in this throwaway read fixture.
        sqlx::query("DELETE FROM native_outbox")
            .execute(&fixture.pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO native_outbox(account_id,workspace_id,dedupe_key,kind,payload) VALUES (?,?,?,?,?)")
            .bind(if case == "account" { "other" } else { &source.identity.account_id })
            .bind(if case == "workspace" { "other" } else { &source.identity.env_id })
            .bind(format!("schedule:{}", source.identity.run_id))
            .bind(if case == "kind" { "other" } else { "schedule_run" })
            .bind(payload).execute(&fixture.pool).await.unwrap();
        fixture.unavailable(&source).await;
        fixture.close().await;
    }
}

#[tokio::test]
async fn seeded_retry_rows_keep_the_original_schedule_source_bound() {
    use inngest_service::schedule_dispatch::effect_dispatch::OperationDispatchResult;
    use inngest_service::schedule_dispatch::effect_dispatch::{DispatchResult, EffectDispatcher};

    let fixture = Fixture::new().await;
    let first = fixture
        .post(
            "/e/event-key",
            json!({"name":"status/event", "data":{"attempt":1}}),
        )
        .await;
    let retry = fixture
        .post(
            "/e/event-key",
            json!({"name":"status/event", "data":{"attempt":2}}),
        )
        .await;
    assert_eq!(first["ids"][0], retry["ids"][0]);

    let internal_id = ulid_bytes(first["ids"][0].as_str().unwrap());
    let event_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM events WHERE internal_id = ? AND typeof(internal_id) = 'blob'",
    )
    .bind(&internal_id)
    .fetch_one(&fixture.pool)
    .await
    .unwrap();
    assert_eq!(event_count, 2, "both accepted attempts remain visible");
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM function_runs")
            .fetch_one(&fixture.pool)
            .await
            .unwrap(),
        1,
        "the seeded retry must not schedule another run"
    );

    let outbox_id: i64 =
        sqlx::query_scalar("SELECT id FROM native_outbox WHERE kind='schedule_run'")
            .fetch_one(&fixture.pool)
            .await
            .unwrap();
    let dispatcher = EffectDispatcher::connect(fixture.pool.clone(), &fixture.store.config())
        .await
        .unwrap();
    assert_eq!(
        dispatcher.dispatch_next().await.unwrap(),
        DispatchResult::Proven { outbox_id }
    );
    let claimed = dispatcher.claim_next().await;
    assert!(
        matches!(
            &claimed,
            Ok(OperationDispatchResult::Confirmed { owner: Some(_), .. })
        ),
        "seeded retry claim should confirm an owner: {claimed:?}"
    );
    drop(dispatcher);
    fixture.close().await;
}

#[tokio::test]
async fn retained_source_rejects_mismatched_or_missing_event_rows() {
    use inngest_service::schedule_dispatch::effect_dispatch::DispatchResult;
    use inngest_service::schedule_dispatch::effect_dispatch::{DispatchError, EffectDispatcher};

    for damage in ["mismatched", "missing"] {
        let fixture = Fixture::new().await;
        let source = fixture.intake(damage).await;
        let internal_id = ulid_bytes(&source.internal_event_id);
        let outbox_id: i64 =
            sqlx::query_scalar("SELECT id FROM native_outbox WHERE kind='schedule_run'")
                .fetch_one(&fixture.pool)
                .await
                .unwrap();
        let dispatcher = EffectDispatcher::connect(fixture.pool.clone(), &fixture.store.config())
            .await
            .unwrap();
        assert_eq!(
            dispatcher.dispatch_next().await.unwrap(),
            DispatchResult::Proven { outbox_id }
        );
        match damage {
            "mismatched" => {
                fixture
                    .post(
                        "/e/event-key",
                        json!({"id":damage, "name":"status/event", "data":{"id":damage}}),
                    )
                    .await;
                sqlx::query("UPDATE events SET event_data = ? WHERE internal_id = ?")
                    .bind(r#"{"id":"not-the-pinned-event"}"#)
                    .bind(&internal_id)
                    .execute(&fixture.pool)
                    .await
                    .unwrap();
            }
            "missing" => {
                sqlx::query("DELETE FROM events WHERE internal_id = ?")
                    .bind(&internal_id)
                    .execute(&fixture.pool)
                    .await
                    .unwrap();
            }
            _ => unreachable!(),
        }

        assert!(
            matches!(dispatcher.claim_next().await, Err(DispatchError::Store)),
            "{damage} source association must fail closed"
        );
        drop(dispatcher);
        fixture.close().await;
    }
}

#[tokio::test]
async fn actual_schedule_receipts_read_applied_and_skipped_without_sdk_execution() {
    use inngest_service::schedule_dispatch::{
        PrepareResult,
        effect_dispatch::{DispatchResult, EffectDispatcher},
        prepare_next,
    };
    for skipped in [false, true] {
        let mut fixture = Fixture::new().await;
        let source = fixture
            .intake(if skipped {
                "actual-skip"
            } else {
                "actual-apply"
            })
            .await;
        if skipped {
            let ready = match prepare_next(&fixture.pool, &mut fixture.client)
                .await
                .unwrap()
            {
                PrepareResult::Ready(ready) => ready,
                _ => panic!("missing prepared intake source"),
            };
            let mut connection = redis::Client::open(format!(
                "redis://:{}@{}/",
                fixture.store.password, fixture.store.address
            ))
            .unwrap()
            .get_multiplexed_async_connection()
            .await
            .unwrap();
            // A real existing queue dedupe collision produces a skipped receipt.
            redis::cmd("SET")
                .arg(&ready.witness().queue_keys()[5])
                .arg("seen")
                .query_async::<()>(&mut connection)
                .await
                .unwrap();
            // Model an expired publisher predecessor; preserve its saved witness.
            sqlx::query("UPDATE native_outbox SET claim_until_ms=315532800000")
                .execute(&fixture.pool)
                .await
                .unwrap();
        }
        let dispatcher = EffectDispatcher::connect(fixture.pool.clone(), &fixture.store.config())
            .await
            .unwrap();
        assert!(matches!(
            dispatcher.dispatch_next().await.unwrap(),
            DispatchResult::Proven { .. }
        ));
        assert_eq!(dispatcher.reconcile().await.unwrap(), 1);
        if skipped {
            assert_eq!(
                sqlx::query_scalar::<_, i64>("SELECT count(*) FROM function_runs")
                    .fetch_one(&fixture.pool)
                    .await
                    .unwrap(),
                0
            );
        }
        fixture.stop_valkey();
        let body = fixture.read(&source).await;
        assert_eq!(body["status"], if skipped { "skipped" } else { "queued" });
        assert_eq!(
            body["schedule_outcome"],
            if skipped { "skipped" } else { "applied" }
        );
        assert_eq!(body["blocked_reason"], Value::Null);
        assert_eq!(body["finalization_reconciled"], false);
        fixture.close().await;
    }
}

#[tokio::test]
async fn terminal_projection_requires_receipt() {
    for status in ["completed", "failed"] {
        let fixture = Fixture::new().await;
        let source = fixture.intake(status).await;
        // Projection corruption only: T2 must commit receipt and status together.
        sqlx::query("UPDATE native_run_status SET status=?")
            .bind(status)
            .execute(&fixture.pool)
            .await
            .unwrap();
        fixture.unavailable(&source).await;
        fixture.close().await;
    }
}

#[tokio::test]
async fn skipped_projection_requires_absent_legacy_association() {
    let fixture = Fixture::new().await;
    let source = fixture.intake("retained-skipped-association").await;
    // Projection corruption only: the real skipped writer deletes this row.
    sqlx::raw_sql(
        "UPDATE native_run_status SET status='skipped';
        UPDATE native_outbox SET outcome='skipped',completed_at=CURRENT_TIMESTAMP",
    )
    .execute(&fixture.pool)
    .await
    .unwrap();
    fixture.unavailable(&source).await;
    fixture.close().await;
}
