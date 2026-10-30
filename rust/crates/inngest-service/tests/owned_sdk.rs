//! Primary owned HTTP boundary: actual registration/intake, file SQLite,
//! authenticated Valkey 8.0.11 and immutable real SDK 4.3.0 fixture.
//! Go provenance: queue/process.go WithJobID(qi.ID), redis_state/queue.go:429
//! restores Data.JobID=&qi.ID; driver/request.go DispatchRequestID and
//! util/ulid.go use SHA256(job:generation)[..10] with current milliseconds.
//! executor/queueref encodes standard base64(job::shard); absent shard is an
//! explicit inline-only native profile, never async checkpoint/API authority.
use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use inngest_service::{
    AppState, Config, ValkeyConfig,
    schedule_dispatch::effect_dispatch::{
        DispatchResult, EffectDispatcher, ObservedOwner, OperationDispatchResult, OwnedSdkError,
        SdkExecutionConfig,
    },
};
use native_step_state::schedule::ScheduleSourceV1;
use sdk_transport::{sdk_http::AddressPolicy, sdk_response::SdkDisposition};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::Connection;
use std::{
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::atomic::Ordering,
    time::Duration,
};
use tower::ServiceExt;
mod support;
use support::*;

#[test]
fn dispatcher_process_child() {
    process_child();
}

struct SdkFixture {
    child: Child,
    dir: tempfile::TempDir,
}
impl Drop for SdkFixture {
    fn drop(&mut self) {
        // Dedicated process group contains only this wrapper and SDK child.
        // SIGTERM runs the wrapper's bounded cleanup and reaps its SDK child.
        let _ = Command::new("kill")
            .args(["-TERM", "--", &format!("-{}", self.child.id())])
            .status();
        let status = self.child.wait().unwrap();
        if !std::thread::panicking() {
            assert!(status.success(), "fixture wrapper must exit cleanly");
            let cleanup: Value = serde_json::from_slice(
                &std::fs::read(self.dir.path().join("cleanup.json")).unwrap(),
            )
            .unwrap();
            assert_eq!(cleanup["sdkChildExit"], 0);
            assert_eq!(cleanup["sdkReadyRemoved"], true);
            assert_eq!(cleanup["sdkLockRemoved"], true);
            if let Some(dir) = std::env::var_os("OWNED_SDK_EVIDENCE_DIR") {
                let dir = PathBuf::from(dir).join("children");
                std::fs::create_dir_all(&dir).unwrap();
                std::fs::write(
                    dir.join(format!(
                        "{}.json",
                        self.dir.path().file_name().unwrap().to_str().unwrap()
                    )),
                    cleanup.to_string(),
                )
                .unwrap();
            }
        }
    }
}
impl SdkFixture {
    async fn restart(&mut self, port: u16) {
        use std::os::unix::process::CommandExt;
        assert!(
            Command::new("kill")
                .args(["-TERM", "--", &format!("-{}", self.child.id())])
                .status()
                .unwrap()
                .success()
        );
        assert!(self.child.wait().unwrap().success());
        for file in [
            "ready",
            "cleanup.json",
            "response-ready",
            "received.json",
            "socket-closed",
        ] {
            let _ = std::fs::remove_file(self.dir.path().join(file));
        }
        let fixture = std::env::var_os("M2_OWNED_SDK_FIXTURE_ROOT")
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                PathBuf::from("/home/ashutosh/.cache/m2-real-sdk-fixture-bounds-repair-20261028-01")
            });
        self.child = Command::new("/usr/local/bin/node")
            .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/support/owned_sdk_fixture.mjs"))
            .arg(self.dir.path())
            .arg(fixture)
            .arg("normal")
            .arg(port.to_string())
            .process_group(0)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        self.wait("ready", Duration::from_secs(10)).await;
    }
    async fn start(mode: &str) -> Self {
        use std::os::unix::process::CommandExt;
        let dir = tempfile::tempdir().unwrap();
        let fixture = std::env::var_os("M2_OWNED_SDK_FIXTURE_ROOT")
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                PathBuf::from("/home/ashutosh/.cache/m2-real-sdk-fixture-bounds-repair-20261028-01")
            });
        let child = Command::new("/usr/local/bin/node")
            .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/support/owned_sdk_fixture.mjs"))
            .arg(dir.path())
            .arg(fixture)
            .arg(mode)
            .process_group(0)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let mut result = Self { child, dir };
        result.wait("ready", Duration::from_secs(10)).await;
        result
    }
    async fn wait(&mut self, file: &str, duration: Duration) {
        let end = tokio::time::Instant::now() + duration;
        while !self.dir.path().join(file).exists() {
            assert!(
                self.child.try_wait().unwrap().is_none(),
                "SDK wrapper exited before {file}"
            );
            assert!(
                tokio::time::Instant::now() < end,
                "SDK wrapper timeout {file}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    fn descriptor(&self) -> Value {
        serde_json::from_slice(&std::fs::read(self.dir.path().join("descriptor.json")).unwrap())
            .unwrap()
    }
    fn key(&self) -> Vec<u8> {
        std::fs::read(self.dir.path().join("sdk/signing-key")).unwrap()
    }
    fn received(&self) -> Value {
        serde_json::from_slice(&std::fs::read(self.dir.path().join("received.json")).unwrap())
            .unwrap()
    }
    fn release(&self) {
        std::fs::write(self.dir.path().join("release"), b"release").unwrap();
    }
    fn post_count(&self) -> usize {
        std::fs::read_to_string(self.dir.path().join("sdk/journal.jsonl"))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|v| v["method"] == "POST")
            .count()
    }
}
struct Fixture {
    sdk: SdkFixture,
    store: Store,
    db: Database,
    app: AppState,
    source: ScheduleSourceV1,
}
impl Fixture {
    async fn start(mode: &str) -> Self {
        let sdk = SdkFixture::start(mode).await;
        let store = Store::start().await;
        let db = Database::open(&store).await;
        let app = AppState::open(&Config {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            sqlite_path: db.path.clone(),
            signing_key: "signkey-test-control".into(),
            event_keys: vec!["events".into()],
            valkey: ValkeyConfig {
                host: "127.0.0.1".into(),
                port: store.config.address.port(),
                username: None,
                password: store.config.password.clone(),
                connect_timeout: Duration::from_millis(500),
                command_timeout: Duration::from_millis(500),
            },
        })
        .await
        .unwrap();
        let descriptor = sdk.descriptor();
        assert!(descriptor["app_id"].is_string());
        assert!(descriptor.get("appName").is_none());
        // Mechanical outer-envelope adapter only. Preserve every function and
        // option exactly; no fn IDs, names, steps or retry settings are invented.
        let mut registration = descriptor.clone();
        registration["appName"] = descriptor["app_id"].clone();
        let function = &descriptor["functions"][0];
        let (_, step) = function["steps"]
            .as_object()
            .unwrap()
            .iter()
            .next()
            .unwrap();
        let runtime_url = step["runtime"]["url"].as_str().unwrap();
        let mut url = url::Url::parse(runtime_url).unwrap();
        url.set_query(None);
        registration["url"] = json!(url.as_str());
        assert_eq!(registration["functions"], descriptor["functions"]);
        if let Some(dir) = std::env::var_os("OWNED_SDK_EVIDENCE_DIR") {
            let dir = PathBuf::from(dir).join("registration");
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join(format!("{}.json",sdk.dir.path().file_name().unwrap().to_str().unwrap())),
                json!({"signedInBand":true,"descriptor":descriptor,"mechanicalEnvelope":registration,
                    "functionsPreserved":true,"adapter":"app_id→appName; URL from actual runtime URL"}).to_string()).unwrap();
        }
        let response = app
            .router()
            .oneshot(
                Request::post("/fn/register")
                    .header("authorization", "Bearer signkey-test-control")
                    .header("content-type", "application/json")
                    .body(Body::from(registration.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let body = to_bytes(response.into_body(), 1048576).await.unwrap();
        assert_eq!(
            status,
            StatusCode::OK,
            "actual SDK registration rejected: {}",
            String::from_utf8_lossy(&body)
        );
        let event = json!({"id":"owned-real-event","name":function["triggers"][0]["event"],"data":{"actualOwnedSource":42},"ts":1700000000000i64});
        let response = app
            .router()
            .oneshot(
                Request::post("/e/events")
                    .header("content-type", "application/json")
                    .body(Body::from(event.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let body = to_bytes(response.into_body(), 1048576).await.unwrap();
        assert_eq!(
            status,
            StatusCode::OK,
            "intake rejected: {}",
            String::from_utf8_lossy(&body)
        );
        let payload: String = sqlx::query_scalar("SELECT payload FROM native_outbox")
            .fetch_one(&db.pool)
            .await
            .unwrap();
        let source = ScheduleSourceV1::from_bytes(payload.as_bytes()).unwrap();
        assert_eq!(source.event.name, event["name"]);
        assert_eq!(source.event.data["actualOwnedSource"].as_f64(), Some(42.0));
        let normalized = url::Url::parse(&source.function.step_uri).unwrap();
        let descriptor_url = url::Url::parse(runtime_url).unwrap();
        assert_eq!(normalized.host_str(), Some("localhost"));
        assert_eq!(normalized.port(), descriptor_url.port());
        assert_eq!(normalized.path(), descriptor_url.path());
        assert_eq!(normalized.query(), descriptor_url.query());
        assert_ne!(source.identity.function_id, function["id"]);
        let dispatcher = db.dispatcher(&store.config).await;
        assert!(matches!(
            dispatcher.dispatch_next().await.unwrap(),
            DispatchResult::Proven { .. }
        ));
        assert_eq!(dispatcher.reconcile().await.unwrap(), 1);
        Self {
            sdk,
            store,
            db,
            app,
            source,
        }
    }
    async fn dispatcher(&self) -> EffectDispatcher {
        self.db.dispatcher(&self.store.config).await
    }
    fn config(&self) -> SdkExecutionConfig {
        SdkExecutionConfig::new(&self.sdk.key(), AddressPolicy::AllowLoopback).unwrap()
    }
    async fn claim(&self, dispatcher: &EffectDispatcher) -> ObservedOwner {
        confirmed_owner(dispatcher.claim_next().await.unwrap())
    }
    async fn no_finish(&self) {
        for query in [
            "SELECT count(*) FROM function_finishes",
            "SELECT count(*) FROM native_finalizations",
        ] {
            let count: i64 = sqlx::query_scalar(query)
                .fetch_one(&self.db.pool)
                .await
                .unwrap();
            assert_eq!(count, 0);
        }
        let run = &self.source.identity.run_id;
        let mut connection = self.store.connection().await;
        let actions: i64 = redis::cmd("HLEN")
            .arg(format!(
                "{{estate:{run}}}:actions:{}:{run}",
                self.source.identity.function_id
            ))
            .query_async(&mut connection)
            .await
            .unwrap();
        let stack: i64 = redis::cmd("LLEN")
            .arg(format!("{{estate:{run}}}:stack:{run}"))
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!((actions, stack), (0, 0));
        let phase: String = redis::cmd("HGET")
            .arg(format!("{{estate:{run}}}:native:run:{run}"))
            .arg("phase")
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(phase, "scheduled");
        let current: String = redis::cmd("HGET")
            .arg(format!("{{estate:{run}}}:native:run:{run}"))
            .arg("cur")
            .query_async(&mut connection)
            .await
            .unwrap();
        let exists: bool = redis::cmd("HEXISTS")
            .arg("{queue}:queue:item")
            .arg(current)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert!(exists, "no ACK before continuation");
    }
}

#[tokio::test]
async fn bounded_snapshot_capacity_is_checked_before_continue() {
    for (mode, count, length, should_fit) in [
        ("two-step-small", 15, 61_000, true),
        ("two-step-big", 17, 60_000, false),
    ] {
        let fixture = Fixture::start(mode).await;
        let dispatcher = fixture.dispatcher().await;
        let owner = fixture.claim(&dispatcher).await;
        let first = dispatcher
            .execute_owned_sdk(&owner, &fixture.config())
            .await
            .unwrap();
        assert!(matches!(
            dispatcher.continue_owned_sdk(first).await.unwrap(),
            OperationDispatchResult::Confirmed { .. }
        ));
        let next = fixture.claim(&dispatcher).await;
        let proposal = dispatcher
            .execute_owned_sdk(&next, &fixture.config())
            .await
            .unwrap();
        assert!(matches!(
            proposal.response().disposition,
            SdkDisposition::StepRun(_)
        ));
        let run = &fixture.source.identity.run_id;
        let inputs = format!(
            "{{estate:{run}}}:inputs:{}:{run}",
            fixture.source.identity.function_id
        );
        let metadata = format!("{{estate:{run}}}:metadata:{run}");
        let mut pipe = redis::pipe();
        for n in 0..count {
            pipe.cmd("HSET")
                .arg(&inputs)
                .arg(format!("padding-{n}"))
                .arg(format!("\"{}\"", "x".repeat(length - 2)))
                .ignore();
        }
        pipe.cmd("HINCRBY")
            .arg(&metadata)
            .arg("state_size")
            .arg(count * length)
            .ignore();
        pipe.query_async::<()>(&mut fixture.store.connection().await)
            .await
            .unwrap();
        let result = dispatcher.continue_owned_sdk(proposal).await;
        if should_fit {
            assert!(
                matches!(result, Ok(OperationDispatchResult::Confirmed { .. })),
                "small actual successor within the reader limit must continue: {result:?}"
            );
            let reason: Option<String> =
                sqlx::query_scalar("SELECT blocked_reason FROM native_run_status")
                    .fetch_one(&fixture.db.pool)
                    .await
                    .unwrap();
            assert_eq!(reason, None);
            assert!(matches!(
                dispatcher.claim_next().await.unwrap(),
                OperationDispatchResult::Confirmed { owner: Some(_), .. }
            ));
        } else {
            assert!(
                result.is_err(),
                "oversized replay must be refused before Continue"
            );
        }
        let journal: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_operation_intents WHERE kind='continue'",
        )
        .fetch_one(&fixture.db.pool)
        .await
        .unwrap();
        assert_eq!(journal, if should_fit { 2 } else { 1 });
        assert_eq!(fixture.sdk.post_count(), 2);
        fixture.app.close().await;
    }
}

#[tokio::test]
async fn cancelling_during_unconfirmed_continue_sql_closes_reservation() {
    let fixture = Fixture::start("normal").await;
    let proxy = Proxy::start(fixture.store.config.address, "c_arm_pause");
    let dispatcher = fixture.db.dispatcher(&proxy.config(&fixture.store)).await;
    let owner = fixture.claim(&dispatcher).await;
    let proposal = dispatcher
        .execute_owned_sdk(&owner, &fixture.config())
        .await
        .unwrap();
    let other = dispatcher.clone();
    let task = tokio::spawn(async move { other.continue_owned_sdk(proposal).await });
    proxy.wait_reached().await;
    let mut writer = sqlx::SqliteConnection::connect_with(
        &sqlx::sqlite::SqliteConnectOptions::new().filename(&fixture.db.path),
    )
    .await
    .unwrap();
    let tx = writer.begin_with("BEGIN IMMEDIATE").await.unwrap();
    proxy.release.store(true, Ordering::SeqCst);
    let end = tokio::time::Instant::now() + Duration::from_secs(2);
    while !proxy.after_prepare_time.load(Ordering::SeqCst) {
        assert!(
            tokio::time::Instant::now() < end,
            "arm TIME was not reached"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    tx.rollback().await.unwrap();
    assert!(
        dispatcher
            .execute_owned_sdk(&owner, &fixture.config())
            .await
            .is_err()
    );
    assert_eq!(fixture.sdk.post_count(), 1);
    fixture.no_finish().await;
    fixture.app.close().await;
}

#[tokio::test]
async fn unsupported_replay_output_is_refused_before_continue() {
    let fixture = Fixture::start("duplicate-output").await;
    let dispatcher = fixture.dispatcher().await;
    let owner = fixture.claim(&dispatcher).await;
    let proposal = dispatcher
        .execute_owned_sdk(&owner, &fixture.config())
        .await
        .unwrap();
    let SdkDisposition::StepRun(op) = &proposal.response().disposition else {
        panic!("expected StepRun")
    };
    assert!(
        op.data
            .as_ref()
            .unwrap()
            .get()
            .contains("\"answer\":42,\"answer\":43")
    );
    assert!(dispatcher.continue_owned_sdk(proposal).await.is_err());
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_operation_intents WHERE kind='continue'")
            .fetch_one(&fixture.db.pool)
            .await
            .unwrap();
    assert_eq!(count, 0);
    assert!(
        dispatcher
            .execute_owned_sdk(&owner, &fixture.config())
            .await
            .is_err()
    );
    assert_eq!(fixture.sdk.post_count(), 1);
    fixture.no_finish().await;
    fixture.app.close().await;
}

#[tokio::test]
async fn missing_saved_action_prevents_successor_sdk_replay() {
    let fixture = Fixture::start("normal").await;
    let dispatcher = fixture.dispatcher().await;
    let owner = fixture.claim(&dispatcher).await;
    let proposal = dispatcher
        .execute_owned_sdk(&owner, &fixture.config())
        .await
        .unwrap();
    let SdkDisposition::StepRun(op) = &proposal.response().disposition else {
        panic!("expected StepRun")
    };
    let id = op.id.clone();
    assert!(matches!(
        dispatcher.continue_owned_sdk(proposal).await.unwrap(),
        OperationDispatchResult::Confirmed { .. }
    ));
    let deleted: usize = redis::cmd("HDEL")
        .arg(format!(
            "{{estate:{}}}:actions:{}:{}",
            fixture.source.identity.run_id,
            fixture.source.identity.function_id,
            fixture.source.identity.run_id
        ))
        .arg(id)
        .query_async(&mut fixture.store.connection().await)
        .await
        .unwrap();
    assert_eq!(deleted, 1);
    let successor = fixture.claim(&dispatcher).await;
    assert!(
        dispatcher
            .execute_owned_sdk(&successor, &fixture.config())
            .await
            .is_err()
    );
    assert_eq!(fixture.sdk.post_count(), 1);
    fixture.app.close().await;
}

#[tokio::test]
async fn expired_continue_retires_through_scavenge_without_transplanting_output() {
    let fixture = Fixture::start("normal").await;
    let proxy = Proxy::start(fixture.store.config.address, "c_delay");
    let dispatcher = fixture.db.dispatcher(&proxy.config(&fixture.store)).await;
    let owner = fixture.claim(&dispatcher).await;
    let proposal = dispatcher
        .execute_owned_sdk(&owner, &fixture.config())
        .await
        .unwrap();
    let worker = dispatcher.clone();
    let task = tokio::spawn(async move { worker.continue_owned_sdk(proposal).await });
    proxy.wait_reached().await;
    let original = inngest_service::operation_store::pending_operations(&fixture.db.pool)
        .await
        .unwrap()
        .remove(0);
    assert!(
        original
            .operation()
            .envelope()
            .semantic
            .saved_output
            .is_some()
    );
    proxy.release.store(true, Ordering::SeqCst);
    assert!(matches!(
        task.await.unwrap().unwrap(),
        OperationDispatchResult::Unresolved
    ));
    drop(dispatcher);
    drop(proxy);
    let restarted = fixture.dispatcher().await;
    assert!(matches!(
        restarted.recover_operation().await.unwrap(),
        OperationDispatchResult::Waiting
    ));
    wait_expiry(&fixture.store, owner.state().exp).await;
    assert!(matches!(
        restarted.recover_operation().await.unwrap(),
        OperationDispatchResult::Confirmed { owner: None, .. }
    ));
    let rows: Vec<(String, String, Option<String>)> = sqlx::query_as("SELECT kind, state, supersedes FROM native_operation_intents WHERE kind IN ('continue','scavenge') ORDER BY rowid").fetch_all(&fixture.db.pool).await.unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(
        (&rows[0].0, &rows[0].1),
        (&"continue".to_owned(), &"superseded".to_owned())
    );
    assert_eq!(
        (&rows[1].0, &rows[1].1),
        (&"scavenge".to_owned(), &"proven".to_owned())
    );
    assert_eq!(
        rows[1].2.as_deref(),
        Some(original.operation().envelope().operation_id.as_str())
    );
    let (payload, digest): (Vec<u8>, String) = sqlx::query_as("SELECT operation_payload, operation_sha256 FROM native_operation_intents WHERE operation_id = ?")
        .bind(&original.operation().envelope().operation_id).fetch_one(&fixture.db.pool).await.unwrap();
    assert_eq!(payload, original.operation().as_bytes());
    assert_eq!(digest, original.operation().sha256());
    let replacement: Vec<u8> = sqlx::query_scalar(
        "SELECT operation_payload FROM native_operation_intents WHERE kind='scavenge'",
    )
    .fetch_one(&fixture.db.pool)
    .await
    .unwrap();
    let digest: String = sqlx::query_scalar(
        "SELECT operation_sha256 FROM native_operation_intents WHERE kind='scavenge'",
    )
    .fetch_one(&fixture.db.pool)
    .await
    .unwrap();
    let replacement =
        inngest_service::operation_store::StoredOperation::from_bytes(&replacement, &digest)
            .unwrap();
    assert!(replacement.envelope().semantic.saved_output.is_none());
    assert!(replacement.envelope().semantic.prepared_successor.is_none());
    fixture.no_finish().await;
    assert_eq!(fixture.sdk.post_count(), 1);
    fixture.app.close().await;
}

#[tokio::test]
async fn cancelling_armed_continue_closes_gate_and_retains_original_intent() {
    let fixture = Fixture::start("normal").await;
    let proxy = Proxy::start(fixture.store.config.address, "c_pause");
    let dispatcher = fixture.db.dispatcher(&proxy.config(&fixture.store)).await;
    let owner = fixture.claim(&dispatcher).await;
    let proposal = dispatcher
        .execute_owned_sdk(&owner, &fixture.config())
        .await
        .unwrap();
    let other = dispatcher.clone();
    let task = tokio::spawn(async move { other.continue_owned_sdk(proposal).await });
    proxy.wait_reached().await;
    let original = inngest_service::operation_store::pending_operations(&fixture.db.pool)
        .await
        .unwrap()
        .remove(0);
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert!(
        dispatcher
            .execute_owned_sdk(&owner, &fixture.config())
            .await
            .is_err()
    );
    assert_eq!(
        inngest_service::operation_store::pending_operations(&fixture.db.pool)
            .await
            .unwrap()[0],
        original
    );
    assert_eq!(fixture.sdk.post_count(), 1);
    drop(proxy);
    fixture.app.close().await;
}

#[tokio::test]
async fn failed_continue_sql_cas_keeps_reservation_closed_until_cold_reconciliation() {
    let fixture = Fixture::start("normal").await;
    let dispatcher = fixture.dispatcher().await;
    let owner = fixture.claim(&dispatcher).await;
    let proposal = dispatcher
        .execute_owned_sdk(&owner, &fixture.config())
        .await
        .unwrap();
    sqlx::query("CREATE TRIGGER ignore_continue_cas BEFORE UPDATE OF state ON native_operation_intents WHEN OLD.kind='continue' BEGIN SELECT RAISE(IGNORE); END").execute(&fixture.db.pool).await.unwrap();
    assert!(dispatcher.continue_owned_sdk(proposal).await.is_err());
    assert!(dispatcher.claim_next().await.is_err());
    let pending = inngest_service::operation_store::pending_operations(&fixture.db.pool)
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].revision(), 0);
    sqlx::query("DROP TRIGGER ignore_continue_cas")
        .execute(&fixture.db.pool)
        .await
        .unwrap();
    drop(dispatcher);
    let restarted = fixture.dispatcher().await;
    assert!(matches!(
        restarted.recover_operation().await.unwrap(),
        OperationDispatchResult::Confirmed { owner: None, .. }
    ));
    let successor = fixture.claim(&restarted).await;
    let result = restarted
        .execute_owned_sdk(&successor, &fixture.config())
        .await
        .unwrap();
    assert!(matches!(
        result.response().disposition,
        SdkDisposition::RunComplete(_)
    ));
    assert_eq!(fixture.sdk.post_count(), 2);
    drop(result);
    fixture.app.close().await;
}

#[tokio::test]
async fn prewrite_continue_refusal_closes_after_sdk_without_reexecution() {
    let fixture = Fixture::start("normal").await;
    let proxy = Proxy::start(fixture.store.config.address, "c_negative_STALE");
    let dispatcher = fixture.db.dispatcher(&proxy.config(&fixture.store)).await;
    let owner = fixture.claim(&dispatcher).await;
    let proposal = dispatcher
        .execute_owned_sdk(&owner, &fixture.config())
        .await
        .unwrap();
    assert!(matches!(
        dispatcher.continue_owned_sdk(proposal).await.unwrap(),
        OperationDispatchResult::NoEffects { .. }
    ));
    let state: String =
        sqlx::query_scalar("SELECT state FROM native_operation_intents WHERE kind='continue'")
            .fetch_one(&fixture.db.pool)
            .await
            .unwrap();
    assert_eq!(state, "no_effects");
    assert!(
        dispatcher
            .execute_owned_sdk(&owner, &fixture.config())
            .await
            .is_err()
    );
    assert_eq!(fixture.sdk.post_count(), 1);
    fixture.no_finish().await;
    fixture.app.close().await;
}

#[tokio::test]
async fn partial_continue_survives_failed_diagnostics_and_process_death() {
    for mode in ["c_partial_output", "c_partial_successor"] {
        let fixture = Fixture::start("normal").await;
        let proxy = Proxy::start(fixture.store.config.address, mode);
        let mut child = Process::start_sdk(
            &fixture.db,
            &proxy.config(&fixture.store),
            &fixture.sdk.dir.path().join("sdk/signing-key"),
        );
        proxy.wait_reached().await;
        let original = inngest_service::operation_store::pending_operations(&fixture.db.pool)
            .await
            .unwrap()
            .remove(0);
        assert_eq!(
            original.operation().envelope().kind,
            inngest_service::operation_store::OperationKind::Continue
        );
        assert_eq!(original.revision(), 0);
        let mut writer = sqlx::SqliteConnection::connect_with(
            &sqlx::sqlite::SqliteConnectOptions::new().filename(&fixture.db.path),
        )
        .await
        .unwrap();
        let tx = writer.begin_with("BEGIN IMMEDIATE").await.unwrap();
        proxy.release.store(true, Ordering::SeqCst);
        assert!(child.result().await.starts_with("Err("));
        assert_eq!(
            inngest_service::operation_store::pending_operations(&fixture.db.pool)
                .await
                .unwrap()[0],
            original
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM native_recovery_blocks")
                .fetch_one(&fixture.db.pool)
                .await
                .unwrap(),
            0
        );
        drop(child);
        tx.rollback().await.unwrap();
        drop(proxy);
        let unrelated = fixture.db.seed(&fixture.store, "continue-unrelated").await;
        let current: String = redis::cmd("HGET")
            .arg(format!(
                "{{estate:{0}}}:native:run:{0}",
                fixture.source.identity.run_id
            ))
            .arg("cur")
            .query_async(&mut fixture.store.connection().await)
            .await
            .unwrap();
        for key in [
            format!(
                "{{queue}}:queue:sorted:{}",
                fixture.source.identity.function_id
            ),
            format!(
                "{{queue}}:scavenger:{}:sorted",
                fixture.source.identity.function_id
            ),
        ] {
            let _: usize = redis::cmd("ZREM")
                .arg(&key)
                .arg(&current)
                .query_async(&mut fixture.store.connection().await)
                .await
                .unwrap();
            let score: Option<f64> = redis::cmd("ZSCORE")
                .arg(key)
                .arg(&current)
                .query_async(&mut fixture.store.connection().await)
                .await
                .unwrap();
            assert_eq!(score, None);
        }
        let mut cold = Process::start(&fixture.db, &fixture.store.config, "admit", false);
        assert!(cold.result().await.starts_with("Err("));
        drop(cold);
        let restarted = fixture.dispatcher().await;
        assert!(restarted.claim_next().await.is_err());
        assert!(restarted.dispatch_next().await.is_err());
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM native_recovery_blocks")
                .fetch_one(&fixture.db.pool)
                .await
                .unwrap(),
            2
        );
        assert_eq!(
            sqlx::query_scalar::<_, Option<String>>(
                "SELECT outcome FROM native_outbox WHERE id = ?"
            )
            .bind(unrelated)
            .fetch_one(&fixture.db.pool)
            .await
            .unwrap(),
            None
        );
        assert_eq!(fixture.sdk.post_count(), 1);
        fixture.app.close().await;
    }
}

#[tokio::test]
async fn seen_only_continue_preserves_go_effects_and_projects_blocked_reason() {
    use native_step_state::{
        continuation::OrdinaryStepRun,
        operation_inspect::{OperationInspection, OperationInspector},
        queue::{PreparedQueueOperation, QueueClient, QueueOutcome},
    };
    let fixture = Fixture::start("normal").await;
    let dispatcher = fixture.dispatcher().await;
    let owner = fixture.claim(&dispatcher).await;
    let proposal = dispatcher
        .execute_owned_sdk(&owner, &fixture.config())
        .await
        .unwrap();
    let SdkDisposition::StepRun(opcode) = &proposal.response().disposition else {
        panic!("expected StepRun")
    };
    let (raw, digest): (Vec<u8>, String) = sqlx::query_as("SELECT operation_payload, operation_sha256 FROM native_operation_intents WHERE kind='mark_started' AND state='proven'").fetch_one(&fixture.db.pool).await.unwrap();
    let marked = PreparedQueueOperation::from_bytes(&raw, &digest).unwrap();
    let mut inspector = OperationInspector::connect(&fixture.store.config)
        .await
        .unwrap();
    let OperationInspection::Proven(proof) =
        inspector.inspect_operation(marked.stored()).await.unwrap()
    else {
        panic!("actual mark receipt missing")
    };
    let lease = marked
        .owner(&QueueOutcome::Already(proof.result().clone()))
        .unwrap();
    let mut client = QueueClient::connect(&fixture.store.config).await.unwrap();
    let prepared = client
        .prepare_continue(
            &lease,
            OrdinaryStepRun {
                id: &opcode.id,
                raw_data: opcode.data.as_deref().map(|v| v.get().as_bytes()),
                negotiated_request_version: proposal.response().source.request_version,
                metadata_delta: 0,
            },
        )
        .await
        .unwrap();
    let successor: Value = serde_json::from_str(
        prepared
            .stored()
            .envelope()
            .semantic
            .prepared_successor
            .as_ref()
            .unwrap(),
    )
    .unwrap();
    let seen_key = format!("{{queue}}:queue:seen:{}", successor["id"].as_str().unwrap());
    let _: () = redis::cmd("SETEX")
        .arg(&seen_key)
        .arg(3600)
        .arg("already-seen")
        .query_async(&mut fixture.store.connection().await)
        .await
        .unwrap();
    assert!(matches!(
        dispatcher.continue_owned_sdk(proposal).await.unwrap(),
        OperationDispatchResult::Confirmed { owner: None, .. }
    ));
    let (status, reason): (String, Option<String>) =
        sqlx::query_as("SELECT status, blocked_reason FROM native_run_status")
            .fetch_one(&fixture.db.pool)
            .await
            .unwrap();
    assert_eq!(status, "running");
    assert_eq!(reason.as_deref(), Some("duplicate_no_viable_successor"));
    let evidence: Vec<u8> =
        sqlx::query_scalar("SELECT evidence FROM native_operation_intents WHERE kind='continue'")
            .fetch_one(&fixture.db.pool)
            .await
            .unwrap();
    let evidence: Value = serde_json::from_slice(&evidence).unwrap();
    assert_eq!(evidence["result"]["continuation"]["go_effects"], true);
    assert_eq!(evidence["result"]["continuation"]["successor"], "none");
    assert_eq!(evidence["result"]["continuation"]["has_pending"], false);
    assert_eq!(
        evidence["result"]["continuation"]["blocked_reason"],
        "duplicate_no_viable_successor"
    );
    let actions: i64 = redis::cmd("HLEN")
        .arg(format!(
            "{{estate:{}}}:actions:{}:{}",
            fixture.source.identity.run_id,
            fixture.source.identity.function_id,
            fixture.source.identity.run_id
        ))
        .query_async(&mut fixture.store.connection().await)
        .await
        .unwrap();
    assert_eq!(actions, 1);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM function_finishes")
            .fetch_one(&fixture.db.pool)
            .await
            .unwrap(),
        0
    );
    assert!(matches!(
        dispatcher.claim_next().await.unwrap(),
        OperationDispatchResult::Idle
    ));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM native_recovery_blocks")
            .fetch_one(&fixture.db.pool)
            .await
            .unwrap(),
        0
    );
    assert_eq!(fixture.sdk.post_count(), 1);
    fixture.app.close().await;
}

#[tokio::test]
async fn blocked_continue_projection_preserves_shared_fence_live_and_after_restart() {
    for fail_projection in [false, true] {
        let fixture = Fixture::start("normal").await;
        let dispatcher = fixture.dispatcher().await;
        let owner = fixture.claim(&dispatcher).await;
        let proposal = dispatcher
            .execute_owned_sdk(&owner, &fixture.config())
            .await
            .unwrap();
        let function = &fixture.source.identity.function_id;
        let _: usize = redis::cmd("ZADD")
            .arg(format!("{{queue}}:normalize:partition:{function}:sorted"))
            .arg(1)
            .arg(format!("fn:{function}:start"))
            .query_async(&mut fixture.store.connection().await)
            .await
            .unwrap();
        if fail_projection {
            sqlx::query("CREATE TRIGGER fail_continue_projection BEFORE UPDATE OF blocked_reason ON native_run_status BEGIN SELECT RAISE(ABORT, 'projection fault'); END").execute(&fixture.db.pool).await.unwrap();
        }
        let result = dispatcher.continue_owned_sdk(proposal).await;
        if fail_projection {
            assert!(result.is_err());
        } else {
            assert!(matches!(
                result.unwrap(),
                OperationDispatchResult::Confirmed { owner: None, .. }
            ));
        }
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM native_recovery_blocks")
                .fetch_one(&fixture.db.pool)
                .await
                .unwrap(),
            2
        );
        assert!(dispatcher.claim_next().await.is_err());
        drop(dispatcher);
        if fail_projection {
            sqlx::query("DROP TRIGGER fail_continue_projection")
                .execute(&fixture.db.pool)
                .await
                .unwrap();
        }
        let restarted = fixture.dispatcher().await;
        assert!(restarted.claim_next().await.is_err());
        if fail_projection {
            assert!(matches!(
                restarted.reconcile_blocked_continue().await.unwrap(),
                OperationDispatchResult::Confirmed { owner: None, .. }
            ));
        }
        let (status, reason): (String, Option<String>) =
            sqlx::query_as("SELECT status, blocked_reason FROM native_run_status")
                .fetch_one(&fixture.db.pool)
                .await
                .unwrap();
        assert_eq!(status, "running");
        assert!(reason.is_some());
        let (state, evidence): (String, Vec<u8>) = sqlx::query_as(
            "SELECT state, evidence FROM native_operation_intents WHERE kind='continue'",
        )
        .fetch_one(&fixture.db.pool)
        .await
        .unwrap();
        assert_eq!(state, "proven");
        let evidence: Value = serde_json::from_slice(&evidence).unwrap();
        assert_eq!(
            evidence["result"]["continuation"]["successor"],
            "not_applied"
        );
        assert_eq!(evidence["result"]["continuation"]["go_effects"], false);
        assert_eq!(
            evidence["result"]["continuation"]["blocked_reason"].as_str(),
            reason.as_deref()
        );
        assert!(restarted.dispatch_next().await.is_err());
        assert_eq!(fixture.sdk.post_count(), 1);
        fixture.app.close().await;
    }
}

#[tokio::test]
async fn historical_continue_receipt_reconciles_after_real_successor_progress() {
    use native_step_state::{
        queue::{QueueClient, QueueOutcome, ScanMode, ValidatedSource},
        schedule::{BlockingPolicy, PreparedScheduleV1, ScheduleError, UnknownReason},
    };
    struct SqlFence(sqlx::SqlitePool);
    impl BlockingPolicy for SqlFence {
        async fn is_blocked(&mut self, _: &str, _: &str) -> Result<bool, ScheduleError> {
            inngest_service::schedule_store::has_recovery_fence(&self.0)
                .await
                .map_err(|_| ScheduleError::Blocked)
        }
        async fn block(
            &mut self,
            run: &str,
            queue: &str,
            _: UnknownReason,
        ) -> Result<(), ScheduleError> {
            inngest_service::schedule_store::block_resources(
                &self.0,
                run,
                queue,
                "test_native_progress_incident",
            )
            .await
            .map_err(|_| ScheduleError::Blocked)
        }
    }
    let fixture = Fixture::start("normal").await;
    let proxy = Proxy::start(fixture.store.config.address, "c_lost_ack");
    let dispatcher = fixture.db.dispatcher(&proxy.config(&fixture.store)).await;
    let owner = fixture.claim(&dispatcher).await;
    let proposal = dispatcher
        .execute_owned_sdk(&owner, &fixture.config())
        .await
        .unwrap();
    assert!(matches!(
        dispatcher.continue_owned_sdk(proposal).await.unwrap(),
        OperationDispatchResult::Unresolved
    ));
    let original = inngest_service::operation_store::pending_operations(&fixture.db.pool)
        .await
        .unwrap()
        .remove(0);
    drop(dispatcher);
    drop(proxy);
    let (bytes, digest): (String, String) = sqlx::query_as(
        "SELECT prepared_payload, prepared_sha256 FROM native_outbox WHERE outcome='applied'",
    )
    .fetch_one(&fixture.db.pool)
    .await
    .unwrap();
    let witness = PreparedScheduleV1::from_bytes(bytes.as_bytes(), &digest).unwrap();
    let source =
        ValidatedSource::new(original.operation().envelope().source.clone(), &witness).unwrap();
    let mut client = QueueClient::connect(&fixture.store.config).await.unwrap();
    let candidate = client
        .scan(ScanMode::Ready)
        .await
        .unwrap()
        .into_iter()
        .next()
        .unwrap();
    let claim = client.prepare_claim(&source, candidate).await.unwrap();
    assert!(matches!(
        client
            .apply(&claim, &mut SqlFence(fixture.db.pool.clone()))
            .await,
        QueueOutcome::Applied(_)
    ));
    let restarted = fixture.dispatcher().await;
    assert!(matches!(
        restarted.recover_operation().await.unwrap(),
        OperationDispatchResult::Confirmed { owner: None, .. }
    ));
    let state: String =
        sqlx::query_scalar("SELECT state FROM native_operation_intents WHERE operation_id=?")
            .bind(&original.operation().envelope().operation_id)
            .fetch_one(&fixture.db.pool)
            .await
            .unwrap();
    assert_eq!(state, "proven");
    assert_eq!(fixture.sdk.post_count(), 1);
    fixture.app.close().await;
}

#[tokio::test]
async fn lost_continue_reply_reconciles_without_repeating_sdk() {
    let fixture = Fixture::start("normal").await;
    let proxy = Proxy::start(fixture.store.config.address, "c_lost_ack");
    let dispatcher = fixture.db.dispatcher(&proxy.config(&fixture.store)).await;
    let owner = fixture.claim(&dispatcher).await;
    let proposal = dispatcher
        .execute_owned_sdk(&owner, &fixture.config())
        .await
        .unwrap();
    assert!(matches!(
        dispatcher.continue_owned_sdk(proposal).await.unwrap(),
        OperationDispatchResult::Unresolved
    ));
    let pending = inngest_service::operation_store::pending_operations(&fixture.db.pool)
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(
        pending[0].operation().envelope().kind,
        inngest_service::operation_store::OperationKind::Continue
    );
    assert_eq!(pending[0].revision(), 0);
    let captured = proxy.captured.lock().unwrap().clone().unwrap();
    assert_eq!(captured[0], b"EVAL");
    assert_eq!(captured[34], pending[0].operation().as_bytes());
    assert_eq!(captured[35], pending[0].operation().sha256().as_bytes());
    let receipt: Vec<u8> = redis::cmd("HGET")
        .arg(format!(
            "{{estate:{0}}}:native:run:{0}",
            fixture.source.identity.run_id
        ))
        .arg(format!(
            "op:{}",
            pending[0].operation().envelope().operation_id
        ))
        .query_async(&mut fixture.store.connection().await)
        .await
        .unwrap();
    let receipt: Value = serde_json::from_slice(&receipt).unwrap();
    assert_eq!(
        receipt["id"],
        pending[0].operation().envelope().operation_id
    );
    assert_eq!(receipt["digest"], pending[0].operation().sha256());
    assert_eq!(receipt["kind"], "continue");
    assert!(
        dispatcher
            .execute_owned_sdk(&owner, &fixture.config())
            .await
            .is_err()
    );
    drop(dispatcher);
    drop(proxy);
    let restarted = fixture.dispatcher().await;
    assert!(matches!(
        restarted.recover_operation().await.unwrap(),
        OperationDispatchResult::Confirmed { owner: None, .. }
    ));
    assert!(
        inngest_service::operation_store::pending_operations(&fixture.db.pool)
            .await
            .unwrap()
            .is_empty()
    );
    let successor = fixture.claim(&restarted).await;
    let proposal = restarted
        .execute_owned_sdk(&successor, &fixture.config())
        .await
        .unwrap();
    assert!(matches!(
        proposal.response().disposition,
        SdkDisposition::RunComplete(_)
    ));
    assert_eq!(fixture.sdk.post_count(), 2);
    let journal =
        std::fs::read_to_string(fixture.sdk.dir.path().join("sdk/journal.jsonl")).unwrap();
    assert_eq!(
        journal
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|entry| entry["kind"] == "step-call")
            .count(),
        1
    );
    drop(proposal);
    fixture.app.close().await;
}

#[tokio::test]
async fn another_coordinator_cannot_consume_a_real_sdk_proposal() {
    let fixture = Fixture::start("normal").await;
    let origin = fixture.dispatcher().await;
    let other = fixture.dispatcher().await;
    let owner = fixture.claim(&origin).await;
    let proposal = origin
        .execute_owned_sdk(&owner, &fixture.config())
        .await
        .unwrap();
    assert!(other.continue_owned_sdk(proposal).await.is_err());
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_operation_intents WHERE kind='continue'")
            .fetch_one(&fixture.db.pool)
            .await
            .unwrap();
    assert_eq!(count, 0);
    assert!(
        origin
            .execute_owned_sdk(&owner, &fixture.config())
            .await
            .is_err()
    );
    assert_eq!(fixture.sdk.post_count(), 1);
    fixture.app.close().await;
}

#[tokio::test]
async fn real_sdk_continuation_replays_after_coordinator_restart() {
    let mut fixture = Fixture::start("normal").await;
    let dispatcher = fixture.dispatcher().await;
    let owner = fixture.claim(&dispatcher).await;
    let proposal = dispatcher
        .execute_owned_sdk(&owner, &fixture.config())
        .await
        .unwrap();
    assert!(matches!(
        proposal.response().disposition,
        SdkDisposition::StepRun(_)
    ));
    assert!(matches!(
        dispatcher
            .clone()
            .continue_owned_sdk(proposal)
            .await
            .unwrap(),
        OperationDispatchResult::Confirmed { owner: None, .. }
    ));
    let claim = dispatcher.claim_next().await;
    assert!(
        matches!(
            claim,
            Ok(OperationDispatchResult::Confirmed { owner: Some(_), .. })
        ),
        "successor claim requires reconciled reservation"
    );
    let successor = confirmed_owner(claim.unwrap());
    drop(dispatcher);
    let port = url::Url::parse(&fixture.source.function.step_uri)
        .unwrap()
        .port()
        .unwrap();
    fixture.sdk.restart(port).await;
    let restarted = fixture.dispatcher().await;
    assert_ne!(successor.state().cur, owner.state().cur);
    let proposal = restarted
        .execute_owned_sdk(&successor, &fixture.config())
        .await
        .unwrap();
    assert!(matches!(
        proposal.response().disposition,
        SdkDisposition::RunComplete(_)
    ));
    assert_eq!(fixture.sdk.post_count(), 2);
    let journal =
        std::fs::read_to_string(fixture.sdk.dir.path().join("sdk/journal.jsonl")).unwrap();
    assert_eq!(
        journal
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|entry| entry["kind"] == "step-call")
            .count(),
        1
    );
    drop(proposal);
    fixture.app.close().await;
}

#[tokio::test]
async fn actual_registration_intake_current_owner_sdk_step_run_is_only_a_proposal() {
    let fixture = Fixture::start("normal").await;
    let dispatcher = fixture.dispatcher().await;
    let owner = fixture.claim(&dispatcher).await;
    let before: String = sqlx::query_scalar("SELECT status FROM native_run_status")
        .fetch_one(&fixture.db.pool)
        .await
        .unwrap();
    assert_eq!(before, "queued");
    let proposal = dispatcher
        .execute_owned_sdk(&owner, &fixture.config())
        .await
        .unwrap();
    let SdkDisposition::StepRun(op) = &proposal.response().disposition else {
        panic!("expected actual StepRun")
    };
    assert_eq!(proposal.response().source.status, 206);
    assert_eq!(proposal.response().source.request_version, 2);
    assert_eq!(
        proposal.response().source.sdk_version.as_deref(),
        Some("inngest-js:v4.3.0")
    );
    assert_eq!(
        serde_json::from_str::<Value>(op.data.as_ref().unwrap().get()).unwrap(),
        json!({"answer":42,"source":"real-sdk-step"})
    );
    assert_eq!(proposal.max_attempts(), fixture.source.function.retries + 1);
    assert_eq!(proposal.attempt(), 0);
    let captured = fixture.sdk.received();
    let ctx = &captured["body"]["ctx"];
    assert_eq!(ctx["fn_id"], fixture.source.identity.function_id);
    assert_eq!(ctx["run_id"], fixture.source.identity.run_id);
    assert_eq!(ctx["step_id"], fixture.source.function.step_id);
    assert_eq!(ctx["job_id"], owner.state().cur);
    assert_eq!(ctx["generation_id"], 1);
    assert_eq!(ctx["attempt"], 0);
    assert_eq!(ctx["max_attempts"], 1);
    assert_eq!(
        captured["body"]["event"]["data"]["actualOwnedSource"].as_f64(),
        Some(42.0)
    );
    assert_eq!(captured["body"]["version"], -1);
    assert_eq!(captured["body"]["use_api"], false);
    assert_eq!(ctx["use_api"], false);
    // Independent Go QueueRef bytes: hand-decode standard base64 and compare
    // literal job::, with explicitly absent shard; no production encoder used.
    use base64::Engine;
    assert_eq!(
        base64::engine::general_purpose::STANDARD
            .decode(ctx["qi_id"].as_str().unwrap())
            .unwrap(),
        format!("{}::", owner.state().cur).as_bytes()
    );
    assert_eq!(
        base64::engine::general_purpose::STANDARD.encode(b"abc::"),
        "YWJjOjo="
    );
    let rid = ulid(proposal.request_id());
    let expected_entropy = Sha256::digest(format!("{}:1", owner.state().cur).as_bytes());
    assert_eq!(&rid[6..], &expected_entropy[..10]);
    assert_eq!(captured["headers"]["x-request-id"], proposal.request_id());
    assert_eq!(captured["headers"]["x-inngest-job-id"], owner.state().cur);
    assert_eq!(fixture.sdk.post_count(), 1);
    let status: String = sqlx::query_scalar("SELECT status FROM native_run_status")
        .fetch_one(&fixture.db.pool)
        .await
        .unwrap();
    assert_eq!(status, "running");
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_operation_intents WHERE state='proven'")
            .fetch_one(&fixture.db.pool)
            .await
            .unwrap();
    assert_eq!(count, 2);
    fixture.no_finish().await;
    fixture.app.close().await;
}

#[tokio::test]
async fn stale_owner_missing_sql_association_lifecycle_and_actual_state_mismatch_never_post() {
    for case in [
        "stale",
        "missing-association",
        "blocked",
        "finish",
        "finalization",
        "native-finalizing-corruption",
        "event-bytes",
        "metadata-ctx",
    ] {
        let fixture = Fixture::start("normal").await;
        let dispatcher = fixture.dispatcher().await;
        let owner = fixture.claim(&dispatcher).await;
        let owner = confirmed_owner(dispatcher.mark_started(&owner).await.unwrap());
        let run = &fixture.source.identity.run_id;
        let mut connection = fixture.store.connection().await;
        match case {
            "stale" => {
                let new = confirmed_owner(dispatcher.renew(&owner).await.unwrap());
                assert_ne!(new.state().tok, owner.state().tok);
            }
            "missing-association" => {
                sqlx::query("DELETE FROM function_runs")
                    .execute(&fixture.db.pool)
                    .await
                    .unwrap();
            }
            "blocked" => {
                sqlx::query("UPDATE native_run_status SET blocked_reason='test durable block'")
                    .execute(&fixture.db.pool)
                    .await
                    .unwrap();
            }
            "finish" => {
                sqlx::query("INSERT INTO function_finishes(run_id,status,output) SELECT run_id,'completed','null' FROM native_run_status").execute(&fixture.db.pool).await.unwrap();
            }
            "finalization" => {
                sqlx::query("INSERT INTO native_finalizations(run_id,payload) SELECT run_id,'{}' FROM native_run_status").execute(&fixture.db.pool).await.unwrap();
            }
            "native-finalizing-corruption" => {
                redis::cmd("HSET")
                    .arg(format!("{{estate:{run}}}:native:run:{run}"))
                    .arg("phase")
                    .arg("finalizing")
                    .query_async::<()>(&mut connection)
                    .await
                    .unwrap();
            }
            "event-bytes" => {
                redis::cmd("SET")
                    .arg(format!(
                        "{{estate:{run}}}:bulk-events:{}:{run}",
                        fixture.source.identity.function_id
                    ))
                    .arg("[{\"name\":\"foreign\"}]")
                    .query_async::<()>(&mut connection)
                    .await
                    .unwrap();
            }
            "metadata-ctx" => {
                redis::cmd("HSET")
                    .arg(format!("{{estate:{run}}}:metadata:{run}"))
                    .arg("ctx")
                    .arg("{}")
                    .query_async::<()>(&mut connection)
                    .await
                    .unwrap();
            }
            _ => unreachable!(),
        }
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM native_operation_intents")
            .fetch_one(&fixture.db.pool)
            .await
            .unwrap();
        assert!(
            dispatcher
                .execute_owned_sdk(&owner, &fixture.config())
                .await
                .is_err(),
            "{case}"
        );
        assert_eq!(fixture.sdk.post_count(), 0, "{case}");
        let after: i64 = sqlx::query_scalar("SELECT count(*) FROM native_operation_intents")
            .fetch_one(&fixture.db.pool)
            .await
            .unwrap();
        assert_eq!(after, count, "{case}: no new owner writes");
        fixture.app.close().await;
    }
}

#[tokio::test]
async fn real_non_sdk_success_and_transport_body_cap_never_become_completion() {
    for mode in ["non-sdk", "huge-response"] {
        let fixture = Fixture::start(mode).await;
        let dispatcher = fixture.dispatcher().await;
        let owner = fixture.claim(&dispatcher).await;
        let failure = dispatcher
            .execute_owned_sdk(&owner, &fixture.config())
            .await
            .unwrap_err();
        if mode == "non-sdk" {
            let OwnedSdkError::Request(failure) = failure else {
                panic!("expected decoded non-SDK rejection")
            };
            assert_eq!(
                failure.error,
                sdk_transport::sdk_response::SdkResponseError::NotSdk
            );
            assert_eq!(failure.source.status, 200);
        } else {
            assert!(matches!(
                failure,
                OwnedSdkError::Transport(sdk_transport::sdk_http::SdkHttpError::ResponseTooLarge)
            ));
        }
        fixture.no_finish().await;
        fixture.app.close().await;
    }
}

#[tokio::test]
async fn actual_sdk_response_held_through_eight_second_renewal_returns_latest_confirmed_tuple() {
    let mut fixture = Fixture::start("hold").await;
    let dispatcher = fixture.dispatcher().await;
    let original = fixture.claim(&dispatcher).await;
    let sending = dispatcher.clone();
    let owner = original.clone();
    let config = fixture.config();
    let call = tokio::spawn(async move { sending.execute_owned_sdk(&owner, &config).await });
    fixture
        .sdk
        .wait("response-ready", Duration::from_secs(5))
        .await;
    let end = tokio::time::Instant::now() + Duration::from_secs(12);
    loop {
        let count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_operation_intents WHERE kind='renew' AND state='proven'",
        )
        .fetch_one(&fixture.db.pool)
        .await
        .unwrap();
        if count == 1 {
            break;
        }
        assert!(!call.is_finished());
        assert!(tokio::time::Instant::now() < end);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    fixture.sdk.release();
    let result = call.await.unwrap().unwrap();
    assert!(matches!(
        result.response().disposition,
        SdkDisposition::StepRun(_)
    ));
    assert_ne!(result.owner().state().tok, original.state().tok);
    let run = &fixture.source.identity.run_id;
    let token: String = redis::cmd("HGET")
        .arg(format!("{{estate:{run}}}:native:run:{run}"))
        .arg("tok")
        .query_async(&mut fixture.store.connection().await)
        .await
        .unwrap();
    assert_eq!(result.owner().state().tok, token);
    assert_eq!(fixture.sdk.post_count(), 1);
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM native_operation_intents")
        .fetch_one(&fixture.db.pool)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let later: i64 = sqlx::query_scalar("SELECT count(*) FROM native_operation_intents")
        .fetch_one(&fixture.db.pool)
        .await
        .unwrap();
    assert_eq!(rows, later);
    fixture.no_finish().await;
    fixture.app.close().await;
}

#[tokio::test]
async fn response_arriving_during_renewal_waits_for_that_journal_and_never_returns_old_tuple() {
    let mut fixture = Fixture::start("hold").await;
    let proxy = Proxy::start(fixture.store.config.address, "b_pause_renew");
    let dispatcher = fixture.db.dispatcher(&proxy.config(&fixture.store)).await;
    let original = fixture.claim(&dispatcher).await;
    let sending = dispatcher.clone();
    let owner = original.clone();
    let config = fixture.config();
    let call = tokio::spawn(async move { sending.execute_owned_sdk(&owner, &config).await });
    fixture
        .sdk
        .wait("response-ready", Duration::from_secs(5))
        .await;
    proxy.wait_reached().await;
    fixture.sdk.release();
    fixture
        .sdk
        .wait("socket-closed", Duration::from_secs(2))
        .await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !call.is_finished(),
        "response cannot bypass an in-flight renewal"
    );
    proxy.release.store(true, Ordering::SeqCst);
    let result = call.await.unwrap().unwrap();
    assert_ne!(result.owner().state().tok, original.state().tok);
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM native_operation_intents WHERE kind='renew' AND state='proven'",
    )
    .fetch_one(&fixture.db.pool)
    .await
    .unwrap();
    assert_eq!(count, 1);
    fixture.no_finish().await;
    fixture.app.close().await;
}

#[tokio::test]
async fn unconfirmed_real_renewal_cancels_socket_and_discards_even_valid_sdk_response() {
    let mut fixture = Fixture::start("hold").await;
    let proxy = Proxy::start(fixture.store.config.address, "b_renew_lost_ack");
    let dispatcher = fixture.db.dispatcher(&proxy.config(&fixture.store)).await;
    let owner = fixture.claim(&dispatcher).await;
    let sending = dispatcher.clone();
    let config = fixture.config();
    let call = tokio::spawn(async move { sending.execute_owned_sdk(&owner, &config).await });
    fixture
        .sdk
        .wait("response-ready", Duration::from_secs(5))
        .await;
    proxy.wait_reached().await;
    assert!(call.await.unwrap().is_err());
    fixture
        .sdk
        .wait("socket-closed", Duration::from_secs(2))
        .await;
    assert!(
        dispatcher.admit_execution().await.is_err(),
        "unknown renewal closes process admission"
    );
    let pending = inngest_service::operation_store::pending_operations(&fixture.db.pool)
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(
        pending[0].operation().envelope().kind,
        inngest_service::operation_store::OperationKind::Renew
    );
    fixture.no_finish().await;
    fixture.app.close().await;
}

#[tokio::test]
async fn caller_drop_closes_gate_and_no_detached_renewal_survives() {
    let mut fixture = Fixture::start("no-response").await;
    let dispatcher = fixture.dispatcher().await;
    let owner = fixture.claim(&dispatcher).await;
    let sending = dispatcher.clone();
    let config = fixture.config();
    let call = tokio::spawn(async move { sending.execute_owned_sdk(&owner, &config).await });
    fixture
        .sdk
        .wait("received.json", Duration::from_secs(5))
        .await;
    call.abort();
    assert!(call.await.unwrap_err().is_cancelled());
    fixture
        .sdk
        .wait("socket-closed", Duration::from_secs(2))
        .await;
    assert!(dispatcher.admit_execution().await.is_err());
    tokio::time::sleep(Duration::from_millis(8250)).await;
    let renewals: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_operation_intents WHERE kind='renew'")
            .fetch_one(&fixture.db.pool)
            .await
            .unwrap();
    assert_eq!(renewals, 0);
    fixture.no_finish().await;
    fixture.app.close().await;
}

#[tokio::test]
async fn mark_and_renew_lost_ack_require_explicit_restart_reconciliation_before_http() {
    for mode in ["b_started_lost_ack", "b_renew_lost_ack"] {
        let fixture = Fixture::start("normal").await;
        let proxy = Proxy::start(fixture.store.config.address, mode);
        let dispatcher = fixture.db.dispatcher(&proxy.config(&fixture.store)).await;
        let owner = fixture.claim(&dispatcher).await;
        let result = if mode == "b_started_lost_ack" {
            dispatcher.mark_started(&owner).await.unwrap()
        } else {
            let owner = confirmed_owner(dispatcher.mark_started(&owner).await.unwrap());
            dispatcher.renew(&owner).await.unwrap()
        };
        assert!(matches!(result, OperationDispatchResult::Unresolved));
        assert_eq!(fixture.sdk.post_count(), 0);
        drop(dispatcher);
        drop(proxy);
        let restarted = fixture.dispatcher().await;
        let recovered = confirmed_owner(restarted.recover_operation().await.unwrap());
        let pending = inngest_service::operation_store::pending_operations(&fixture.db.pool)
            .await
            .unwrap();
        assert!(pending.is_empty());
        let proposal = restarted
            .execute_owned_sdk(&recovered, &fixture.config())
            .await
            .unwrap();
        assert!(matches!(
            proposal.response().disposition,
            SdkDisposition::StepRun(_)
        ));
        assert_eq!(fixture.sdk.post_count(), 1);
        fixture.no_finish().await;
        fixture.app.close().await;
    }
}

#[tokio::test]
async fn sql_read_failure_during_real_sdk_io_cancels_without_result_authority() {
    let mut fixture = Fixture::start("hold").await;
    let dispatcher = fixture.dispatcher().await;
    let owner = fixture.claim(&dispatcher).await;
    let sending = dispatcher.clone();
    let config = fixture.config();
    let call = tokio::spawn(async move { sending.execute_owned_sdk(&owner, &config).await });
    fixture
        .sdk
        .wait("response-ready", Duration::from_secs(5))
        .await;
    // This is the actual SQL pool used by the coordinator, not a mocked policy.
    fixture.db.pool.close().await;
    assert!(call.await.unwrap().is_err());
    fixture
        .sdk
        .wait("socket-closed", Duration::from_secs(2))
        .await;
    assert!(dispatcher.admit_execution().await.is_err());
    fixture.db.pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(sqlx::sqlite::SqliteConnectOptions::new().filename(&fixture.db.path))
        .await
        .unwrap();
    let renewals: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_operation_intents WHERE kind='renew'")
            .fetch_one(&fixture.db.pool)
            .await
            .unwrap();
    assert_eq!(renewals, 0, "failed scan must precede renewal effects");
    fixture.no_finish().await;
    fixture.app.close().await;
}

#[tokio::test]
async fn no_response_transport_is_capped_at_twenty_seconds_despite_confirmed_renewals() {
    let mut fixture = Fixture::start("no-response").await;
    let dispatcher = fixture.dispatcher().await;
    let owner = fixture.claim(&dispatcher).await;
    let started = tokio::time::Instant::now();
    let result = dispatcher
        .execute_owned_sdk(&owner, &fixture.config())
        .await;
    let elapsed = started.elapsed();
    assert!(result.is_err());
    assert!(elapsed >= Duration::from_secs(19) && elapsed < Duration::from_secs(23));
    fixture
        .sdk
        .wait("socket-closed", Duration::from_secs(2))
        .await;
    let renewals: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM native_operation_intents WHERE kind='renew' AND state='proven'",
    )
    .fetch_one(&fixture.db.pool)
    .await
    .unwrap();
    assert_eq!(renewals, 2);
    // This peer deliberately executes no SDK user code. Real SDK execution is
    // separately proven by the actual SDK response tests above.
    assert_eq!(fixture.sdk.post_count(), 0);
    fixture.no_finish().await;
    fixture.app.close().await;
}

#[tokio::test]
async fn natural_owner_cutoff_clips_http_before_five_second_margin_without_renewal() {
    let mut fixture = Fixture::start("no-response").await;
    let dispatcher = fixture.dispatcher().await;
    let owner = fixture.claim(&dispatcher).await;
    let owner = confirmed_owner(dispatcher.mark_started(&owner).await.unwrap());
    // Let the real server lease age; never edit an expiry/receipt or redraw a
    // deadline to manufacture authority. Launch within the last admitted unit.
    wait_expiry(&fixture.store, owner.state().exp - 6500).await;
    let result = dispatcher
        .execute_owned_sdk(&owner, &fixture.config())
        .await;
    assert!(result.is_err());
    fixture
        .sdk
        .wait("received.json", Duration::from_secs(2))
        .await;
    fixture
        .sdk
        .wait("socket-closed", Duration::from_secs(2))
        .await;
    let mut clock = native_step_state::schedule::ScheduleClient::connect(&fixture.store.config)
        .await
        .unwrap();
    let now = clock.server_time_ms().await.unwrap();
    assert!(
        now <= owner.state().exp - 4500,
        "socket must close around the conservative five-second cutoff"
    );
    let renewals: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_operation_intents WHERE kind='renew'")
            .fetch_one(&fixture.db.pool)
            .await
            .unwrap();
    assert_eq!(renewals, 0);
    fixture.no_finish().await;
    fixture.app.close().await;
}

// Distinct cancellation boundary: no HTTP unit acquired State or armed work.
// Cancelling only the mutex waiter must preserve the unrelated live owner.
#[tokio::test]
async fn cancelling_only_http_mutex_waiter_creates_no_authority_or_false_unknown() {
    let fixture = Fixture::start("normal").await;
    let proxy = Proxy::start(fixture.store.config.address, "b_pause_renew");
    let dispatcher = fixture.db.dispatcher(&proxy.config(&fixture.store)).await;
    let owner = fixture.claim(&dispatcher).await;
    let owner = confirmed_owner(dispatcher.mark_started(&owner).await.unwrap());
    let renewing = dispatcher.clone();
    let prior = owner.clone();
    let renewal = tokio::spawn(async move { renewing.renew(&prior).await });
    proxy.wait_reached().await;
    let waiting = dispatcher.clone();
    let config = fixture.config();
    let call = tokio::spawn(async move { waiting.execute_owned_sdk(&owner, &config).await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!call.is_finished());
    assert_eq!(fixture.sdk.post_count(), 0);
    call.abort();
    assert!(call.await.unwrap_err().is_cancelled());
    proxy.release.store(true, Ordering::SeqCst);
    let current = confirmed_owner(renewal.await.unwrap().unwrap());
    let result = dispatcher
        .execute_owned_sdk(&current, &fixture.config())
        .await
        .unwrap();
    assert!(matches!(
        result.response().disposition,
        SdkDisposition::StepRun(_)
    ));
    assert_eq!(fixture.sdk.post_count(), 1);
    fixture.no_finish().await;
    fixture.app.close().await;
}

// Primary actual HTTP/renewal Drop boundary. The paused real EVAL can still
// commit externally after cancellation; only restart inspection may reconcile.
#[tokio::test]
async fn dropping_http_during_armed_renewal_closes_gate_before_waiter_and_retains_late_effect() {
    let mut fixture = Fixture::start("hold").await;
    let proxy = Proxy::start(fixture.store.config.address, "b_pause_renew");
    let dispatcher = fixture.db.dispatcher(&proxy.config(&fixture.store)).await;
    let owner = fixture.claim(&dispatcher).await;
    let sending = dispatcher.clone();
    let config = fixture.config();
    let call = tokio::spawn(async move { sending.execute_owned_sdk(&owner, &config).await });
    fixture
        .sdk
        .wait("response-ready", Duration::from_secs(5))
        .await;
    proxy.wait_reached().await;
    let pending = inngest_service::operation_store::pending_operations(&fixture.db.pool)
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    let operation_id = pending[0].operation().envelope().operation_id.clone();
    let observing = dispatcher.clone();
    let waiter = tokio::spawn(async move { observing.admit_execution().await });
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(!waiter.is_finished());
    call.abort();
    assert!(call.await.unwrap_err().is_cancelled());
    assert!(
        waiter.await.unwrap().is_err(),
        "cancelled HTTP unit must close before another handle admits"
    );
    fixture
        .sdk
        .wait("socket-closed", Duration::from_secs(2))
        .await;
    proxy.release.store(true, Ordering::SeqCst);
    let run = &fixture.source.identity.run_id;
    let end = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let receipt: Option<String> = redis::cmd("HGET")
            .arg(format!("{{estate:{run}}}:native:run:{run}"))
            .arg(format!("op:{operation_id}"))
            .query_async(&mut fixture.store.connection().await)
            .await
            .unwrap();
        if receipt.is_some() {
            break;
        }
        assert!(tokio::time::Instant::now() < end);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let pending = inngest_service::operation_store::pending_operations(&fixture.db.pool)
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert!(dispatcher.admit_execution().await.is_err());
    drop(dispatcher);
    drop(proxy);
    let restarted = fixture.dispatcher().await;
    let recovered = confirmed_owner(restarted.recover_operation().await.unwrap());
    assert_eq!(recovered.run_id(), run);
    fixture.no_finish().await;
    fixture.app.close().await;
}

// Public entry-point concurrency, beyond consuming one permit: only one
// invocation/proposal may reserve a run, even after its owner token rotates.
#[tokio::test]
async fn same_run_reservation_excludes_held_http_and_proposal_even_with_renewed_tuple() {
    let mut fixture = Fixture::start("hold").await;
    let dispatcher = fixture.dispatcher().await;
    let owner = fixture.claim(&dispatcher).await;
    let sending = dispatcher.clone();
    let first_owner = owner.clone();
    let config = fixture.config();
    let first = tokio::spawn(async move { sending.execute_owned_sdk(&first_owner, &config).await });
    fixture
        .sdk
        .wait("response-ready", Duration::from_secs(5))
        .await;
    let duplicate_dispatcher = dispatcher.clone();
    let duplicate_owner = owner.clone();
    let config = fixture.config();
    let duplicate = tokio::spawn(async move {
        duplicate_dispatcher
            .execute_owned_sdk(&duplicate_owner, &config)
            .await
    });
    let end = tokio::time::Instant::now() + Duration::from_secs(3);
    while !duplicate.is_finished() && fixture.sdk.post_count() < 2 {
        assert!(tokio::time::Instant::now() < end);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let steps = std::fs::read_to_string(fixture.sdk.dir.path().join("sdk/journal.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter(|v| v["kind"] == "step-call")
        .count();
    println!(
        "held_same_run_sdk_posts={} actual_user_steps={steps}",
        fixture.sdk.post_count()
    );
    assert_eq!(
        fixture.sdk.post_count(),
        1,
        "same-run duplicate emitted another actual SDK POST"
    );
    assert_eq!(steps, 1);
    assert!(matches!(
        duplicate.await.unwrap(),
        Err(OwnedSdkError::Refused)
    ));
    assert!(
        !first.is_finished(),
        "duplicate refusal must preserve current HTTP"
    );
    assert!(
        dispatcher.admit_execution().await.unwrap().is_some(),
        "expected refusal must not close the gate"
    );
    fixture.sdk.release();
    let proposal = first.await.unwrap().unwrap();
    assert!(matches!(
        proposal.response().disposition,
        SdkDisposition::StepRun(_)
    ));
    assert!(matches!(
        dispatcher
            .execute_owned_sdk(proposal.owner(), &fixture.config())
            .await,
        Err(OwnedSdkError::Refused)
    ));
    // Real native renewal rotates tuple but the reservation belongs to the RUN.
    let renewed = confirmed_owner(dispatcher.renew(proposal.owner()).await.unwrap());
    assert_ne!(renewed.state().tok, proposal.owner().state().tok);
    assert!(matches!(
        dispatcher
            .execute_owned_sdk(&renewed, &fixture.config())
            .await,
        Err(OwnedSdkError::Refused)
    ));
    assert_eq!(fixture.sdk.post_count(), 1);
    assert!(dispatcher.admit_execution().await.unwrap().is_some());
    drop(proposal);
    assert!(
        dispatcher.admit_execution().await.is_err(),
        "abandonment closes before releasing reservation"
    );
    fixture.no_finish().await;
    fixture.app.close().await;
}

// Linux GNU qualification of the linked SQLite worker's post-COMMIT boundary.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
#[path = "support/commit_ack_recovery.rs"]
mod commit_ack_recovery;

mod internal_sources;

#[path = "terminal_completion/mod.rs"]
mod terminal_completion;

#[tokio::test]
async fn native_error_continue_cannot_arm_or_recover_from_raw_pending_row() {
    use inngest_service::operation_store::{
        self, AdmissionInput, ScheduleAdmission, SourceAuthority, StoreError,
    };
    use native_step_state::{
        error_continuation::ErrorCheckpoint,
        operation_inspect::{OperationInspection, OperationInspector},
        queue::{PreparedQueueOperation, QueueClient, QueueOutcome},
    };
    let fixture = Fixture::start("normal").await;
    let dispatcher = fixture.dispatcher().await;
    let owner = fixture.claim(&dispatcher).await;
    let proposal = dispatcher
        .execute_owned_sdk(&owner, &fixture.config())
        .await
        .unwrap();
    let SdkDisposition::StepRun(opcode) = &proposal.response().disposition else {
        panic!("expected StepRun")
    };
    let (raw, digest): (Vec<u8>, String) = sqlx::query_as("SELECT operation_payload, operation_sha256 FROM native_operation_intents WHERE kind='mark_started' AND state='proven'").fetch_one(&fixture.db.pool).await.unwrap();
    let marked = PreparedQueueOperation::from_bytes(&raw, &digest).unwrap();
    let mut inspector = OperationInspector::connect(&fixture.store.config)
        .await
        .unwrap();
    let OperationInspection::Proven(proof) =
        inspector.inspect_operation(marked.stored()).await.unwrap()
    else {
        panic!("actual mark receipt missing")
    };
    let lease = marked
        .owner(&QueueOutcome::Already(proof.result().clone()))
        .unwrap();
    let mut client = QueueClient::connect(&fixture.store.config).await.unwrap();
    let prepared = client
        .prepare_error_continue(
            &lease,
            ErrorCheckpoint {
                id: &opcode.id,
                raw_error: Some(br#"{"name":"Error","message":"failure"}"#),
                negotiated_request_version: proposal.response().source.request_version,
                metadata_delta: 0,
            },
        )
        .await
        .unwrap();
    let operation = prepared.stored();
    let admission = AdmissionInput {
        observed_at_ms: client.server_time_ms().await.unwrap(),
        schedule: ScheduleAdmission::Applied,
    };
    assert!(matches!(
        operation_store::arm(&fixture.db.pool, operation, &admission).await,
        Err(StoreError::InvalidProof)
    ));
    // Corrupt the actual native mutation version while retaining an otherwise
    // valid outer envelope; canonical reload must fail closed at public arm.
    for version in [json!(99), json!("unknown"), Value::Null] {
        let mut envelope = operation.envelope().clone();
        let mut mutation: Value = serde_json::from_str(&envelope.semantic.mutation).unwrap();
        mutation["continuation"]["v"] = version;
        envelope.semantic.mutation = mutation.to_string();
        let malformed = operation_store::StoredOperation::new(envelope).unwrap();
        assert!(matches!(
            operation_store::arm(&fixture.db.pool, &malformed, &admission).await,
            Err(StoreError::InvalidProof)
        ));
    }
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_operation_intents WHERE kind='continue'")
            .fetch_one(&fixture.db.pool)
            .await
            .unwrap();
    assert_eq!(count, 0);
    let e = operation.envelope();
    let SourceAuthority::Schedule { outbox_id } = &e.source.authority else {
        panic!("expected scheduled source")
    };
    sqlx::query("INSERT INTO native_operation_intents (operation_id,kind,run_id,source_kind,source_reference,source_outbox_id,schedule_sha256,operation_payload,operation_sha256,send_deadline_ms) VALUES (?,'continue',?,'schedule',?,?,?,?,?,?)")
        .bind(&e.operation_id).bind(e.source.run_id.as_slice()).bind(outbox_id.to_string()).bind(outbox_id).bind(&e.source.schedule_sha256).bind(operation.as_bytes()).bind(operation.sha256()).bind(e.send_deadline_ms).execute(&fixture.db.pool).await.unwrap();
    assert!(matches!(
        operation_store::arm(&fixture.db.pool, operation, &admission).await,
        Err(StoreError::InvalidProof)
    ));
    assert!(matches!(
        operation_store::pending_operations(&fixture.db.pool).await,
        Err(StoreError::InvalidSnapshot)
    ));
    assert!(dispatcher.claim_next().await.is_err());
    let row: (String, i64, Option<Vec<u8>>) = sqlx::query_as(
        "SELECT state, revision, evidence FROM native_operation_intents WHERE operation_id=?",
    )
    .bind(&e.operation_id)
    .fetch_one(&fixture.db.pool)
    .await
    .unwrap();
    assert_eq!(row, ("pending".to_owned(), 0, None));
    fixture.app.close().await;
}

#[tokio::test]
async fn error_successor_is_refused_before_service_claim() {
    use native_step_state::{
        error_continuation::ErrorCheckpoint,
        operation_inspect::{OperationInspection, OperationInspector},
        queue::{PreparedQueueOperation, QueueClient, QueueOutcome, ScanMode},
        schedule::{BlockingPolicy, ScheduleError, UnknownReason},
    };
    struct SqlFence(sqlx::SqlitePool);
    impl BlockingPolicy for SqlFence {
        async fn is_blocked(&mut self, _: &str, _: &str) -> Result<bool, ScheduleError> {
            inngest_service::schedule_store::has_recovery_fence(&self.0)
                .await
                .map_err(|_| ScheduleError::Blocked)
        }
        async fn block(
            &mut self,
            run: &str,
            queue: &str,
            _: UnknownReason,
        ) -> Result<(), ScheduleError> {
            inngest_service::schedule_store::block_resources(
                &self.0,
                run,
                queue,
                "test_native_error_incident",
            )
            .await
            .map_err(|_| ScheduleError::Blocked)
        }
    }
    let fixture = Fixture::start("normal").await;
    let dispatcher = fixture.dispatcher().await;
    let owner = fixture.claim(&dispatcher).await;
    let proposal = dispatcher
        .execute_owned_sdk(&owner, &fixture.config())
        .await
        .unwrap();
    let SdkDisposition::StepRun(opcode) = &proposal.response().disposition else {
        panic!("expected StepRun")
    };
    let (raw, digest): (Vec<u8>, String) = sqlx::query_as("SELECT operation_payload, operation_sha256 FROM native_operation_intents WHERE kind='mark_started' AND state='proven'").fetch_one(&fixture.db.pool).await.unwrap();
    let marked = PreparedQueueOperation::from_bytes(&raw, &digest).unwrap();
    let mut inspector = OperationInspector::connect(&fixture.store.config)
        .await
        .unwrap();
    let OperationInspection::Proven(proof) =
        inspector.inspect_operation(marked.stored()).await.unwrap()
    else {
        panic!("actual mark receipt missing")
    };
    let lease = marked
        .owner(&QueueOutcome::Already(proof.result().clone()))
        .unwrap();
    let mut client = QueueClient::connect(&fixture.store.config).await.unwrap();
    let error = client
        .prepare_error_continue(
            &lease,
            ErrorCheckpoint {
                id: &opcode.id,
                raw_error: Some(br#"{"name":"Error","message":"failure"}"#),
                negotiated_request_version: proposal.response().source.request_version,
                metadata_delta: 0,
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        client
            .apply(&error, &mut SqlFence(fixture.db.pool.clone()))
            .await,
        QueueOutcome::Applied(_)
    ));
    drop(proposal);
    drop(dispatcher);
    let candidate = client.scan(ScanMode::Ready).await.unwrap().remove(0);
    let item = candidate.raw_item().to_owned();
    assert_eq!(
        serde_json::from_str::<Value>(&item).unwrap()["data"]["kind"],
        "edge-error"
    );
    let claims_before: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_operation_intents WHERE kind='claim'")
            .fetch_one(&fixture.db.pool)
            .await
            .unwrap();
    let restarted = fixture.dispatcher().await;
    assert!(restarted.claim_next().await.is_err());
    let claims_after: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_operation_intents WHERE kind='claim'")
            .fetch_one(&fixture.db.pool)
            .await
            .unwrap();
    assert_eq!(claims_after, claims_before);
    let after = client.scan(ScanMode::Ready).await.unwrap().remove(0);
    assert_eq!(after.raw_item(), item);

    // Install the already applied native operation as an adversarial pending
    // journal row. Its real positive receipt must not authorize SQL projection.
    let e = error.stored().envelope();
    let inngest_service::operation_store::SourceAuthority::Schedule { outbox_id } =
        &e.source.authority
    else {
        panic!("expected scheduled source")
    };
    let status_before: (String, Option<String>) =
        sqlx::query_as("SELECT status, blocked_reason FROM native_run_status")
            .fetch_one(&fixture.db.pool)
            .await
            .unwrap();
    sqlx::query("INSERT INTO native_operation_intents (operation_id,kind,run_id,source_kind,source_reference,source_outbox_id,schedule_sha256,operation_payload,operation_sha256,send_deadline_ms) VALUES (?,'continue',?,'schedule',?,?,?,?,?,?)")
        .bind(&e.operation_id).bind(e.source.run_id.as_slice()).bind(outbox_id.to_string()).bind(outbox_id).bind(&e.source.schedule_sha256).bind(error.as_bytes()).bind(error.digest()).bind(e.send_deadline_ms).execute(&fixture.db.pool).await.unwrap();
    let cold = fixture.dispatcher().await;
    assert!(cold.recover_operation().await.is_err());
    let blocked = fixture.dispatcher().await;
    assert!(blocked.reconcile_blocked_continue().await.is_err());
    let status_after: (String, Option<String>) =
        sqlx::query_as("SELECT status, blocked_reason FROM native_run_status")
            .fetch_one(&fixture.db.pool)
            .await
            .unwrap();
    assert_eq!(status_after, status_before);
    let row: (String, i64, Option<Vec<u8>>) = sqlx::query_as(
        "SELECT state, revision, evidence FROM native_operation_intents WHERE operation_id=?",
    )
    .bind(&e.operation_id)
    .fetch_one(&fixture.db.pool)
    .await
    .unwrap();
    assert_eq!(row, ("pending".to_owned(), 0, None));
    fixture.app.close().await;
}

#[tokio::test]
async fn genuine_ordinary_continue_rejects_generic_evidence() {
    use inngest_service::operation_store::{self, AdmissionInput, ScheduleAdmission, StoreError};
    use native_step_state::{
        continuation::OrdinaryStepRun,
        operation_inspect::{OperationInspection, OperationInspector},
        queue::{PreparedQueueOperation, QueueClient, QueueOutcome},
    };
    let fixture = Fixture::start("normal").await;
    let dispatcher = fixture.dispatcher().await;
    let owner = fixture.claim(&dispatcher).await;
    let proposal = dispatcher
        .execute_owned_sdk(&owner, &fixture.config())
        .await
        .unwrap();
    let SdkDisposition::StepRun(opcode) = &proposal.response().disposition else {
        panic!("expected StepRun")
    };
    let (raw, digest): (Vec<u8>, String) = sqlx::query_as("SELECT operation_payload, operation_sha256 FROM native_operation_intents WHERE kind='mark_started' AND state='proven'").fetch_one(&fixture.db.pool).await.unwrap();
    let marked = PreparedQueueOperation::from_bytes(&raw, &digest).unwrap();
    let mut inspector = OperationInspector::connect(&fixture.store.config)
        .await
        .unwrap();
    let OperationInspection::Proven(proof) =
        inspector.inspect_operation(marked.stored()).await.unwrap()
    else {
        panic!("actual mark receipt missing")
    };
    let lease = marked
        .owner(&QueueOutcome::Already(proof.result().clone()))
        .unwrap();
    let mut client = QueueClient::connect(&fixture.store.config).await.unwrap();
    let admission = AdmissionInput {
        observed_at_ms: client.server_time_ms().await.unwrap(),
        schedule: ScheduleAdmission::Applied,
    };
    // A genuine ordinary operation remains armable; generic storage evidence
    // cannot complete it without the service's independently inspected proof.
    let ordinary = client
        .prepare_continue(
            &lease,
            OrdinaryStepRun {
                id: &opcode.id,
                raw_data: opcode.data.as_deref().map(|v| v.get().as_bytes()),
                negotiated_request_version: proposal.response().source.request_version,
                metadata_delta: 0,
            },
        )
        .await
        .unwrap();
    let operation_store::ArmResult::Inserted(permit) =
        operation_store::arm(&fixture.db.pool, ordinary.stored(), &admission)
            .await
            .unwrap()
    else {
        panic!("ordinary operation was not armed")
    };
    let snapshot = permit.snapshot();
    let generic = operation_store::OperationProof(operation_store::NativeEvidenceInput {
        operation_id: ordinary.stored().envelope().operation_id.clone(),
        operation_sha256: ordinary.stored().sha256().to_owned(),
        revision: snapshot.revision(),
        send_deadline_ms: ordinary.stored().envelope().send_deadline_ms,
        observed_at_ms: admission.observed_at_ms,
        evidence: b"generic storage assertion".to_vec(),
    });
    assert!(matches!(
        operation_store::reconcile_proven(&fixture.db.pool, snapshot, &generic).await,
        Err(StoreError::InvalidProof)
    ));
    let unchanged = operation_store::pending_operations(&fixture.db.pool)
        .await
        .unwrap();
    assert_eq!(unchanged[0], *snapshot);
    fixture.app.close().await;
}

#[tokio::test]
async fn journaled_error_predecessor_ownership_never_reconciles() {
    use native_step_state::{
        error_continuation::ErrorCheckpoint,
        operation_inspect::{OperationInspection, OperationInspector},
        queue::{PreparedQueueOperation, QueueClient, QueueOutcome, ScanMode, ValidatedSource},
        schedule::{BlockingPolicy, ScheduleError, UnknownReason},
    };
    struct SqlFence(sqlx::SqlitePool);
    impl BlockingPolicy for SqlFence {
        async fn is_blocked(&mut self, _: &str, _: &str) -> Result<bool, ScheduleError> {
            inngest_service::schedule_store::has_recovery_fence(&self.0)
                .await
                .map_err(|_| ScheduleError::Blocked)
        }
        async fn block(
            &mut self,
            run: &str,
            queue: &str,
            _: UnknownReason,
        ) -> Result<(), ScheduleError> {
            inngest_service::schedule_store::block_resources(
                &self.0,
                run,
                queue,
                "test_native_error_incident",
            )
            .await
            .map_err(|_| ScheduleError::Blocked)
        }
    }
    let fixture = Fixture::start("normal").await;
    let dispatcher = fixture.dispatcher().await;
    let owner = fixture.claim(&dispatcher).await;
    let proposal = dispatcher
        .execute_owned_sdk(&owner, &fixture.config())
        .await
        .unwrap();
    let SdkDisposition::StepRun(opcode) = &proposal.response().disposition else {
        panic!("expected StepRun")
    };
    let (raw, digest): (Vec<u8>, String) = sqlx::query_as("SELECT operation_payload, operation_sha256 FROM native_operation_intents WHERE kind='mark_started' AND state='proven'").fetch_one(&fixture.db.pool).await.unwrap();
    let marked = PreparedQueueOperation::from_bytes(&raw, &digest).unwrap();
    let mut inspector = OperationInspector::connect(&fixture.store.config)
        .await
        .unwrap();
    let OperationInspection::Proven(proof) =
        inspector.inspect_operation(marked.stored()).await.unwrap()
    else {
        panic!("actual mark receipt missing")
    };
    let lease = marked
        .owner(&QueueOutcome::Already(proof.result().clone()))
        .unwrap();
    let mut client = QueueClient::connect(&fixture.store.config).await.unwrap();
    let error = client
        .prepare_error_continue(
            &lease,
            ErrorCheckpoint {
                id: &opcode.id,
                raw_error: Some(br#"{"name":"Error","message":"failure"}"#),
                negotiated_request_version: proposal.response().source.request_version,
                metadata_delta: 0,
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        client
            .apply(&error, &mut SqlFence(fixture.db.pool.clone()))
            .await,
        QueueOutcome::Applied(_)
    ));
    drop(proposal);
    drop(dispatcher);
    use inngest_service::operation_store::{
        self, AdmissionInput, ScheduleAdmission, SourceAuthority, StoreError,
    };
    use native_step_state::schedule::PreparedScheduleV1;
    let (witness, digest): (String, String) = sqlx::query_as(
        "SELECT prepared_payload, prepared_sha256 FROM native_outbox WHERE outcome='applied'",
    )
    .fetch_one(&fixture.db.pool)
    .await
    .unwrap();
    let witness = PreparedScheduleV1::from_bytes(witness.as_bytes(), &digest).unwrap();
    let source = ValidatedSource::new(error.stored().envelope().source.clone(), &witness).unwrap();
    let candidate = client.scan(ScanMode::Ready).await.unwrap().remove(0);
    let claim = client.prepare_claim(&source, candidate).await.unwrap();
    let admission = AdmissionInput {
        observed_at_ms: client.server_time_ms().await.unwrap(),
        schedule: ScheduleAdmission::Applied,
    };
    assert!(matches!(
        operation_store::arm(&fixture.db.pool, claim.stored(), &admission).await,
        Err(StoreError::InvalidProof)
    ));
    let outcome = client
        .apply(&claim, &mut SqlFence(fixture.db.pool.clone()))
        .await;
    assert!(matches!(outcome, QueueOutcome::Applied(_)));
    let owner = claim.owner(&outcome).unwrap();
    let renew = client.prepare_renew(&owner).await.unwrap();
    // MarkStarted only admits the initial start item in the native profile.
    assert!(matches!(
        client.prepare_mark_started(&owner).await,
        Err(native_step_state::queue::PrepareError::Rejected(
            native_step_state::queue::PreparationRejection::Preflight
        ))
    ));
    assert!(matches!(
        operation_store::arm(&fixture.db.pool, renew.stored(), &admission).await,
        Err(StoreError::InvalidProof)
    ));
    let wait = owner
        .state()
        .exp
        .saturating_sub(client.server_time_ms().await.unwrap())
        + 25;
    tokio::time::sleep(Duration::from_millis(wait.max(0) as u64)).await;
    let candidate = client.scan(ScanMode::Expired).await.unwrap().remove(0);
    let item_before = candidate.raw_item().to_owned();
    let scavenge = client.prepare_scavenge(&source, candidate).await.unwrap();
    assert!(matches!(
        operation_store::arm(&fixture.db.pool, scavenge.stored(), &admission).await,
        Err(StoreError::InvalidProof)
    ));
    // Each row gets an independent file database. MarkStarted is intentionally
    // adversarial: native rejects preparing that kind for an error successor.
    let mut malformed = renew.stored().envelope().clone();
    malformed.kind = operation_store::OperationKind::MarkStarted;
    let malformed = operation_store::StoredOperation::new(malformed).unwrap();
    for (kind, operation) in [
        ("renew", renew.stored().clone()),
        ("scavenge", scavenge.stored().clone()),
        ("mark_started", malformed),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("case.sqlite");
        sqlx::query("VACUUM INTO ?")
            .bind(path.to_str().unwrap())
            .execute(&fixture.db.pool)
            .await
            .unwrap();
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(3)
            .connect_with(sqlx::sqlite::SqliteConnectOptions::new().filename(&path))
            .await
            .unwrap();
        let e = operation.envelope();
        let SourceAuthority::Schedule { outbox_id } = &e.source.authority else {
            panic!("expected scheduled source")
        };
        sqlx::query("INSERT INTO native_operation_intents (operation_id,kind,run_id,source_kind,source_reference,source_outbox_id,schedule_sha256,operation_payload,operation_sha256,send_deadline_ms) VALUES (?, ?, ?,'schedule',?,?,?,?,?,?)")
            .bind(&e.operation_id).bind(kind).bind(e.source.run_id.as_slice()).bind(outbox_id.to_string()).bind(outbox_id).bind(&e.source.schedule_sha256).bind(operation.as_bytes()).bind(operation.sha256()).bind(e.send_deadline_ms).execute(&pool).await.unwrap();
        assert!(
            matches!(
                operation_store::arm(&pool, &operation, &admission).await,
                Err(StoreError::InvalidProof)
            ),
            "{kind} existing"
        );
        assert!(
            matches!(
                operation_store::pending_operations(&pool).await,
                Err(StoreError::InvalidSnapshot)
            ),
            "{kind} pending"
        );
        let before = native_bytes(&fixture.store).await;
        let proxy = Proxy::start(fixture.store.config.address, "lost_ack");
        let cold = EffectDispatcher::connect(pool.clone(), &proxy.config(&fixture.store))
            .await
            .unwrap();
        assert!(cold.recover_operation().await.is_err(), "{kind} recovery");
        assert!(!proxy.reached.load(Ordering::SeqCst), "{kind} sent EVAL");
        assert_eq!(
            native_bytes(&fixture.store).await,
            before,
            "{kind} changed native state"
        );
        let state: (String, i64, Option<Vec<u8>>) = sqlx::query_as(
            "SELECT state,revision,evidence FROM native_operation_intents WHERE operation_id=?",
        )
        .bind(&e.operation_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(state, ("pending".into(), 0, None), "{kind}");
        pool.close().await;
    }
    let e = claim.stored().envelope();
    let SourceAuthority::Schedule { outbox_id } = &e.source.authority else {
        panic!("expected scheduled source")
    };
    let status_before: (String, Option<String>) =
        sqlx::query_as("SELECT status, blocked_reason FROM native_run_status")
            .fetch_one(&fixture.db.pool)
            .await
            .unwrap();
    sqlx::query("INSERT INTO native_operation_intents (operation_id,kind,run_id,source_kind,source_reference,source_outbox_id,schedule_sha256,operation_payload,operation_sha256,send_deadline_ms) VALUES (?,'claim',?,'schedule',?,?,?,?,?,?)")
        .bind(&e.operation_id).bind(e.source.run_id.as_slice()).bind(outbox_id.to_string()).bind(outbox_id).bind(&e.source.schedule_sha256).bind(claim.as_bytes()).bind(claim.digest()).bind(e.send_deadline_ms).execute(&fixture.db.pool).await.unwrap();
    assert!(matches!(
        operation_store::arm(&fixture.db.pool, claim.stored(), &admission).await,
        Err(StoreError::InvalidProof)
    ));
    assert!(matches!(
        operation_store::pending_operations(&fixture.db.pool).await,
        Err(StoreError::InvalidSnapshot)
    ));
    let before = native_bytes(&fixture.store).await;
    let proxy = Proxy::start(fixture.store.config.address, "lost_ack");
    let cold = fixture.db.dispatcher(&proxy.config(&fixture.store)).await;
    assert!(cold.recover_operation().await.is_err());
    assert!(
        !proxy.reached.load(Ordering::SeqCst),
        "service must not send EVAL"
    );
    assert_eq!(native_bytes(&fixture.store).await, before);
    let row: (String, i64, Option<Vec<u8>>) = sqlx::query_as(
        "SELECT state, revision, evidence FROM native_operation_intents WHERE operation_id=?",
    )
    .bind(&e.operation_id)
    .fetch_one(&fixture.db.pool)
    .await
    .unwrap();
    assert_eq!(row, ("pending".into(), 0, None));
    let status_after: (String, Option<String>) =
        sqlx::query_as("SELECT status, blocked_reason FROM native_run_status")
            .fetch_one(&fixture.db.pool)
            .await
            .unwrap();
    assert_eq!(status_after, status_before);
    assert_eq!(
        client
            .scan(ScanMode::Expired)
            .await
            .unwrap()
            .remove(0)
            .raw_item(),
        item_before
    );
    fixture.app.close().await;
}

#[tokio::test]
async fn blocked_error_receipt_cannot_project_through_service() {
    use native_step_state::{
        error_continuation::ErrorCheckpoint,
        operation_inspect::{OperationInspection, OperationInspector},
        queue::{PreparedQueueOperation, QueueClient, QueueOutcome},
        schedule::{BlockingPolicy, ScheduleError, UnknownReason},
    };
    struct SqlFence(sqlx::SqlitePool);
    impl BlockingPolicy for SqlFence {
        async fn is_blocked(&mut self, _: &str, _: &str) -> Result<bool, ScheduleError> {
            inngest_service::schedule_store::has_recovery_fence(&self.0)
                .await
                .map_err(|_| ScheduleError::Blocked)
        }
        async fn block(
            &mut self,
            run: &str,
            queue: &str,
            _: UnknownReason,
        ) -> Result<(), ScheduleError> {
            inngest_service::schedule_store::block_resources(
                &self.0,
                run,
                queue,
                "test_native_error_incident",
            )
            .await
            .map_err(|_| ScheduleError::Blocked)
        }
    }
    let fixture = Fixture::start("normal").await;
    let dispatcher = fixture.dispatcher().await;
    let owner = fixture.claim(&dispatcher).await;
    let proposal = dispatcher
        .execute_owned_sdk(&owner, &fixture.config())
        .await
        .unwrap();
    let SdkDisposition::StepRun(opcode) = &proposal.response().disposition else {
        panic!("expected StepRun")
    };
    let (raw, digest): (Vec<u8>, String) = sqlx::query_as("SELECT operation_payload, operation_sha256 FROM native_operation_intents WHERE kind='mark_started' AND state='proven'").fetch_one(&fixture.db.pool).await.unwrap();
    let marked = PreparedQueueOperation::from_bytes(&raw, &digest).unwrap();
    let mut inspector = OperationInspector::connect(&fixture.store.config)
        .await
        .unwrap();
    let OperationInspection::Proven(proof) =
        inspector.inspect_operation(marked.stored()).await.unwrap()
    else {
        panic!("actual mark receipt missing")
    };
    let lease = marked
        .owner(&QueueOutcome::Already(proof.result().clone()))
        .unwrap();
    let mut client = QueueClient::connect(&fixture.store.config).await.unwrap();
    let error = client
        .prepare_error_continue(
            &lease,
            ErrorCheckpoint {
                id: &opcode.id,
                raw_error: Some(br#"{"name":"Error","message":"failure"}"#),
                negotiated_request_version: proposal.response().source.request_version,
                metadata_delta: 0,
            },
        )
        .await
        .unwrap();
    let successor: Value = serde_json::from_str(
        error
            .stored()
            .envelope()
            .semantic
            .prepared_successor
            .as_ref()
            .unwrap(),
    )
    .unwrap();
    let seen_key = format!("{{queue}}:queue:seen:{}", successor["id"].as_str().unwrap());
    let _: () = redis::cmd("SETEX")
        .arg(&seen_key)
        .arg(3600)
        .arg("already-seen")
        .query_async(&mut fixture.store.connection().await)
        .await
        .unwrap();
    let error = client
        .prepare_error_continue(
            &lease,
            ErrorCheckpoint {
                id: &opcode.id,
                raw_error: Some(br#"{"name":"Error","message":"failure"}"#),
                negotiated_request_version: proposal.response().source.request_version,
                metadata_delta: 0,
            },
        )
        .await
        .unwrap();
    let outcome = client
        .apply(&error, &mut SqlFence(fixture.db.pool.clone()))
        .await;
    let QueueOutcome::Applied(result) = outcome else {
        panic!("expected real blocked receipt: {outcome:?}")
    };
    assert!(
        result
            .continuation
            .as_ref()
            .is_some_and(|c| c.blocked_reason.is_some())
    );
    let mut inspector = OperationInspector::connect(&fixture.store.config)
        .await
        .unwrap();
    assert!(matches!(
        inspector.inspect_operation(error.stored()).await.unwrap(),
        OperationInspection::Proven(_)
    ));
    drop(proposal);
    drop(dispatcher);
    let e = error.stored().envelope();
    let inngest_service::operation_store::SourceAuthority::Schedule { outbox_id } =
        &e.source.authority
    else {
        panic!("expected scheduled source")
    };
    let status_before: (String, Option<String>) =
        sqlx::query_as("SELECT status, blocked_reason FROM native_run_status")
            .fetch_one(&fixture.db.pool)
            .await
            .unwrap();
    sqlx::query("INSERT INTO native_operation_intents (operation_id,kind,run_id,source_kind,source_reference,source_outbox_id,schedule_sha256,operation_payload,operation_sha256,send_deadline_ms) VALUES (?,'continue',?,'schedule',?,?,?,?,?,?)")
        .bind(&e.operation_id).bind(e.source.run_id.as_slice()).bind(outbox_id.to_string()).bind(outbox_id).bind(&e.source.schedule_sha256).bind(error.as_bytes()).bind(error.digest()).bind(e.send_deadline_ms).execute(&fixture.db.pool).await.unwrap();
    let before = native_bytes(&fixture.store).await;
    let proxy = Proxy::start(fixture.store.config.address, "lost_ack");
    let cold = fixture.db.dispatcher(&proxy.config(&fixture.store)).await;
    assert!(cold.reconcile_blocked_continue().await.is_err());
    assert!(
        !proxy.reached.load(Ordering::SeqCst),
        "service must not send EVAL"
    );
    assert_eq!(native_bytes(&fixture.store).await, before);
    let row: (String, i64, Option<Vec<u8>>) = sqlx::query_as(
        "SELECT state, revision, evidence FROM native_operation_intents WHERE operation_id=?",
    )
    .bind(&e.operation_id)
    .fetch_one(&fixture.db.pool)
    .await
    .unwrap();
    assert_eq!(row, ("pending".into(), 0, None));
    let status_after: (String, Option<String>) =
        sqlx::query_as("SELECT status, blocked_reason FROM native_run_status")
            .fetch_one(&fixture.db.pool)
            .await
            .unwrap();
    assert_eq!(status_before, status_after);
    fixture.app.close().await;
}

async fn native_bytes(store: &Store) -> Vec<(String, Vec<u8>)> {
    let mut connection = store.connection().await;
    let mut keys: Vec<String> = redis::cmd("KEYS")
        .arg("*")
        .query_async(&mut connection)
        .await
        .unwrap();
    keys.sort();
    let mut result = Vec::new();
    for key in keys {
        let value: Option<Vec<u8>> = redis::cmd("DUMP")
            .arg(&key)
            .query_async(&mut connection)
            .await
            .unwrap();
        result.push((key, value.expect("native key disappeared")));
    }
    result
}

// Adversarial raw rows only; this does not construct native proof or authority.
async fn rejected_catalog_existing_and_pending(
    pool: &sqlx::SqlitePool,
    op: &inngest_service::operation_store::StoredOperation,
    admission: &inngest_service::operation_store::AdmissionInput,
) {
    use inngest_service::operation_store::{self, OperationKind, SourceAuthority, StoreError};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("catalog.sqlite");
    sqlx::query("VACUUM INTO ?")
        .bind(path.to_str().unwrap())
        .execute(pool)
        .await
        .unwrap();
    let db = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(2)
        .connect_with(sqlx::sqlite::SqliteConnectOptions::new().filename(path))
        .await
        .unwrap();
    let e = op.envelope();
    let SourceAuthority::Schedule { outbox_id } = &e.source.authority else {
        panic!("schedule expected")
    };
    let label = match e.kind {
        OperationKind::Claim => "claim",
        OperationKind::Renew => "renew",
        OperationKind::Scavenge => "scavenge",
        OperationKind::MarkStarted => "mark_started",
        OperationKind::Continue => "continue",
        OperationKind::Retry => "retry",
        OperationKind::TerminalIntent => "terminal_intent",
        OperationKind::FinalizeCleanup => "finalize_cleanup",
    };
    sqlx::query("INSERT INTO native_operation_intents (operation_id,kind,run_id,source_kind,source_reference,source_outbox_id,schedule_sha256,operation_payload,operation_sha256,send_deadline_ms) VALUES (?, ?, ?,'schedule',?,?,?,?,?,?)")
        .bind(&e.operation_id).bind(label).bind(e.source.run_id.as_slice()).bind(outbox_id.to_string()).bind(outbox_id).bind(&e.source.schedule_sha256).bind(op.as_bytes()).bind(op.sha256()).bind(e.send_deadline_ms).execute(&db).await.unwrap();
    assert!(
        matches!(
            operation_store::arm(&db, op, admission).await,
            Err(StoreError::InvalidProof)
        ),
        "{label} existing"
    );
    assert!(
        matches!(
            operation_store::pending_operations(&db).await,
            Err(StoreError::InvalidSnapshot)
        ),
        "{label} pending"
    );
    let row: (String, i64, Option<Vec<u8>>) = sqlx::query_as(
        "SELECT state,revision,evidence FROM native_operation_intents WHERE operation_id=?",
    )
    .bind(&e.operation_id)
    .fetch_one(&db)
    .await
    .unwrap();
    assert_eq!(row, ("pending".into(), 0, None), "{label}");
    db.close().await;
}

#[tokio::test]
async fn reviewer_error_catalog_other_kind_guard() {
    use inngest_service::operation_store::{self, AdmissionInput, ScheduleAdmission, StoreError};
    use native_step_state::{
        error_continuation::ErrorCheckpoint,
        operation_inspect::{OperationInspection, OperationInspector},
        queue::{PreparedQueueOperation, QueueClient, QueueOutcome},
    };
    let fixture = Fixture::start("normal").await;
    let dispatcher = fixture.dispatcher().await;
    let owner = fixture.claim(&dispatcher).await;
    let proposal = dispatcher
        .execute_owned_sdk(&owner, &fixture.config())
        .await
        .unwrap();
    let SdkDisposition::StepRun(opcode) = &proposal.response().disposition else {
        panic!("expected StepRun")
    };
    let (raw, digest): (Vec<u8>, String) = sqlx::query_as("SELECT operation_payload, operation_sha256 FROM native_operation_intents WHERE kind='mark_started' AND state='proven'").fetch_one(&fixture.db.pool).await.unwrap();
    let marked = PreparedQueueOperation::from_bytes(&raw, &digest).unwrap();
    let mut inspector = OperationInspector::connect(&fixture.store.config)
        .await
        .unwrap();
    let OperationInspection::Proven(proof) =
        inspector.inspect_operation(marked.stored()).await.unwrap()
    else {
        panic!("actual mark receipt missing")
    };
    let lease = marked
        .owner(&QueueOutcome::Already(proof.result().clone()))
        .unwrap();
    let mut client = QueueClient::connect(&fixture.store.config).await.unwrap();
    let prepared = client
        .prepare_error_continue(
            &lease,
            ErrorCheckpoint {
                id: &opcode.id,
                raw_error: Some(br#"{"name":"Error","message":"failure"}"#),
                negotiated_request_version: proposal.response().source.request_version,
                metadata_delta: 0,
            },
        )
        .await
        .unwrap();

    use operation_store::{ArmResult, FreshNoEffectsProof, NativeEvidenceInput, OperationKind};
    let admission = AdmissionInput {
        observed_at_ms: client.server_time_ms().await.unwrap(),
        schedule: ScheduleAdmission::Applied,
    };
    assert!(matches!(
        operation_store::arm(&fixture.db.pool, prepared.stored(), &admission).await,
        Err(StoreError::InvalidProof)
    ));
    // Closed subtype/catalog checks must also use the retained actual prestate.
    for profile in [
        "downgrade_version",
        "downgrade_capture",
        "missing_subtype",
        "conflicting_raw",
        "conflicting_prestate",
        "opposite_successor",
    ] {
        let mut e = prepared.stored().envelope().clone();
        e.operation_id = uuid::Uuid::new_v4().to_string();
        let mut m: Value = serde_json::from_str(&e.semantic.mutation).unwrap();
        let mut capture: Value = serde_json::from_str(&e.prestate).unwrap();
        match profile {
            "downgrade_version" => m["continuation"]["v"] = json!(2),
            "downgrade_capture" => capture[0] = json!(2),
            "missing_subtype" => {
                m.as_object_mut().unwrap().remove("continuation");
            }
            "conflicting_raw" => {
                let mut raw: Value = serde_json::from_str(m["raw"].as_str().unwrap()).unwrap();
                raw["data"]["kind"] = json!("edge-error");
                m["raw"] = json!(raw.to_string());
            }
            "conflicting_prestate" => {
                let mut raw: Value = serde_json::from_str(capture[4].as_str().unwrap()).unwrap();
                raw["data"]["kind"] = json!("edge-error");
                capture[4] = json!(raw.to_string());
            }
            "opposite_successor" => {
                let mut raw: Value =
                    serde_json::from_str(e.semantic.prepared_successor.as_ref().unwrap()).unwrap();
                raw["data"]["kind"] = json!("edge");
                e.semantic.prepared_successor = Some(raw.to_string());
            }
            _ => unreachable!(),
        }
        e.semantic.mutation = m.to_string();
        e.prestate = capture.to_string();
        let malformed = operation_store::StoredOperation::new(e).unwrap();
        assert!(
            matches!(
                operation_store::arm(&fixture.db.pool, &malformed, &admission).await,
                Err(StoreError::InvalidProof)
            ),
            "catalog refusal {profile}"
        );
        rejected_catalog_existing_and_pending(&fixture.db.pool, &malformed, &admission).await;
        println!("REVIEW_CATALOG {profile} refused");
    }
    let native_before = native_bytes(&fixture.store).await;
    let mut violations = Vec::new();
    for kind in [
        OperationKind::Claim,
        OperationKind::Renew,
        OperationKind::Scavenge,
        OperationKind::MarkStarted,
        OperationKind::Retry,
        OperationKind::TerminalIntent,
        OperationKind::FinalizeCleanup,
    ] {
        // Change only outer kind/operation ID; retain actual error mutation,
        // error saved output/successor and capture7. This is malformed DATA.
        let mut envelope = prepared.stored().envelope().clone();
        envelope.kind = kind;
        envelope.operation_id = uuid::Uuid::new_v4().to_string();
        let operation = operation_store::StoredOperation::new(envelope).unwrap();
        assert!(
            PreparedQueueOperation::from_bytes(operation.as_bytes(), operation.sha256()).is_err()
        );
        let armed = operation_store::arm(&fixture.db.pool, &operation, &admission).await;
        let label = format!("{kind:?}");
        let inserted = matches!(&armed, Ok(ArmResult::Inserted(_)));
        let existing = matches!(
            operation_store::arm(&fixture.db.pool, &operation, &admission).await,
            Ok(ArmResult::Existing(_))
        );
        let pending = operation_store::pending_operations(&fixture.db.pool).await;
        let pending_accepted = pending
            .as_ref()
            .is_ok_and(|p| p.iter().any(|s| s.operation() == &operation));
        let mut resolved = false;
        if let Ok(ArmResult::Inserted(permit)) = armed {
            let snapshot = permit.snapshot();
            let evidence = FreshNoEffectsProof(NativeEvidenceInput {
                operation_id: operation.envelope().operation_id.clone(),
                operation_sha256: operation.sha256().into(),
                revision: snapshot.revision(),
                send_deadline_ms: operation.envelope().send_deadline_ms,
                observed_at_ms: admission.observed_at_ms,
                evidence: b"adversarial generic DATA, not native proof".to_vec(),
            });
            resolved = matches!(
                operation_store::resolve_fresh_no_effects(&fixture.db.pool, snapshot, &evidence)
                    .await,
                Ok(operation_store::CasResult::Written)
            );
        }
        println!(
            "REVIEW_OUTER {label} native_reload=false inserted={inserted} existing={existing} pending={pending_accepted} generic_noeffects={resolved}"
        );
        if inserted || existing || pending_accepted || resolved {
            violations.push(label);
        } else {
            rejected_catalog_existing_and_pending(&fixture.db.pool, &operation, &admission).await;
        }
        assert_eq!(native_bytes(&fixture.store).await, native_before);
    }
    fixture.app.close().await;
    reviewer_error_catalog_other_kind_guard_captured_prestate().await;
    assert!(
        violations.is_empty(),
        "error catalog guard bypasses through outer kinds: {violations:?}"
    );
}

async fn reviewer_error_catalog_other_kind_guard_captured_prestate() {
    use native_step_state::{
        error_continuation::ErrorCheckpoint,
        operation_inspect::{OperationInspection, OperationInspector},
        queue::{PreparedQueueOperation, QueueClient, QueueOutcome, ScanMode, ValidatedSource},
        schedule::{BlockingPolicy, ScheduleError, UnknownReason},
    };
    struct SqlFence(sqlx::SqlitePool);
    impl BlockingPolicy for SqlFence {
        async fn is_blocked(&mut self, _: &str, _: &str) -> Result<bool, ScheduleError> {
            inngest_service::schedule_store::has_recovery_fence(&self.0)
                .await
                .map_err(|_| ScheduleError::Blocked)
        }
        async fn block(
            &mut self,
            run: &str,
            queue: &str,
            _: UnknownReason,
        ) -> Result<(), ScheduleError> {
            inngest_service::schedule_store::block_resources(
                &self.0,
                run,
                queue,
                "test_native_error_incident",
            )
            .await
            .map_err(|_| ScheduleError::Blocked)
        }
    }
    let fixture = Fixture::start("normal").await;
    let dispatcher = fixture.dispatcher().await;
    let owner = fixture.claim(&dispatcher).await;
    let proposal = dispatcher
        .execute_owned_sdk(&owner, &fixture.config())
        .await
        .unwrap();
    let SdkDisposition::StepRun(opcode) = &proposal.response().disposition else {
        panic!("expected StepRun")
    };
    let (raw, digest): (Vec<u8>, String) = sqlx::query_as("SELECT operation_payload, operation_sha256 FROM native_operation_intents WHERE kind='mark_started' AND state='proven'").fetch_one(&fixture.db.pool).await.unwrap();
    let marked = PreparedQueueOperation::from_bytes(&raw, &digest).unwrap();
    let mut inspector = OperationInspector::connect(&fixture.store.config)
        .await
        .unwrap();
    let OperationInspection::Proven(proof) =
        inspector.inspect_operation(marked.stored()).await.unwrap()
    else {
        panic!("actual mark receipt missing")
    };
    let lease = marked
        .owner(&QueueOutcome::Already(proof.result().clone()))
        .unwrap();
    let mut client = QueueClient::connect(&fixture.store.config).await.unwrap();
    let error = client
        .prepare_error_continue(
            &lease,
            ErrorCheckpoint {
                id: &opcode.id,
                raw_error: Some(br#"{"name":"Error","message":"failure"}"#),
                negotiated_request_version: proposal.response().source.request_version,
                metadata_delta: 0,
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        client
            .apply(&error, &mut SqlFence(fixture.db.pool.clone()))
            .await,
        QueueOutcome::Applied(_)
    ));
    drop(proposal);
    drop(dispatcher);
    use inngest_service::operation_store::{self, AdmissionInput, ScheduleAdmission, StoreError};
    use native_step_state::schedule::PreparedScheduleV1;
    let (witness, digest): (String, String) = sqlx::query_as(
        "SELECT prepared_payload, prepared_sha256 FROM native_outbox WHERE outcome='applied'",
    )
    .fetch_one(&fixture.db.pool)
    .await
    .unwrap();
    let witness = PreparedScheduleV1::from_bytes(witness.as_bytes(), &digest).unwrap();
    let source = ValidatedSource::new(error.stored().envelope().source.clone(), &witness).unwrap();
    let candidate = client.scan(ScanMode::Ready).await.unwrap().remove(0);
    let claim = client.prepare_claim(&source, candidate).await.unwrap();
    let admission = AdmissionInput {
        observed_at_ms: client.server_time_ms().await.unwrap(),
        schedule: ScheduleAdmission::Applied,
    };

    // Real error predecessor capture remains untouched. Misleading DATA fields
    // must not bypass refusal of that captured edge-error operation.
    let mut e = claim.stored().envelope().clone();
    let mut mutation: Value = serde_json::from_str(&e.semantic.mutation).unwrap();
    assert_eq!(mutation["item_kind"], "edge-error");
    let capture: Value = serde_json::from_str(&e.prestate).unwrap();
    let captured_raw: Value = serde_json::from_str(capture[4].as_str().unwrap()).unwrap();
    assert_eq!(captured_raw["data"]["kind"], "edge-error");
    mutation["item_kind"] = json!("edge");
    let mut raw: Value = serde_json::from_str(mutation["raw"].as_str().unwrap()).unwrap();
    raw["data"]["kind"] = json!("edge");
    mutation["raw"] = json!(raw.to_string());
    e.semantic.mutation = mutation.to_string();
    let malformed = operation_store::StoredOperation::new(e).unwrap();
    assert!(PreparedQueueOperation::from_bytes(malformed.as_bytes(), malformed.sha256()).is_err());
    let before = native_bytes(&fixture.store).await;
    let armed = operation_store::arm(&fixture.db.pool, &malformed, &admission).await;
    let inserted = matches!(&armed, Ok(operation_store::ArmResult::Inserted(_)));
    let existing = matches!(
        operation_store::arm(&fixture.db.pool, &malformed, &admission).await,
        Ok(operation_store::ArmResult::Existing(_))
    );
    let pending = operation_store::pending_operations(&fixture.db.pool).await;
    let pending_accepted = pending
        .as_ref()
        .is_ok_and(|p| p.iter().any(|s| s.operation() == &malformed));
    println!(
        "REVIEW_PRESTATE captured=edge-error exposed=edge native_reload=false inserted={inserted} existing={existing} pending={pending_accepted}"
    );
    assert_eq!(native_bytes(&fixture.store).await, before);
    fixture.app.close().await;
    assert!(
        matches!(armed, Err(StoreError::InvalidProof)),
        "captured edge-error bypassed guard through misleading current-item DATA"
    );
}

#[tokio::test]
async fn historical_wire_row_remains_readable_but_controller_cannot_send() {
    use inngest_service::operation_store::{self, StoreError, StoredOperation};
    let store = Store::start().await;
    let db = Database::open(&store).await;
    let bytes = include_bytes!("fixtures/archival-operation-v1.json");
    let sha = "069aa87029b345baa1e05464b042ba3d973db904b1886f3053e177ffb7277643";
    let witness = include_str!("fixtures/archival-witness-v1.json");
    let op = StoredOperation::from_bytes(bytes, sha).unwrap();
    let facts = &op.envelope().source;
    let source = ScheduleSourceV1::from_bytes(facts.source_payload.as_bytes()).unwrap();
    let mut event = [1_u8; 16];
    event[15] = 100;
    sqlx::query("INSERT INTO function_runs (run_id,function_id,function_version,event_id,workspace_id) VALUES (?,?,1,?,?)").bind(facts.run_id.as_slice()).bind(&source.identity.function_id).bind(event.as_slice()).bind(&source.identity.env_id).execute(&db.pool).await.unwrap();
    sqlx::query("INSERT INTO native_run_status (run_id,function_id,event_internal_id,status) VALUES (?,?,?,'queued')").bind(facts.run_id.as_slice()).bind(&source.identity.function_id).bind(event.as_slice()).execute(&db.pool).await.unwrap();
    sqlx::query("INSERT INTO native_outbox (id,account_id,workspace_id,dedupe_key,kind,payload,prepared_payload,prepared_sha256,outcome,completed_at) VALUES (1,?,?,'prior-sql','schedule_run',?,?,?,'applied','2027-01-15 08:00:00')").bind(&source.identity.account_id).bind(&source.identity.env_id).bind(&facts.source_payload).bind(witness).bind(&facts.schedule_sha256).execute(&db.pool).await.unwrap();
    sqlx::query("INSERT INTO native_operation_intents (operation_id,kind,run_id,source_kind,source_reference,source_outbox_id,schedule_sha256,operation_payload,operation_sha256,send_deadline_ms) VALUES (?,'claim',?,'schedule','1',1,?,?,?,?)").bind(&op.envelope().operation_id).bind(facts.run_id.as_slice()).bind(&facts.schedule_sha256).bind(bytes.as_slice()).bind(sha).bind(op.envelope().send_deadline_ms).execute(&db.pool).await.unwrap();
    let app = AppState::open(&Config {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        sqlite_path: db.path.clone(),
        signing_key: "signkey-test-control".into(),
        event_keys: vec!["events".into()],
        valkey: ValkeyConfig {
            host: "127.0.0.1".into(),
            port: store.config.address.port(),
            username: None,
            password: store.config.password.clone(),
            connect_timeout: Duration::from_millis(500),
            command_timeout: Duration::from_millis(500),
        },
    })
    .await
    .unwrap();
    let ready = app
        .router()
        .oneshot(Request::get("/ready").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(
        ready.status(),
        StatusCode::OK,
        "readiness checks dependencies, not pending execution"
    );
    let before = native_bytes(&store).await;
    let proxy = Proxy::start(store.config.address, "lost_ack");
    let dispatcher = db.dispatcher(&proxy.config(&store)).await;
    assert!(matches!(
        operation_store::pending_operations(&db.pool).await,
        Err(StoreError::InvalidSnapshot)
    ));
    assert!(dispatcher.recover_operation().await.is_err());
    assert!(
        !proxy.reached.load(Ordering::SeqCst),
        "unsupported historical row must not send EVAL"
    );
    assert_eq!(native_bytes(&store).await, before);
    let row: (Vec<u8>, String, String, i64, Option<Vec<u8>>) = sqlx::query_as("SELECT operation_payload,operation_sha256,state,revision,evidence FROM native_operation_intents WHERE operation_id=?").bind(&op.envelope().operation_id).fetch_one(&db.pool).await.unwrap();
    assert_eq!(
        row,
        (bytes.to_vec(), sha.to_owned(), "pending".into(), 0, None)
    );
    app.close().await;
}
