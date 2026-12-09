//! Primary A dispatcher boundary: file SQLite, authenticated pinned Valkey,
//! production policy, network faults and bounded helper-process restarts.
use inngest_service::{
    schedule_dispatch::effect_dispatch::{DispatchResult, OperationDispatchResult},
    schedule_store::{self, PreparedWitness},
};
use native_step_state::{
    schedule::{PreparedScheduleV1, SCHEDULE_LUA, ScheduleClient},
    schedule_inspect::{Inspection, ScheduleInspector},
};
use serde_json::{Value, json};
use sqlx::{Connection, sqlite::SqliteConnectOptions};
use std::{sync::atomic::Ordering, time::Duration};
mod support;
use support::*;
#[test]
fn dispatcher_process_child() {
    process_child();
}
async fn outcome(db: &Database) -> Option<String> {
    sqlx::query_scalar("SELECT outcome FROM native_outbox ORDER BY id LIMIT 1")
        .fetch_one(&db.pool)
        .await
        .unwrap()
}
async fn record(store: &Store, key: &str) -> Value {
    let mut c = store.connection().await;
    let r: std::collections::BTreeMap<String, String> = redis::cmd("HGETALL")
        .arg(key)
        .query_async(&mut c)
        .await
        .unwrap();
    json!(r)
}

// Authoring gate: existing native tests have no real service policy/outbox.
// This guards positive admission before SQL completion and preserves real B
// ownership across later A reconciliation; no test-only production export.
#[tokio::test]
async fn applied_pending_allows_real_ownership_progress_and_restart_reconciliation() {
    let store = Store::start().await;
    let db = Database::open(&store).await;
    let id = db.seed(&store, "fresh").await;
    let dispatcher = db.dispatcher(&store.config).await;
    assert_eq!(
        dispatcher.dispatch_next().await.unwrap(),
        DispatchResult::Proven { outbox_id: id }
    );
    assert_eq!(outcome(&db).await, None);
    assert_eq!(
        dispatcher.dispatch_next().await.unwrap(),
        DispatchResult::Idle,
        "a consumed permit must never resend a pending proven row"
    );
    let snapshot = schedule_store::pending_prepared(&db.pool, 33)
        .await
        .unwrap()
        .remove(0);
    let w = native_step_state::schedule::PreparedScheduleV1::from_bytes(
        snapshot.prepared.payload().as_bytes(),
        snapshot.prepared.sha256(),
    )
    .unwrap();
    assert!(dispatcher.admit_execution().await.unwrap().is_some());
    let owner = confirmed_owner(dispatcher.claim_next().await.unwrap());
    let _owner = confirmed_owner(dispatcher.mark_started(&owner).await.unwrap());
    let before = record(&store, &w.keys()[0]).await;
    drop(dispatcher);
    let restarted = db.dispatcher(&store.config).await;
    assert!(
        restarted.admit_execution().await.unwrap().is_some(),
        "cold receipt inspection before claim expiry"
    );
    assert_eq!(restarted.reconcile().await.unwrap(), 1);
    assert_eq!(outcome(&db).await, Some("applied".into()));
    assert_eq!(record(&store, &w.keys()[0]).await, before);
    let status: String = sqlx::query_scalar("SELECT status FROM native_run_status")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(status, "running");
    assert_eq!(
        restarted.dispatch_next().await.unwrap(),
        DispatchResult::Idle
    );
}

#[tokio::test]
async fn all_ten_foreign_state_keys_of_every_type_halt_without_effects() {
    let store = Store::start().await;
    for index in 1..11 {
        for kind in ["string", "hash", "set", "list", "zset"] {
            let mut c = store.connection().await;
            redis::cmd("FLUSHDB")
                .query_async::<()>(&mut c)
                .await
                .unwrap();
            let db = Database::open(&store).await;
            db.seed(&store, "foreign").await;
            let ready = db.prepared(&store).await;
            let key = &ready.witness().keys()[index];
            let mut command = match kind {
                "string" => redis::cmd("SET"),
                "hash" => redis::cmd("HSET"),
                "set" => redis::cmd("SADD"),
                "list" => redis::cmd("RPUSH"),
                _ => redis::cmd("ZADD"),
            };
            command.arg(key);
            if kind == "hash" {
                command.arg("field");
            }
            if kind == "zset" {
                command.arg(1);
            }
            command.arg("foreign");
            command.query_async::<redis::Value>(&mut c).await.unwrap();
            let before: Vec<u8> = redis::cmd("DUMP")
                .arg(key)
                .query_async(&mut c)
                .await
                .unwrap();
            let dispatcher = db.dispatcher(&store.config).await;
            assert!(
                dispatcher.dispatch_next().await.is_err(),
                "key {index}, {kind}"
            );
            let after: Vec<u8> = redis::cmd("DUMP")
                .arg(key)
                .query_async(&mut c)
                .await
                .unwrap();
            assert_eq!(before, after);
            assert_eq!(
                redis::cmd("EXISTS")
                    .arg(&ready.witness().keys()[0])
                    .arg(&ready.witness().queue_keys()[0])
                    .query_async::<i64>(&mut c)
                    .await
                    .unwrap(),
                0
            );
            assert_eq!(
                sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM native_recovery_blocks")
                    .fetch_one(&db.pool)
                    .await
                    .unwrap(),
                2
            );
            assert_eq!(outcome(&db).await, None);
            db.pool.close().await;
        }
    }
}

#[tokio::test]
async fn skipped_projection_is_atomic_and_durable_blocks_win_over_valid_receipts() {
    let store = Store::start().await;
    let db = Database::open(&store).await;
    db.seed(&store, "skip").await;
    let ready = db.prepared(&store).await;
    let mut c = store.connection().await;
    redis::cmd("SET")
        .arg(&ready.witness().queue_keys()[5])
        .arg("seen")
        .query_async::<()>(&mut c)
        .await
        .unwrap();
    // The prepared row has a real expired predecessor, so no new bytes may be generated.
    sqlx::query("UPDATE native_outbox SET claim_until_ms=?")
        .bind(315532800000i64)
        .execute(&db.pool)
        .await
        .unwrap();
    let dispatcher = db.dispatcher(&store.config).await;
    assert!(matches!(
        dispatcher.dispatch_next().await.unwrap(),
        DispatchResult::Proven { .. }
    ));
    // A real SQL failure in projection must roll back the outbox outcome too.
    sqlx::query("CREATE TRIGGER reject_skip_delete BEFORE DELETE ON function_runs BEGIN SELECT RAISE(ABORT,'projection failure'); END").execute(&db.pool).await.unwrap();
    assert!(dispatcher.reconcile().await.is_err());
    assert_eq!(outcome(&db).await, None);
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT status FROM native_run_status")
            .fetch_one(&db.pool)
            .await
            .unwrap(),
        "queued"
    );
    sqlx::query("DROP TRIGGER reject_skip_delete")
        .execute(&db.pool)
        .await
        .unwrap();
    let restart = db.dispatcher(&store.config).await;
    assert_eq!(restart.reconcile().await.unwrap(), 1);
    assert_eq!(outcome(&db).await, Some("skipped".into()));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM function_runs")
            .fetch_one(&db.pool)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM function_finishes")
            .fetch_one(&db.pool)
            .await
            .unwrap(),
        0
    );
    schedule_store::block_resources(
        &db.pool,
        &ready.witness().keys()[0],
        &ready.witness().queue_keys()[0],
        "persisted incident",
    )
    .await
    .unwrap();
    let restart = db.dispatcher(&store.config).await;
    assert!(restart.admit_execution().await.is_err());
    assert!(restart.dispatch_next().await.is_err());
}

#[tokio::test]
async fn gate_errors_and_late_partial_row_cannot_be_hidden_by_earlier_wait() {
    let store = Store::start().await;
    let db = Database::open(&store).await;
    db.seed(&store, "wait").await;
    let ready = db.prepared(&store).await;
    let dispatcher = db.dispatcher(&store.config).await;
    assert_eq!(
        dispatcher.dispatch_next().await.unwrap(),
        DispatchResult::Waiting
    );
    assert!(dispatcher.admit_execution().await.unwrap().is_none());
    let source = source(1_800_000_000_000);
    let mut wrong = source.clone();
    wrong.identity.run_id = "01JQDAE4RQF8MBCR55T5AK4KXV".into();
    let witness = native_step_state::schedule::prepare(&wrong, 1_800_000_000_001).unwrap();
    sqlx::query("INSERT INTO native_outbox(account_id,workspace_id,dedupe_key,kind,payload,prepared_payload,prepared_sha256,claim_token,claim_until_ms) VALUES (?,?, 'later','schedule_run',?,?,?, ?,?)")
        .bind(&wrong.identity.account_id).bind(&wrong.identity.env_id).bind(String::from_utf8(wrong.to_bytes().unwrap()).unwrap()).bind(std::str::from_utf8(witness.as_bytes()).unwrap()).bind(witness.digest()).bind(uuid::Uuid::new_v4().to_string()).bind(1_800_000_030_000i64).execute(&db.pool).await.unwrap();
    let mut c = store.connection().await;
    redis::cmd("SET")
        .arg(&witness.keys()[3])
        .arg("partial")
        .query_async::<()>(&mut c)
        .await
        .unwrap();
    assert!(dispatcher.dispatch_next().await.is_err());
    assert_eq!(
        redis::cmd("EXISTS")
            .arg(&ready.witness().queue_keys()[0])
            .query_async::<i64>(&mut c)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT attempts FROM native_outbox WHERE dedupe_key='later'")
            .fetch_one(&db.pool)
            .await
            .unwrap(),
        0
    );
    for corruption in [
        "overflow",
        "bad_witness",
        "terminal",
        "missing_deadline",
        "partial_pair",
        "halt",
        "sql",
    ] {
        let db = Database::open(&store).await;
        db.seed(&store, "gate").await;
        let prepared = db.prepared(&store).await;
        match corruption {
            "overflow" => {
                for n in 0..32 {
                    sqlx::query("INSERT INTO native_outbox(account_id,workspace_id,dedupe_key,kind,payload,prepared_payload,prepared_sha256,claim_token,claim_until_ms) SELECT account_id,workspace_id,?,kind,payload,prepared_payload,prepared_sha256,claim_token,claim_until_ms FROM native_outbox LIMIT 1").bind(format!("extra{n}")).execute(&db.pool).await.unwrap();
                }
            }
            "bad_witness" => {
                sqlx::query("DROP TRIGGER native_outbox_prepared_immutable")
                    .execute(&db.pool)
                    .await
                    .unwrap();
                let bad = PreparedWitness::new("{}".into());
                sqlx::query("UPDATE native_outbox SET prepared_payload=?,prepared_sha256=?")
                    .bind(bad.payload())
                    .bind(bad.sha256())
                    .execute(&db.pool)
                    .await
                    .unwrap();
            }
            "terminal" => {
                sqlx::query("UPDATE native_outbox SET completed_at=CURRENT_TIMESTAMP")
                    .execute(&db.pool)
                    .await
                    .unwrap();
            }
            "missing_deadline" => {
                sqlx::query("UPDATE native_outbox SET claim_until_ms=NULL")
                    .execute(&db.pool)
                    .await
                    .unwrap();
            }
            "partial_pair" => {
                let mut c = db.pool.acquire().await.unwrap();
                sqlx::query("DROP TRIGGER native_outbox_prepared_immutable")
                    .execute(&mut *c)
                    .await
                    .unwrap();
                sqlx::query("PRAGMA ignore_check_constraints=ON")
                    .execute(&mut *c)
                    .await
                    .unwrap();
                sqlx::query("UPDATE native_outbox SET prepared_sha256=NULL")
                    .execute(&mut *c)
                    .await
                    .unwrap();
                sqlx::query("PRAGMA ignore_check_constraints=OFF")
                    .execute(&mut *c)
                    .await
                    .unwrap();
            }
            "halt" => {
                sqlx::query("UPDATE native_outbox SET recovery_halt='persisted halt'")
                    .execute(&db.pool)
                    .await
                    .unwrap();
            }
            _ => db.pool.close().await,
        }
        let dispatcher = db.dispatcher(&store.config).await;
        assert!(dispatcher.dispatch_next().await.is_err(), "{corruption}");
        assert!(dispatcher.admit_execution().await.is_err());
        assert_eq!(
            redis::cmd("EXISTS")
                .arg(&prepared.witness().keys()[0])
                .query_async::<i64>(&mut c)
                .await
                .unwrap(),
            0
        );
    }
}

// RESP faulting happens outside production code. Partial cases edit the command
// only at the network boundary, preserving actual Valkey write/error semantics.
// The critical process proof: SQL is independently locked only after durable
// preparation. Both failed block persistence and post-expiry restart are real.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partial_effects_with_failed_sql_blocks_reconstruct_halt_after_process_death() {
    async fn case(mode: &'static str) {
        let store = Store::start().await;
        let db = Database::open(&store).await;
        let id = db.seed(&store, "partial").await;
        let proxy = Proxy::start(store.config.address, mode);
        let mut child = Process::start(&db, &proxy.config(&store), "dispatch", true);
        proxy.wait_reached().await;
        let mut writer =
            sqlx::SqliteConnection::connect_with(&SqliteConnectOptions::new().filename(&db.path))
                .await
                .unwrap();
        let tx = writer.begin_with("BEGIN IMMEDIATE").await.unwrap();
        proxy.release.store(true, Ordering::SeqCst);
        assert!(child.result().await.starts_with("Err("));
        let pending = schedule_store::pending_prepared(&db.pool, 33)
            .await
            .unwrap()
            .remove(0);
        let witness = pending.prepared.clone();
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM native_recovery_blocks")
                .fetch_one(&db.pool)
                .await
                .unwrap(),
            0
        );
        assert_eq!(outcome(&db).await, None);
        drop(child);
        tx.rollback().await.unwrap();
        drop(proxy);
        db.seed(&store, "unrelated").await;
        wait_expiry(&store, pending.deadline_ms.unwrap()).await;
        let mut restart = Process::start(&db, &store.config, "dispatch", false);
        assert!(restart.result().await.starts_with("Err("));
        drop(restart);
        let dispatcher = db.dispatcher(&store.config).await;
        assert!(dispatcher.admit_execution().await.is_err());
        assert!(dispatcher.dispatch_next().await.is_err());
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM native_recovery_blocks")
                .fetch_one(&db.pool)
                .await
                .unwrap(),
            2
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "SELECT attempts FROM native_outbox WHERE dedupe_key='schedule:01JQDAE4RQF8MBCR55T5AK4KXV'"
            )
            .fetch_one(&db.pool)
            .await
            .unwrap(),
            0
        );
        let stored: (String, String, i64) = sqlx::query_as(
            "SELECT prepared_payload,prepared_sha256,attempts FROM native_outbox WHERE id=?",
        )
        .bind(id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(
            stored,
            (witness.payload().into(), witness.sha256().into(), 1)
        );
    }
    tokio::join!(case("partial_metadata"), case("partial_queue"));
}

#[tokio::test]
async fn delayed_old_command_waits_then_is_stale_and_recovery_sends_identical_witness() {
    let store = Store::start().await;
    let db = Database::open(&store).await;
    let id = db.seed(&store, "delay").await;
    let proxy = Proxy::start(store.config.address, "delay");
    let child = Process::start(&db, &proxy.config(&store), "dispatch", true);
    proxy.wait_reached().await;
    drop(child);
    proxy.release.store(true, Ordering::SeqCst);
    let pending = schedule_store::pending_prepared(&db.pool, 33)
        .await
        .unwrap()
        .remove(0);
    let mut restart = Process::start(&db, &store.config, "dispatch", false);
    assert_eq!(restart.result().await, "Ok(Waiting)");
    drop(restart);
    let dispatcher = db.dispatcher(&store.config).await;
    assert!(dispatcher.admit_execution().await.unwrap().is_none());
    drop(dispatcher);
    wait_expiry(&store, pending.deadline_ms.unwrap()).await;
    let captured = proxy.captured.lock().unwrap().clone().unwrap();
    let mut command = redis::cmd("EVAL");
    for arg in &captured[1..] {
        command.arg(arg);
    }
    let old: Vec<String> = command
        .query_async(&mut store.connection().await)
        .await
        .unwrap();
    assert_eq!(old, vec!["STALE"]);
    let mut restart = Process::start(&db, &store.config, "dispatch", false);
    assert_eq!(
        restart.result().await,
        format!("Ok(Proven {{ outbox_id: {id} }})")
    );
    drop(restart);
    let stored = schedule_store::pending_prepared(&db.pool, 33)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(stored.prepared, pending.prepared);
    assert_ne!(stored.token, pending.token);
    assert_eq!(stored.attempts, 2);
    assert_eq!(outcome(&db).await, None);
}

#[tokio::test]
async fn lost_applied_ack_restart_proves_before_expiry_and_invalid_inspection_closes_gate() {
    let store = Store::start().await;
    let db = Database::open(&store).await;
    db.seed(&store, "lost").await;
    let proxy = Proxy::start(store.config.address, "lost_ack");
    let mut child = Process::start(&db, &proxy.config(&store), "dispatch", true);
    assert_eq!(child.result().await, "Ok(Unresolved)");
    drop(child);
    drop(proxy);
    let pending = schedule_store::pending_prepared(&db.pool, 33)
        .await
        .unwrap()
        .remove(0);
    let mut clock = ScheduleClient::connect(&store.config).await.unwrap();
    assert!(clock.server_time_ms().await.unwrap() < pending.deadline_ms.unwrap());
    let mut restart = Process::start(&db, &store.config, "admit", false);
    assert_eq!(restart.result().await, "Ok(true)");
    drop(restart);
    assert_eq!(outcome(&db).await, None);
    let proxy = Proxy::start(store.config.address, "inspect_reply");
    let dispatcher = db.dispatcher(&proxy.config(&store)).await;
    assert!(dispatcher.admit_execution().await.is_err());
    assert!(dispatcher.dispatch_next().await.is_err());
    drop(proxy);
    // A valid receipt wins over mutable cleanup. Corrupt immutable binding is
    // refused by a cold inspector, without pretending it is a fresh send.
    let w = native_step_state::schedule::PreparedScheduleV1::from_bytes(
        pending.prepared.payload().as_bytes(),
        pending.prepared.sha256(),
    )
    .unwrap();
    let mut c = store.connection().await;
    redis::cmd("DEL")
        .arg(&w.keys()[1..])
        .query_async::<i64>(&mut c)
        .await
        .unwrap();
    let dispatcher = db.dispatcher(&store.config).await;
    assert!(dispatcher.admit_execution().await.unwrap().is_some());
    drop(dispatcher);
    redis::cmd("HSET")
        .arg(&w.keys()[0])
        .arg("source")
        .arg("0".repeat(64))
        .query_async::<i64>(&mut c)
        .await
        .unwrap();
    let dispatcher = db.dispatcher(&store.config).await;
    assert!(dispatcher.admit_execution().await.is_err());
}

// Distinct lifecycle risk: another service handle must not validate admission
// concurrently with an armed send, even though its row is visible in SQLite.
#[tokio::test]
async fn shared_coordinator_serializes_armed_send_and_cancellation_reopens_only_inspection() {
    let store = Store::start().await;
    let db = Database::open(&store).await;
    db.seed(&store, "serialized").await;
    let proxy = Proxy::start(store.config.address, "delay");
    let dispatcher = db.dispatcher(&proxy.config(&store)).await;
    let publisher = dispatcher.clone();
    let task = tokio::spawn(async move { publisher.dispatch_next().await });
    proxy.wait_reached().await;
    assert!(
        tokio::time::timeout(Duration::from_millis(50), dispatcher.admit_execution())
            .await
            .is_err(),
        "admission must share the send mutex"
    );
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    proxy.release.store(true, Ordering::SeqCst);
    assert!(dispatcher.admit_execution().await.unwrap().is_none());
    assert_eq!(
        dispatcher.dispatch_next().await.unwrap(),
        DispatchResult::Waiting
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT attempts FROM native_outbox")
            .fetch_one(&db.pool)
            .await
            .unwrap(),
        1
    );
}

// Fresh definite refusal differs from a recovered unresolved send: it must be
// finite and project infrastructure blocking without manufacturing user failure.
#[tokio::test]
async fn fresh_preflight_becomes_honest_blocked_outcome_without_retry_loop() {
    let store = Store::start().await;
    let db = Database::open(&store).await;
    let id = db.seed(&store, "preflight").await;
    let mut c = store.connection().await;
    redis::cmd("HSET")
        .arg("{queue}:partition:item")
        .arg(&source(1_800_000_000_000).identity.function_id)
        .arg(r#"{"invalid":true}"#)
        .query_async::<i64>(&mut c)
        .await
        .unwrap();
    let dispatcher = db.dispatcher(&store.config).await;
    assert_eq!(
        dispatcher.dispatch_next().await.unwrap(),
        DispatchResult::Blocked { outbox_id: id }
    );
    assert_eq!(outcome(&db).await, Some("blocked".into()));
    let status: (String, String) =
        sqlx::query_as("SELECT status,blocked_reason FROM native_run_status")
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(status, ("queued".into(), "schedule_preflight".into()));
    assert_eq!(
        dispatcher.dispatch_next().await.unwrap(),
        DispatchResult::Idle
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT attempts FROM native_outbox")
            .fetch_one(&db.pool)
            .await
            .unwrap(),
        1
    );
    // A recovered recipe carries an unresolved predecessor obligation even
    // after SafeAbsent permits a retry. The same reply cannot clear that history.
    let recovered = Database::open(&store).await;
    recovered.seed(&store, "recovered-preflight").await;
    let ready = recovered.prepared(&store).await;
    schedule_store::record_unknown(
        &recovered.pool,
        ready.claim(),
        ready.claim().deadline_ms - schedule_store::CLAIM_WINDOW_MS,
        "prior unknown",
    )
    .await
    .unwrap();
    sqlx::query("UPDATE native_outbox SET claim_until_ms=315532800000")
        .execute(&recovered.pool)
        .await
        .unwrap();
    let dispatcher = recovered.dispatcher(&store.config).await;
    assert!(dispatcher.dispatch_next().await.is_err());
    assert_eq!(outcome(&recovered).await, None);
    assert!(
        schedule_store::pending_prepared(&recovered.pool, 33)
            .await
            .unwrap()[0]
            .had_unknown
    );
    let status: (String, Option<String>) =
        sqlx::query_as("SELECT status,blocked_reason FROM native_run_status")
            .fetch_one(&recovered.pool)
            .await
            .unwrap();
    assert_eq!(status, ("queued".into(), None));
}

// Actual B receipts are the starting point; only the named corruption is seeded.
// Existing progress tests lack malformed UUID/operation-specific start cases.
// The same receipt is checked by EVAL_RO, A's replay gate, and a cold coordinator.
struct LineageFixture {
    store: Store,
    db: Database,
    witness: PreparedScheduleV1,
    deadline: Option<i64>,
    receipt: Value,
}
impl LineageFixture {
    async fn new(kind: &str) -> Self {
        let store = Store::start().await;
        let db = Database::open(&store).await;
        let dedupe = if kind == "renew_nil_tenants" {
            "lineage_nil_tenants"
        } else {
            "lineage"
        };
        let id = db.seed(&store, dedupe).await;
        let dispatcher = db.dispatcher(&store.config).await;
        assert_eq!(
            dispatcher.dispatch_next().await.unwrap(),
            DispatchResult::Proven { outbox_id: id }
        );
        let row = schedule_store::pending_prepared(&db.pool, 33)
            .await
            .unwrap()
            .remove(0);
        let witness = PreparedScheduleV1::from_bytes(
            row.prepared.payload().as_bytes(),
            row.prepared.sha256(),
        )
        .unwrap();
        let owner = confirmed_owner(dispatcher.claim_next().await.unwrap());
        if kind != "claim" && kind != "scavenge" {
            let result = if kind == "mark_started" {
                dispatcher.mark_started(&owner).await.unwrap()
            } else {
                dispatcher.renew(&owner).await.unwrap()
            };
            confirmed_owner(result);
        }
        if kind == "scavenge" {
            wait_expiry(&store, owner.state().exp).await;
            assert!(matches!(
                dispatcher.scavenge_next().await.unwrap(),
                OperationDispatchResult::Confirmed { owner: None, .. }
            ));
        }
        drop(dispatcher);
        let r = record(&store, &witness.keys()[0]).await;
        let receipt = serde_json::from_str(
            r[format!("op:{}", r["last_op"].as_str().unwrap())]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        let fixture = Self {
            store,
            db,
            witness,
            deadline: row.deadline_ms,
            receipt,
        };
        let before = valkey_bytes(&fixture.store).await;
        let cold = fixture.db.dispatcher(&fixture.store.config).await;
        assert!(
            cold.admit_execution().await.unwrap().is_some(),
            "intact actual {kind} receipt"
        );
        assert_eq!(valkey_bytes(&fixture.store).await, before);
        assert_eq!(
            outcome(&fixture.db).await,
            None,
            "positive proof retains pending A outcome"
        );
        fixture
    }
    async fn install(&self, receipt: &Value) {
        let mut c = self.store.connection().await;
        let mut cmd = redis::cmd("HSET");
        cmd.arg(&self.witness.keys()[0]);
        for (field, value) in receipt["result"]["state"].as_object().unwrap() {
            cmd.arg(field).arg(
                value
                    .as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| value.to_string()),
            );
        }
        cmd.arg("last_op")
            .arg(receipt["id"].as_str().unwrap())
            .arg(format!("op:{}", receipt["id"].as_str().unwrap()))
            .arg(receipt.to_string());
        cmd.query_async::<i64>(&mut c).await.unwrap();
    }
    async fn proofs(&self) -> (Inspection, Vec<String>) {
        let before = valkey_bytes(&self.store).await;
        let mut inspector = ScheduleInspector::connect(&self.store.config)
            .await
            .unwrap();
        let inspection = inspector
            .inspect_prepared(&self.witness, self.deadline)
            .await
            .unwrap();
        assert_eq!(
            valkey_bytes(&self.store).await,
            before,
            "EVAL_RO changed Valkey"
        );
        let mut clock = ScheduleClient::connect(&self.store.config).await.unwrap();
        let now = clock.server_time_ms().await.unwrap();
        let mut c = self.store.connection().await;
        let replay: Vec<String> = redis::cmd("EVAL")
            .arg(SCHEDULE_LUA)
            .arg(self.witness.keys().len() + self.witness.queue_keys().len())
            .arg(self.witness.keys())
            .arg(self.witness.queue_keys())
            .arg(self.witness.as_bytes())
            .arg(self.witness.digest())
            .arg(uuid::Uuid::new_v4().to_string())
            .arg(now + 30_000)
            .query_async(&mut c)
            .await
            .unwrap();
        assert_eq!(
            valkey_bytes(&self.store).await,
            before,
            "A replay changed Valkey"
        );
        (inspection, replay)
    }
    async fn check(&self, label: &str, receipt: &Value, admitted: bool) {
        self.install(receipt).await;
        let (inspection, replay) = self.proofs().await;
        let inspection_matches = if admitted {
            matches!(inspection, Inspection::Proven(_))
        } else {
            matches!(inspection, Inspection::Uncertain { .. })
        };
        let expected = if admitted {
            vec!["ALREADY", "scheduled"]
        } else {
            vec!["INVARIANT"]
        };
        assert!(
            inspection_matches && replay == expected,
            "{label}: inspector={inspection:?}, A replay={replay:?}"
        );
    }
    async fn corrupt_closes_global_gate(&self, receipt: &Value) {
        self.install(receipt).await;
        self.db.seed(&self.store, "unrelated").await;
        let before = valkey_bytes(&self.store).await;
        let (inspection, replay) = self.proofs().await;
        let cold = self.db.dispatcher(&self.store.config).await;
        let blocked = cold.admit_execution().await.is_err();
        assert!(
            matches!(inspection, Inspection::Uncertain { .. })
                && replay == ["INVARIANT"]
                && blocked,
            "corrupt history: inspector={inspection:?}, A replay={replay:?}, cold policy blocked={blocked}"
        );
        assert!(
            schedule_store::is_blocked(&self.db.pool, &self.witness.keys()[0])
                .await
                .unwrap()
        );
        assert!(
            schedule_store::is_blocked(&self.db.pool, &self.witness.queue_keys()[0])
                .await
                .unwrap()
        );
        assert!(
            cold.dispatch_next().await.is_err(),
            "unrelated shared-queue publication must stop"
        );
        drop(cold);
        let cold = self.db.dispatcher(&self.store.config).await;
        assert!(
            cold.admit_execution().await.is_err(),
            "persisted policy fence survives another cold coordinator"
        );
        assert_eq!(valkey_bytes(&self.store).await, before);
        assert_eq!(outcome(&self.db).await, None);
    }
}
// Compare raw values in canonical key/field order: DUMP hash iteration order
// can change during Valkey's incremental rehash even when EVAL_RO only reads.
async fn valkey_bytes(store: &Store) -> std::collections::BTreeMap<String, Vec<Vec<u8>>> {
    let mut c = store.connection().await;
    let keys: Vec<String> = redis::cmd("KEYS")
        .arg("*")
        .query_async(&mut c)
        .await
        .unwrap();
    let mut bytes = std::collections::BTreeMap::new();
    for key in keys {
        let kind: String = redis::cmd("TYPE")
            .arg(&key)
            .query_async(&mut c)
            .await
            .unwrap();
        let mut values: Vec<Vec<u8>> = match kind.as_str() {
            "hash" => {
                let mut fields: Vec<(Vec<u8>, Vec<u8>)> = redis::cmd("HGETALL")
                    .arg(&key)
                    .query_async(&mut c)
                    .await
                    .unwrap();
                fields.sort();
                fields
                    .into_iter()
                    .flat_map(|(field, value)| [field, value])
                    .collect()
            }
            "zset" => redis::cmd("ZRANGE")
                .arg(&key)
                .arg(0)
                .arg(-1)
                .arg("WITHSCORES")
                .query_async(&mut c)
                .await
                .unwrap(),
            "string" => vec![
                redis::cmd("GET")
                    .arg(&key)
                    .query_async(&mut c)
                    .await
                    .unwrap(),
            ],
            other => panic!("unexpected lineage fixture key type {other}"),
        };
        values.insert(0, kind.into_bytes());
        bytes.insert(key, values);
    }
    bytes
}

#[tokio::test]
async fn inspector_lineage_requires_canonical_uuid_tokens_and_operation_ids() {
    let f = LineageFixture::new("claim").await;
    let mut bad = f.receipt.clone();
    let mut token = bad["result"]["state"]["tok"].as_str().unwrap().to_owned();
    token.replace_range(0..1, "-");
    bad["result"]["state"]["tok"] = json!(token);
    f.corrupt_closes_global_gate(&bad).await;
    let canonical = "abcdef01-2345-6789-abcd-ef0123456789";
    for field in ["tok", "id"] {
        for (value, admitted) in [
            (canonical, true),
            ("-bcdef01-2345-6789-abcd-ef0123456789", false),
            ("abcdef012345-6789-abcd-ef0123456789", false),
            ("abcdef01_2345-6789-abcd-ef0123456789", false),
            ("abcdef01-2345-6789-abcd-ef012345678-", false),
            ("gbcdef01-2345-6789-abcd-ef0123456789", false),
            ("ABCDEF01-2345-6789-abcd-ef0123456789", false),
            ("abcdef0123456789abcdef0123456789", false),
            ("abcdef01-2345-6789-abcd-ef0123456789-", false),
            ("00000000-0000-0000-0000-000000000000", false),
        ] {
            let mut op = f.receipt.clone();
            if field == "id" {
                op["id"] = json!(value);
            } else {
                op["result"]["state"][field] = json!(value);
            }
            f.check(&format!("{field}={value}"), &op, admitted).await;
        }
    }
}

#[tokio::test]
async fn inspector_lineage_mark_started_requires_positive_bounded_start() {
    let f = LineageFixture::new("mark_started").await;
    assert!(f.receipt["result"]["started_at_ms"].as_i64().unwrap() > 0);
    let mut bad = f.receipt.clone();
    bad["result"]["started_at_ms"] = json!(0);
    f.corrupt_closes_global_gate(&bad).await;
    for (start, admitted) in [
        (-1_i64, false),
        (1, false),
        (315_532_799_999, false),
        (315_532_800_000, true),
        (4_102_444_800_000, true),
        (4_102_444_800_001, false),
    ] {
        let mut op = f.receipt.clone();
        op["result"]["started_at_ms"] = json!(start);
        f.check(&format!("mark_started start={start}"), &op, admitted)
            .await;
    }
    f.check("actual positive mark_started", &f.receipt, true)
        .await;
}

#[tokio::test]
async fn inspector_lineage_preserves_zero_start_for_other_actual_b_kinds() {
    for kind in ["claim", "renew_nil_tenants", "scavenge"] {
        let f = LineageFixture::new(kind).await;
        assert_eq!(f.receipt["result"]["started_at_ms"], 0);
        f.check(kind, &f.receipt, true).await;
        let mut positive = f.receipt.clone();
        positive["result"]["started_at_ms"] = json!(315_532_800_000_i64);
        f.check("known-schema positive history", &positive, true)
            .await;
        // One coherent active/released mismatch, not a replay of the depth inventory.
        let mut bad = f.receipt.clone();
        bad["kind"] = json!(if kind == "scavenge" {
            "claim"
        } else {
            "scavenge"
        });
        f.check("operation disposition", &bad, false).await;
    }
}
