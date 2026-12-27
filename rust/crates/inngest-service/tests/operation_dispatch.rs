//! Primary service ownership boundary. Actual dispatcher, file-backed SQLite,
//! authenticated pinned Valkey and RESP/process faults. Native owns Go effects;
//! SQL owns CAS/retention. These cases own service authority and ordering.
use inngest_service::{
    operation_store::{self, OperationKind, OperationState},
    schedule_dispatch::effect_dispatch::{DispatchResult, OperationDispatchResult},
};
use native_step_state::{operation::StoredOperation, schedule::PreparedScheduleV1};
use serde_json::Value;
use sqlx::{Connection, sqlite::SqliteConnectOptions};
use std::{
    sync::atomic::Ordering,
    time::{Duration, Instant},
};
mod support;
use support::*;
#[test]
fn dispatcher_process_child() {
    process_child();
}

async fn scheduled() -> (Store, Database, i64) {
    let store = Store::start().await;
    let db = Database::open(&store).await;
    let id = db.seed(&store, "operation").await;
    let dispatcher = db.dispatcher(&store.config).await;
    assert_eq!(
        dispatcher.dispatch_next().await.unwrap(),
        DispatchResult::Proven { outbox_id: id }
    );
    assert_eq!(dispatcher.reconcile().await.unwrap(), 1);
    (store, db, id)
}
async fn pending(db: &Database) -> operation_store::OperationSnapshot {
    let mut rows = operation_store::pending_operations(&db.pool).await.unwrap();
    assert_eq!(rows.len(), 1);
    rows.remove(0)
}
async fn witness(db: &Database, id: i64) -> PreparedScheduleV1 {
    let (bytes, hash): (String, String) =
        sqlx::query_as("SELECT prepared_payload, prepared_sha256 FROM native_outbox WHERE id = ?")
            .bind(id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    PreparedScheduleV1::from_bytes(bytes.as_bytes(), &hash).unwrap()
}
async fn journal(db: &Database) -> Vec<(String, String, i64, Option<String>)> {
    sqlx::query_as("SELECT operation_id, state, revision, supersedes FROM native_operation_intents ORDER BY rowid")
        .fetch_all(&db.pool).await.unwrap()
}
async fn native_receipt_bytes(store: &Store, operation: &StoredOperation) -> Vec<u8> {
    let run = source(1_800_000_000_000).identity.run_id;
    redis::cmd("HGET")
        .arg(format!("{{estate:{run}}}:native:run:{run}"))
        .arg(format!("op:{}", operation.envelope().operation_id))
        .query_async(&mut store.connection().await)
        .await
        .unwrap()
}
async fn native_receipt(store: &Store, operation: &StoredOperation) -> Value {
    serde_json::from_slice(&native_receipt_bytes(store, operation).await).unwrap()
}

// Independent wire boundary: capture exactly what EVAL receives while its
// committed original row is still pending. Expectations are physical SQL bytes
// and the server's actual receipt, never a second call to the same serializer.
#[tokio::test]
async fn exact_original_sql_eval_receipt_and_four_kind_owner_lifecycle() {
    let (store, db, _) = scheduled().await;
    let proxy = Proxy::start(store.config.address, "b_pause");
    let dispatcher = db.dispatcher(&proxy.config(&store)).await;
    let sending = dispatcher.clone();
    let call = tokio::spawn(async move { sending.claim_next().await });
    proxy.wait_reached().await;
    let original = pending(&db).await;
    assert_eq!(original.revision(), 0);
    assert_eq!(original.state(), OperationState::Pending);
    assert_eq!(original.supersedes(), None);
    let captured = proxy.captured.lock().unwrap().clone().unwrap();
    assert_eq!(captured[16], original.operation().as_bytes());
    assert_eq!(captured[17], original.operation().sha256().as_bytes());
    let (bytes, hash): (Vec<u8>, String) =
        sqlx::query_as("SELECT operation_payload, operation_sha256 FROM native_operation_intents")
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(captured[16], bytes);
    assert_eq!(captured[17], hash.as_bytes());
    proxy.release.store(true, Ordering::SeqCst);
    let owner = confirmed_owner(call.await.unwrap().unwrap());
    let raw_receipt = native_receipt_bytes(&store, original.operation()).await;
    let receipt: Value = serde_json::from_slice(&raw_receipt).unwrap();
    if let Some(dir) = std::env::var_os("COORDINATOR_EVIDENCE_DIR") {
        let dir = std::path::PathBuf::from(dir).join("exact-wire");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("sql-operation.bin"), &bytes).unwrap();
        std::fs::write(dir.join("sql-sha256.txt"), &hash).unwrap();
        std::fs::write(dir.join("eval.resp"), encode(&captured)).unwrap();
        std::fs::write(dir.join("server-receipt.json"), &raw_receipt).unwrap();
    }
    assert_eq!(receipt["digest"], hash);
    assert_eq!(receipt["id"], original.operation().envelope().operation_id);
    assert_eq!(receipt["result"]["state"]["tok"], owner.state().tok);
    assert!(
        operation_store::pending_operations(&db.pool)
            .await
            .unwrap()
            .is_empty()
    );
    // The borrowed original is unchanged after positive SQL reconciliation.
    assert_eq!(original.revision(), 0);
    assert_eq!(original.state(), OperationState::Pending);
    let owner = confirmed_owner(dispatcher.mark_started(&owner).await.unwrap());
    let status: String = sqlx::query_scalar("SELECT status FROM native_run_status")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(status, "running");
    let owner = confirmed_owner(dispatcher.renew(&owner).await.unwrap());
    let rows = journal(&db).await;
    assert_eq!(rows.len(), 3);
    assert!(rows.iter().all(|r| r.1 == "proven" && r.2 == 1));
    // An older captured tuple is data only; current authority is checked by the
    // real native preparation and cannot use historical ALREADY as permission.
    drop(dispatcher);
    drop(proxy);
    wait_expiry(&store, owner.state().exp).await;
    let dispatcher = db.dispatcher(&store.config).await;
    assert!(matches!(
        dispatcher.scavenge_next().await.unwrap(),
        OperationDispatchResult::Confirmed { owner: None, .. }
    ));
    assert_eq!(journal(&db).await.len(), 4);
}

#[tokio::test]
async fn lost_native_ack_reconciles_original_before_next_b_and_recovers_historical_owner() {
    let (store, db, _) = scheduled().await;
    let proxy = Proxy::start(store.config.address, "b_lost_ack");
    let dispatcher = db.dispatcher(&proxy.config(&store)).await;
    assert!(matches!(
        dispatcher.claim_next().await.unwrap(),
        OperationDispatchResult::Unresolved
    ));
    let original = pending(&db).await;
    assert_eq!(original.state(), OperationState::Pending);
    assert!(
        native_receipt(&store, original.operation())
            .await
            .is_object()
    );
    drop(dispatcher);
    drop(proxy);
    // INSERT guard verifies ordering at the real SQL boundary. A second B may
    // arm only once the lost-ack predecessor's reconciliation is committed.
    sqlx::query("CREATE TRIGGER next_b_requires_reconciled BEFORE INSERT ON native_operation_intents WHEN EXISTS(SELECT 1 FROM native_operation_intents WHERE state = 'pending') BEGIN SELECT RAISE(ABORT, 'unreconciled predecessor'); END")
        .execute(&db.pool).await.unwrap();
    let restarted = db.dispatcher(&store.config).await;
    let owner = confirmed_owner(restarted.recover_operation().await.unwrap());
    assert_eq!(journal(&db).await[0].1, "proven");
    confirmed_owner(restarted.renew(&owner).await.unwrap());
    assert_eq!(journal(&db).await.len(), 2);
    assert_eq!(original.revision(), 0);
}

#[tokio::test]
async fn first_start_projection_rolls_back_with_journal_and_recovers_atomically() {
    let (store, db, _) = scheduled().await;
    let dispatcher = db.dispatcher(&store.config).await;
    let owner = confirmed_owner(dispatcher.claim_next().await.unwrap());
    sqlx::query("CREATE TRIGGER fail_projection BEFORE UPDATE OF status ON native_run_status WHEN NEW.status = 'running' BEGIN SELECT RAISE(ABORT, 'injected projection failure'); END")
        .execute(&db.pool).await.unwrap();
    assert!(dispatcher.mark_started(&owner).await.is_err());
    let original = pending(&db).await;
    assert_eq!(
        original.operation().envelope().kind,
        OperationKind::MarkStarted
    );
    assert_eq!(original.revision(), 0);
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT status FROM native_run_status")
            .fetch_one(&db.pool)
            .await
            .unwrap(),
        "queued"
    );
    assert!(
        native_receipt(&store, original.operation()).await["result"]["started_at_ms"]
            .as_i64()
            .unwrap()
            > 0
    );
    assert!(
        dispatcher.recover_operation().await.is_err(),
        "closed incidents never reconcile"
    );
    sqlx::query("DROP TRIGGER fail_projection")
        .execute(&db.pool)
        .await
        .unwrap();
    drop(dispatcher);
    let restarted = db.dispatcher(&store.config).await;
    confirmed_owner(restarted.recover_operation().await.unwrap());
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT status FROM native_run_status")
            .fetch_one(&db.pool)
            .await
            .unwrap(),
        "running"
    );
    assert!(
        operation_store::pending_operations(&db.pool)
            .await
            .unwrap()
            .is_empty()
    );
}

// A complete service fault matrix, not another native Go-effect matrix: every
// case starts after A completion and holds an actual independent SQLite writer
// across all post-effect halt/block writes, then kills the child process.
#[tokio::test]
async fn partial_b_all_failed_sql_diagnostics_process_death_blocks_unindexed_and_unrelated() {
    async fn case(mode: &'static str, action: &str) {
        let (store, db, id) = scheduled().await;
        if action == "scavenge" {
            let dispatcher = db.dispatcher(&store.config).await;
            let owner = confirmed_owner(dispatcher.claim_next().await.unwrap());
            drop(dispatcher);
            wait_expiry(&store, owner.state().exp).await;
        }
        let proxy = Proxy::start(store.config.address, mode);
        let mut child = Process::start(&db, &proxy.config(&store), action, true);
        proxy.wait_reached().await;
        let original = pending(&db).await;
        let mut writer =
            sqlx::SqliteConnection::connect_with(&SqliteConnectOptions::new().filename(&db.path))
                .await
                .unwrap();
        let tx = writer.begin_with("BEGIN IMMEDIATE").await.unwrap();
        proxy.release.store(true, Ordering::SeqCst);
        assert!(child.result().await.starts_with("Err("));
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM native_recovery_blocks")
                .fetch_one(&db.pool)
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            pending(&db).await,
            original,
            "failed diagnostics must retain exact precommitted intent"
        );
        assert_eq!(
            sqlx::query_scalar::<_, String>("SELECT outcome FROM native_outbox WHERE id = ?")
                .bind(id)
                .fetch_one(&db.pool)
                .await
                .unwrap(),
            "applied"
        );
        let w = witness(&db, id).await;
        if matches!(
            mode,
            "b_partial_ready" | "b_partial_scav" | "b_partial_started"
        ) {
            let member: Option<f64> = redis::cmd("ZSCORE")
                .arg(format!(
                    "{{queue}}:queue:sorted:{}",
                    source(1_800_000_000_000).identity.function_id
                ))
                .arg(w.item_id())
                .query_async(&mut store.connection().await)
                .await
                .unwrap();
            assert_eq!(member, None, "ready discovery cannot find partial work");
        }
        drop(child); // actual kill, bounded helper waits, no graceful reconciliation
        tx.rollback().await.unwrap();
        drop(proxy);
        let unrelated = db.seed(&store, "unrelated").await;
        // A WAIT must not conceal the later B partial operation.
        if mode == "b_partial_item" {
            let _unrelated_prepared = db.prepared(&store).await;
        }
        let mut restart = Process::start(&db, &store.config, "admit", false);
        let observed = restart.result().await;
        assert!(
            observed.starts_with("Err("),
            "{mode}: restart admitted hidden B intent: {observed}"
        );
        drop(restart);
        let dispatcher = db.dispatcher(&store.config).await;
        assert!(dispatcher.claim_next().await.is_err());
        assert!(dispatcher.dispatch_next().await.is_err());
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM native_recovery_blocks")
                .fetch_one(&db.pool)
                .await
                .unwrap(),
            2
        );
        assert_eq!(
            sqlx::query_scalar::<_, Option<String>>(
                "SELECT outcome FROM native_outbox WHERE id = ?"
            )
            .bind(unrelated)
            .fetch_one(&db.pool)
            .await
            .unwrap(),
            None
        );
        let rows = journal(&db).await;
        assert_eq!(
            rows.last().unwrap().0,
            original.operation().envelope().operation_id
        );
        assert_eq!(rows.last().unwrap().1, "halted");
    }
    tokio::join!(
        case("b_partial_item", "claim"),
        case("b_partial_ready", "claim"),
        case("b_partial_scav", "claim"),
        case("b_partial_started", "mark"),
        case("b_partial_scavenge", "scavenge")
    );
}

#[tokio::test]
async fn fresh_prewrite_classes_require_same_client_time_and_exclude_deadline_and_failed_time() {
    async fn case(mode: &'static str, resolves: bool) {
        let (store, db, _) = scheduled().await;
        let proxy = Proxy::start(store.config.address, mode);
        let dispatcher = db.dispatcher(&proxy.config(&store)).await;
        let result = dispatcher.claim_next().await.unwrap();
        assert_eq!(
            matches!(result, OperationDispatchResult::NoEffects { .. }),
            resolves,
            "{mode}: {result:?}"
        );
        let rows = journal(&db).await;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].1, if resolves { "no_effects" } else { "pending" });
        assert_eq!(rows[0].2, if resolves { 1 } else { 0 });
        let w = witness(&db, 1).await;
        let exists: bool = redis::cmd("HEXISTS")
            .arg(&w.keys()[0])
            .arg(format!("op:{}", rows[0].0))
            .query_async(&mut store.connection().await)
            .await
            .unwrap();
        assert!(!exists, "fault-injected prewrite class cannot mutate");
        if !resolves {
            assert!(dispatcher.admit_execution().await.unwrap().is_none());
        }
    }
    // Protocol-class faults are injected before first write on the authenticated
    // actual server after normal preflight. No native proof is supplied by tests.
    tokio::join!(
        case("b_negative_STALE", true),
        case("b_negative_BUSY", true),
        case("b_negative_NO_RECORD", true),
        case("b_negative_FOREIGN", true),
        case("b_negative_NOT_DUE", true),
        case("b_negative_CONFLICT", true),
        case("b_negative_PREFLIGHT", true),
        case("b_negative_DEADLINE", false),
        case("b_negative_time_failed", false)
    );
}

#[tokio::test]
async fn cancellation_retains_original_and_only_expired_controlled_carry_can_send() {
    let (store, db, _) = scheduled().await;
    let proxy = Proxy::start(store.config.address, "b_delay");
    let dispatcher = db.dispatcher(&proxy.config(&store)).await;
    let copy = dispatcher.clone();
    let call = tokio::spawn(async move { copy.claim_next().await });
    proxy.wait_reached().await;
    let original = pending(&db).await;
    call.abort();
    assert!(call.await.unwrap_err().is_cancelled());
    assert!(dispatcher.admit_execution().await.unwrap().is_none());
    let captured = proxy.captured.lock().unwrap().clone().unwrap();
    drop(dispatcher);
    drop(proxy);
    let restarted = db.dispatcher(&store.config).await;
    assert!(matches!(
        restarted.recover_operation().await.unwrap(),
        OperationDispatchResult::Waiting
    ));
    assert_eq!(pending(&db).await, original);
    wait_expiry(&store, original.operation().envelope().send_deadline_ms).await;
    let mut cmd = redis::cmd("EVAL");
    for arg in captured.iter().skip(1) {
        cmd.arg(arg);
    }
    let result: Vec<String> = cmd
        .query_async(&mut store.connection().await)
        .await
        .unwrap();
    assert_eq!(result, vec!["DEADLINE"]);
    confirmed_owner(restarted.recover_operation().await.unwrap());
    let rows = journal(&db).await;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].1, "superseded");
    assert_eq!(rows[1].1, "proven");
    assert_eq!(rows[1].3.as_deref(), Some(rows[0].0.as_str()));
    let (bytes, sha): (Vec<u8>, String) = sqlx::query_as("SELECT operation_payload, operation_sha256 FROM native_operation_intents WHERE supersedes IS NOT NULL")
        .fetch_one(&db.pool).await.unwrap();
    let replacement = StoredOperation::from_bytes(&bytes, &sha).unwrap();
    let a = original.operation().envelope();
    let b = replacement.envelope();
    assert_eq!(a.source, b.source);
    assert_eq!(a.prestate, b.prestate);
    assert_eq!(a.semantic, b.semantic);
    assert_ne!(a.operation_id, b.operation_id);
    assert!(b.send_deadline_ms > a.send_deadline_ms);
}

#[tokio::test]
async fn expired_renew_and_start_retire_only_through_linked_native_scavenge() {
    async fn case(started: bool) {
        let (store, db, _) = scheduled().await;
        let dispatcher = db.dispatcher(&store.config).await;
        let owner = confirmed_owner(dispatcher.claim_next().await.unwrap());
        drop(dispatcher);
        let proxy = Proxy::start(
            store.config.address,
            if started {
                "b_delay_mark"
            } else {
                "b_delay_renew"
            },
        );
        let dispatcher = db.dispatcher(&proxy.config(&store)).await;
        let result = if started {
            dispatcher.mark_started(&owner).await
        } else {
            dispatcher.renew(&owner).await
        }
        .unwrap();
        assert!(matches!(result, OperationDispatchResult::Unresolved));
        let original = pending(&db).await;
        drop(dispatcher);
        drop(proxy);
        wait_expiry(&store, owner.state().exp).await;
        let restarted = db.dispatcher(&store.config).await;
        assert!(matches!(
            restarted.recover_operation().await.unwrap(),
            OperationDispatchResult::Confirmed { owner: None, .. }
        ));
        let rows = journal(&db).await;
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[1].1, "superseded");
        assert_eq!(rows[2].1, "proven");
        assert_eq!(
            rows[2].3.as_deref(),
            Some(original.operation().envelope().operation_id.as_str())
        );
        let kind: String =
            sqlx::query_scalar("SELECT kind FROM native_operation_intents WHERE supersedes = ?")
                .bind(&original.operation().envelope().operation_id)
                .fetch_one(&db.pool)
                .await
                .unwrap();
        assert_eq!(kind, "scavenge");
        assert_eq!(
            sqlx::query_scalar::<_, String>("SELECT status FROM native_run_status")
                .fetch_one(&db.pool)
                .await
                .unwrap(),
            "queued"
        );
    }
    tokio::join!(case(false), case(true));
}

#[tokio::test]
async fn ignored_sql_insert_and_stale_owner_never_create_another_send() {
    let (store, db, _) = scheduled().await;
    sqlx::query("CREATE TRIGGER ignore_arm BEFORE INSERT ON native_operation_intents BEGIN SELECT RAISE(IGNORE); END")
        .execute(&db.pool).await.unwrap();
    let dispatcher = db.dispatcher(&store.config).await;
    assert!(dispatcher.claim_next().await.is_err());
    assert!(journal(&db).await.is_empty());
    sqlx::query("DROP TRIGGER ignore_arm")
        .execute(&db.pool)
        .await
        .unwrap();
    drop(dispatcher);
    let dispatcher = db.dispatcher(&store.config).await;
    let original = confirmed_owner(dispatcher.claim_next().await.unwrap());
    let current = confirmed_owner(dispatcher.renew(&original).await.unwrap());
    assert_ne!(original.state().tok, current.state().tok);
    assert!(matches!(
        dispatcher.mark_started(&original).await.unwrap(),
        OperationDispatchResult::Refused
    ));
    assert_eq!(journal(&db).await.len(), 2);
}

#[tokio::test]
async fn malformed_source_refuses_before_journal_or_eval() {
    async fn case(sql: &'static str) {
        let (store, db, _) = scheduled().await;
        sqlx::query(sql).execute(&db.pool).await.unwrap();
        let dispatcher = db.dispatcher(&store.config).await;
        assert!(dispatcher.claim_next().await.is_err());
        assert!(journal(&db).await.is_empty());
    }
    tokio::join!(
        case("UPDATE events SET event_name = 'foreign'"),
        case("UPDATE function_runs SET function_version = 2"),
        case("UPDATE native_run_status SET event_internal_id = zeroblob(16)")
    );
}

#[tokio::test]
async fn exact_replay_event_rows_still_allow_queue_claim() {
    let (store, db, _) = scheduled().await;
    sqlx::query("INSERT INTO events SELECT * FROM events")
        .execute(&db.pool)
        .await
        .unwrap();
    let dispatcher = db.dispatcher(&store.config).await;
    assert!(matches!(
        dispatcher.claim_next().await,
        Ok(OperationDispatchResult::Confirmed { owner: Some(_), .. })
    ));
    assert_eq!(journal(&db).await.len(), 1);
}

#[tokio::test]
async fn mismatched_duplicate_event_does_not_replace_the_pinned_source() {
    for pinned_row_last in [false, true] {
        let (store, db, _) = scheduled().await;
        let (event_id, event_name, event_data, event_user, event_v, event_ts): (
            String,
            String,
            String,
            String,
            Option<String>,
            String,
        ) = sqlx::query_as(
            "SELECT event_id, event_name, event_data, event_user, event_v, event_ts
             FROM events ORDER BY rowid LIMIT 1",
        )
        .fetch_one(&db.pool)
        .await
        .unwrap();
        let internal_id: Vec<u8> =
            sqlx::query_scalar("SELECT event_internal_id FROM native_run_status")
                .fetch_one(&db.pool)
                .await
                .unwrap();

        if pinned_row_last {
            sqlx::query("UPDATE events SET event_data = '{\"not\":\"pinned\"}'")
                .execute(&db.pool)
                .await
                .unwrap();
        }
        for _ in 0..40 {
            sqlx::query(
                "INSERT INTO events (internal_id, event_id, event_name, event_data, event_user, event_v, event_ts)
                 VALUES (?, ?, ?, '{\"not\":\"pinned\"}', ?, ?, ?)",
            )
            .bind(&internal_id)
            .bind(&event_id)
            .bind(&event_name)
            .bind(&event_user)
            .bind(&event_v)
            .bind(&event_ts)
            .execute(&db.pool)
            .await
            .unwrap();
        }
        if pinned_row_last {
            sqlx::query(
                "INSERT INTO events (internal_id, event_id, event_name, event_data, event_user, event_v, event_ts)
                 VALUES (?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(&internal_id)
            .bind(&event_id)
            .bind(&event_name)
            .bind(&event_data)
            .bind(&event_user)
            .bind(&event_v)
            .bind(&event_ts)
            .execute(&db.pool)
            .await
            .unwrap();
        }

        let row_count: i64 = sqlx::query_scalar("SELECT count(*) FROM events")
            .fetch_one(&db.pool)
            .await
            .unwrap();
        assert_eq!(row_count, if pinned_row_last { 42 } else { 41 });
        let dispatcher = db.dispatcher(&store.config).await;
        assert!(matches!(
            dispatcher.claim_next().await,
            Ok(OperationDispatchResult::Confirmed { owner: Some(_), .. })
        ));
        assert_eq!(journal(&db).await.len(), 1);
    }
}

#[tokio::test]
async fn owner_margin_refuses_without_arming() {
    let (store, db, _) = scheduled().await;
    let dispatcher = db.dispatcher(&store.config).await;
    let owner = confirmed_owner(dispatcher.claim_next().await.unwrap());
    // Actual expiry, no fabricated tuple or in-place deadline redraw.
    wait_expiry(&store, owner.state().exp - 6500).await;
    let before = journal(&db).await;
    let start = Instant::now();
    assert!(matches!(
        dispatcher.renew(&owner).await.unwrap(),
        OperationDispatchResult::Refused
    ));
    assert!(start.elapsed() < Duration::from_secs(6));
    assert_eq!(journal(&db).await, before);
}

#[tokio::test]
async fn positive_receipt_needs_confirmed_sql_before_unrelated_a_or_next_b() {
    let (store, db, _) = scheduled().await;
    let proxy = Proxy::start(store.config.address, "b_lost_ack");
    let dispatcher = db.dispatcher(&proxy.config(&store)).await;
    assert!(matches!(
        dispatcher.claim_next().await.unwrap(),
        OperationDispatchResult::Unresolved
    ));
    let original = pending(&db).await;
    drop(dispatcher);
    drop(proxy);
    let unrelated = db.seed(&store, "unrelated").await;
    let mut writer =
        sqlx::SqliteConnection::connect_with(&SqliteConnectOptions::new().filename(&db.path))
            .await
            .unwrap();
    let tx = writer.begin_with("BEGIN IMMEDIATE").await.unwrap();
    let dispatcher = db.dispatcher(&store.config).await;
    assert!(dispatcher.dispatch_next().await.is_err());
    assert_eq!(pending(&db).await, original);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT attempts FROM native_outbox WHERE id = ?")
            .bind(unrelated)
            .fetch_one(&db.pool)
            .await
            .unwrap(),
        0
    );
    assert!(dispatcher.claim_next().await.is_err());
    tx.rollback().await.unwrap();
    drop(dispatcher);
    // Explicit restart can inspect the permanent receipt and commit its exact
    // original CAS. Only then does the unrelated schedule publish.
    let restarted = db.dispatcher(&store.config).await;
    assert_eq!(
        restarted.dispatch_next().await.unwrap(),
        DispatchResult::Proven {
            outbox_id: unrelated
        }
    );
    assert_eq!(journal(&db).await[0].1, "proven");
}

#[tokio::test]
async fn abandoned_confirmed_arm_ack_process_restart_waits_without_rearming() {
    let (store, db, _) = scheduled().await;
    let proxy = Proxy::start(store.config.address, "b_delay");
    let child = Process::start(&db, &proxy.config(&store), "claim", true);
    proxy.wait_reached().await;
    let original = pending(&db).await;
    // EVAL is intercepted BEFORE forwarding. SQL insertion COMMIT was already
    // acknowledged to the dispatcher. Killing abandons that acknowledgement;
    // this is NOT an injected SQL COMMIT reply loss.
    drop(child);
    drop(proxy);
    let restarted = db.dispatcher(&store.config).await;
    assert!(matches!(
        restarted.claim_next().await.unwrap(),
        OperationDispatchResult::Waiting
    ));
    assert!(matches!(
        restarted.recover_operation().await.unwrap(),
        OperationDispatchResult::Waiting
    ));
    assert_eq!(pending(&db).await, original);
    assert_eq!(journal(&db).await.len(), 1);
}

#[tokio::test]
async fn invalid_success_reply_closes_memory_before_any_receipt_reconciliation() {
    let (store, db, _) = scheduled().await;
    let proxy = Proxy::start(store.config.address, "b_invalid_reply");
    let dispatcher = db.dispatcher(&proxy.config(&store)).await;
    assert!(dispatcher.claim_next().await.is_err());
    assert!(dispatcher.recover_operation().await.is_err());
    assert!(dispatcher.dispatch_next().await.is_err());
    assert_eq!(journal(&db).await[0].1, "halted");
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM native_recovery_blocks")
            .fetch_one(&db.pool)
            .await
            .unwrap(),
        2
    );
}

#[tokio::test]
async fn actual_metadata_identifier_key_corruption_is_not_sql_or_native_authority() {
    let (store, db, id) = scheduled().await;
    let w = witness(&db, id).await;
    let mut identifier: Value = serde_json::from_str(w.metadata().get("id").unwrap()).unwrap();
    identifier["key"] = Value::String("foreign-key".into());
    let (): () = redis::cmd("HSET")
        .arg(&w.keys()[3])
        .arg("id")
        .arg(identifier.to_string())
        .query_async(&mut store.connection().await)
        .await
        .unwrap();
    let dispatcher = db.dispatcher(&store.config).await;
    assert!(dispatcher.claim_next().await.is_err());
    assert!(
        journal(&db).await.is_empty(),
        "data-valid source does not bless corrupted actual metadata"
    );
}

#[tokio::test]
async fn sql_lifecycle_at_arm_never_resets_finished_progress() {
    async fn case(finish: bool) {
        let (store, db, _) = scheduled().await;
        let dispatcher = db.dispatcher(&store.config).await;
        let owner = confirmed_owner(dispatcher.claim_next().await.unwrap());
        if finish {
            sqlx::query("INSERT INTO function_finishes(run_id,status,output) SELECT run_id,'completed','null' FROM native_run_status")
                .execute(&db.pool).await.unwrap();
        } else {
            sqlx::query("UPDATE native_run_status SET status = 'completed'")
                .execute(&db.pool)
                .await
                .unwrap();
        }
        let before = journal(&db).await;
        assert!(matches!(
            dispatcher.mark_started(&owner).await.unwrap(),
            OperationDispatchResult::Unresolved
        ));
        assert_eq!(journal(&db).await, before);
        assert_eq!(
            sqlx::query_scalar::<_, String>("SELECT status FROM native_run_status")
                .fetch_one(&db.pool)
                .await
                .unwrap(),
            if finish { "queued" } else { "completed" }
        );
    }
    tokio::join!(case(false), case(true));
}

#[tokio::test]
async fn delayed_scavenge_uses_exact_controlled_carry_after_deadline() {
    let (store, db, _) = scheduled().await;
    let dispatcher = db.dispatcher(&store.config).await;
    let owner = confirmed_owner(dispatcher.claim_next().await.unwrap());
    drop(dispatcher);
    wait_expiry(&store, owner.state().exp).await;
    let proxy = Proxy::start(store.config.address, "b_delay_scavenge");
    let dispatcher = db.dispatcher(&proxy.config(&store)).await;
    assert!(matches!(
        dispatcher.scavenge_next().await.unwrap(),
        OperationDispatchResult::Unresolved
    ));
    let original = pending(&db).await;
    assert_eq!(
        original.operation().envelope().kind,
        OperationKind::Scavenge
    );
    drop(dispatcher);
    drop(proxy);
    wait_expiry(&store, original.operation().envelope().send_deadline_ms).await;
    let restarted = db.dispatcher(&store.config).await;
    assert!(matches!(
        restarted.recover_operation().await.unwrap(),
        OperationDispatchResult::Confirmed { owner: None, .. }
    ));
    let rows = journal(&db).await;
    assert_eq!(rows[1].1, "superseded");
    assert_eq!(rows[2].1, "proven");
    assert_eq!(
        rows[2].3.as_deref(),
        Some(original.operation().envelope().operation_id.as_str())
    );
    let (bytes, sha): (Vec<u8>, String) = sqlx::query_as("SELECT operation_payload, operation_sha256 FROM native_operation_intents WHERE supersedes = ?")
        .bind(&original.operation().envelope().operation_id).fetch_one(&db.pool).await.unwrap();
    let replacement = StoredOperation::from_bytes(&bytes, &sha).unwrap();
    assert_eq!(
        replacement.envelope().prestate,
        original.operation().envelope().prestate
    );
    assert_eq!(
        replacement.envelope().semantic,
        original.operation().envelope().semantic
    );
}

// Recovery import fixture: native async factory captures real owned prestate,
// then only its immutable send deadline is shortened through the public native
// codec/catalog. Normal service preparation uses exact owner expiry. This case
// qualifies recovery of a valid shorter window; it grants no service fresh send.
#[tokio::test]
async fn shortened_owned_send_deadline_waits_for_actual_owner_expiry_before_retirement() {
    use native_step_state::{
        operation_inspect::{OperationInspection, OperationInspector},
        queue::{PreparedQueueOperation, QueueClient, QueueOutcome},
    };
    async fn case(started: bool) {
        let (store, db, _) = scheduled().await;
        let dispatcher = db.dispatcher(&store.config).await;
        let owner = confirmed_owner(dispatcher.claim_next().await.unwrap());
        drop(dispatcher);
        let (bytes, sha): (Vec<u8>, String) = sqlx::query_as("SELECT operation_payload, operation_sha256 FROM native_operation_intents WHERE kind = 'claim'")
            .fetch_one(&db.pool).await.unwrap();
        let original_claim = StoredOperation::from_bytes(&bytes, &sha).unwrap();
        let mut inspector = OperationInspector::connect(&store.config).await.unwrap();
        let OperationInspection::Proven(proof) =
            inspector.inspect_operation(&original_claim).await.unwrap()
        else {
            panic!("actual claim receipt absent")
        };
        let native_owner = PreparedQueueOperation::from_bytes(&bytes, &sha)
            .unwrap()
            .owner(&QueueOutcome::Already(proof.result().clone()))
            .unwrap();
        let mut queue = QueueClient::connect(&store.config).await.unwrap();
        let actual = if started {
            queue.prepare_mark_started(&native_owner).await.unwrap()
        } else {
            queue.prepare_renew(&native_owner).await.unwrap()
        };
        let now = queue.server_time_ms().await.unwrap();
        let mut envelope = actual.stored().envelope().clone();
        envelope.send_deadline_ms = now + 1000;
        let short = StoredOperation::new(envelope).unwrap();
        PreparedQueueOperation::from_bytes(short.as_bytes(), short.sha256()).unwrap();
        let arm = operation_store::arm(
            &db.pool,
            &short,
            &operation_store::AdmissionInput {
                observed_at_ms: now,
                schedule: operation_store::ScheduleAdmission::Applied,
            },
        )
        .await
        .unwrap();
        let operation_store::ArmResult::Inserted(ack) = arm else {
            panic!("import arm not inserted")
        };
        let original = ack.snapshot().clone();
        drop(ack); // abandoned confirmed SQL acknowledgement, no injected reply loss
        wait_expiry(&store, short.envelope().send_deadline_ms).await;
        assert!(queue.server_time_ms().await.unwrap() < owner.state().exp);
        let restarted = db.dispatcher(&store.config).await;
        assert!(matches!(
            restarted.recover_operation().await.unwrap(),
            OperationDispatchResult::Waiting
        ));
        assert_eq!(pending(&db).await, original);
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM native_recovery_blocks")
                .fetch_one(&db.pool)
                .await
                .unwrap(),
            0
        );
        assert!(restarted.admit_execution().await.unwrap().is_none());
        wait_expiry(&store, owner.state().exp).await;
        assert!(matches!(
            restarted.recover_operation().await.unwrap(),
            OperationDispatchResult::Confirmed { owner: None, .. }
        ));
        assert_eq!(journal(&db).await[1].1, "superseded");
        assert_eq!(
            journal(&db).await[2].3.as_deref(),
            Some(short.envelope().operation_id.as_str())
        );
    }
    tokio::join!(case(false), case(true));
}

#[tokio::test]
async fn sql_only_unrelated_a_preparation_does_not_corrupt_proven_pending_b() {
    let (store, db, _) = scheduled().await;
    let proxy = Proxy::start(store.config.address, "b_lost_ack");
    let dispatcher = db.dispatcher(&proxy.config(&store)).await;
    assert!(matches!(
        dispatcher.claim_next().await.unwrap(),
        OperationDispatchResult::Unresolved
    ));
    let original = pending(&db).await;
    let _unrelated = db.seed(&store, "unrelated").await;
    // Real public SQL-only A preparation runs outside the coordinator. It sends
    // no EVAL and is not evidence that B armed through an unresolved A gate.
    let prepared = db.prepared(&store).await;
    drop(dispatcher);
    drop(proxy);
    let restarted = db.dispatcher(&store.config).await;
    let owner = confirmed_owner(restarted.recover_operation().await.unwrap());
    assert_eq!(journal(&db).await[0].1, "proven");
    assert_eq!(
        journal(&db).await[0].0,
        original.operation().envelope().operation_id
    );
    assert!(restarted.admit_execution().await.unwrap().is_none());
    assert_eq!(
        restarted.dispatch_next().await.unwrap(),
        DispatchResult::Waiting
    );
    assert!(matches!(
        restarted.renew(&owner).await.unwrap(),
        OperationDispatchResult::Waiting
    ));
    let pending_a = inngest_service::schedule_store::pending_prepared(&db.pool, 33)
        .await
        .unwrap();
    assert_eq!(pending_a.len(), 1);
    assert_eq!(pending_a[0].id, prepared.claim().id);
    assert_eq!(pending_a[0].prepared.sha256(), prepared.witness().digest());
}

#[tokio::test]
async fn finish_after_arm_is_preserved_when_native_start_proof_reconciles() {
    let (store, db, _) = scheduled().await;
    let dispatcher = db.dispatcher(&store.config).await;
    let owner = confirmed_owner(dispatcher.claim_next().await.unwrap());
    drop(dispatcher);
    let proxy = Proxy::start(store.config.address, "b_pause_mark");
    let dispatcher = db.dispatcher(&proxy.config(&store)).await;
    let copy = dispatcher.clone();
    let call = tokio::spawn(async move { copy.mark_started(&owner).await });
    proxy.wait_reached().await;
    let original = pending(&db).await;
    sqlx::query("INSERT INTO function_finishes(run_id,status,output) SELECT run_id,'completed','null' FROM native_run_status")
        .execute(&db.pool).await.unwrap();
    sqlx::query("UPDATE native_run_status SET status = 'completed'")
        .execute(&db.pool)
        .await
        .unwrap();
    proxy.release.store(true, Ordering::SeqCst);
    assert!(call.await.unwrap().is_err());
    assert!(
        native_receipt(&store, original.operation()).await["result"]["started_at_ms"]
            .as_i64()
            .unwrap()
            > 0
    );
    assert_eq!(pending(&db).await, original);
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT status FROM native_run_status")
            .fetch_one(&db.pool)
            .await
            .unwrap(),
        "completed"
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM function_finishes")
            .fetch_one(&db.pool)
            .await
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn combined_a_b_inventory_overflow_wins_over_positive_receipt() {
    let (store, db, _) = scheduled().await;
    let proxy = Proxy::start(store.config.address, "b_lost_ack");
    let dispatcher = db.dispatcher(&proxy.config(&store)).await;
    assert!(matches!(
        dispatcher.claim_next().await.unwrap(),
        OperationDispatchResult::Unresolved
    ));
    let original = pending(&db).await;
    drop(dispatcher);
    drop(proxy);
    let mut clock = native_step_state::schedule::ScheduleClient::connect(&store.config)
        .await
        .unwrap();
    let now = clock.server_time_ms().await.unwrap();
    // Actual canonical A recipes, no EVAL and no fabricated effect evidence.
    // Thirty-two A plus one retained B exceeds the shared 32-obligation cap.
    for n in 0..32 {
        let mut source = source(now);
        source.identity.run_id = format!("01JQDAE4RQF8MBCR55T5AK4K{n:02}");
        let w = native_step_state::schedule::prepare(&source, now).unwrap();
        sqlx::query("INSERT INTO native_outbox(account_id,workspace_id,dedupe_key,kind,payload,prepared_payload,prepared_sha256,claim_token,claim_until_ms) VALUES (?,?,?,'schedule_run',?,?,?,?,?)")
            .bind(&source.identity.account_id).bind(&source.identity.env_id).bind(format!("schedule:{}", source.identity.run_id))
            .bind(String::from_utf8(source.to_bytes().unwrap()).unwrap()).bind(std::str::from_utf8(w.as_bytes()).unwrap()).bind(w.digest())
            .bind(uuid::Uuid::new_v4().to_string()).bind(now + 30_000).execute(&db.pool).await.unwrap();
    }
    let restarted = db.dispatcher(&store.config).await;
    assert!(restarted.recover_operation().await.is_err());
    assert_eq!(
        pending(&db).await,
        original,
        "overflow cannot reconcile through an unadmitted inventory"
    );
}

#[tokio::test]
async fn owner_cutoff_bounds_classification_and_queued_mutex_wait_before_safety_margin() {
    let (store, db, _) = scheduled().await;
    let dispatcher = db.dispatcher(&store.config).await;
    let owner = confirmed_owner(dispatcher.claim_next().await.unwrap());
    drop(dispatcher);
    wait_expiry(&store, owner.state().exp - 8500).await;
    let expiry = owner.state().exp;
    let proxy = Proxy::start(store.config.address, "b_partial_started");
    // Five-second driver busy timeout makes the two-second SQL outer deadline
    // and the shorter owner cutoff observable; the shared fast read pool alone
    // would fail each write in 200ms and never exercise cutoff cancellation.
    let late_pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(2)
        .connect_with(
            SqliteConnectOptions::new()
                .filename(&db.path)
                .busy_timeout(Duration::from_secs(5)),
        )
        .await
        .unwrap();
    let dispatcher =
        inngest_service::schedule_dispatch::effect_dispatch::EffectDispatcher::connect(
            late_pool.clone(),
            &proxy.config(&store),
        )
        .await
        .unwrap();
    let copy = dispatcher.clone();
    let call = tokio::spawn(async move { copy.mark_started(&owner).await });
    proxy.wait_reached().await;
    let original = pending(&db).await;
    let mut writer =
        sqlx::SqliteConnection::connect_with(&SqliteConnectOptions::new().filename(&db.path))
            .await
            .unwrap();
    let tx = writer.begin_with("BEGIN IMMEDIATE").await.unwrap();
    let queued = dispatcher.clone();
    let waiter = tokio::spawn(async move { queued.admit_execution().await.map(|v| v.is_some()) });
    let start = Instant::now();
    proxy.release.store(true, Ordering::SeqCst);
    assert!(call.await.unwrap().is_err());
    assert!(waiter.await.unwrap().is_err());
    assert!(
        start.elapsed() < Duration::from_secs(4),
        "owned classification cannot use the generic six-second budget past its owner margin"
    );
    let mut clock = native_step_state::schedule::ScheduleClient::connect(&store.config)
        .await
        .unwrap();
    assert!(
        expiry - clock.server_time_ms().await.unwrap() >= 4800,
        "cutoff must preserve five seconds with bounded scheduling tolerance"
    );
    assert_eq!(pending(&db).await, original);
    assert!(dispatcher.claim_next().await.is_err());
    tx.rollback().await.unwrap();
    late_pool.close().await;
}

#[tokio::test]
async fn cancelling_unconfirmed_sql_arm_closes_before_another_inventory_can_admit() {
    let (store, db, _) = scheduled().await;
    let proxy = Proxy::start(store.config.address, "b_arm_pause");
    let arm_pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(2)
        .connect_with(
            SqliteConnectOptions::new()
                .filename(&db.path)
                .busy_timeout(Duration::from_secs(5)),
        )
        .await
        .unwrap();
    let dispatcher =
        inngest_service::schedule_dispatch::effect_dispatch::EffectDispatcher::connect(
            arm_pool.clone(),
            &proxy.config(&store),
        )
        .await
        .unwrap();
    let copy = dispatcher.clone();
    let call = tokio::spawn(async move { copy.claim_next().await });
    proxy.wait_reached().await; // read-only native preparation, BEFORE arming
    let mut writer =
        sqlx::SqliteConnection::connect_with(&SqliteConnectOptions::new().filename(&db.path))
            .await
            .unwrap();
    let tx = writer.begin_with("BEGIN IMMEDIATE").await.unwrap();
    proxy.release.store(true, Ordering::SeqCst);
    let end = Instant::now() + Duration::from_secs(1);
    while !proxy.after_prepare_time.load(Ordering::SeqCst) {
        assert!(Instant::now() < end, "arm-time native TIME never completed");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // The successful post-preparation TIME has reached the caller; SQLite's
    // independent writer holds arming's BEGIN IMMEDIATE below its outer deadline.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!call.is_finished());
    call.abort();
    assert!(call.await.unwrap_err().is_cancelled());
    assert!(
        dispatcher.admit_execution().await.is_err(),
        "dropped SQL acknowledgement cannot leave this process open"
    );
    assert!(dispatcher.dispatch_next().await.is_err());
    assert!(journal(&db).await.is_empty());
    tx.rollback().await.unwrap();
    arm_pool.close().await;
    drop(dispatcher);
    drop(proxy);
    // Explicit restart after the old SQLite worker has joined. This is a real
    // cancelled lock-wait, not injected loss of a committed SQL reply.
    let restarted = db.dispatcher(&store.config).await;
    confirmed_owner(restarted.claim_next().await.unwrap());
    assert_eq!(journal(&db).await.len(), 1);
}
