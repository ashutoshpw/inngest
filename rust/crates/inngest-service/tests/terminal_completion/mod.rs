//! Primary C service/SQLite/native boundary. These use genuine registered SDK
//! proposals, never caller completion data or conditional terminal fixtures.
use super::*;
use inngest_service::schedule_dispatch::effect_dispatch::TerminalDispatchResult;
use sqlx::Row;

async fn completion(
    f: &Fixture,
    d: &EffectDispatcher,
) -> inngest_service::schedule_dispatch::effect_dispatch::OwnedSdkProposal {
    let owner = f.claim(d).await;
    let proposal = d.execute_owned_sdk(&owner, &f.config()).await.unwrap();
    assert!(matches!(
        proposal.response().disposition,
        SdkDisposition::StepRun(_)
    ));
    assert!(matches!(
        d.continue_owned_sdk(proposal).await.unwrap(),
        OperationDispatchResult::Confirmed { owner: None, .. }
    ));
    let owner = confirmed_owner(d.claim_next().await.unwrap());
    let proposal = d.execute_owned_sdk(&owner, &f.config()).await.unwrap();
    assert!(
        matches!(
            proposal.response().disposition,
            SdkDisposition::RunComplete(_)
        ),
        "actual replay must complete"
    );
    proposal
}
async fn count(f: &Fixture, table: &str) -> i64 {
    sqlx::query_scalar(match table {
        "function_finishes" => "SELECT count(*) FROM function_finishes",
        "native_finalizations" => "SELECT count(*) FROM native_finalizations",
        _ => panic!("unknown count table"),
    })
    .fetch_one(&f.db.pool)
    .await
    .unwrap()
}

// Authoring gate: absent C path can lose the obligation between native T1 and
// SQL T2 or send an internal child with public event normalization. Existing
// native/DATA fixtures do not exercise the actual sealed SDK proposal writer.
// The owning assertion compares real SQL/native/SDK observations; no prod seam.
#[tokio::test]
async fn genuine_completed_t1_t2_t3_t4_delivers_internal_child_and_suppresses_recursion() {
    let f = Fixture::start("internal-source").await;
    let d = f.dispatcher().await;
    let proposal = completion(&f, &d).await;
    let raw = match &proposal.response().disposition {
        SdkDisposition::RunComplete(v) => format!("{v:?}"),
        _ => unreachable!(),
    };
    let result = d.complete_owned_sdk(proposal).await.unwrap();
    assert!(
        matches!(result, TerminalDispatchResult::Reconciled { .. }),
        "{result:?}"
    );
    assert_eq!(count(&f, "function_finishes").await, 1);
    assert_eq!(count(&f, "native_finalizations").await, 1);
    let row = sqlx::query("SELECT payload,match_evidence,reconciled_at FROM native_finalizations")
        .fetch_one(&f.db.pool)
        .await
        .unwrap();
    assert!(row.get::<Option<String>, _>("reconciled_at").is_some());
    let terminal: Value = serde_json::from_str(&row.get::<String, _>("payload")).unwrap();
    assert_eq!(terminal["status"], "Completed");
    assert_eq!(
        terminal["finish_output"], "{\"answer\":42,\"complete\":true}",
        "actual SDK {raw}"
    );
    let evidence: Value = serde_json::from_str(&row.get::<String, _>("match_evidence")).unwrap();
    let scheduled: Vec<_> = evidence["matches"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|m| m["disposition"]["kind"] == "scheduled")
        .collect();
    assert_eq!(
        scheduled.len(),
        1,
        "first T2 must inspect actual lifecycle registration"
    );
    let selected = scheduled[0];
    assert_eq!(selected["matching_trigger_indices"], json!([0]));
    let child: Value =
        serde_json::from_str(selected["disposition"]["source_payload"].as_str().unwrap()).unwrap();
    assert_eq!(child["v"], 2);
    assert_eq!(
        child["provenance"]["parent_run_id"],
        f.source.identity.run_id
    );
    let event: Value = serde_json::from_str(child["event_json"].as_str().unwrap()).unwrap();
    assert_eq!(event["name"], "inngest/function.finished");
    assert_eq!(event["user"], Value::Null);
    let pending: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_operation_intents WHERE state='pending'")
            .fetch_one(&f.db.pool)
            .await
            .unwrap();
    assert_eq!(pending, 0);
    let mut conn = f.store.connection().await;
    let state: bool = redis::cmd("EXISTS")
        .arg(format!("{{estate:{}}}:meta", f.source.identity.run_id))
        .query_async(&mut conn)
        .await
        .unwrap();
    assert!(!state, "actual cleanup removes parent metadata");
    let dispatch_started = std::time::Instant::now();
    let dispatched = d.dispatch_next().await;
    let elapsed_ms = dispatch_started.elapsed().as_millis();
    let proven = matches!(dispatched, Ok(DispatchResult::Proven { .. }));
    let mut diagnostic = Value::Null;
    if !proven || std::env::var_os("M2_SKIP_DIAGNOSTICS_DIR").is_some() {
        eprintln!("C_LIFECYCLE_SINGLE_DISPATCH_RESULT {dispatched:?}; elapsed_ms={elapsed_ms}");
        diagnostic = match tokio::time::timeout(Duration::from_secs(2), async {
            let raw = selected["disposition"]["source_payload"].as_str().unwrap();
            let source = native_step_state::terminal::InternalSourceV2::from_bytes(
                raw.as_bytes(),
                &format!("{:x}", Sha256::digest(raw.as_bytes())),
            )
            .unwrap();
            let mut clock = native_step_state::schedule::ScheduleClient::connect(&f.store.config)
                .await
                .unwrap();
            let data = inngest_service::internal_child::prepare_internal_child(
                &source,
                clock.server_time_ms().await.unwrap(),
            )
            .unwrap();
            additional::skipped_child_observation(&f, &source, data.witness()).await
        })
        .await
        {
            Ok(v) => v,
            Err(_) => json!({"diagnostic_timeout":true}),
        };
        let record = json!({"case":"genuine_lifecycle_child","dispatch":format!("{dispatched:?}"),"elapsed_ms":elapsed_ms,"observation":diagnostic});
        eprintln!("C_LIFECYCLE_DIAGNOSTIC {record}");
        if let Some(dir) = std::env::var_os("M2_SKIP_DIAGNOSTICS_DIR") {
            let dir = PathBuf::from(dir);
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(
                dir.join(format!(
                    "lifecycle-{}-{}.json",
                    std::process::id(),
                    f.source.identity.run_id
                )),
                record.to_string(),
            )
            .unwrap();
        }
    }
    assert!(
        proven,
        "genuine lifecycle expected single child dispatch Proven; got {dispatched:?}; elapsed_ms={elapsed_ms}; observation={diagnostic}"
    );
    assert_eq!(d.reconcile().await.unwrap(), 1);
    let proposal = completion(&f, &d).await;
    assert_eq!(proposal.owner().run_id(), child["identity"]["runId"]);
    let result = d.complete_owned_sdk(proposal).await.unwrap();
    assert!(
        matches!(result, TerminalDispatchResult::Reconciled { .. }),
        "{result:?}"
    );
    assert_eq!(count(&f, "function_finishes").await, 2);
    assert_eq!(count(&f, "native_finalizations").await, 2);
    let children: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM native_outbox WHERE json_extract(payload,'$.v')=2",
    )
    .fetch_one(&f.db.pool)
    .await
    .unwrap();
    assert_eq!(
        children, 1,
        "recursive completion cannot publish another child"
    );
    assert!(d.admit_execution().await.unwrap().is_some());
}

// Authoring gate: successful RAISE(IGNORE) can otherwise mint confirmed T2
// despite missing physical writes. Assert atomic rollback with actual T1 still
// Pending0, then restore trigger and recover the same operation after restart.
#[tokio::test]
async fn ignored_t2_writes_preserve_pending_t1_and_recover_exact_payload() {
    for (name, sql) in [
        (
            "finish",
            "CREATE TRIGGER ignore_c BEFORE INSERT ON function_finishes BEGIN SELECT RAISE(IGNORE); END",
        ),
        (
            "status",
            "CREATE TRIGGER ignore_c BEFORE UPDATE OF status ON native_run_status WHEN NEW.status='completed' BEGIN SELECT RAISE(IGNORE); END",
        ),
        (
            "event",
            "CREATE TRIGGER ignore_c BEFORE INSERT ON events BEGIN SELECT RAISE(IGNORE); END",
        ),
        (
            "journal",
            "CREATE TRIGGER ignore_c BEFORE UPDATE ON native_operation_intents WHEN OLD.kind='terminal_intent' BEGIN SELECT RAISE(IGNORE); END",
        ),
    ] {
        let f = Fixture::start("internal-source").await;
        let d = f.dispatcher().await;
        let proposal = completion(&f, &d).await;
        sqlx::query(sql).execute(&f.db.pool).await.unwrap();
        assert!(
            d.complete_owned_sdk(proposal).await.is_err(),
            "{name}: no incomplete T2 token"
        );
        assert_eq!(count(&f, "function_finishes").await, 0, "{name}");
        assert_eq!(count(&f, "native_finalizations").await, 0, "{name}");
        let row=sqlx::query("SELECT state,revision,operation_payload,operation_sha256 FROM native_operation_intents WHERE kind='terminal_intent'").fetch_one(&f.db.pool).await.unwrap();
        assert_eq!(row.get::<String, _>("state"), "pending");
        assert_eq!(row.get::<i64, _>("revision"), 0);
        let bytes: Vec<u8> = row.get("operation_payload");
        let sha: String = row.get("operation_sha256");
        assert_eq!(format!("{:x}", Sha256::digest(&bytes)), sha);
        assert!(d.admit_execution().await.is_err());
        sqlx::query("DROP TRIGGER ignore_c")
            .execute(&f.db.pool)
            .await
            .unwrap();
        let cold = f.dispatcher().await;
        let out = cold.recover_terminal().await.unwrap();
        assert!(
            matches!(out, TerminalDispatchResult::Reconciled { .. }),
            "{name}: {out:?}"
        );
        let actual: Vec<u8> = sqlx::query_scalar(
            "SELECT operation_payload FROM native_operation_intents WHERE kind='terminal_intent'",
        )
        .fetch_one(&f.db.pool)
        .await
        .unwrap();
        assert_eq!(actual, bytes, "no new T1 on restart");
        assert_eq!(count(&f, "function_finishes").await, 1);
        assert_eq!(count(&f, "native_finalizations").await, 1);
    }
}

// Authoring gate: a durable receipt after T2 must remain in admission inventory
// even with no Pending T1; successful native cleanup is insufficient for T4.
// Registry changes after T2 cannot change child identities/config/evidence.
#[tokio::test]
async fn t4_ignored_cas_retains_receipt_inventory_and_never_rematches_registration() {
    for trigger in [
        "CREATE TRIGGER ignore_c BEFORE UPDATE OF reconciled_at ON native_finalizations BEGIN SELECT RAISE(IGNORE); END",
        "CREATE TRIGGER ignore_c BEFORE UPDATE ON native_operation_intents WHEN OLD.kind='finalize_cleanup' BEGIN SELECT RAISE(IGNORE); END",
    ] {
        let f = Fixture::start("internal-source").await;
        let d = f.dispatcher().await;
        let proposal = completion(&f, &d).await;
        sqlx::query(trigger).execute(&f.db.pool).await.unwrap();
        assert!(d.complete_owned_sdk(proposal).await.is_err());
        let at: Option<String> =
            sqlx::query_scalar("SELECT reconciled_at FROM native_finalizations")
                .fetch_one(&f.db.pool)
                .await
                .unwrap();
        assert!(
            at.is_none(),
            "T4 receipt and original cleanup CAS must roll back together"
        );
        let before: String = sqlx::query_scalar("SELECT match_evidence FROM native_finalizations")
            .fetch_one(&f.db.pool)
            .await
            .unwrap();
        let child: Vec<u8> =
            sqlx::query_scalar("SELECT run_id FROM native_run_status WHERE status='queued'")
                .fetch_one(&f.db.pool)
                .await
                .unwrap();
        sqlx::query("UPDATE functions SET config='{}'")
            .execute(&f.db.pool)
            .await
            .unwrap();
        let cold = f.dispatcher().await;
        assert!(
            cold.admit_execution().await.is_err(),
            "failed T4 CAS is still an obligation"
        );
        sqlx::query("DROP TRIGGER ignore_c")
            .execute(&f.db.pool)
            .await
            .unwrap();
        let cold = f.dispatcher().await;
        let out = cold.recover_terminal().await.unwrap();
        assert!(
            matches!(
                out,
                TerminalDispatchResult::Idle | TerminalDispatchResult::Reconciled { .. }
            ),
            "{out:?}"
        );
        let after: String = sqlx::query_scalar("SELECT match_evidence FROM native_finalizations")
            .fetch_one(&f.db.pool)
            .await
            .unwrap();
        assert_eq!(after, before);
        let actual: Vec<u8> =
            sqlx::query_scalar("SELECT run_id FROM native_run_status WHERE status='queued'")
                .fetch_one(&f.db.pool)
                .await
                .unwrap();
        assert_eq!(actual, child);
        let pending: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_finalizations WHERE reconciled_at IS NULL",
        )
        .fetch_one(&f.db.pool)
        .await
        .unwrap();
        assert_eq!(pending, 0);
        assert!(cold.admit_execution().await.unwrap().is_some());
    }
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
mod process_faults;

mod transport_faults;

mod additional;

mod values;

mod repair;
