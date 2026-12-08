use super::*;
// Authoring gate: transport loss after actual apply must be distinguished from
// absence. Native effect tests do not exercise the service's durable fence and
// atomic SQL obligations; no fake receipt, authority or callback sequencing.
#[tokio::test]
async fn lost_successful_t1_and_cleanup_replies_allow_only_positive_bookkeeping() {
    for mode in ["t_terminal_lost_ack", "t_cleanup_lost_ack"] {
        let f = Fixture::start("internal-source").await;
        let proxy = Proxy::start(f.store.config.address, mode);
        let d = f.db.dispatcher(&proxy.config(&f.store)).await;
        let proposal = completion(&f, &d).await;
        let result = d.complete_owned_sdk(proposal).await.unwrap();
        assert!(proxy.reached.load(Ordering::SeqCst));
        assert!(
            matches!(
                result,
                TerminalDispatchResult::Durable { .. } | TerminalDispatchResult::Reconciled { .. }
            ),
            "{mode}: {result:?}"
        );
        let frame = proxy.captured.lock().unwrap().clone().unwrap();
        let n = std::str::from_utf8(&frame[2])
            .unwrap()
            .parse::<usize>()
            .unwrap();
        let raw = &frame[3 + n];
        let sha = std::str::from_utf8(&frame[4 + n]).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(raw)), sha);
        let stored: Vec<u8> = sqlx::query_scalar(
            "SELECT operation_payload FROM native_operation_intents WHERE operation_sha256=?",
        )
        .bind(sha)
        .fetch_one(&f.db.pool)
        .await
        .unwrap();
        assert_eq!(&stored, raw, "exact EVAL payload survives lost reply");
        assert_eq!(count(&f, "function_finishes").await, 1);
        assert_eq!(count(&f, "native_finalizations").await, 1);
        assert!(d.admit_execution().await.is_err());
        assert!(d.claim_next().await.is_err());
        assert!(d.dispatch_next().await.is_err());
        let cold = f.dispatcher().await;
        let result = cold.recover_terminal().await.unwrap();
        assert!(
            matches!(
                result,
                TerminalDispatchResult::Durable { .. } | TerminalDispatchResult::Idle
            ),
            "{result:?}"
        );
        assert!(
            cold.admit_execution().await.is_err(),
            "positive bookkeeping never clears a durable incident fence"
        );
        assert_eq!(f.sdk.post_count(), 2);
    }
}
// Authoring gate: partial cleanup can remove all Go state yet fail before its
// permanent receipt. Every diagnostic write is forced to fail; only the real
// precommitted journal can preserve the restart fence. The two boundaries are
// GoDelete complete and dequeue complete, not duplicate native effect matrices.
#[tokio::test]
async fn cleanup_partial_boundaries_survive_all_failed_sql_diagnostics_and_restart() {
    for mode in ["t_cleanup_partial_delete", "t_cleanup_partial_dequeue"] {
        let f = Fixture::start("internal-source").await;
        let proxy = Proxy::start(f.store.config.address, mode);
        let dir = tempfile::tempdir().unwrap();
        let mut child = super::process_faults::transport_child(&f, &proxy, dir.path());
        proxy.wait_reached().await;
        // At this point actual T2 is committed and original cleanup is Pending0.
        sqlx::query("CREATE TRIGGER deny_diag_insert BEFORE INSERT ON native_recovery_blocks BEGIN SELECT RAISE(ABORT,'diagnostics unavailable'); END").execute(&f.db.pool).await.unwrap();
        sqlx::query("CREATE TRIGGER deny_diag_halt BEFORE UPDATE OF recovery_halt ON native_operation_intents WHEN NEW.recovery_halt IS NOT NULL BEGIN SELECT RAISE(ABORT,'diagnostics unavailable'); END").execute(&f.db.pool).await.unwrap();
        sqlx::query("CREATE TRIGGER deny_diag_outbox BEFORE UPDATE OF recovery_halt ON native_outbox WHEN NEW.recovery_halt IS NOT NULL BEGIN SELECT RAISE(ABORT,'diagnostics unavailable'); END").execute(&f.db.pool).await.unwrap();
        proxy.release.store(true, Ordering::SeqCst);
        super::process_faults::wait_file(&dir.path().join("ack"), Some(&mut child.child)).await;
        assert!(dir.path().join("memory-closed").exists());
        assert!(
            std::fs::read_to_string(dir.path().join("ack"))
                .unwrap()
                .starts_with("Err(")
        );
        child.child.kill().unwrap();
        let exit = child.child.wait().unwrap();
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(exit.signal(), Some(9));
        let (state, revision): (String, i64) = sqlx::query_as(
            "SELECT state,revision FROM native_operation_intents WHERE kind='finalize_cleanup'",
        )
        .fetch_one(&f.db.pool)
        .await
        .unwrap();
        assert_eq!((state, revision), ("pending".into(), 0));
        let blocks: i64 = sqlx::query_scalar("SELECT count(*) FROM native_recovery_blocks")
            .fetch_one(&f.db.pool)
            .await
            .unwrap();
        assert_eq!(blocks, 0, "all diagnostics failed");
        let at: Option<String> =
            sqlx::query_scalar("SELECT reconciled_at FROM native_finalizations")
                .fetch_one(&f.db.pool)
                .await
                .unwrap();
        assert!(at.is_none());
        let captured = proxy.captured.lock().unwrap().clone().unwrap();
        let keys = std::str::from_utf8(&captured[2])
            .unwrap()
            .parse::<usize>()
            .unwrap();
        assert_eq!(keys, 37);
        let mut native = f.store.connection().await;
        let exists: i64 = redis::cmd("EXISTS")
            .arg(&captured[3 + 12])
            .query_async(&mut native)
            .await
            .unwrap();
        assert_eq!(
            exists, 0,
            "GoDelete happened, so missing metadata is not cleanup proof"
        );
        let cold = f.dispatcher().await;
        assert!(cold.admit_execution().await.is_err());
        // Admit another real public event into SQL. Runtime mutation remains global.
        let event = json!({"id":"unrelated-after-partial","name":f.source.event.name,"data":{},"ts":1700000000000i64});
        let response = f
            .app
            .router()
            .oneshot(
                Request::post("/e/events")
                    .header("content-type", "application/json")
                    .body(Body::from(event.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        for _ in 0..2 {
            let cold = f.dispatcher().await;
            assert!(cold.admit_execution().await.is_err());
            assert!(cold.dispatch_next().await.is_err());
            assert!(cold.claim_next().await.is_err());
            assert!(cold.scavenge_next().await.is_err());
            assert!(cold.recover_terminal().await.is_err());
        }
        assert_eq!(f.sdk.post_count(), 2);
        assert_eq!(count(&f, "function_finishes").await, 1);
    }
}
// Authoring gate: completion must use the same actual reservation/controller;
// an observed owner, equal SQL bytes or a second dispatcher cannot consume it.
// An abandoned reservation spends its run's ownership (no further SDK call
// under it) without closing the controller other runs share.
#[tokio::test]
async fn completion_rejects_foreign_dispatcher_and_abandoned_reservation() {
    let f = Fixture::start("internal-source").await;
    let original = f.dispatcher().await;
    let proposal = completion(&f, &original).await;
    let owner = proposal.owner().clone();
    let foreign = f.dispatcher().await;
    assert!(foreign.complete_owned_sdk(proposal).await.is_err());
    assert!(
        original.admit_execution().await.unwrap().is_some(),
        "foreign consumption drops original guard without closing other runs"
    );
    assert!(matches!(
        original.execute_owned_sdk(&owner, &f.config()).await,
        Err(OwnedSdkError::Refused)
    ));
    assert_eq!(f.sdk.post_count(), 2);
    assert_eq!(count(&f, "native_finalizations").await, 0);
    let f = Fixture::start("internal-source").await;
    let d = f.dispatcher().await;
    let proposal = completion(&f, &d).await;
    let owner = proposal.owner().clone();
    drop(proposal);
    assert!(d.admit_execution().await.unwrap().is_some());
    assert!(matches!(
        d.execute_owned_sdk(&owner, &f.config()).await,
        Err(OwnedSdkError::Refused)
    ));
    assert_eq!(f.sdk.post_count(), 2);
    assert_eq!(count(&f, "native_finalizations").await, 0);
}
