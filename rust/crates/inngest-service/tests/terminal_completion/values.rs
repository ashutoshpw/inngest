use super::*;
// Authoring gate: actual SDK wire representations must reach C without .json()
// normalization. No proxy response is synthesized. JS cannot emit a raw bigint;
// raw bigint/receiver rounding is qualified separately in matcher DATA tests.
#[tokio::test]
async fn actual_sdk_undefined_null_json_string_and_number_representations_reach_c() {
    for (mode, expected, finish) in [
        ("terminal-value-empty", "RawJson", "null"),
        ("terminal-value-null", "RawJson", "null"),
        ("terminal-value-text", "RawJson", "\"actual SDK text\""),
        ("terminal-value-number", "RawJson", "[9007199254740992]"),
    ] {
        let f = Fixture::start(mode).await;
        let d = f.dispatcher().await;
        let proposal = completion(&f, &d).await;
        let disposition = format!("{:?}", proposal.response().disposition);
        // This test helper only observes an actual proposal, never constructs one.
        let representation = match &proposal.response().disposition {
            SdkDisposition::RunComplete(sdk_transport::sdk_response::ParsedOutput::Empty) => {
                "Empty"
            }
            SdkDisposition::RunComplete(sdk_transport::sdk_response::ParsedOutput::RawJson(_)) => {
                "RawJson"
            }
            other => panic!("unexpected actual SDK representation: {other:?}"),
        };
        assert_eq!(
            representation, expected,
            "{mode}: actual observed {disposition:?}"
        );
        assert!(matches!(
            d.complete_owned_sdk(proposal).await.unwrap(),
            TerminalDispatchResult::Reconciled { .. }
        ));
        let payload: String = sqlx::query_scalar("SELECT payload FROM native_finalizations")
            .fetch_one(&f.db.pool)
            .await
            .unwrap();
        let terminal: Value = serde_json::from_str(&payload).unwrap();
        assert_eq!(terminal["output"]["representation"], expected);
        assert_eq!(terminal["finish_output"], finish);
        assert_ne!(terminal["output"]["representation"], "Absent");
    }
}
// Authoring gate: cancellation of real C after native T1 must not consume the
// invocation guard or allow another effect. Original exact pending journal is
// recoverable; this does not invent new send permission for an armed operation.
#[tokio::test]
async fn caller_cancelled_c_closes_guard_and_cold_recovers_original_t1() {
    let f = Fixture::start("internal-source").await;
    let proxy = Proxy::start(f.store.config.address, "t_terminal_after_apply");
    let d = f.db.dispatcher(&proxy.config(&f.store)).await;
    let proposal = completion(&f, &d).await;
    let writer = d.clone();
    let task = tokio::spawn(async move { writer.complete_owned_sdk(proposal).await });
    proxy.wait_reached().await;
    let end = tokio::time::Instant::now() + Duration::from_millis(500);
    while !proxy.after_prepare_time.load(Ordering::SeqCst) {
        assert!(tokio::time::Instant::now() < end);
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    proxy.release.store(true, Ordering::SeqCst);
    assert!(d.admit_execution().await.is_err());
    let bytes: Vec<u8> = sqlx::query_scalar(
        "SELECT operation_payload FROM native_operation_intents WHERE kind='terminal_intent'",
    )
    .fetch_one(&f.db.pool)
    .await
    .unwrap();
    assert_eq!(count(&f, "native_finalizations").await, 0);
    let cold = f.dispatcher().await;
    assert!(matches!(
        cold.recover_terminal().await.unwrap(),
        TerminalDispatchResult::Reconciled { .. }
    ));
    let actual: Vec<u8> = sqlx::query_scalar(
        "SELECT operation_payload FROM native_operation_intents WHERE kind='terminal_intent'",
    )
    .fetch_one(&f.db.pool)
    .await
    .unwrap();
    assert_eq!(actual, bytes);
    assert_eq!(f.sdk.post_count(), 2);
}
// Authoring gate: T2 receipt survives without a cleanup journal. An expired
// original SDK tuple grants no cleanup; real finalizing scavenge must be
// journaled/proved first, without mark-started/HTTP or resetting SQL terminal.
#[tokio::test]
async fn expired_sdk_owner_cold_recovery_uses_finalizing_scavenge_journal() {
    let f = Fixture::start("internal-source").await;
    let proxy = Proxy::start(f.store.config.address, "t_cleanup_before_journal");
    let d = f.db.dispatcher(&proxy.config(&f.store)).await;
    let proposal = completion(&f, &d).await;
    let writer = d.clone();
    let task = tokio::spawn(async move { writer.complete_owned_sdk(proposal).await });
    proxy.wait_reached().await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    proxy.release.store(true, Ordering::SeqCst);
    let (raw,sha):(Vec<u8>,String)=sqlx::query_as("SELECT operation_payload,operation_sha256 FROM native_operation_intents WHERE kind='terminal_intent'").fetch_one(&f.db.pool).await.unwrap();
    let original = native_step_state::operation::StoredOperation::from_bytes(&raw, &sha).unwrap();
    let expiry = original.envelope().semantic.owner_expiry_ms.unwrap();
    let receipt: String = sqlx::query_scalar("SELECT payload FROM native_finalizations")
        .fetch_one(&f.db.pool)
        .await
        .unwrap();
    let cold = f.dispatcher().await;
    assert!(cold.admit_execution().await.unwrap().is_none());
    support::wait_expiry(&f.store, expiry).await;
    let result = cold.recover_terminal().await.unwrap();
    assert!(
        matches!(result, TerminalDispatchResult::Reconciled { .. }),
        "{result:?}"
    );
    let scav: Vec<u8> = sqlx::query_scalar(
        "SELECT operation_payload FROM native_operation_intents WHERE kind='scavenge'",
    )
    .fetch_one(&f.db.pool)
    .await
    .unwrap();
    let op: Value = serde_json::from_slice(&scav).unwrap();
    let mutation: Value =
        serde_json::from_str(op["semantic"]["mutation"].as_str().unwrap()).unwrap();
    assert!(mutation["finalizing"].is_object());
    let after: String = sqlx::query_scalar("SELECT payload FROM native_finalizations")
        .fetch_one(&f.db.pool)
        .await
        .unwrap();
    assert_eq!(receipt, after);
    assert_eq!(f.sdk.post_count(), 2);
    assert!(cold.admit_execution().await.unwrap().is_some());
}
