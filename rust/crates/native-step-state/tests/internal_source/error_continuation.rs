//! Error origins across source versions, real claims, Retry and cold history.
use super::*;
use native_step_state::{
    continuation::OrdinaryStepRun,
    error_continuation::{ContinuationKind, ErrorCheckpoint},
    retry::*,
};
#[test]
fn error_reader_public_internal_and_large_sources_progress_with_cold_history() {
    for (v2, wide) in [(false, false), (true, false), (true, true)] {
        rt().block_on(async {
            let (_, w, f) = retry_reader_source(v2, wide);
            let source = ValidatedSource::new(f.clone(), &w).unwrap();
            let store = Store::new();
            retry_reader_seed(&store, &w).await;
            let mut q = QueueClient::connect(&store.config).await.unwrap();
            let (claim, owner) = retry_reader_claim(&store, &mut q, &source).await;
            let mark = q.prepare_mark_started(&owner).await.unwrap();
            let outcome = q.apply(&mark, &mut store.policy()).await;
            let owner = mark.owner(&outcome).unwrap();
            let error = q
                .prepare_error_continue(
                    &owner,
                    ErrorCheckpoint {
                        id: "failed",
                        raw_error: None,
                        negotiated_request_version: 2,
                        metadata_delta: 0,
                    },
                )
                .await
                .unwrap();
            assert_eq!(
                error.continuation_kind(),
                Some(ContinuationKind::ErrorCheckpoint)
            );
            let outcome = q.apply(&error, &mut store.policy()).await;
            assert!(matches!(outcome, QueueOutcome::Applied(_)), "{outcome:?}");
            let (next_claim, next) = retry_reader_claim(&store, &mut q, &source).await;
            assert!(q.authorize_http(&next, &mut store.policy()).await.unwrap());
            let actual = item(&mut store.connection(), next.item_id());
            assert_eq!(actual["data"]["kind"], "edge-error");
            assert_eq!(actual["data"]["atts"], 0);
            let retry = q
                .prepare_retry(
                    &next,
                    RetryFacts {
                        reason: RetryReason::Infrastructure,
                        requested_at_ms: 1,
                        negotiated_request_version: None,
                    },
                )
                .await
                .unwrap();
            assert!(matches!(
                q.apply(&retry, &mut store.policy()).await,
                QueueOutcome::Applied(_)
            ));
            let (again_claim, again) = retry_reader_claim(&store, &mut q, &source).await;
            let success = q
                .prepare_continue(
                    &again,
                    OrdinaryStepRun {
                        id: "caught",
                        raw_data: Some(b"true"),
                        negotiated_request_version: 2,
                        metadata_delta: 0,
                    },
                )
                .await
                .unwrap();
            assert_eq!(
                success.continuation_kind(),
                Some(ContinuationKind::OrdinarySuccess)
            );
            assert!(matches!(
                q.apply(&success, &mut store.policy()).await,
                QueueOutcome::Applied(_)
            ));
            let before = dumps(&mut store.connection());
            drop(q);
            let mut cold = OperationInspector::connect(&store.config).await.unwrap();
            for old in [
                &claim,
                &mark,
                &error,
                &next_claim,
                &retry,
                &again_claim,
                &success,
            ] {
                assert_eq!(old.stored().envelope().source, f);
                let loaded =
                    PreparedQueueOperation::from_bytes(old.as_bytes(), old.digest()).unwrap();
                assert_eq!(loaded.as_bytes(), old.as_bytes());
                assert!(
                    matches!(
                        cold.inspect_operation(loaded.stored()).await.unwrap(),
                        OperationInspection::Proven(_)
                    ),
                    "error cold history v2={v2} wide={wide}: {}",
                    old.id()
                );
            }
            assert_eq!(before, dumps(&mut store.connection()));
        });
    }
}
