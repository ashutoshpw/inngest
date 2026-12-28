//! Real-Valkey checks for direct-only, per-slot mutation fences.
use native_step_state::{
    pause_store::{Pause, PauseIdentifier, PauseKeys, PauseStore, PauseStoreError},
    queue_item::Item,
    queue_store::{QueueError, QueueKeys, QueueStore},
    run_state::{
        CreateState, Identifier, MetadataUpdate, RunStateError, RunStateKeys, RunStateStore,
    },
};
use redis::aio::MultiplexedConnection;
use serde_json::{json, value::RawValue};
use std::time::Duration;
use ulid::Ulid;

mod common;
use common::valkey;

const NIL: &str = "00000000-0000-0000-0000-000000000000";
const RUN: &str = "01JAAAAAAAAAAAAAAAAAAAAAAA";
const ACCOUNT: &str = "33333333-3333-4333-8333-333333333333";
const FUNCTION: &str = "22222222-2222-4222-8222-222222222222";
const WORKSPACE: &str = "44444444-4444-4444-8444-444444444444";
const APP: &str = "55555555-5555-4555-8555-555555555555";
const TTL: Duration = Duration::from_secs(24 * 60 * 60);

fn identifier() -> Identifier {
    Identifier {
        run_id: RUN.into(),
        function_id: FUNCTION.into(),
        function_version: 3,
        event_id: "01JAAAAAAAAAAAAAAAAAAAAAAD".into(),
        event_ids: vec!["01JAAAAAAAAAAAAAAAAAAAAAAD".into()],
        account_id: ACCOUNT.into(),
        env_id: WORKSPACE.into(),
        app_id: APP.into(),
        ..Identifier::default()
    }
}

fn create_state() -> CreateState {
    CreateState {
        identifier: identifier(),
        events: vec![br#"{"name":"app/start","data":{},"ts":1735000000000}"#.to_vec()],
        request_version: -1,
        span_id: "span-1".into(),
        scheduled_at_ms: 1_735_000_000_000,
        ..CreateState::default()
    }
}

fn pause(id: &str) -> Pause {
    Pause {
        id: id.into(),
        workspace_id: WORKSPACE.into(),
        identifier: PauseIdentifier {
            run_id: RUN.into(),
            function_id: FUNCTION.into(),
            account_id: ACCOUNT.into(),
        },
        outgoing: "$trigger".into(),
        incoming: "wait".into(),
        step_name: "wait".into(),
        opcode: Some("WaitForEvent".into()),
        expires_ms: 1_735_003_600_000,
        event: Some("app/next".into()),
        expression: Some("true".into()),
        group_id: "group-1".into(),
        metadata: json!({}),
        ..Pause::default()
    }
}

fn queue_item(job_id: &str) -> Item {
    Item {
        job_id: Some(job_id.into()),
        env_id: WORKSPACE.into(),
        kind: "start".into(),
        identifier: identifier(),
        payload: Some(
            RawValue::from_string(r#"{"edge":{"incoming":"$trigger","outgoing":""}}"#.into())
                .unwrap(),
        ),
        ..Item::default()
    }
}

async fn pttl(connection: &mut MultiplexedConnection, key: String) -> i64 {
    redis::cmd("PTTL")
        .arg(key)
        .query_async(connection)
        .await
        .unwrap()
}

#[tokio::test]
async fn direct_fences_atomically_reject_mutations_and_preserve_cleanup_paths() {
    let mut valkey = valkey().await;

    let state_keys = RunStateKeys {
        prefix: "direct-fence-state-test".into(),
        sharded: true,
    };
    let state = RunStateStore::new_direct(valkey.connection.clone(), state_keys.clone());
    state.create(create_state()).await.unwrap();
    state.mark_run_fenced(&identifier(), TTL).await.unwrap();
    assert!(state.run_is_fenced(&identifier()).await.unwrap());
    assert!(pttl(&mut valkey.connection, state_keys.run_fence(RUN)).await > 0);
    assert!(
        pttl(
            &mut valkey.connection,
            state_keys.idempotency_fence(&identifier())
        )
        .await
            > 0
    );

    // Simulate a crash after the first (run-slot) SET. Even without the
    // account-slot idempotency marker, new run state cannot pass its NEW Lua
    // script. Replaying the marker install fills in the missing slot.
    let _: i64 = redis::cmd("DEL")
        .arg(state_keys.idempotency_fence(&identifier()))
        .query_async(&mut valkey.connection)
        .await
        .unwrap();
    let mut partial_create = create_state();
    partial_create.identifier.key = "new-key-after-partial-fence".into();
    assert!(matches!(
        state.create(partial_create).await,
        Err(RunStateError::Fenced)
    ));
    assert!(state.run_is_fenced(&identifier()).await.unwrap());
    state.mark_run_fenced(&identifier(), TTL).await.unwrap();
    assert!(
        pttl(
            &mut valkey.connection,
            state_keys.idempotency_fence(&identifier())
        )
        .await
            > 0
    );

    assert!(matches!(
        state.save_step(FUNCTION, RUN, "late", b"null", 0).await,
        Err(RunStateError::Fenced)
    ));
    assert!(matches!(
        state.save_pending(FUNCTION, RUN, &["late".into()]).await,
        Err(RunStateError::Fenced)
    ));
    assert!(matches!(
        state
            .update_metadata(
                RUN,
                MetadataUpdate {
                    force_step_plan: true,
                    request_version: 1,
                    started_at_ms: 1_735_000_000_001,
                    has_ai: false,
                }
            )
            .await,
        Err(RunStateError::Fenced)
    ));
    assert!(matches!(
        state.set_status(RUN, 0).await,
        Err(RunStateError::Fenced)
    ));
    assert!(matches!(
        state.increment_metadata_size(RUN, 10).await,
        Err(RunStateError::Fenced)
    ));

    let pause_keys = PauseKeys::new("direct-fence-pause-test");
    let pauses = PauseStore::new_direct(valkey.connection.clone(), pause_keys.clone());
    let saved_pause = pause("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa");
    pauses.save(saved_pause.clone()).await.unwrap();
    pauses.mark_run_fenced(RUN, TTL).await.unwrap();
    assert!(pauses.run_is_fenced(RUN).await.unwrap());
    assert!(pttl(&mut valkey.connection, pause_keys.run_fence(RUN)).await > 0);
    assert!(matches!(
        pauses
            .save(pause("bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"))
            .await,
        Err(PauseStoreError::Fenced)
    ));
    assert!(matches!(
        pauses.delete(&saved_pause).await,
        Err(PauseStoreError::Fenced)
    ));
    pauses.delete_for_cleanup(&saved_pause).await.unwrap();

    let queue_keys = QueueKeys {
        prefix: "direct-fence-queue-test".into(),
    };
    let queue = QueueStore::new_direct(valkey.connection.clone(), queue_keys.clone());

    let nil_run = Ulid::nil().to_string();
    let zero_index = Item {
        job_id: Some("job-zero-index".into()),
        env_id: NIL.into(),
        queue_name: Some("system-q".into()),
        kind: "pbf".into(),
        identifier: Identifier {
            run_id: nil_run.clone(),
            function_id: NIL.into(),
            account_id: NIL.into(),
            env_id: NIL.into(),
            ..Identifier::default()
        },
        ..Item::default()
    };
    queue
        .enqueue(zero_index, 1_735_000_000_000, 1_735_000_000_000, None)
        .await
        .unwrap();
    assert!(!queue.cancel_wake_requested(&nil_run).await.unwrap());
    let nil_marker = queue_keys.run_cancel_wake(&nil_run);
    let marker_type: String = redis::cmd("TYPE")
        .arg(&nil_marker)
        .query_async(&mut valkey.connection)
        .await
        .unwrap();
    assert_eq!(marker_type, "none");
    assert_eq!(pttl(&mut valkey.connection, nil_marker).await, -2);

    let queued = queue
        .enqueue(
            queue_item("job-before-fence"),
            1_735_000_000_000,
            1_735_000_000_000,
            None,
        )
        .await
        .unwrap();
    assert!(!queue.cancel_wake_requested(RUN).await.unwrap());
    let run_marker = queue_keys.run_cancel_wake(RUN);
    let marker_type: String = redis::cmd("TYPE")
        .arg(&run_marker)
        .query_async(&mut valkey.connection)
        .await
        .unwrap();
    assert_eq!(marker_type, "none");
    assert_eq!(pttl(&mut valkey.connection, run_marker.clone()).await, -2);

    let one_index = Item {
        job_id: Some("job-one-index".into()),
        kind: "pause".into(),
        ..queue_item("job-one-index")
    };
    queue
        .enqueue(one_index, 1_735_000_000_000, 1_735_000_000_000, None)
        .await
        .unwrap();
    assert!(!queue.cancel_wake_requested(RUN).await.unwrap());
    let marker_type: String = redis::cmd("TYPE")
        .arg(&run_marker)
        .query_async(&mut valkey.connection)
        .await
        .unwrap();
    assert_eq!(marker_type, "none");
    assert_eq!(pttl(&mut valkey.connection, run_marker.clone()).await, -2);

    queue.mark_run_fenced(RUN, TTL).await.unwrap();
    assert!(queue.cancel_wake_requested(RUN).await.unwrap());
    assert!(pttl(&mut valkey.connection, run_marker.clone()).await > 0);
    let marker_type: String = redis::cmd("TYPE")
        .arg(&run_marker)
        .query_async(&mut valkey.connection)
        .await
        .unwrap();
    assert_eq!(marker_type, "string");
    let marker_value: String = redis::cmd("GET")
        .arg(&run_marker)
        .query_async(&mut valkey.connection)
        .await
        .unwrap();
    assert_eq!(marker_value, "1");
    assert!(matches!(
        queue
            .enqueue(
                queue_item("job-after-fence"),
                1_735_000_000_000,
                1_735_000_000_000,
                None
            )
            .await,
        Err(QueueError::Fenced)
    ));
    // Terminal cleanup intentionally remains available after the fence.
    queue.dequeue(&queued).await.unwrap();
}
