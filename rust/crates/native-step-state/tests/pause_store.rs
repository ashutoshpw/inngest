//! Real-Valkey regression coverage for Go pause keys, scripts, and wire JSON.
use native_step_state::pause_store::{
    Pause, PauseIdentifier, PauseKeys, PauseStore, PauseStoreError,
};
use redis::aio::MultiplexedConnection;
use serde_json::{Value, json};

mod common;
use common::valkey;

const WORKSPACE: &str = "11111111-1111-4111-8111-111111111111";
const FUNCTION: &str = "22222222-2222-4222-8222-222222222222";
const ACCOUNT: &str = "33333333-3333-4333-8333-333333333333";
const EVENT: &str = "test.pause.event";
const RUN_ONE: &str = "01JAAAAAAAAAAAAAAAAAAAAAAA";
const RUN_TWO: &str = "01JBBBBBBBBBBBBBBBBBBBBBBB";

fn pause(id: &str, run_id: &str, event: Option<&str>) -> Pause {
    Pause {
        id: id.into(),
        workspace_id: WORKSPACE.into(),
        identifier: PauseIdentifier {
            run_id: run_id.into(),
            function_id: FUNCTION.into(),
            account_id: ACCOUNT.into(),
        },
        outgoing: "step-before".into(),
        incoming: "step-after".into(),
        step_name: "wait".into(),
        opcode: Some("WaitForEvent".into()),
        expires_ms: chrono::Utc::now().timestamp_millis() + 60 * 60 * 1000,
        event: event.map(str::to_owned),
        expression: Some("async.data.ok == true".into()),
        group_id: "group-1".into(),
        metadata: json!({"origin": "test"}),
        ..Pause::default()
    }
}

async fn string(connection: &mut MultiplexedConnection, key: &str) -> Option<String> {
    redis::cmd("GET")
        .arg(key)
        .query_async(connection)
        .await
        .unwrap()
}

async fn member(connection: &mut MultiplexedConnection, key: &str, id: &str) -> bool {
    redis::cmd("SISMEMBER")
        .arg(key)
        .arg(id)
        .query_async(connection)
        .await
        .unwrap()
}

async fn score(connection: &mut MultiplexedConnection, key: &str, id: &str) -> Option<f64> {
    redis::cmd("ZSCORE")
        .arg(key)
        .arg(id)
        .query_async(connection)
        .await
        .unwrap()
}

#[tokio::test]
async fn pause_wire_uses_go_metadata_and_legacy_created_at_falls_back_to_index_score() {
    let mut valkey = valkey().await;
    let store = PauseStore::new(valkey.connection.clone(), PauseKeys::default());

    let saved = pause("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa", RUN_ONE, Some(EVENT));
    store.save(saved.clone()).await.unwrap();
    let wire = string(&mut valkey.connection, &store.keys().pause(&saved.id))
        .await
        .unwrap();
    let wire: Value = serde_json::from_str(&wire).unwrap();
    assert_eq!(wire["Metadata"], json!({"origin": "test"}));
    assert!(wire.get("metadata").is_none());
    assert_eq!(wire["expires"], saved.expires_ms);
    assert!(wire["ca"].as_str().is_some());

    // Older Go pauses omitted ca. Go unmarshals that as its zero time; the
    // indexed iterator later fills it from the add-index score.
    const LEGACY_ID: &str = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";
    const INDEX_SCORE: i64 = 1_700_000_123;
    let legacy = json!({
        "id": LEGACY_ID,
        "wsID": WORKSPACE,
        "identifier": {"runID": RUN_TWO, "wID": FUNCTION, "aID": ACCOUNT},
        "outgoing": "old-out",
        "incoming": "old-in",
        "stepName": "old-wait",
        "expires": 1_900_000_000_000i64,
        "event": EVENT,
        "groupID": "legacy-group",
        "metadata": {"source": "legacy"}
    })
    .to_string();
    let legacy_keys = store.keys();
    let _: String = redis::cmd("SET")
        .arg(legacy_keys.pause(LEGACY_ID))
        .arg(&legacy)
        .query_async(&mut valkey.connection)
        .await
        .unwrap();
    let _: i64 = redis::cmd("HSET")
        .arg(legacy_keys.pause_event(WORKSPACE, EVENT))
        .arg(LEGACY_ID)
        .arg(&legacy)
        .query_async(&mut valkey.connection)
        .await
        .unwrap();
    let _: i64 = redis::cmd("ZADD")
        .arg(legacy_keys.pause_index("add", WORKSPACE, EVENT))
        .arg(INDEX_SCORE)
        .arg(LEGACY_ID)
        .query_async(&mut valkey.connection)
        .await
        .unwrap();

    let by_event = store.by_event(WORKSPACE, EVENT).await.unwrap();
    let legacy_pause = by_event.iter().find(|pause| pause.id == LEGACY_ID).unwrap();
    assert_eq!(legacy_pause.metadata, json!({"source": "legacy"}));
    assert_eq!(legacy_pause.created_at, "0001-01-01T00:00:00Z");

    let since = store
        .by_event_since(WORKSPACE, EVENT, INDEX_SCORE - 1)
        .await
        .unwrap();
    let legacy_pause = since.iter().find(|pause| pause.id == LEGACY_ID).unwrap();
    assert_eq!(
        legacy_pause.created_at,
        chrono::DateTime::from_timestamp(INDEX_SCORE, 0)
            .unwrap()
            .to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)
    );
}

#[tokio::test]
async fn invoke_lookup_is_first_writer_wins_and_does_not_index_by_event() {
    let _valkey = valkey().await;
    let store = PauseStore::new(_valkey.connection.clone(), PauseKeys::default());
    let mut first = pause(
        "cccccccc-cccc-4ccc-8ccc-cccccccccccc",
        RUN_ONE,
        Some("inngest/function.finished"),
    );
    first.opcode = Some("InvokeFunction".into());
    first.invoke_correlation_id = Some("invoke-correlation".into());
    store.save(first.clone()).await.unwrap();

    let mut second = pause(
        "dddddddd-dddd-4ddd-8ddd-dddddddddddd",
        RUN_TWO,
        Some("inngest/function.finished"),
    );
    second.opcode = Some("InvokeFunction".into());
    second.invoke_correlation_id = first.invoke_correlation_id.clone();
    store.save(second.clone()).await.unwrap();

    let loaded = store
        .by_invoke_correlation_id(WORKSPACE, "invoke-correlation")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(loaded.id, first.id);
    assert_eq!(
        store.by_id(&second.id).await.unwrap().unwrap().id,
        second.id
    );
    assert!(
        store
            .by_event(WORKSPACE, "inngest/function.finished")
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn signal_conflict_replace_and_delete_preserve_correlation_owner() {
    let _valkey = valkey().await;
    let store = PauseStore::new(_valkey.connection.clone(), PauseKeys::default());
    let mut first = pause("eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee", RUN_ONE, None);
    first.opcode = Some("WaitForSignal".into());
    first.signal_id = Some("signal-one".into());
    store.save(first.clone()).await.unwrap();

    let mut conflict = pause("ffffffff-ffff-4fff-8fff-ffffffffffff", RUN_TWO, None);
    conflict.opcode = Some("WaitForSignal".into());
    conflict.signal_id = first.signal_id.clone();
    assert!(matches!(
        store.save(conflict.clone()).await,
        Err(PauseStoreError::SignalConflict)
    ));
    assert_eq!(
        store
            .by_signal_id(WORKSPACE, "signal-one")
            .await
            .unwrap()
            .unwrap()
            .id,
        first.id
    );
    // The Go Lua script has already stored this pause payload before returning
    // ErrSignalConflict; delete it explicitly while preserving first's map.
    store.delete(&conflict).await.unwrap();

    let mut replacement = pause("99999999-9999-4999-8999-999999999999", RUN_TWO, None);
    replacement.opcode = Some("WaitForSignal".into());
    replacement.signal_id = first.signal_id.clone();
    replacement.replace_signal_on_conflict = true;
    store.save(replacement.clone()).await.unwrap();
    store.delete(&first).await.unwrap();
    assert_eq!(
        store
            .by_signal_id(WORKSPACE, "signal-one")
            .await
            .unwrap()
            .unwrap()
            .id,
        replacement.id
    );
    store.delete(&replacement).await.unwrap();
    assert!(
        store
            .by_signal_id(WORKSPACE, "signal-one")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn duplicate_pause_and_run_cleanup_remove_expiry_and_event_indexes() {
    let mut valkey = valkey().await;
    let store = PauseStore::new(valkey.connection.clone(), PauseKeys::default());
    let mut saved = pause("abababab-abab-4bab-8bab-abababababab", RUN_ONE, Some(EVENT));
    saved.expires_ms = chrono::Utc::now().timestamp_millis() + 2_000;
    store.save(saved.clone()).await.unwrap();

    let ttl: i64 = redis::cmd("TTL")
        .arg(store.keys().pause(&saved.id))
        .query_async(&mut valkey.connection)
        .await
        .unwrap();
    assert!((600..=602).contains(&ttl));
    assert_eq!(store.event_pause_count(WORKSPACE, EVENT).await.unwrap(), 1);
    assert!(store.event_has_pauses(WORKSPACE, EVENT).await.unwrap());
    assert_eq!(
        store.ids_for_run(RUN_ONE).await.unwrap(),
        [saved.id.clone()]
    );
    assert!(
        store
            .created_at_unix_seconds(WORKSPACE, EVENT, &saved.id)
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        score(
            &mut valkey.connection,
            &store.keys().pause_index("exp", WORKSPACE, EVENT),
            &saved.id
        )
        .await
        .is_some()
    );

    let mut duplicate = saved.clone();
    duplicate.metadata = json!({"origin": "replacement"});
    assert!(matches!(
        store.save(duplicate).await,
        Err(PauseStoreError::AlreadyExists)
    ));
    assert_eq!(
        store.by_id(&saved.id).await.unwrap().unwrap().metadata,
        saved.metadata
    );

    store.delete_for_run(RUN_ONE).await.unwrap();
    assert!(store.by_id(&saved.id).await.unwrap().is_none());
    assert!(store.ids_for_run(RUN_ONE).await.unwrap().is_empty());
    assert_eq!(store.event_pause_count(WORKSPACE, EVENT).await.unwrap(), 0);
    assert!(!store.event_has_pauses(WORKSPACE, EVENT).await.unwrap());
    assert!(
        store
            .created_at_unix_seconds(WORKSPACE, EVENT, &saved.id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        score(
            &mut valkey.connection,
            &store.keys().pause_index("exp", WORKSPACE, EVENT),
            &saved.id
        )
        .await
        .is_none()
    );
    assert!(
        !member(
            &mut valkey.connection,
            &store.keys().global_pause_index(),
            &saved.id
        )
        .await
    );
    store.delete(&saved).await.unwrap();
}
