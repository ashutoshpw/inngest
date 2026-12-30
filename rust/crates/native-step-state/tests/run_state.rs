//! Real-Valkey tests of `RunStateStore` against `fixtures/run-state-go-v1.json`,
//! recorded from Go's `redis_state` store (`MustRunServiceV2`, AlwaysShardOnRun)
//! running the same operations against Valkey 8.0.11.
use native_step_state::run_state::{
    CreateState, Created, CustomConcurrency, DeferStatus, Identifier,
    MAX_DEFER_INPUT_AGGREGATE_SIZE, MemoizedStep, MetadataUpdate, RunStateError, RunStateKeys,
    RunStateStore, SavedDefer, SavedStep, Semaphore,
};
use redis::aio::MultiplexedConnection;
use serde_json::{Value, json};
use std::collections::BTreeMap;

mod common;
use common::{dump, valkey};

const RUN: &str = "01JAAAAAAAAAAAAAAAAAAAAAAA";
const FUNCTION: &str = "22222222-2222-4222-8222-222222222222";

fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/run-state-go-v1.json")).unwrap()
}

fn identifier() -> Identifier {
    Identifier {
        run_id: RUN.into(),
        function_id: FUNCTION.into(),
        function_version: 3,
        event_id: "01JAAAAAAAAAAAAAAAAAAAAAAD".into(),
        batch_id: Some("01JAAAAAAAAAAAAAAAAAAAAAAB".into()),
        event_ids: vec![
            "01JAAAAAAAAAAAAAAAAAAAAAAD".into(),
            "01JAAAAAAAAAAAAAAAAAAAAAAE".into(),
        ],
        key: String::new(),
        account_id: "33333333-3333-4333-8333-333333333333".into(),
        env_id: "44444444-4444-4444-8444-444444444444".into(),
        app_id: "55555555-5555-4555-8555-555555555555".into(),
        original_run_id: Some("01JAAAAAAAAAAAAAAAAAAAAAAC".into()),
        replay_id: Some("66666666-6666-4666-8666-666666666666".into()),
        priority_factor: Some(-30),
        concurrency_keys: vec![CustomConcurrency {
            key: format!("f:{FUNCTION}:abc"),
            hash: "h1".into(),
            limit: 2,
        }],
        semaphores: vec![Semaphore {
            id: format!("fn:{FUNCTION}"),
            evaluated_key_hash: String::new(),
            weight: 1,
            release: 1,
        }],
    }
}

fn step(id: &str, data: Value) -> MemoizedStep {
    MemoizedStep {
        id: id.into(),
        data,
    }
}

fn input() -> CreateState {
    let context = json!({"a/b": "<&>", "n": 1.5, "nested": {"k": [1.0, "x"]}});
    CreateState {
        identifier: identifier(),
        events: vec![
            r#"{"name":"a/b","data":{"z":1.0,"a":"<&> é","big":1e21},"ts":1735000000000}"#.into(),
            r#"{"name":"c","data":{}}"#.into(),
        ],
        steps: vec![step("pre", json!({"data": "<&>/"}))],
        step_inputs: vec![
            step("in", json!({"u": "<a>", "n": 2.0})),
            step("only-in", json!([1.0, "<"])),
        ],
        request_version: -1,
        context: context.as_object().cloned(),
        span_id: "span-1".into(),
        scheduled_at_ms: 1_735_000_000_123,
    }
}

/// `id` and `ctx` are re-encoded by cjson in table order, so compare them as
/// JSON. Every other stored byte must match Go exactly.
fn normalized(mut dump: Value) -> Value {
    for (key, entry) in dump.as_object_mut().unwrap() {
        if key.contains(":metadata:") {
            for field in ["id", "ctx"] {
                let stored = &mut entry["value"][field];
                *stored = serde_json::from_str(stored.as_str().unwrap()).unwrap();
            }
        }
    }
    dump
}

async fn assert_loaded(store: &RunStateStore<MultiplexedConnection>, expected: &Value) {
    let state = store.load_state(RUN).await.unwrap();
    let metadata = &state.metadata;
    let steps: BTreeMap<_, _> = state
        .steps
        .iter()
        .map(|(id, data)| (id.clone(), String::from_utf8(data.clone()).unwrap()))
        .collect();
    // Go reports an unset start time as the zero time.
    let started = expected["started_at_ms"].as_i64().unwrap().max(0);
    assert_eq!(metadata.identifier, identifier());
    assert_eq!(json!(state.events), expected["events"]);
    assert_eq!(json!(steps), expected["steps"]);
    assert_eq!(json!(metadata.stack), expected["stack"]);
    assert_eq!(metadata.state_size, expected["state_size"]);
    assert_eq!(metadata.event_size, expected["event_size"]);
    assert_eq!(metadata.step_count, expected["step_count"]);
    assert_eq!(metadata.metadata_size, expected["metadata_size"]);
    assert_eq!(metadata.request_version, expected["rv"]);
    assert_eq!(metadata.started_at_ms, started);
    assert_eq!(metadata.force_step_plan, expected["force_step_plan"]);
    assert_eq!(metadata.has_ai, expected["has_ai"]);
    assert_eq!(metadata.scheduled_at_ms, 1_735_000_000_123);
}

#[tokio::test]
async fn create_save_and_delete_leave_go_key_layout() {
    let mut valkey = valkey().await;
    let go = fixture();
    let store = RunStateStore::new(valkey.connection.clone(), RunStateKeys::default());

    let Created::New(created) = store.create(input()).await.unwrap() else {
        panic!("expected a new run");
    };
    assert_eq!(
        created.metadata.state_size,
        go["loaded_create"]["state_size"]
    );
    assert_eq!(
        normalized(dump(&mut valkey.connection).await),
        normalized(go["after_create"].clone())
    );
    assert_loaded(&store, &go["loaded_create"]).await;

    store
        .save_pending(FUNCTION, RUN, &["a".into(), "b".into()])
        .await
        .unwrap();
    let mut saves = Vec::new();
    for (id, output) in [
        ("a", r#"{"data":"<&>"}"#),
        ("a", r#"{"data":"<&>"}"#),
        ("a", r#"{"data":"other"}"#),
        ("in", r#"{"data":1}"#),
        ("b", r#"{"error":{"name":"Error"}}"#),
    ] {
        let saved = store
            .save_step(FUNCTION, RUN, id, output.as_bytes(), 0)
            .await;
        saves.push(match saved {
            Ok(SavedStep::New { has_pending }) => json!([has_pending, ""]),
            Ok(SavedStep::Idempotent { has_pending }) => {
                json!([has_pending, "idempotent response"])
            }
            Err(error @ RunStateError::DuplicateResponse) => json!([false, error.to_string()]),
            Err(error) => panic!("save {id}: {error}"),
        });
    }
    assert_eq!(json!(saves), go["saves"]);
    for (force_step_plan, started_at_ms, has_ai) in [
        (true, 1_735_000_001_000, true),
        (false, 1_735_000_009_000, false),
    ] {
        let update = MetadataUpdate {
            force_step_plan,
            request_version: 2,
            started_at_ms,
            has_ai,
        };
        store.update_metadata(RUN, update).await.unwrap();
    }
    store.increment_metadata_size(RUN, 7).await.unwrap();
    store.set_status(RUN, 0).await.unwrap();
    store
        .save_pending(FUNCTION, RUN, &["c".into()])
        .await
        .unwrap();
    assert_eq!(
        normalized(dump(&mut valkey.connection).await),
        normalized(go["after_steps"].clone())
    );
    assert_loaded(&store, &go["loaded_steps"]).await;
    assert_eq!(store.load_pending(FUNCTION, RUN).await.unwrap(), ["c"]);
    let some = store
        .load_steps_with_ids(FUNCTION, RUN, &["b".into(), "missing".into()])
        .await
        .unwrap();
    assert_eq!(some.keys().collect::<Vec<_>>(), ["b"]);

    assert!(store.exists(RUN).await.unwrap());
    store.delete(&identifier()).await.unwrap();
    assert_eq!(dump(&mut valkey.connection).await, go["after_delete"]);
    assert!(!store.exists(RUN).await.unwrap());
    assert!(matches!(
        store.load_state(RUN).await,
        Err(RunStateError::RunNotFound)
    ));
    assert!(matches!(
        store.load_events(FUNCTION, RUN).await,
        Err(RunStateError::EventNotFound)
    ));
    let mut retry = input();
    retry.identifier.run_id = "01JBBBBBBBBBBBBBBBBBBBBBBB".into();
    retry.identifier.key = identifier().idempotency_key().unwrap();
    assert!(matches!(
        store.create(retry).await.unwrap(),
        Created::Tombstone { run_id } if run_id == RUN
    ));
}

#[tokio::test]
async fn a_second_create_with_one_idempotency_key_returns_the_first_run() {
    let mut valkey = valkey().await;
    let store = RunStateStore::new(valkey.connection.clone(), RunStateKeys::default());
    let mut first = input();
    first.identifier.key = "hashed-key".into();
    let mut second = first.clone();
    second.identifier.run_id = "01JBBBBBBBBBBBBBBBBBBBBBBB".into();
    assert!(matches!(
        store.create(first).await.unwrap(),
        Created::New(_)
    ));
    let before = dump(&mut valkey.connection).await;

    let Created::Exists { run_id, state } = store.create(second.clone()).await.unwrap() else {
        panic!("expected the existing run");
    };
    assert_eq!(run_id, RUN);
    assert_eq!(state.unwrap().metadata.identifier.run_id, RUN);
    assert_eq!(dump(&mut valkey.connection).await, before);

    // A claim without state (the first writer died) is reused for the new state.
    let _: i64 = redis::cmd("DEL")
        .arg(store.keys().events(FUNCTION, RUN))
        .arg(store.keys().metadata(RUN))
        .query_async(&mut valkey.connection)
        .await
        .unwrap();
    let Created::New(state) = store.create(second).await.unwrap() else {
        panic!("expected state under the claimed run ID");
    };
    assert_eq!(state.metadata.identifier.run_id, RUN);
}

#[tokio::test]
async fn defer_save_is_insert_only_abortable_and_releases_input_budget() {
    let mut valkey = valkey().await;
    let store = RunStateStore::new(valkey.connection.clone(), RunStateKeys::default());
    assert!(matches!(
        store.create(input()).await.unwrap(),
        Created::New(_)
    ));

    let input = br#"{"large":9007199254740993,"ok":true}"#;
    let meta = br#"{"session":"opaque"}"#;
    assert_eq!(
        store
            .save_defer(
                FUNCTION,
                RUN,
                "defer-hash",
                "app-child",
                DeferStatus::AfterRun,
                native_step_state::run_state::SaveDeferPayload {
                    input: Some(input),
                    meta: Some(meta)
                },
            )
            .await
            .unwrap(),
        SavedDefer::Written
    );
    assert_eq!(
        store
            .save_defer(
                FUNCTION,
                RUN,
                "defer-hash",
                "different-slug",
                DeferStatus::AfterRun,
                native_step_state::run_state::SaveDeferPayload {
                    input: Some(br#"{"replacement":true}"#),
                    meta: None
                },
            )
            .await
            .unwrap(),
        SavedDefer::Existing
    );
    assert_eq!(
        store.load_defer_entries(FUNCTION, RUN).await.unwrap(),
        BTreeMap::from([("defer-hash".into(), true)])
    );
    let loaded = store.load_defers(FUNCTION, RUN).await.unwrap();
    assert_eq!(loaded["defer-hash"].fn_slug, "app-child");
    assert_eq!(
        loaded["defer-hash"].input.as_deref(),
        Some(input.as_slice())
    );
    assert_eq!(loaded["defer-hash"].meta.as_deref(), Some(meta.as_slice()));

    assert!(
        store
            .abort_defer(FUNCTION, RUN, "defer-hash")
            .await
            .unwrap()
    );
    assert!(!store.abort_defer(FUNCTION, RUN, "missing").await.unwrap());
    let loaded = store.load_defers(FUNCTION, RUN).await.unwrap();
    assert_eq!(loaded["defer-hash"].schedule_status, DeferStatus::Aborted);
    assert_eq!(loaded["defer-hash"].input, None);
    assert_eq!(loaded["defer-hash"].meta.as_deref(), Some(meta.as_slice()));
    assert_eq!(
        store
            .save_defer(
                FUNCTION,
                RUN,
                "defer-hash",
                "app-child",
                DeferStatus::AfterRun,
                native_step_state::run_state::SaveDeferPayload {
                    input: Some(input),
                    meta: None
                },
            )
            .await
            .unwrap(),
        SavedDefer::Existing
    );
    assert_eq!(loaded["defer-hash"].schedule_status, DeferStatus::Aborted);

    let remaining: i64 = redis::cmd("HGET")
        .arg(store.keys().metadata(RUN))
        .arg("defer_input_size")
        .query_async(&mut valkey.connection)
        .await
        .unwrap();
    assert_eq!(remaining, 0);
}

#[tokio::test]
async fn defer_aggregate_overflow_writes_rejected_sentinel() {
    let valkey = valkey().await;
    let store = RunStateStore::new(valkey.connection.clone(), RunStateKeys::default());
    assert!(matches!(
        store.create(input()).await.unwrap(),
        Created::New(_)
    ));

    let target = MAX_DEFER_INPUT_AGGREGATE_SIZE - 4;
    let prefix = br#"{"x":"""#;
    let suffix = br#"""}"#;
    let mut large = Vec::with_capacity(target);
    large.extend_from_slice(prefix);
    large.extend(std::iter::repeat_n(
        b'x',
        target - prefix.len() - suffix.len(),
    ));
    large.extend_from_slice(suffix);
    assert_eq!(large.len(), target);
    assert_eq!(
        store
            .save_defer(
                FUNCTION,
                RUN,
                "large",
                "app-large",
                DeferStatus::AfterRun,
                native_step_state::run_state::SaveDeferPayload {
                    input: Some(&large),
                    meta: None
                },
            )
            .await
            .unwrap(),
        SavedDefer::Written
    );
    assert_eq!(
        store
            .save_defer(
                FUNCTION,
                RUN,
                "over-limit",
                "app-overflow",
                DeferStatus::AfterRun,
                native_step_state::run_state::SaveDeferPayload {
                    input: Some(br#"{"x":true}"#),
                    meta: None
                },
            )
            .await
            .unwrap(),
        SavedDefer::AggregateRejected
    );
    let defers = store.load_defers(FUNCTION, RUN).await.unwrap();
    assert_eq!(defers["over-limit"].schedule_status, DeferStatus::Rejected);
    assert_eq!(defers["over-limit"].input, None);
    assert_eq!(defers["large"].input.as_ref().map(Vec::len), Some(target));
}

#[tokio::test]
async fn direct_defer_mutations_are_blocked_after_run_fence() {
    let valkey = valkey().await;
    let store = RunStateStore::new_direct(valkey.connection.clone(), RunStateKeys::default());
    assert!(matches!(
        store.create(input()).await.unwrap(),
        Created::New(_)
    ));
    store
        .mark_run_fenced(&identifier(), std::time::Duration::from_secs(30))
        .await
        .unwrap();
    assert!(matches!(
        store
            .save_defer(
                FUNCTION,
                RUN,
                "defer-hash",
                "app-child",
                DeferStatus::AfterRun,
                native_step_state::run_state::SaveDeferPayload {
                    input: Some(br#"{}"#),
                    meta: None
                },
            )
            .await,
        Err(RunStateError::Fenced)
    ));
    assert!(matches!(
        store
            .save_rejected_defer(FUNCTION, RUN, "rejected", "app-child")
            .await,
        Err(RunStateError::Fenced)
    ));
    assert!(matches!(
        store.abort_defer(FUNCTION, RUN, "defer-hash").await,
        Err(RunStateError::Fenced)
    ));
}

#[test]
fn unsharded_layout_shares_one_hash_slot() {
    let keys = RunStateKeys {
        prefix: "estate".into(),
        sharded: false,
    };
    assert_eq!(keys.metadata(RUN), format!("{{estate}}:metadata:{RUN}"));
    assert_eq!(
        keys.pending(FUNCTION, RUN),
        format!("{{estate}}:pending:{FUNCTION}:{RUN}")
    );
    assert_eq!(
        keys.idempotency(&identifier()).unwrap(),
        "{estate}:key:1goavs5mxsmbr:3jpeoado9udlu"
    );
}
