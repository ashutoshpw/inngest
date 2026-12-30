use super::*;

#[derive(Clone, Copy, Eq, PartialEq)]
enum ParentOutboxMismatch {
    Account,
    Workspace,
    Kind,
}

async fn apply_v32(pool: &sqlx::SqlitePool) {
    crate::compact_terminal_evidence::apply_v32_test_migration(pool).await;
}

async fn seed_v32_insertable_fixture() -> (
    sqlx::SqlitePool,
    TerminalPayloadView,
    CompactMatchEvidenceV2,
    String,
) {
    seed_v32_insertable_fixture_with_parent_outbox(None).await
}

async fn seed_v32_insertable_fixture_with_parent_outbox(
    mismatch: Option<ParentOutboxMismatch>,
) -> (
    sqlx::SqlitePool,
    TerminalPayloadView,
    CompactMatchEvidenceV2,
    String,
) {
    seed_v32_insertable_fixture_from_source(
        mismatch,
        v31_source_fixture(V31FixtureMutation::None, 1),
    )
    .await
}

async fn seed_v32_insertable_fixture_with_input_count(input_count: usize) -> (
    sqlx::SqlitePool,
    TerminalPayloadView,
    CompactMatchEvidenceV2,
    String,
) {
    let fixture = if input_count <= 16 {
        v31_source_fixture(V31FixtureMutation::None, input_count)
    } else {
        v32_large_parent_source_fixture(input_count)
    };
    seed_v32_insertable_fixture_from_source(None, fixture).await
}

fn v32_source_fixture_with_deferred_sessions() -> (
    ScheduleSourceV1,
    SourceFacts,
    String,
    String,
    CompactProjectionV2,
) {
    let (schedule, source, metadata_identifier, prepared_payload, mut projection) =
        v31_source_fixture(V31FixtureMutation::None, 1);
    let deferred = projection
        .deferred_events
        .first_mut()
        .expect("the test fixture contains deferred events");
    let event: Value = serde_json::from_str(&deferred.delivery_event_json).unwrap();
    let meta = serde_json::json!({"sessions": {"account": "authentic-session"}});
    deferred.delivery_event_json = format!(
        "{{\"id\":{},\"name\":{},\"data\":{},\"ts\":{},\"meta\":{}}}",
        native_step_state::go_json::go_json(&event["id"]).unwrap(),
        native_step_state::go_json::go_json(&event["name"]).unwrap(),
        native_step_state::go_json::go_json(&event["data"]).unwrap(),
        event["ts"].as_i64().unwrap(),
        native_step_state::go_json::go_json(&meta).unwrap(),
    );
    deferred.publication_json = format!(
        "{{\"internal_id\":{},\"account_id\":\"00000000-0000-0000-0000-000000000000\",\"workspace_id\":\"00000000-0000-0000-0000-000000000000\",\"event\":{}}}",
        serde_json::to_string(&deferred.internal_id).unwrap(),
        deferred.delivery_event_json,
    );
    (
        schedule,
        source,
        metadata_identifier,
        prepared_payload,
        projection,
    )
}

async fn seed_v32_insertable_fixture_with_deferred_sessions() -> (
    sqlx::SqlitePool,
    TerminalPayloadView,
    CompactMatchEvidenceV2,
    String,
) {
    seed_v32_insertable_fixture_from_source(None, v32_source_fixture_with_deferred_sessions()).await
}

#[test]
fn v32_generated_lifecycle_and_deferred_events_have_only_produced_optional_fields() {
    for (with_sessions, fixture) in [
        (false, v31_source_fixture(V31FixtureMutation::None, 1)),
        (true, v32_source_fixture_with_deferred_sessions()),
    ] {
        let (_, source, metadata_identifier, _, projection) = fixture;
        let terminal = compact_terminal_view_for_test(
            source,
            &metadata_identifier,
            projection,
            1_700_000_001_000,
        );
        assert_eq!(terminal.generated_count(), 22);

        for generated_index in 0..terminal.generated_count() {
            let generated = terminal.generated_at(generated_index as u16).unwrap().unwrap();
            let event: Value = serde_json::from_str(&generated.delivery_event_json).unwrap();
            let expected_sessions = with_sessions && generated_index == 2;
            assert_eq!(
                event.get("meta").is_some(),
                expected_sessions,
                "only the authentic deferred event carries sessions"
            );
            assert!(event.get("v").is_none(), "generated event JSON has no v");

            let mut expected_event_fields =
                std::collections::BTreeSet::from(["data", "id", "name", "ts"]);
            if expected_sessions {
                expected_event_fields.insert("meta");
            }
            let event_fields = event
                .as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect::<std::collections::BTreeSet<_>>();
            assert_eq!(event_fields, expected_event_fields);

            let mapped = generated_event_map(&generated).unwrap();
            if generated_index == 0 {
                let mut fabricated = generated.clone();
                let mut delivery: Value =
                    serde_json::from_str(&fabricated.delivery_event_json).unwrap();
                delivery["v"] = serde_json::json!("fabricated");
                fabricated.delivery_event_json = serde_json::to_string(&delivery).unwrap();
                assert!(generated_event_map(&fabricated).is_err());
            }
            let mut expected_mapped_fields =
                std::collections::BTreeSet::from(["data", "id", "name", "ts", "user"]);
            if expected_sessions {
                expected_mapped_fields.insert("meta");
            }
            let mapped_fields = mapped
                .as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect::<std::collections::BTreeSet<_>>();
            assert_eq!(mapped_fields, expected_mapped_fields);
            assert!(mapped.get("v").is_none(), "mapped held event has no v");
        }
    }
}

async fn seed_v32_insertable_fixture_from_source(
    mismatch: Option<ParentOutboxMismatch>,
    fixture: (
        ScheduleSourceV1,
        SourceFacts,
        String,
        String,
        CompactProjectionV2,
    ),
) -> (
    sqlx::SqlitePool,
    TerminalPayloadView,
    CompactMatchEvidenceV2,
    String,
) {
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap();
    crate::migrations::migrate(&pool).await.unwrap();
    apply_v32(&pool).await;

    let (schedule, source, metadata_identifier, prepared_payload, projection) = fixture;
    let terminal = compact_terminal_view_for_test(
        source.clone(),
        &metadata_identifier,
        projection,
        1_700_000_001_000,
    );
    let run_id = source.run_id;
    let parent_run = run_snapshot_for_test(&schedule);
    let parent_event = parent_row_facts_for_test(&schedule);
    let outbox_account_id = if mismatch == Some(ParentOutboxMismatch::Account) {
        "different-account"
    } else {
        schedule.identity.account_id.as_str()
    };
    let outbox_workspace_id = if mismatch == Some(ParentOutboxMismatch::Workspace) {
        "different-workspace"
    } else {
        schedule.identity.env_id.as_str()
    };
    let outbox_kind = if mismatch == Some(ParentOutboxMismatch::Kind) {
        "other_kind"
    } else {
        "schedule_run"
    };
    let finish = FinishSnapshot {
        rowid: 1,
        run_id,
        status: terminal.status().as_str().to_owned(),
        completed_step_count: terminal.completed_step_count(),
        created_at: terminal.finished_at().to_owned(),
        output: terminal.finish_output().to_owned(),
    };

    sqlx::query(
        "INSERT INTO native_outbox
           (id,account_id,workspace_id,dedupe_key,kind,payload,prepared_payload,prepared_sha256)
         VALUES(1,?,?,?,?,?,?,?)",
    )
    .bind(outbox_account_id)
    .bind(outbox_workspace_id)
    .bind(format!("schedule:{}", schedule.identity.run_id))
    .bind(outbox_kind)
    .bind(&source.source_payload)
    .bind(&prepared_payload)
    .bind(&source.schedule_sha256)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO function_runs
           (rowid,run_id,run_started_at,function_id,function_version,trigger_type,event_id,batch_id,workspace_id)
         VALUES(1,?,?,?,?,?,?,?,?)",
    )
    .bind(parent_run.run_id.as_slice())
    .bind(&parent_run.run_started_at)
    .bind(&parent_run.function_id)
    .bind(parent_run.function_version)
    .bind(&parent_run.trigger_type)
    .bind(parent_run.event_id.as_slice())
    .bind(parent_run.batch_id.map(|id| id.to_vec()))
    .bind(&parent_run.workspace_id)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO native_run_status(run_id,function_id,event_internal_id,status)
         VALUES(?,?,?,'failed')",
    )
    .bind(run_id.as_slice())
    .bind(&parent_run.function_id)
    .bind(parent_run.event_id.as_slice())
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO events
           (rowid,internal_id,received_at,event_id,event_name,event_data,event_user,event_v,event_ts)
         VALUES(1,?,?,?,?,?,?,?,?)",
    )
    .bind(parent_event.internal_id.as_slice())
    .bind(&parent_event.received_at)
    .bind(&parent_event.event_id)
    .bind(&parent_event.event_name)
    .bind(&parent_event.event_data)
    .bind(&parent_event.event_user)
    .bind(&parent_event.event_v)
    .bind(&parent_event.event_ts)
    .execute(&pool)
    .await
    .unwrap();

    let mut generated_rows = Vec::with_capacity(terminal.generated_count());
    for index in 0..terminal.generated_count() {
        let event = terminal.generated_at(index as u16).unwrap().unwrap();
        let row = generated_row_facts_for_test(
            &event,
            i64::try_from(index).unwrap() + 2,
            &parent_event.received_at,
            None,
        );
        sqlx::query(
            "INSERT INTO events
               (rowid,internal_id,received_at,event_id,event_name,event_data,event_user,event_v,event_ts)
             VALUES(?,?,?,?,?,?,?,?,?)",
        )
        .bind(row.rowid)
        .bind(row.internal_id.as_slice())
        .bind(&row.received_at)
        .bind(&row.event_id)
        .bind(&row.event_name)
        .bind(&row.event_data)
        .bind(&row.event_user)
        .bind(&row.event_v)
        .bind(&row.event_ts)
        .execute(&pool)
        .await
        .unwrap();
        generated_rows.push(row);
    }

    sqlx::query("INSERT INTO native_finalizations(run_id,payload) VALUES(?,?)")
        .bind(run_id.as_slice())
        .bind(std::str::from_utf8(terminal.as_bytes()).unwrap())
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO function_finishes(rowid,run_id,status,output,completed_step_count,created_at)
         VALUES(1,?,?,?,?,?)",
    )
    .bind(run_id.as_slice())
    .bind(&finish.status)
    .bind(&finish.output)
    .bind(finish.completed_step_count)
    .bind(&finish.created_at)
    .execute(&pool)
    .await
    .unwrap();
    for (kind, role, rowid, target_id) in [
        ("source", "parent", Some(1), None),
        ("status", "parent", None, Some(run_id)),
        ("run", "parent", Some(1), Some(run_id)),
        ("event", "parent", Some(1), Some(parent_event.internal_id)),
        ("finish", "finish", Some(1), Some(run_id)),
    ] {
        insert_terminal_link(&pool, &run_id, kind, role, rowid, target_id).await;
    }
    for row in &generated_rows {
        insert_terminal_link(
            &pool,
            &run_id,
            "event",
            &format!("generated:{}", row.rowid - 2),
            Some(row.rowid),
            Some(row.internal_id),
        )
        .await;
    }

    let function_id = "00000000-0000-0000-0000-000000000032".to_owned();
    let config = r#"{"fv":1,"triggers":[]}"#;
    sqlx::query("INSERT INTO functions(id,app_id,name,slug,config) VALUES(?,NULL,'v32','v32',?)")
        .bind(&function_id)
        .bind(config)
        .execute(&pool)
        .await
        .unwrap();
    let matches = (0..terminal.generated_count())
        .map(|generated_index| CompactMatchDecisionV2 {
            generated_index: u16::try_from(generated_index).unwrap(),
            function_id: function_id.clone(),
            app_id: None,
            function_version: Some(1),
            configuration_sha256: sha256(config.as_bytes()),
            matching_trigger_indices: Vec::new(),
            disposition: CompactMatchDispositionV2::Skipped {
                reason: "no_matching_trigger".into(),
            },
        })
        .collect();
    let evidence = CompactMatchEvidenceV2::from_terminal_rows(
        &terminal,
        &parent_run,
        &parent_event,
        &finish,
        generated_rows,
        matches,
    )
    .unwrap();

    (pool, terminal, evidence, function_id)
}

fn v32_large_parent_source_fixture(
    input_count: usize,
) -> (
    ScheduleSourceV1,
    SourceFacts,
    String,
    String,
    CompactProjectionV2,
) {
    assert!((17..=1000).contains(&input_count));
    let fixture: Value = serde_json::from_str(include_str!(
        "../../native-step-state/tests/fixtures/terminal-v1/binding.json"
    ))
    .unwrap();
    let source_raw = fixture["source"]["source_payload"].as_str().unwrap();
    let mut schedule: ScheduleSourceV1 = serde_json::from_str(source_raw).unwrap();
    let now_ms = 1_700_000_000_000_i64;
    let finished_at_ms = now_ms + 1_000;
    let make_input = |index: usize| {
        ScheduleEvent {
            id: format!("input-{index}"),
            name: native_step_state::schedule::INVOKE_EVENT_NAME.into(),
            data: serde_json::json!({
                "_inngest": { "correlation_id": format!("correlation-{index}") },
                "ordinal": index
            }),
            ts: now_ms,
            v: None,
            user: serde_json::json!({}),
            meta: None,
        }
    };

    let primary_internal_id = schedule.internal_event_id.clone();
    schedule.event = make_input(0);
    let mut input_events = vec![
        ProjectionEventV1::from_json(&serde_json::to_string(&schedule.event).unwrap()).unwrap(),
    ];
    let mut batch_events = Vec::with_capacity(input_count - 1);
    let mut internal_ids = vec![primary_internal_id];
    let batch_id = Ulid::from_parts(now_ms as u64, 500).to_string();
    for index in 1..input_count {
        let internal_event_id = Ulid::from_parts(now_ms as u64, 1_000 + index as u128).to_string();
        let event = make_input(index);
        input_events.push(
            ProjectionEventV1::from_json(&serde_json::to_string(&event).unwrap()).unwrap(),
        );
        internal_ids.push(internal_event_id.clone());
        batch_events.push(ScheduleBatchEvent {
            internal_event_id,
            event,
        });
    }
    schedule.received_at_ms = now_ms;
    schedule.scheduled_at_ms = now_ms;
    schedule.batch = Some(ScheduleBatch {
        id: batch_id.clone(),
        events: batch_events,
    });

    let source_bytes = schedule.to_bytes().unwrap();
    let source_payload = String::from_utf8(source_bytes.clone()).unwrap();
    let prepared = native_step_state::schedule::prepare(&schedule, now_ms + 1).unwrap();
    let source = SourceFacts {
        authority: native_step_state::operation::SourceAuthority::Schedule { outbox_id: 1 },
        run_id: Ulid::from_string(&schedule.identity.run_id)
            .unwrap()
            .to_bytes(),
        source_payload,
        source_sha256: sha256(&source_bytes),
        schedule_sha256: prepared.digest().to_owned(),
    };
    let metadata_identifier = serde_json::json!({
        "runID": schedule.identity.run_id,
        "wID": schedule.identity.function_id,
        "wv": schedule.function.version,
        "evtID": schedule.internal_event_id,
        "eventIDs": internal_ids,
        "key": format!(
            "{}-{}",
            native_step_state::queue_item::hash_id(&schedule.identity.function_id),
            native_step_state::queue_item::hash_id(&batch_id)
        ),
        "aID": schedule.identity.account_id,
        "wsID": schedule.identity.env_id,
        "appID": schedule.identity.app_id,
        "pf": 0
    })
    .to_string();

    let mut lifecycle = Vec::with_capacity(input_count * 2);
    for index in 0..input_count as u16 {
        lifecycle.push(CompactGeneratedRefV2 {
            input_index: index,
            kind: CompactLifecycleKindV2::Finished,
            external_id: Ulid::from_parts(finished_at_ms as u64, 40_000 + u128::from(index))
                .to_string(),
            internal_id: Ulid::from_parts(
                finished_at_ms as u64,
                50_000 + u128::from(index) * 2,
            )
            .to_string(),
        });
        lifecycle.push(CompactGeneratedRefV2 {
            input_index: index,
            kind: CompactLifecycleKindV2::Failed,
            external_id: schedule.identity.run_id.clone(),
            internal_id: Ulid::from_parts(
                finished_at_ms as u64,
                50_001 + u128::from(index) * 2,
            )
            .to_string(),
        });
    }
    let projection = CompactProjectionV2::new(CompactProjectionV2Input {
        status: TerminalStatus::Failed,
        finished_at_ms,
        function_slug: schedule.function.slug.clone(),
        parent_run_id: schedule.identity.run_id.clone(),
        input_events,
        output: TerminalOutputV1::Text("failed output".into()),
        error_json: None,
        lifecycle,
        deferred_events: vec![],
    })
    .unwrap();
    assert_eq!(projection.generated_count(), input_count * 2);
    (
        schedule,
        source,
        metadata_identifier,
        String::from_utf8(prepared.as_bytes().to_vec()).unwrap(),
        projection,
    )
}

struct V32ChildSourceFixture {
    source_payload: String,
    source_sha256: String,
    prepared_payload: String,
    prepared_sha256: String,
    run: RunSnapshot,
    internal_event_id: [u8; 16],
    external_event_id: String,
    account_id: String,
    workspace_id: String,
    function_id: String,
    app_id: String,
}

fn versioned_child_source_fixture(
    terminal: &TerminalPayloadView,
    generated_index: u16,
    function_id: &str,
    provenance_version: u32,
    provenance_generated_index: u16,
    parent_run_override: Option<String>,
    child_run_salt: u128,
) -> V32ChildSourceFixture {
    use native_step_state::terminal::{
        InternalSourceVersionedV2, TerminalProvenanceV2, TerminalProvenanceWire,
    };

    let generated = terminal.generated_at(generated_index).unwrap().unwrap();
    let parent_schedule: ScheduleSourceV1 =
        serde_json::from_str(&terminal.source().source_payload).unwrap();
    let event_ts = serde_json::from_str::<Value>(&generated.delivery_event_json)
        .unwrap()["ts"]
        .as_i64()
        .unwrap();
    let child_scheduled_at_ms = event_ts + 1_000;
    let child_run_id =
        Ulid::from_parts(u64::try_from(child_scheduled_at_ms).unwrap(), child_run_salt).to_string();
    let internal_event_id = Ulid::from_string(&generated.internal_id).unwrap().to_bytes();
    let parent_run_id = Ulid::from_bytes(terminal.source().run_id).to_string();
    let parent_outbox_id = match &terminal.source().authority {
        native_step_state::operation::SourceAuthority::Schedule { outbox_id } => *outbox_id,
        _ => panic!("the terminal fixture uses a schedule parent"),
    };
    let parent_source_sha256 = terminal.source().source_sha256.clone();
    let parent_schedule_sha256 = terminal.source().schedule_sha256.clone();
    let terminal_sha256 = terminal.digest().to_owned();
    let status = terminal.status();
    let event_rowid = i64::from(generated_index) + 2;

    let mut identity = parent_schedule.identity.clone();
    identity.run_id = child_run_id.clone();
    identity.function_id = function_id.to_owned();
    let app_id = identity.app_id.clone();
    let mut function = parent_schedule.function.clone();
    function.name = "v32".into();
    function.slug = "v32".into();
    assert!(matches!(provenance_version, 1 | 2));
    let provenance = TerminalProvenanceWire::V2(TerminalProvenanceV2 {
        v: 2,
        parent_run_id,
        parent_outbox_id,
        parent_source_sha256,
        parent_schedule_sha256,
        terminal_sha256,
        status,
        generated_index: provenance_generated_index,
        event_rowid,
        external_event_id: generated.external_id.clone(),
        internal_event_id: generated.internal_id.clone(),
    });
    let versioned = InternalSourceVersionedV2 {
        v: 2,
        identity,
        internal_event_id: generated.internal_id.clone(),
        function,
        event_json: generated.delivery_event_json,
        received_at_ms: child_scheduled_at_ms,
        scheduled_at_ms: child_scheduled_at_ms,
        provenance,
    };
    let source_bytes = versioned.to_bytes().unwrap();
    let source_payload = String::from_utf8(source_bytes.clone()).unwrap();
    let versioned_schedule =
        native_step_state::schedule::VersionedScheduleSource::from_bytes(&source_bytes).unwrap();
    let prepared = native_step_state::schedule::prepare_source_versioned(
        &versioned_schedule,
        child_scheduled_at_ms + 1,
    )
    .unwrap();
    let prepared_payload = String::from_utf8(prepared.as_bytes().to_vec()).unwrap();

    let run_id = Ulid::from_string(&child_run_id).unwrap().to_bytes();
    let run_started_at = crate::intake::sqlite_timestamp(child_scheduled_at_ms);
    let mut run = RunSnapshot {
        rowid: 2,
        run_id,
        run_started_at,
        function_id: function_id.to_owned(),
        function_version: i64::from(versioned.function.version),
        trigger_type: "event".into(),
        event_id: internal_event_id,
        batch_id: None,
        original_run_id: None,
        cron: None,
        workspace_id: parent_schedule.identity.env_id.clone(),
        original_row_json: String::new(),
    };
    run.original_row_json = serde_json::json!([
        run.run_id,
        run.run_started_at,
        run.function_id,
        run.function_version,
        run.trigger_type,
        run.event_id,
        run.batch_id,
        run.original_run_id,
        run.cron,
        run.workspace_id
    ])
    .to_string();

    let mut child = V32ChildSourceFixture {
        source_payload,
        source_sha256: sha256(&source_bytes),
        prepared_payload,
        prepared_sha256: prepared.digest().to_owned(),
        run,
        internal_event_id,
        external_event_id: generated.external_id,
        account_id: parent_schedule.identity.account_id,
        workspace_id: parent_schedule.identity.env_id,
        function_id: function_id.to_owned(),
        app_id,
    };
    if provenance_version == 1 || parent_run_override.is_some() {
        rebind_child_fixture(
            &mut child,
            (provenance_version == 1).then_some(1),
            None,
            parent_run_override,
        );
    }
    child
}

struct ScheduledChildFixtureOptions {
    generated_index: u16,
    provenance_version: u32,
    provenance_generated_index: u16,
    parent_run_override: Option<String>,
    witness_run_salt: Option<u128>,
    altered_index: Option<u16>,
}

async fn attach_scheduled_child(
    pool: &sqlx::SqlitePool,
    terminal: &TerminalPayloadView,
    evidence: &mut CompactMatchEvidenceV2,
    function_id: &str,
    options: ScheduledChildFixtureOptions,
) -> V32ChildSourceFixture {
    let ScheduledChildFixtureOptions {
        generated_index,
        provenance_version,
        provenance_generated_index,
        parent_run_override,
        witness_run_salt,
        altered_index,
    } = options;
    let mut child = versioned_child_source_fixture(
        terminal,
        generated_index,
        function_id,
        provenance_version,
        provenance_generated_index,
        parent_run_override,
        90_000 + u128::from(generated_index),
    );
    if let Some(altered_index) = altered_index {
        rebind_child_fixture(&mut child, None, Some(altered_index), None);
    }
    let config = r#"{"fv":1,"triggers":[{}]}"#;
    sqlx::query("UPDATE functions SET app_id=?,config=? WHERE id=?")
        .bind(&child.app_id)
        .bind(config)
        .bind(function_id)
        .execute(pool)
        .await
        .unwrap();
    for decision in &mut evidence.matches {
        decision.app_id = Some(child.app_id.clone());
        decision.function_version = Some(1);
        decision.configuration_sha256 = sha256(config.as_bytes());
    }

    if let Some(salt) = witness_run_salt {
        let other = versioned_child_source_fixture(
            terminal,
            generated_index,
            function_id,
            provenance_version,
            provenance_generated_index,
            None,
            salt,
        );
        child.prepared_payload = other.prepared_payload;
        child.prepared_sha256 = other.prepared_sha256;
    }

    let child_outbox_id = 2_i64;
    let child_run_id = Ulid::from_bytes(child.run.run_id).to_string();
    let dedupe_key = format!("schedule:{child_run_id}");
    sqlx::query(
        "INSERT INTO native_outbox
           (id,account_id,workspace_id,dedupe_key,kind,payload,prepared_payload,prepared_sha256)
         VALUES(?, ?, ?, ?, 'schedule_run', ?, ?, ?)",
    )
    .bind(child_outbox_id)
    .bind(&child.account_id)
    .bind(&child.workspace_id)
    .bind(&dedupe_key)
    .bind(&child.source_payload)
    .bind(&child.prepared_payload)
    .bind(&child.prepared_sha256)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO function_runs
           (rowid,run_id,run_started_at,function_id,function_version,trigger_type,event_id,batch_id,workspace_id)
         VALUES(?,?,?,?,?,?,?,?,?)",
    )
    .bind(child.run.rowid)
    .bind(child.run.run_id.as_slice())
    .bind(&child.run.run_started_at)
    .bind(&child.run.function_id)
    .bind(child.run.function_version)
    .bind(&child.run.trigger_type)
    .bind(child.run.event_id.as_slice())
    .bind(Option::<Vec<u8>>::None)
    .bind(&child.run.workspace_id)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO native_run_status(run_id,function_id,event_internal_id,status)
         VALUES(?,?,?,'queued')",
    )
    .bind(child.run.run_id.as_slice())
    .bind(function_id)
    .bind(child.internal_event_id.as_slice())
    .execute(pool)
    .await
    .unwrap();

    let created_at_ms = terminal.finished_at_ms() + 1;
    let expires_at_ms = created_at_ms + 60_000;
    sqlx::query(
        "INSERT INTO native_function_event_dedupe
           (account_id,workspace_id,function_id,event_id,run_id,created_at_ms,expires_at_ms)
         VALUES(?,?,?,?,?,?,?)",
    )
    .bind(&child.account_id)
    .bind(&child.workspace_id)
    .bind(function_id)
    .bind(&child.external_event_id)
    .bind(child.run.run_id.as_slice())
    .bind(created_at_ms)
    .bind(expires_at_ms)
    .execute(pool)
    .await
    .unwrap();

    let role = format!("child:{generated_index}:{function_id}");
    insert_terminal_link(
        pool,
        &terminal.source().run_id,
        "source",
        &role,
        Some(child_outbox_id),
        None,
    )
    .await;
    insert_terminal_link(
        pool,
        &terminal.source().run_id,
        "run",
        &role,
        Some(child.run.rowid),
        Some(child.run.run_id),
    )
    .await;
    insert_terminal_link(
        pool,
        &terminal.source().run_id,
        "status",
        &role,
        None,
        Some(child.run.run_id),
    )
    .await;

    let reservation = CompactReservationV2 {
        account_id: child.account_id.clone(),
        workspace_id: child.workspace_id.clone(),
        function_id: function_id.to_owned(),
        event_id: child.external_event_id.clone(),
        run_id: child.run.run_id,
        created_at_ms,
        expires_at_ms,
    };
    let scheduled = CompactScheduledRunV2 {
        reservation: Some(reservation),
        run: CompactRunRefV2::from_snapshot(&child.run),
        internal_event_id: child.internal_event_id,
        outbox: CompactOutboxRefV2 {
            id: child_outbox_id,
            account_id: child.account_id.clone(),
            workspace_id: child.workspace_id.clone(),
            dedupe_key,
            kind: "schedule_run".into(),
            payload_sha256: child.source_sha256.clone(),
        },
        source_sha256: child.source_sha256.clone(),
    };
    let decision = evidence
        .matches
        .iter_mut()
        .find(|decision| decision.generated_index == generated_index)
        .expect("the terminal evidence has this generated index");
    decision.matching_trigger_indices = vec![0];
    decision.disposition = CompactMatchDispositionV2::Scheduled {
        scheduled: Box::new(scheduled),
    };
    child
}

async fn attach_v4_batch_child(
    pool: &sqlx::SqlitePool,
    terminal: &TerminalPayloadView,
    evidence: &mut CompactMatchEvidenceV2,
    function_id: &str,
    generated_index: u16,
    generated_is_primary: bool,
) {
    let child_run_id = Ulid::from_parts(
        u64::try_from(terminal.finished_at_ms() + 2_000).unwrap(),
        92_000 + u128::from(generated_index) + u128::from(generated_is_primary),
    )
    .to_string();
    let batch_id = Ulid::from_parts(
        u64::try_from(terminal.finished_at_ms() + 2_000).unwrap(),
        93_000 + u128::from(generated_index) + u128::from(generated_is_primary),
    )
    .to_string();
    let mut source = internal_batch_source_for_test(
        terminal,
        evidence,
        generated_index,
        &child_run_id,
        &batch_id,
    );
    source.schedule.identity.function_id = function_id.to_owned();
    source.schedule.function.name = "v32".into();
    source.schedule.function.slug = "v32".into();
    if generated_is_primary {
        let generated = terminal.generated_at(generated_index).unwrap().unwrap();
        let old_primary_internal_id = source.schedule.internal_event_id.clone();
        let old_primary_event = source.schedule.event.clone();
        source.schedule.internal_event_id = generated.internal_id.clone();
        source.schedule.event = generated_schedule_event(&generated).unwrap();
        let batch = source.schedule.batch.as_mut().unwrap();
        batch.events[0].internal_event_id = old_primary_internal_id;
        batch.events[0].event = old_primary_event;
        source.members = vec![
            source.members[1].clone(),
            InternalBatchMemberVersioned {
                event_json: None,
                provenance: None,
            },
        ];
    }
    let app_id = source.schedule.identity.app_id.clone();
    let config = r#"{"fv":1,"triggers":[{}]}"#;
    sqlx::query("UPDATE functions SET app_id=?,config=? WHERE id=?")
        .bind(&app_id)
        .bind(config)
        .bind(function_id)
        .execute(pool)
        .await
        .unwrap();
    for decision in &mut evidence.matches {
        decision.app_id = Some(app_id.clone());
        decision.function_version = Some(1);
        decision.configuration_sha256 = sha256(config.as_bytes());
    }

    let source_payload = String::from_utf8(source.to_bytes().unwrap()).unwrap();
    let (run, outbox) = insert_v32_child_source(
        pool,
        source_payload.clone(),
        source.schedule.received_at_ms,
        Some(&batch_id),
        2,
        2,
    )
    .await;
    install_v32_child_links(pool, terminal, generated_index, function_id, &run, &outbox).await;

    let source_sha256 = sha256(source_payload.as_bytes());
    let scheduled = CompactScheduledRunV2 {
        reservation: None,
        run: CompactRunRefV2::from_snapshot(&run),
        internal_event_id: run.event_id,
        outbox: CompactOutboxRefV2 {
            id: outbox.id,
            account_id: outbox.account_id.clone(),
            workspace_id: outbox.workspace_id.clone(),
            dedupe_key: outbox.dedupe_key.clone(),
            kind: outbox.kind.clone(),
            payload_sha256: source_sha256.clone(),
        },
        source_sha256,
    };
    let decision = evidence
        .matches
        .iter_mut()
        .find(|decision| decision.generated_index == generated_index)
        .expect("the terminal evidence has this generated index");
    decision.app_id = Some(app_id.clone());
    decision.function_version = Some(1);
    decision.configuration_sha256 = sha256(config.as_bytes());
    decision.matching_trigger_indices = vec![0];
    decision.disposition = CompactMatchDispositionV2::BatchScheduled {
        scheduled: Box::new(CompactBatchScheduleV2 {
            batch_id,
            scheduled,
        }),
    };


}

#[derive(Clone, Copy)]
enum V4DuplicateMemberMutation {
    SecondaryExternalId,
    SecondaryInternalId,
    DuplicateWitness,
}

async fn tamper_v4_batch_member_ids(
    pool: &sqlx::SqlitePool,
    evidence: &mut CompactMatchEvidenceV2,
    mutation: V4DuplicateMemberMutation,
) {
    let outbox_id = evidence
        .matches
        .iter()
        .find_map(|decision| match &decision.disposition {
            CompactMatchDispositionV2::BatchScheduled { scheduled } => {
                Some(scheduled.scheduled.outbox.id)
            }
            _ => None,
        })
        .expect("the evidence has a V4 scheduled child");
    let (source_payload, prepared_payload): (String, String) = sqlx::query_as(
        "SELECT payload,prepared_payload FROM native_outbox WHERE id=?",
    )
    .bind(outbox_id)
    .fetch_one(pool)
    .await
    .unwrap();
    let mut source: Value = serde_json::from_str(&source_payload).unwrap();
    let primary_external_id = source["schedule"]["event"]["id"].clone();
    let primary_internal_id = source["schedule"]["internal_event_id"].clone();
    match mutation {
        V4DuplicateMemberMutation::SecondaryExternalId => {
            source["schedule"]["batch"]["events"][0]["event"]["id"] =
                primary_external_id;
        }
        V4DuplicateMemberMutation::SecondaryInternalId => {
            source["schedule"]["batch"]["events"][0]["internal_event_id"] =
                primary_internal_id;
        }
        V4DuplicateMemberMutation::DuplicateWitness => {
            source["schedule"]["batch"]["events"][0]["internal_event_id"] =
                primary_internal_id;
            source["schedule"]["batch"]["events"][0]["event"] =
                source["schedule"]["event"].clone();
            source["members"][1] = source["members"][0].clone();
        }
    }
    let source_payload = serde_json::to_string(&source).unwrap();
    let source_sha256 = sha256(source_payload.as_bytes());
    let mut prepared: Value = serde_json::from_str(&prepared_payload).unwrap();
    prepared["source"] = source;
    prepared["source_sha256"] = serde_json::json!(source_sha256);
    let prepared_payload = serde_json::to_string(&prepared).unwrap();
    let prepared_sha256 = sha256(prepared_payload.as_bytes());

    permit_outbox_source_tampering_for_test(pool).await;
    sqlx::query(
        "UPDATE native_outbox SET payload=?,prepared_payload=?,prepared_sha256=? WHERE id=?",
    )
    .bind(source_payload)
    .bind(prepared_payload)
    .bind(prepared_sha256)
    .bind(outbox_id)
    .execute(pool)
    .await
    .unwrap();

    let scheduled = evidence
        .matches
        .iter_mut()
        .find_map(|decision| match &mut decision.disposition {
            CompactMatchDispositionV2::BatchScheduled { scheduled } => Some(scheduled),
            _ => None,
        })
        .expect("the evidence has a V4 scheduled child");
    scheduled.scheduled.source_sha256 = source_sha256.clone();
    scheduled.scheduled.outbox.payload_sha256 = source_sha256;
}

async fn attach_held_batch_member(
    pool: &sqlx::SqlitePool,
    terminal: &TerminalPayloadView,
    evidence: &mut CompactMatchEvidenceV2,
    function_id: &str,
    generated_index: u16,
) {
    let generated = terminal.generated_at(generated_index).unwrap().unwrap();
    let batch_id = Ulid::from_parts(
        u64::try_from(terminal.finished_at_ms() + 3_000).unwrap(),
        94_000 + u128::from(generated_index),
    )
    .to_string();
    let parent_schedule: ScheduleSourceV1 =
        serde_json::from_str(&terminal.source().source_payload).unwrap();
    let app_id = parent_schedule.identity.app_id;
    let config = r#"{"fv":1,"triggers":[{}]}"#;
    sqlx::query("UPDATE functions SET app_id=?,config=? WHERE id=?")
        .bind(&app_id)
        .bind(config)
        .bind(function_id)
        .execute(pool)
        .await
        .unwrap();
    for decision in &mut evidence.matches {
        decision.app_id = Some(app_id.clone());
        decision.function_version = Some(1);
        decision.configuration_sha256 = sha256(config.as_bytes());
    }

    let expected_event: Value = generated_event_map(&generated).unwrap();
    let event_json = serde_json::to_string(&expected_event).unwrap();
    let member = InternalBatchMemberVersioned {
        event_json: Some(generated.delivery_event_json.clone()),
        provenance: Some(TerminalProvenanceWire::V2(test_terminal_provenance(
            terminal, evidence, &generated,
        ))),
    };
    sqlx::query(
        "INSERT INTO native_batches(batch_id,function_id,batch_key,fire_at_ms,event_bytes)
         VALUES(?,?,'test-key',1700000004000,1)",
    )
    .bind(&batch_id)
    .bind(function_id)
    .execute(pool)
    .await
    .unwrap();
    let internal_id = canonical_ulid(&generated.internal_id).unwrap();
    sqlx::query(
        "INSERT INTO native_batch_items(batch_id,seq,event_id,event_internal_id,event,source_provenance)
         VALUES(?,0,?,?,?,?)",
    )
    .bind(&batch_id)
    .bind(&generated.external_id)
    .bind(internal_id.as_slice())
    .bind(event_json)
    .bind(serde_json::to_string(&member).unwrap())
    .execute(pool)
    .await
    .unwrap();

    let decision = evidence
        .matches
        .iter_mut()
        .find(|decision| decision.generated_index == generated_index)
        .expect("the terminal evidence has this generated index");
    decision.app_id = Some(app_id);
    decision.function_version = Some(1);
    decision.configuration_sha256 = sha256(config.as_bytes());
    decision.matching_trigger_indices = vec![0];
    decision.disposition = CompactMatchDispositionV2::BatchHeld { batch_id };
}

struct BatchChildFixtureOptions {
    source_generated_index: u16,
    child_run_salt: u128,
    primary_only: bool,
    include_v1_sibling: bool,
    alternate_parent_run_id: Option<String>,
    alternate_generated_index: Option<u16>,
    witness_run_salt: Option<u128>,
}

type BatchOutboxMemberSummary = (
    Option<String>,
    Option<String>,
    Option<i64>,
    Option<i64>,
    Option<i64>,
    Option<i64>,
);

fn batch_child_source_for_sql(
    terminal: &TerminalPayloadView,
    evidence: &CompactMatchEvidenceV2,
    function_id: &str,
    batch_id: &str,
    options: &BatchChildFixtureOptions,
) -> InternalScheduleBatchVersionedV4 {
    let child_run_id = Ulid::from_parts(1_700_000_002_000, options.child_run_salt).to_string();
    let mut source = internal_batch_source_for_test(
        terminal,
        evidence,
        options.source_generated_index,
        &child_run_id,
        batch_id,
    );
    source.schedule.identity.function_id = function_id.to_owned();

    if options.primary_only {
        assert!(
            !options.include_v1_sibling,
            "primary-only fixtures have no siblings"
        );
        let generated = terminal
            .generated_at(options.source_generated_index)
            .unwrap()
            .unwrap();
        let current_member = source.members.pop().unwrap();
        source.schedule.internal_event_id = generated.internal_id.clone();
        source.schedule.event = generated_schedule_event(&generated).unwrap();
        source.schedule.batch.as_mut().unwrap().events.clear();
        source.members = vec![current_member];
    }

    if options.include_v1_sibling {
        let child_run_salt = options.child_run_salt;
        let sibling_parent_run_id =
            Ulid::from_parts(1_700_000_000_000, child_run_salt + 1).to_string();
        let sibling_external_id =
            Ulid::from_parts(1_700_000_001_000, child_run_salt + 2).to_string();
        let sibling_internal_id =
            Ulid::from_parts(1_700_000_001_000, child_run_salt + 3).to_string();
        let trace_id = "11111111111111111111111111111111";
        let defer_span_id = "2222222222222222";
        let root_span_id = "3333333333333333";
        let sibling_data = serde_json::json!({
            "_inngest": {
                "fn_slug": source.schedule.function.slug,
                "parent_app_id": source.schedule.identity.app_id,
                "parent_defer_span": {
                    "tp": format!("00-{trace_id}-{defer_span_id}-00"),
                    "dstp": format!("00-{trace_id}-{root_span_id}-00"),
                    "dsid": defer_span_id
                },
                "parent_fn_id": source.schedule.identity.function_id,
                "parent_fn_slug": source.schedule.function.slug,
                "parent_run_id": sibling_parent_run_id
            }
        });
        let sibling_event_json = format!(
            "{{\"id\":{},\"name\":\"inngest/deferred.schedule\",\"data\":{},\"ts\":1700000001000}}",
            serde_json::to_string(&sibling_external_id).unwrap(),
            serde_json::to_string(&sibling_data).unwrap(),
        );
        let sibling_event = ScheduleEvent {
            id: sibling_external_id.clone(),
            name: "inngest/deferred.schedule".into(),
            data: sibling_data,
            ts: 1_700_000_001_000,
            v: None,
            user: serde_json::json!({}),
            meta: None,
        };
        let sibling_v1 = native_step_state::terminal::TerminalProvenanceV1 {
            v: 1,
            parent_run_id: sibling_parent_run_id,
            parent_outbox_id: 1,
            parent_source_sha256: "a".repeat(64),
            parent_schedule_sha256: "b".repeat(64),
            terminal_sha256: "c".repeat(64),
            status: TerminalStatus::Failed,
            generated_index: 0,
            event_rowid: 1,
            external_event_id: sibling_external_id,
            internal_event_id: sibling_internal_id.clone(),
        };
        source
            .schedule
            .batch
            .as_mut()
            .unwrap()
            .events
            .insert(
                0,
                ScheduleBatchEvent {
                    internal_event_id: sibling_internal_id,
                    event: sibling_event,
                },
            );
        source.members.insert(
            1,
            InternalBatchMemberVersioned {
                event_json: Some(sibling_event_json),
                provenance: Some(TerminalProvenanceWire::V1(sibling_v1)),
            },
        );
    }

    source
}

async fn configure_batch_function(
    pool: &sqlx::SqlitePool,
    evidence: &mut CompactMatchEvidenceV2,
    function_id: &str,
    app_id: &str,
) {
    let config = r#"{"fv":1,"triggers":[{}]}"#;
    sqlx::query("UPDATE functions SET app_id=?,config=? WHERE id=?")
        .bind(app_id)
        .bind(config)
        .bind(function_id)
        .execute(pool)
        .await
        .unwrap();
    for decision in &mut evidence.matches {
        decision.app_id = Some(app_id.to_owned());
        decision.function_version = Some(1);
        decision.configuration_sha256 = sha256(config.as_bytes());
    }
}

fn rebind_batch_child_fixture(
    source_payload: &mut String,
    prepared_payload: &mut String,
    member_index: usize,
    parent_run_id: Option<&str>,
    generated_index: Option<u16>,
) -> String {
    let mut source: Value = serde_json::from_str(source_payload).unwrap();
    if let Some(parent_run_id) = parent_run_id {
        source["members"][member_index]["provenance"]["parent_run_id"] =
            serde_json::json!(parent_run_id);
    }
    if let Some(generated_index) = generated_index {
        source["members"][member_index]["provenance"]["generated_index"] =
            serde_json::json!(generated_index);
    }
    *source_payload = serde_json::to_string(&source).unwrap();
    let source_sha256 = sha256(source_payload.as_bytes());

    let mut witness: Value = serde_json::from_str(prepared_payload).unwrap();
    witness["source"] = source;
    witness["source_sha256"] = serde_json::json!(source_sha256);
    *prepared_payload = serde_json::to_string(&witness).unwrap();
    sha256(prepared_payload.as_bytes())
}

async fn attach_batch_child(
    pool: &sqlx::SqlitePool,
    terminal: &TerminalPayloadView,
    evidence: &mut CompactMatchEvidenceV2,
    function_id: &str,
    decision_generated_index: u16,
    batch_id: &str,
    options: BatchChildFixtureOptions,
) -> CompactBatchScheduleV2 {
    let source = batch_child_source_for_sql(
        terminal,
        evidence,
        function_id,
        batch_id,
        &options,
    );
    let source_bytes = source.to_bytes().unwrap();
    let mut source_payload = String::from_utf8(source_bytes).unwrap();
    let versioned_source = ScheduleSource::from_bytes_versioned(source_payload.as_bytes()).unwrap();
    let received_at_ms = source.schedule.received_at_ms;
    let run = child_run_snapshot_for_test(
        &versioned_source,
        2,
        Some(batch_id),
        received_at_ms,
    );
    let prepared = native_step_state::schedule::prepare_source_versioned(
        &versioned_source,
        received_at_ms,
    )
    .unwrap();
    let mut prepared_payload = String::from_utf8(prepared.as_bytes().to_vec()).unwrap();
    let mut prepared_sha256 = prepared.digest().to_owned();
    if options.alternate_parent_run_id.is_some() || options.alternate_generated_index.is_some() {
        let member_index = if options.include_v1_sibling { 2 } else { 1 };
        prepared_sha256 = rebind_batch_child_fixture(
            &mut source_payload,
            &mut prepared_payload,
            member_index,
            options.alternate_parent_run_id.as_deref(),
            options.alternate_generated_index,
        );
    }
    if let Some(witness_run_salt) = options.witness_run_salt {
        let witness_source = batch_child_source_for_sql(
            terminal,
            evidence,
            function_id,
            batch_id,
            &BatchChildFixtureOptions {
                child_run_salt: witness_run_salt,
                ..options
            },
        );
        let witness_source = ScheduleSource::from_bytes_versioned(
            &witness_source.to_bytes().unwrap(),
        )
        .unwrap();
        let witness = native_step_state::schedule::prepare_source_versioned(
            &witness_source,
            received_at_ms,
        )
        .unwrap();
        prepared_payload = String::from_utf8(witness.as_bytes().to_vec()).unwrap();
        prepared_sha256 = witness.digest().to_owned();
    }

    let child_run_id = Ulid::from_bytes(run.run_id).to_string();
    let child_outbox_id = 2_i64;
    let dedupe_key = format!("schedule:{child_run_id}");
    let source_sha256 = sha256(source_payload.as_bytes());
    sqlx::query(
        "INSERT INTO native_outbox
           (id,account_id,workspace_id,dedupe_key,kind,payload,prepared_payload,prepared_sha256)
         VALUES(?, ?, ?, ?, 'schedule_run', ?, ?, ?)",
    )
    .bind(child_outbox_id)
    .bind(&versioned_source.identity().account_id)
    .bind(&versioned_source.identity().env_id)
    .bind(&dedupe_key)
    .bind(&source_payload)
    .bind(&prepared_payload)
    .bind(&prepared_sha256)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO function_runs
           (rowid,run_id,run_started_at,function_id,function_version,trigger_type,event_id,batch_id,workspace_id)
         VALUES(?,?,?,?,?,?,?,?,?)",
    )
    .bind(run.rowid)
    .bind(run.run_id.as_slice())
    .bind(&run.run_started_at)
    .bind(&run.function_id)
    .bind(run.function_version)
    .bind(&run.trigger_type)
    .bind(run.event_id.as_slice())
    .bind(run.batch_id.map(|id| id.to_vec()))
    .bind(&run.workspace_id)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO native_run_status(run_id,function_id,event_internal_id,status)
         VALUES(?,?,?,'queued')",
    )
    .bind(run.run_id.as_slice())
    .bind(function_id)
    .bind(run.event_id.as_slice())
    .execute(pool)
    .await
    .unwrap();

    let role = format!("child:{decision_generated_index}:{function_id}");
    insert_terminal_link(
        pool,
        &terminal.source().run_id,
        "source",
        &role,
        Some(child_outbox_id),
        None,
    )
    .await;
    insert_terminal_link(
        pool,
        &terminal.source().run_id,
        "run",
        &role,
        Some(run.rowid),
        Some(run.run_id),
    )
    .await;
    insert_terminal_link(
        pool,
        &terminal.source().run_id,
        "status",
        &role,
        None,
        Some(run.run_id),
    )
    .await;

    let parent_schedule: ScheduleSourceV1 =
        serde_json::from_str(&terminal.source().source_payload).unwrap();
    configure_batch_function(
        pool,
        evidence,
        function_id,
        &parent_schedule.identity.app_id,
    )
    .await;
    CompactBatchScheduleV2 {
        batch_id: batch_id.to_owned(),
        scheduled: CompactScheduledRunV2 {
            reservation: None,
            run: CompactRunRefV2::from_snapshot(&run),
            internal_event_id: run.event_id,
            outbox: CompactOutboxRefV2 {
                id: child_outbox_id,
                account_id: versioned_source.identity().account_id.clone(),
                workspace_id: versioned_source.identity().env_id.clone(),
                dedupe_key,
                kind: "schedule_run".into(),
                payload_sha256: source_sha256.clone(),
            },
            source_sha256,
        },
    }
}

async fn insert_held_batch_member(
    pool: &sqlx::SqlitePool,
    terminal: &TerminalPayloadView,
    evidence: &CompactMatchEvidenceV2,
    generated_index: u16,
    function_id: &str,
    batch_id: &str,
) {
    insert_held_batch_member_with_parent_run(
        pool,
        terminal,
        evidence,
        generated_index,
        function_id,
        batch_id,
        None,
    )
    .await;
}

async fn insert_held_batch_member_with_parent_run(
    pool: &sqlx::SqlitePool,
    terminal: &TerminalPayloadView,
    evidence: &CompactMatchEvidenceV2,
    generated_index: u16,
    function_id: &str,
    batch_id: &str,
    parent_run_override: Option<&str>,
) {
    let generated = terminal.generated_at(generated_index).unwrap().unwrap();
    let mut provenance = test_terminal_provenance(terminal, evidence, &generated);
    if let Some(parent_run_id) = parent_run_override {
        provenance.parent_run_id = parent_run_id.to_owned();
    }
    let member = InternalBatchMemberVersioned {
        event_json: Some(generated.delivery_event_json.clone()),
        provenance: Some(TerminalProvenanceWire::V2(provenance)),
    };
    let event_json = serde_json::to_string(&generated_event_map(&generated).unwrap()).unwrap();
    let internal_id = canonical_ulid(&generated.internal_id).unwrap();
    sqlx::query(
        "INSERT INTO native_batches(batch_id,function_id,batch_key,fire_at_ms,event_bytes)
         VALUES(?,?,'test-key',1700000002000,1)",
    )
    .bind(batch_id)
    .bind(function_id)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO native_batch_items(batch_id,seq,event_id,event_internal_id,event,source_provenance)
         VALUES(?,0,?,?,?,?)",
    )
    .bind(batch_id)
    .bind(&generated.external_id)
    .bind(internal_id.as_slice())
    .bind(event_json)
    .bind(serde_json::to_string(&member).unwrap())
    .execute(pool)
    .await
    .unwrap();
}

fn set_batch_decision(
    evidence: &mut CompactMatchEvidenceV2,
    generated_index: u16,
    function_id: &str,
    disposition: CompactMatchDispositionV2,
) {
    let decision = evidence
        .matches
        .iter_mut()
        .find(|decision| {
            decision.generated_index == generated_index && decision.function_id == function_id
        })
        .expect("the batch decision exists in the complete decision set");
    decision.matching_trigger_indices = vec![0];
    decision.disposition = disposition;
}

async fn assert_insert_seals_v32_evidence(
    pool: &sqlx::SqlitePool,
    terminal: &TerminalPayloadView,
    evidence: &CompactMatchEvidenceV2,
) {
    let mut connection = pool.acquire().await.unwrap();
    crate::compact_terminal_evidence::validate_v32_batch_receipts_before_seal_in(
        &mut connection,
        evidence,
    )
    .await
    .expect("trusted writer validates exact batch queue, source, and run bindings before seal");
    drop(connection);
    sqlx::query("INSERT INTO native_terminal_evidence_v2(run_id,evidence) VALUES(?,?)")
        .bind(terminal.source().run_id.as_slice())
        .bind(String::from_utf8(evidence.bounded_bytes().unwrap()).unwrap())
        .execute(pool)
        .await
        .unwrap();
    let sealed: i64 =
        sqlx::query_scalar("SELECT sealed FROM native_terminal_anchors WHERE run_id=?")
            .bind(terminal.source().run_id.as_slice())
            .fetch_one(pool)
            .await
            .unwrap();
    let invalid_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM native_terminal_evidence_v2_invalid WHERE run_id=?",
    )
    .bind(terminal.source().run_id.as_slice())
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(sealed, 1, "valid V32 batch evidence seals its anchor");
    assert_eq!(invalid_count, 0, "valid V32 batch evidence replays cleanly");
}

async fn assert_v32_preseal_rejects_and_stays_unsealed(
    pool: &sqlx::SqlitePool,
    terminal: &TerminalPayloadView,
    evidence: &CompactMatchEvidenceV2,
    message: &str,
) {
    let mut connection = pool.acquire().await.unwrap();
    let rejected =
        crate::compact_terminal_evidence::validate_v32_batch_receipts_before_seal_in(
            &mut connection,
            evidence,
        )
        .await;
    assert!(rejected.is_err(), "{message}");
    drop(connection);

    let evidence_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_terminal_evidence_v2 WHERE run_id=?")
            .bind(terminal.source().run_id.as_slice())
            .fetch_one(pool)
            .await
            .unwrap();
    let sealed: i64 =
        sqlx::query_scalar("SELECT sealed FROM native_terminal_anchors WHERE run_id=?")
            .bind(terminal.source().run_id.as_slice())
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(evidence_count, 0, "{message}: invalid evidence was not inserted");
    assert_eq!(sealed, 0, "{message}: invalid evidence did not seal its anchor");
}

fn rebind_child_fixture(
    child: &mut V32ChildSourceFixture,
    provenance_version: Option<u32>,
    generated_index: Option<u16>,
    parent_run_id: Option<String>,
) {
    let mut source: Value = serde_json::from_str(&child.source_payload).unwrap();
    if let Some(provenance_version) = provenance_version {
        source["provenance"]["v"] = serde_json::json!(provenance_version);
    }
    if let Some(generated_index) = generated_index {
        source["provenance"]["generated_index"] = serde_json::json!(generated_index);
    }
    if let Some(parent_run_id) = parent_run_id {
        source["provenance"]["parent_run_id"] = serde_json::json!(parent_run_id);
    }
    child.source_payload = serde_json::to_string(&source).unwrap();
    child.source_sha256 = sha256(child.source_payload.as_bytes());

    let mut witness: Value = serde_json::from_str(&child.prepared_payload).unwrap();
    witness["source"] = source;
    witness["source_sha256"] = serde_json::json!(child.source_sha256);
    child.prepared_payload = serde_json::to_string(&witness).unwrap();
    child.prepared_sha256 = sha256(child.prepared_payload.as_bytes());
}

fn rewrite_child_source_payload(child: &mut V32ChildSourceFixture, source: Value) {
    child.source_payload = serde_json::to_string(&source).unwrap();
    child.source_sha256 = sha256(child.source_payload.as_bytes());

    let mut witness: Value = serde_json::from_str(&child.prepared_payload).unwrap();
    witness["source"] = source;
    witness["source_sha256"] = serde_json::json!(child.source_sha256);
    child.prepared_payload = serde_json::to_string(&witness).unwrap();
    child.prepared_sha256 = sha256(child.prepared_payload.as_bytes());
}

fn rebind_scheduled_child_evidence(evidence: &mut CompactMatchEvidenceV2, child: &V32ChildSourceFixture) {
    let scheduled = evidence
        .matches
        .iter_mut()
        .find_map(|decision| match &mut decision.disposition {
            CompactMatchDispositionV2::Scheduled { scheduled } => Some(scheduled),
            _ => None,
        })
        .expect("the test decision has a scheduled child");
    scheduled.source_sha256 = child.source_sha256.clone();
    scheduled.outbox.payload_sha256 = child.source_sha256.clone();
}

async fn update_child_outbox_source(pool: &sqlx::SqlitePool, child: &V32ChildSourceFixture) {
    sqlx::query(
        "UPDATE native_outbox SET payload=?,prepared_payload=?,prepared_sha256=? WHERE id=2",
    )
    .bind(&child.source_payload)
    .bind(&child.prepared_payload)
    .bind(&child.prepared_sha256)
    .execute(pool)
    .await
    .unwrap();
}

async fn permit_outbox_source_tampering_for_test(pool: &sqlx::SqlitePool) {
    for trigger in [
        "native_outbox_source_immutable",
        "native_outbox_prepared_immutable",
        "native_terminal_source_update",
        "native_runtime_retain_native_outbox_before_update",
    ] {
        let query = match trigger {
            "native_outbox_source_immutable" => "DROP TRIGGER native_outbox_source_immutable",
            "native_outbox_prepared_immutable" => "DROP TRIGGER native_outbox_prepared_immutable",
            "native_terminal_source_update" => "DROP TRIGGER native_terminal_source_update",
            "native_runtime_retain_native_outbox_before_update" => {
                "DROP TRIGGER native_runtime_retain_native_outbox_before_update"
            }
            _ => unreachable!("the trigger names above are static"),
        };
        sqlx::query(query)
            .execute(pool)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn v32_upgrade_keeps_a_v31_empty_receipt_sealed_and_valid() {
    let (pool, terminal) = seed_v31_reader_fixture(V31FixtureMutation::None).await;
    apply_v32(&pool).await;

    let invalid_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM native_terminal_evidence_v2_invalid WHERE run_id=?",
    )
    .bind(terminal.source().run_id.as_slice())
    .fetch_one(&pool)
    .await
    .unwrap();
    let sealed: i64 =
        sqlx::query_scalar("SELECT sealed FROM native_terminal_anchors WHERE run_id=?")
            .bind(terminal.source().run_id.as_slice())
            .fetch_one(&pool)
            .await
            .unwrap();

    assert_eq!(
        invalid_count, 0,
        "V31 empty receipts remain valid after V32"
    );
    assert_eq!(sealed, 1, "V31's AFTER INSERT anchor seal remains intact");

    sqlx::query(
        "INSERT INTO functions(id,app_id,name,slug,config) VALUES('late-registration',NULL,'late','late','{}')",
    )
    .execute(&pool)
    .await
    .unwrap();
    let invalid_after_registry_change: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM native_terminal_evidence_v2_invalid WHERE run_id=?",
    )
    .bind(terminal.source().run_id.as_slice())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        invalid_after_registry_change, 0,
        "replay must not use mutable registrations"
    );
}

#[tokio::test]
async fn v32_insert_requires_complete_decisions_and_rolls_back_before_anchor_seal() {
    let (pool, terminal, evidence, _function_id) = seed_v32_insertable_fixture().await;
    let run_id = terminal.source().run_id;
    let mut incomplete = evidence.clone();
    incomplete.matches.pop();
    let incomplete_bytes = String::from_utf8(incomplete.bounded_bytes().unwrap()).unwrap();
    let evidence_bytes = String::from_utf8(evidence.bounded_bytes().unwrap()).unwrap();

    let mut transaction = pool.begin().await.unwrap();
    let rejected =
        sqlx::query("INSERT INTO native_terminal_evidence_v2(run_id,evidence) VALUES(?,?)")
            .bind(run_id.as_slice())
            .bind(&incomplete_bytes)
            .execute(&mut *transaction)
            .await;
    assert!(
        rejected.is_err(),
        "V32 rejects an incomplete registration decision set"
    );
    let sidecar_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_terminal_evidence_v2 WHERE run_id=?")
            .bind(run_id.as_slice())
            .fetch_one(&mut *transaction)
            .await
            .unwrap();
    let sealed: i64 =
        sqlx::query_scalar("SELECT sealed FROM native_terminal_anchors WHERE run_id=?")
            .bind(run_id.as_slice())
            .fetch_one(&mut *transaction)
            .await
            .unwrap();
    assert_eq!(sidecar_count, 0, "ABORT rolls the evidence row back");
    assert_eq!(sealed, 0, "ABORT leaves the AFTER INSERT anchor unsealed");
    transaction.rollback().await.unwrap();

    sqlx::query("INSERT INTO native_terminal_evidence_v2(run_id,evidence) VALUES(?,?)")
        .bind(run_id.as_slice())
        .bind(evidence_bytes)
        .execute(&pool)
        .await
        .unwrap();

    let sealed: i64 =
        sqlx::query_scalar("SELECT sealed FROM native_terminal_anchors WHERE run_id=?")
            .bind(run_id.as_slice())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        sealed, 1,
        "the preserved AFTER INSERT trigger seals V32 evidence"
    );

    assert!(
        sqlx::query("UPDATE native_terminal_evidence_v2 SET evidence='{}' WHERE run_id=?")
            .bind(run_id.as_slice())
            .execute(&pool)
            .await
            .is_err()
    );
    assert!(
        sqlx::query("DELETE FROM native_terminal_evidence_v2 WHERE run_id=?")
            .bind(run_id.as_slice())
            .execute(&pool)
            .await
            .is_err()
    );

    sqlx::query("UPDATE functions SET archived_at=CURRENT_TIMESTAMP WHERE id='00000000-0000-0000-0000-000000000032'")
        .execute(&pool)
        .await
        .unwrap();
    let invalid_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM native_terminal_evidence_v2_invalid WHERE run_id=?",
    )
    .bind(run_id.as_slice())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        invalid_count, 0,
        "durable replay does not query active registrations"
    );
}

fn serialize_evidence(evidence: &CompactMatchEvidenceV2) -> String {
    serde_json::to_string(evidence).unwrap()
}

fn set_skipped_decision(
    evidence: &mut CompactMatchEvidenceV2,
    reason: &str,
    function_version: Option<u32>,
    configuration: &str,
    trigger_indices: Vec<u32>,
) {
    let decision = evidence.matches.first_mut().unwrap();
    decision.function_version = function_version;
    decision.configuration_sha256 = sha256(configuration.as_bytes());
    decision.matching_trigger_indices = trigger_indices;
    match &mut decision.disposition {
        CompactMatchDispositionV2::Skipped {
            reason: current_reason,
        } => *current_reason = reason.to_owned(),
        _ => panic!("fixture decision must start skipped"),
    }
}

async fn set_function_config(pool: &sqlx::SqlitePool, function_id: &str, config: &str) {
    sqlx::query("UPDATE functions SET config=? WHERE id=?")
        .bind(config)
        .bind(function_id)
        .execute(pool)
        .await
        .unwrap();
}

async fn assert_rejected_and_unsealed(
    pool: &sqlx::SqlitePool,
    run_id: &[u8; 16],
    evidence: &str,
    message: &str,
) {
    let mut transaction = pool.begin().await.unwrap();
    let rejected =
        sqlx::query("INSERT INTO native_terminal_evidence_v2(run_id,evidence) VALUES(?,?)")
            .bind(run_id.as_slice())
            .bind(evidence)
            .execute(&mut *transaction)
            .await;
    assert!(rejected.is_err(), "{message}");

    let evidence_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_terminal_evidence_v2 WHERE run_id=?")
            .bind(run_id.as_slice())
            .fetch_one(&mut *transaction)
            .await
            .unwrap();
    let sealed: i64 =
        sqlx::query_scalar("SELECT sealed FROM native_terminal_anchors WHERE run_id=?")
            .bind(run_id.as_slice())
            .fetch_one(&mut *transaction)
            .await
            .unwrap();
    assert_eq!(evidence_count, 0, "{message}: rejected sidecar rolls back");
    assert_eq!(
        sealed, 0,
        "{message}: rejected insert leaves anchor unsealed"
    );
    transaction.rollback().await.unwrap();
}

async fn assert_accepted_and_sealed(
    pool: &sqlx::SqlitePool,
    terminal: &TerminalPayloadView,
    evidence: &CompactMatchEvidenceV2,
    message: &str,
) {
    sqlx::query("INSERT INTO native_terminal_evidence_v2(run_id,evidence) VALUES(?,?)")
        .bind(terminal.source().run_id.as_slice())
        .bind(String::from_utf8(evidence.bounded_bytes().unwrap()).unwrap())
        .execute(pool)
        .await
        .unwrap_or_else(|error| panic!("{message}: {error}"));
    let sealed: i64 =
        sqlx::query_scalar("SELECT sealed FROM native_terminal_anchors WHERE run_id=?")
            .bind(terminal.source().run_id.as_slice())
            .fetch_one(pool)
            .await
            .unwrap();
    let invalid_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM native_terminal_evidence_v2_invalid WHERE run_id=?",
    )
    .bind(terminal.source().run_id.as_slice())
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(sealed, 1, "{message}: valid evidence seals the anchor");
    assert_eq!(invalid_count, 0, "{message}: valid evidence remains replayable");
}

#[tokio::test]
async fn v32_insert_matches_rust_empty_trigger_index_rules() {
    let (pool, terminal, mut evidence, function_id) = seed_v32_insertable_fixture().await;
    let config = r#"{"fv":1,"triggers":[{}]}"#;
    set_function_config(&pool, &function_id, config).await;

    set_skipped_decision(
        &mut evidence,
        "unsupported_connect",
        Some(1),
        config,
        vec![],
    );
    assert_rejected_and_unsealed(
        &pool,
        &terminal.source().run_id,
        &serialize_evidence(&evidence),
        "only the four Rust-approved skip reasons may have no trigger indices",
    )
    .await;

    for reason in ["invalid_configuration", "no_matching_trigger"] {
        set_skipped_decision(&mut evidence, reason, Some(1), config, vec![0]);
        assert_rejected_and_unsealed(
            &pool,
            &terminal.source().run_id,
            &serialize_evidence(&evidence),
            &format!("{reason} must have no trigger indices"),
        )
        .await;
    }
}

#[tokio::test]
async fn v32_insert_accepts_each_rust_approved_empty_trigger_skip_reason() {
    let config = r#"{"fv":1,"triggers":[]}"#;
    for reason in [
        "invalid_configuration",
        "no_matching_trigger",
        "invalid_function_version",
        "unsupported_trigger",
    ] {
        let (pool, terminal, mut evidence, function_id) = seed_v32_insertable_fixture().await;
        set_function_config(&pool, &function_id, config).await;
        set_skipped_decision(&mut evidence, reason, Some(1), config, vec![]);
        sqlx::query("INSERT INTO native_terminal_evidence_v2(run_id,evidence) VALUES(?,?)")
            .bind(terminal.source().run_id.as_slice())
            .bind(String::from_utf8(evidence.bounded_bytes().unwrap()).unwrap())
            .execute(&pool)
            .await
            .unwrap_or_else(|error| panic!("valid empty-trigger reason {reason}: {error}"));

        let invalid_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_terminal_evidence_v2_invalid WHERE run_id=?",
        )
        .bind(terminal.source().run_id.as_slice())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            invalid_count, 0,
            "{reason} remains valid in the invalid view"
        );
    }
}

#[tokio::test]
async fn v32_insert_rejects_missing_nullable_fields_and_duplicate_json_keys() {
    let (pool, terminal, evidence, function_id) = seed_v32_insertable_fixture().await;
    let evidence_json = serialize_evidence(&evidence);

    let missing_app_id = evidence_json.replacen(
        "\"app_id\":null,",
        &format!("\"function_id\":\"{function_id}\","),
        1,
    );
    assert_ne!(missing_app_id, evidence_json);
    assert_rejected_and_unsealed(
        &pool,
        &terminal.source().run_id,
        &missing_app_id,
        "a missing nullable app_id must not pass through SQL NULL semantics",
    )
    .await;

    let (pool, terminal, evidence, _) = seed_v32_insertable_fixture().await;
    let evidence_json = serialize_evidence(&evidence);
    let configuration_hash = &evidence.matches[0].configuration_sha256;
    let function_version_field = format!(
        "\"app_id\":null,\"function_version\":1,\"configuration_sha256\":\"{configuration_hash}\","
    );
    let duplicate_configuration_fields = format!(
        "\"app_id\":null,\"configuration_sha256\":\"{configuration_hash}\",\"configuration_sha256\":\"{configuration_hash}\","
    );
    let missing_function_version =
        evidence_json.replacen(&function_version_field, &duplicate_configuration_fields, 1);
    assert_ne!(missing_function_version, evidence_json);
    assert_rejected_and_unsealed(
        &pool,
        &terminal.source().run_id,
        &missing_function_version,
        "a missing nullable function_version and duplicate key must be rejected",
    )
    .await;
}

#[tokio::test]
async fn v32_parent_outbox_must_match_source_tenant_workspace_and_kind() {
    for (mismatch, field) in [
        (ParentOutboxMismatch::Account, "account_id"),
        (ParentOutboxMismatch::Workspace, "workspace_id"),
        (ParentOutboxMismatch::Kind, "kind"),
    ] {
        let (pool, terminal, evidence, _) =
            seed_v32_insertable_fixture_with_parent_outbox(Some(mismatch)).await;
        assert_rejected_and_unsealed(
            &pool,
            &terminal.source().run_id,
            &String::from_utf8(evidence.bounded_bytes().unwrap()).unwrap(),
            &format!("parent outbox {field} must match its source"),
        )
        .await;
    }
}

#[tokio::test]
async fn v32_deduplicated_decision_is_an_insertable_positive_path() {
    let (pool, terminal, mut evidence, function_id) = seed_v32_insertable_fixture().await;
    let config = r#"{"fv":1,"triggers":[{}]}"#;
    set_function_config(&pool, &function_id, config).await;
    let (account_id, workspace_id): (String, String) =
        sqlx::query_as("SELECT account_id,workspace_id FROM native_outbox WHERE id=1")
            .fetch_one(&pool)
            .await
            .unwrap();
    let reservation = CompactReservationV2 {
        account_id,
        workspace_id,
        function_id: function_id.clone(),
        event_id: evidence.generated_events[0].external_id.clone(),
        run_id: [0x44; 16],
        created_at_ms: 1_700_000_001_000,
        expires_at_ms: 1_700_000_061_000,
    };
    sqlx::query(
        "INSERT INTO native_function_event_dedupe
           (account_id,workspace_id,function_id,event_id,run_id,created_at_ms,expires_at_ms)
         VALUES(?,?,?,?,?,?,?)",
    )
    .bind(&reservation.account_id)
    .bind(&reservation.workspace_id)
    .bind(&reservation.function_id)
    .bind(&reservation.event_id)
    .bind(reservation.run_id.as_slice())
    .bind(reservation.created_at_ms)
    .bind(reservation.expires_at_ms)
    .execute(&pool)
    .await
    .unwrap();
    evidence.matches[0].function_version = Some(1);
    evidence.matches[0].configuration_sha256 = sha256(config.as_bytes());
    evidence.matches[0].matching_trigger_indices = vec![0];
    evidence.matches[0].disposition = CompactMatchDispositionV2::Deduplicated { reservation };

    evidence.matches[0].matching_trigger_indices.clear();
    assert_rejected_and_unsealed(
        &pool,
        &terminal.source().run_id,
        &serialize_evidence(&evidence),
        "non-skipped decisions cannot have empty trigger indices",
    )
    .await;
    evidence.matches[0].matching_trigger_indices.push(0);

    sqlx::query("INSERT INTO native_terminal_evidence_v2(run_id,evidence) VALUES(?,?)")
        .bind(terminal.source().run_id.as_slice())
        .bind(String::from_utf8(evidence.bounded_bytes().unwrap()).unwrap())
        .execute(&pool)
        .await
        .unwrap();
    let sealed: i64 =
        sqlx::query_scalar("SELECT sealed FROM native_terminal_anchors WHERE run_id=?")
            .bind(terminal.source().run_id.as_slice())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(sealed, 1, "deduplicated evidence seals the V2 anchor");
}

#[tokio::test]
async fn v32_scheduled_compact_parent_children_seal_at_single_and_u16_indices() {
    for (input_count, generated_index) in [(1, 0_u16), (129, 256_u16)] {
        let (pool, terminal, mut evidence, function_id) =
            seed_v32_insertable_fixture_with_input_count(input_count).await;
        attach_scheduled_child(
            &pool,
            &terminal,
            &mut evidence,
            &function_id,
            ScheduledChildFixtureOptions {
                generated_index,
                provenance_version: 2,
                provenance_generated_index: generated_index,
                parent_run_override: None,
                witness_run_salt: None,
                altered_index: None,
            },
        )
        .await;

        let evidence_bytes = String::from_utf8(evidence.bounded_bytes().unwrap()).unwrap();
        sqlx::query("INSERT INTO native_terminal_evidence_v2(run_id,evidence) VALUES(?,?)")
            .bind(terminal.source().run_id.as_slice())
            .bind(evidence_bytes)
            .execute(&pool)
            .await
            .unwrap_or_else(|error| {
                panic!("authentic V2 child at generated index {generated_index}: {error}")
            });
        let sealed: i64 =
            sqlx::query_scalar("SELECT sealed FROM native_terminal_anchors WHERE run_id=?")
                .bind(terminal.source().run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        let invalid_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_terminal_evidence_v2_invalid WHERE run_id=?",
        )
        .bind(terminal.source().run_id.as_slice())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(sealed, 1, "the authentic V2 child seals the anchor");
        assert_eq!(invalid_count, 0, "the inserted compact evidence remains valid");
    }
}

#[tokio::test]
async fn v32_authentic_deferred_sessions_match_single_v4_and_held_paths() {
    let generated_index = 2_u16;

    let (pool, terminal, mut evidence, function_id) =
        seed_v32_insertable_fixture_with_deferred_sessions().await;
    attach_scheduled_child(
        &pool,
        &terminal,
        &mut evidence,
        &function_id,
        ScheduledChildFixtureOptions {
            generated_index,
            provenance_version: 2,
            provenance_generated_index: generated_index,
            parent_run_override: None,
            witness_run_salt: None,
            altered_index: None,
        },
    )
    .await;
    assert_accepted_and_sealed(
        &pool,
        &terminal,
        &evidence,
        "single child retains authentic deferred session metadata",
    )
    .await;

    for generated_is_primary in [false, true] {
        let (pool, terminal, mut evidence, function_id) =
            seed_v32_insertable_fixture_with_deferred_sessions().await;
        attach_v4_batch_child(
            &pool,
            &terminal,
            &mut evidence,
            &function_id,
            generated_index,
            generated_is_primary,
        )
        .await;
        assert_accepted_and_sealed(
            &pool,
            &terminal,
            &evidence,
            if generated_is_primary {
                "V4 primary member retains authentic deferred session metadata"
            } else {
                "V4 secondary member retains authentic deferred session metadata"
            },
        )
        .await;
    }

    let (pool, terminal, mut evidence, function_id) =
        seed_v32_insertable_fixture_with_deferred_sessions().await;
    attach_held_batch_member(
        &pool,
        &terminal,
        &mut evidence,
        &function_id,
        generated_index,
    )
    .await;
    assert_accepted_and_sealed(
        &pool,
        &terminal,
        &evidence,
        "held member retains authentic deferred session metadata",
    )
    .await;
}

#[tokio::test]
async fn v32_v4_batch_scheduled_rejects_duplicate_primary_and_secondary_member_ids() {
    let generated_index = 32_u16;
    for (label, mutation) in [
        (
            "duplicate external event ID",
            V4DuplicateMemberMutation::SecondaryExternalId,
        ),
        (
            "duplicate internal event ID",
            V4DuplicateMemberMutation::SecondaryInternalId,
        ),
        (
            "duplicate current member witness",
            V4DuplicateMemberMutation::DuplicateWitness,
        ),
    ] {
        let (pool, terminal, mut evidence, function_id) =
            seed_v32_insertable_fixture_with_input_count(16).await;
        attach_v4_batch_child(
            &pool,
            &terminal,
            &mut evidence,
            &function_id,
            generated_index,
            true,
        )
        .await;
        tamper_v4_batch_member_ids(&pool, &mut evidence, mutation).await;

        let stored_source: String = sqlx::query_scalar(
            "SELECT payload FROM native_outbox WHERE id=2",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let stored_source: Value = serde_json::from_str(&stored_source).unwrap();
        let generated = terminal.generated_at(generated_index).unwrap().unwrap();
        assert_eq!(
            stored_source["schedule"]["event"]["id"],
            generated.external_id,
            "the primary member remains the authentic current event for {label}"
        );
        assert_eq!(
            stored_source["schedule"]["internal_event_id"],
            generated.internal_id,
            "the primary internal ID remains authentic for {label}"
        );
        assert_eq!(
            stored_source["members"][0]["event_json"],
            generated.delivery_event_json,
            "the matched member retains its authentic event witness for {label}"
        );
        assert_eq!(
            stored_source["members"][0]["provenance"]["generated_index"],
            serde_json::json!(generated_index),
            "the matched member retains its authentic provenance for {label}"
        );

        assert_rejected_and_unsealed(
            &pool,
            &terminal.source().run_id,
            &serialize_evidence(&evidence),
            &format!("V32 rejects a V4 batch source with {label}"),
        )
        .await;
    }

    let (pool, terminal, mut evidence, function_id) =
        seed_v32_insertable_fixture_with_input_count(16).await;
    attach_v4_batch_child(
        &pool,
        &terminal,
        &mut evidence,
        &function_id,
        generated_index,
        true,
    )
    .await;
    assert_insert_seals_v32_evidence(&pool, &terminal, &evidence).await;
}

#[tokio::test]
async fn v32_held_batch_rejects_tampered_authentic_deferred_sessions_and_rolls_back() {
    let generated_index = 2_u16;
    let (pool, terminal, mut evidence, function_id) =
        seed_v32_insertable_fixture_with_deferred_sessions().await;
    let generated = terminal.generated_at(generated_index).unwrap().unwrap();
    let mut event = generated_event_map(&generated).unwrap();
    assert_eq!(
        event["meta"]["sessions"],
        serde_json::json!({"account": "authentic-session"})
    );
    event["meta"]["sessions"]["account"] = serde_json::json!("tampered-session");
    let event_json = serde_json::to_string(&event).unwrap();
    let batch_id = Ulid::from_parts(
        u64::try_from(terminal.finished_at_ms() + 3_000).unwrap(),
        94_000 + u128::from(generated_index),
    )
    .to_string();
    let member = InternalBatchMemberVersioned {
        event_json: Some(generated.delivery_event_json.clone()),
        provenance: Some(TerminalProvenanceWire::V2(test_terminal_provenance(
            &terminal,
            &evidence,
            &generated,
        ))),
    };
    let internal_id = canonical_ulid(&generated.internal_id).unwrap();
    set_batch_decision(
        &mut evidence,
        generated_index,
        &function_id,
        CompactMatchDispositionV2::BatchHeld {
            batch_id: batch_id.clone(),
        },
    );

    let mut transaction = pool.begin().await.unwrap();
    sqlx::query(
        "INSERT INTO native_batches(batch_id,function_id,batch_key,fire_at_ms,event_bytes)
         VALUES(?,?,'test-key',1700000004000,1)",
    )
    .bind(&batch_id)
    .bind(&function_id)
    .execute(&mut *transaction)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO native_batch_items(batch_id,seq,event_id,event_internal_id,event,source_provenance)
         VALUES(?,0,?,?,?,?)",
    )
    .bind(&batch_id)
    .bind(&generated.external_id)
    .bind(internal_id.as_slice())
    .bind(&event_json)
    .bind(serde_json::to_string(&member).unwrap())
    .execute(&mut *transaction)
    .await
    .unwrap();

    let (stored_event, stored_source): (String, String) = sqlx::query_as(
        "SELECT event,source_provenance FROM native_batch_items WHERE batch_id=?",
    )
    .bind(&batch_id)
    .fetch_one(&mut *transaction)
    .await
    .unwrap();
    let stored_event: Value = serde_json::from_str(&stored_event).unwrap();
    let stored_source: Value = serde_json::from_str(&stored_source).unwrap();
    assert_eq!(
        stored_event["meta"]["sessions"]["account"],
        "tampered-session"
    );
    assert_eq!(
        stored_source["event_json"],
        generated.delivery_event_json,
        "only native_batch_items.event is tampered; its source witness stays authentic"
    );

    let rejected = sqlx::query(
        "INSERT INTO native_terminal_evidence_v2(run_id,evidence) VALUES(?,?)",
    )
    .bind(terminal.source().run_id.as_slice())
    .bind(serialize_evidence(&evidence))
    .execute(&mut *transaction)
    .await;
    assert!(
        rejected.is_err(),
        "the held event must retain the authentic session metadata"
    );
    let evidence_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM native_terminal_evidence_v2 WHERE run_id=?",
    )
    .bind(terminal.source().run_id.as_slice())
    .fetch_one(&mut *transaction)
    .await
    .unwrap();
    let sealed: i64 = sqlx::query_scalar(
        "SELECT sealed FROM native_terminal_anchors WHERE run_id=?",
    )
    .bind(terminal.source().run_id.as_slice())
    .fetch_one(&mut *transaction)
    .await
    .unwrap();
    assert_eq!(evidence_count, 0, "rejected evidence rolls back");
    assert_eq!(sealed, 0, "rejected evidence leaves the anchor unsealed");
    transaction.rollback().await.unwrap();

    let batch_rows: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM native_batches WHERE batch_id=?",
    )
    .bind(&batch_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    let item_rows: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM native_batch_items WHERE batch_id=?",
    )
    .bind(&batch_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(batch_rows, 0, "the held batch insertion rolls back");
    assert_eq!(item_rows, 0, "the tampered held member insertion rolls back");
}

#[tokio::test]
async fn v32_batch_held_member_inserts_and_seals_with_current_v2_provenance() {
    let (pool, terminal, mut evidence, function_id) =
        seed_v32_insertable_fixture_with_input_count(16).await;
    let parent_schedule: ScheduleSourceV1 =
        serde_json::from_str(&terminal.source().source_payload).unwrap();
    configure_batch_function(
        &pool,
        &mut evidence,
        &function_id,
        &parent_schedule.identity.app_id,
    )
    .await;
    let generated_index = 32;
    let batch_id = Ulid::from_parts(1_700_000_002_000, 91_001).to_string();
    insert_held_batch_member(
        &pool,
        &terminal,
        &evidence,
        generated_index,
        &function_id,
        &batch_id,
    )
    .await;
    set_batch_decision(
        &mut evidence,
        generated_index,
        &function_id,
        CompactMatchDispositionV2::BatchHeld { batch_id },
    );

    assert_insert_seals_v32_evidence(&pool, &terminal, &evidence).await;
}

#[tokio::test]
async fn v32_held_batch_rejects_fabricated_event_versions_and_rolls_back() {
    let generated_index = 2_u16;
    for fabricated_version in [
        serde_json::json!("fabricated"),
        serde_json::json!(""),
        serde_json::json!(1),
        serde_json::Value::Null,
    ] {
        let (pool, terminal, mut evidence, function_id) = seed_v32_insertable_fixture().await;
        attach_held_batch_member(
            &pool,
            &terminal,
            &mut evidence,
            &function_id,
            generated_index,
        )
        .await;
        let batch_id = evidence
            .matches
            .iter()
            .find_map(|decision| match &decision.disposition {
                CompactMatchDispositionV2::BatchHeld { batch_id }
                    if decision.generated_index == generated_index =>
                {
                    Some(batch_id.clone())
                }
                _ => None,
            })
            .expect("the held decision has its batch ID");
        let generated = terminal.generated_at(generated_index).unwrap().unwrap();
        let mut fabricated_event = generated_event_map(&generated).unwrap();
        fabricated_event["v"] = fabricated_version.clone();
        let fabricated_event_json = serde_json::to_string(&fabricated_event).unwrap();
        sqlx::query("UPDATE native_batch_items SET event=? WHERE batch_id=?")
            .bind(&fabricated_event_json)
            .bind(&batch_id)
            .execute(&pool)
            .await
            .unwrap();

        assert_rejected_and_unsealed(
            &pool,
            &terminal.source().run_id,
            &serialize_evidence(&evidence),
            &format!("V32 rejects fabricated held event v={fabricated_version}"),
        )
        .await;
    }
}

#[tokio::test]
async fn v32_batch_scheduled_accepts_mixed_v1_v2_siblings_with_exact_current_parent() {
    let (pool, terminal, mut evidence, function_id) =
        seed_v32_insertable_fixture_with_input_count(16).await;
    let generated_index = 32;
    let batch_id = Ulid::from_parts(1_700_000_002_000, 91_002).to_string();
    let scheduled = attach_batch_child(
        &pool,
        &terminal,
        &mut evidence,
        &function_id,
        generated_index,
        &batch_id,
        BatchChildFixtureOptions {
            source_generated_index: generated_index,
            child_run_salt: 91_100,
            primary_only: false,
            include_v1_sibling: true,
            alternate_parent_run_id: None,
            alternate_generated_index: None,
            witness_run_salt: None,
        },
    )
    .await;
    let (v1_sibling, v2_current, current_parent): (Option<i64>, Option<i64>, Option<String>) =
        sqlx::query_as(
            "SELECT json_extract(payload,'$.members[1].provenance.v'),
                    json_extract(payload,'$.members[2].provenance.v'),
                    json_extract(payload,'$.members[2].provenance.parent_run_id')
             FROM native_outbox WHERE id=2",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(v1_sibling, Some(1), "the older batch sibling uses V1 provenance");
    assert_eq!(v2_current, Some(2), "the current batch member uses V2 provenance");
    assert_eq!(
        current_parent,
        Some(Ulid::from_bytes(terminal.source().run_id).to_string()),
        "the current V2 member names the exact compact parent"
    );
    set_batch_decision(
        &mut evidence,
        generated_index,
        &function_id,
        CompactMatchDispositionV2::BatchScheduled {
            scheduled: Box::new(scheduled),
        },
    );

    assert_insert_seals_v32_evidence(&pool, &terminal, &evidence).await;
}

#[tokio::test]
async fn v32_batch_scheduled_accepts_v2_member_without_v1_sibling() {
    let (pool, terminal, mut evidence, function_id) =
        seed_v32_insertable_fixture_with_input_count(16).await;
    let generated_index = 32;
    let batch_id = Ulid::from_parts(1_700_000_002_000, 91_006).to_string();
    let scheduled = attach_batch_child(
        &pool,
        &terminal,
        &mut evidence,
        &function_id,
        generated_index,
        &batch_id,
        BatchChildFixtureOptions {
            source_generated_index: generated_index,
            child_run_salt: 91_103,
            primary_only: false,
            include_v1_sibling: false,
            alternate_parent_run_id: None,
            alternate_generated_index: None,
            witness_run_salt: None,
        },
    )
    .await;
    let (first_member_v, current_member_v, current_parent, current_index): (
        Option<i64>,
        Option<i64>,
        Option<String>,
        Option<i64>,
    ) = sqlx::query_as(
        "SELECT json_extract(payload,'$.members[0].provenance.v'),
                json_extract(payload,'$.members[1].provenance.v'),
                json_extract(payload,'$.members[1].provenance.parent_run_id'),
                json_extract(payload,'$.members[1].provenance.generated_index')
         FROM native_outbox WHERE id=2",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(first_member_v, None, "there is no V1 sibling at members[0]");
    assert_eq!(current_member_v, Some(2), "the current V2 member is members[1]");
    assert_eq!(
        current_parent,
        Some(Ulid::from_bytes(terminal.source().run_id).to_string()),
        "the current V2 member names the exact compact parent"
    );
    assert_eq!(current_index, Some(i64::from(generated_index)));
    set_batch_decision(
        &mut evidence,
        generated_index,
        &function_id,
        CompactMatchDispositionV2::BatchScheduled {
            scheduled: Box::new(scheduled),
        },
    );

    assert_insert_seals_v32_evidence(&pool, &terminal, &evidence).await;
}

#[tokio::test]
async fn v32_batch_scheduled_accepts_primary_event_v2_member() {
    let (pool, terminal, mut evidence, function_id) =
        seed_v32_insertable_fixture_with_input_count(16).await;
    let generated_index = 32;
    let generated = terminal.generated_at(generated_index).unwrap().unwrap();
    let batch_id = Ulid::from_parts(1_700_000_002_000, 91_007).to_string();
    let scheduled = attach_batch_child(
        &pool,
        &terminal,
        &mut evidence,
        &function_id,
        generated_index,
        &batch_id,
        BatchChildFixtureOptions {
            source_generated_index: generated_index,
            child_run_salt: 91_104,
            primary_only: true,
            include_v1_sibling: false,
            alternate_parent_run_id: None,
            alternate_generated_index: None,
            witness_run_salt: None,
        },
    )
    .await;
    let (
        primary_internal_id,
        primary_event_id,
        batch_event_count,
        member_count,
        member_v,
        member_index,
    ): BatchOutboxMemberSummary = sqlx::query_as(
        "SELECT json_extract(payload,'$.schedule.internal_event_id'),
                json_extract(payload,'$.schedule.event.id'),
                json_array_length(payload,'$.schedule.batch.events'),
                json_array_length(payload,'$.members'),
                json_extract(payload,'$.members[0].provenance.v'),
                json_extract(payload,'$.members[0].provenance.generated_index')
         FROM native_outbox WHERE id=2",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(primary_internal_id.as_deref(), Some(generated.internal_id.as_str()));
    assert_eq!(primary_event_id.as_deref(), Some(generated.external_id.as_str()));
    assert_eq!(batch_event_count, Some(0), "the source has no batch.events");
    assert_eq!(member_count, Some(1), "the source has only members[0]");
    assert_eq!(member_v, Some(2), "the primary member uses V2 provenance");
    assert_eq!(member_index, Some(i64::from(generated_index)));
    set_batch_decision(
        &mut evidence,
        generated_index,
        &function_id,
        CompactMatchDispositionV2::BatchScheduled {
            scheduled: Box::new(scheduled),
        },
    );

    assert_insert_seals_v32_evidence(&pool, &terminal, &evidence).await;
}

#[tokio::test]
async fn v32_batch_started_and_held_separates_old_scheduled_batch_from_new_member() {
    let (pool, terminal, mut evidence, function_id) =
        seed_v32_insertable_fixture_with_input_count(16).await;
    let generated_index = 32;
    let old_batch_id = Ulid::from_parts(1_700_000_002_000, 91_003).to_string();
    let held_batch_id = Ulid::from_parts(1_700_000_002_000, 91_004).to_string();
    assert_ne!(old_batch_id, held_batch_id);
    let scheduled = attach_batch_child(
        &pool,
        &terminal,
        &mut evidence,
        &function_id,
        generated_index,
        &old_batch_id,
        BatchChildFixtureOptions {
            source_generated_index: generated_index + 1,
            child_run_salt: 91_101,
            primary_only: false,
            include_v1_sibling: false,
            alternate_parent_run_id: None,
            alternate_generated_index: None,
            witness_run_salt: None,
        },
    )
    .await;
    insert_held_batch_member(
        &pool,
        &terminal,
        &evidence,
        generated_index,
        &function_id,
        &held_batch_id,
    )
    .await;
    let generated = terminal.generated_at(generated_index).unwrap().unwrap();
    let old_scheduled_generated = terminal.generated_at(generated_index + 1).unwrap().unwrap();
    let (old_member_index, old_member_internal_id): (Option<i64>, Option<String>) = sqlx::query_as(
        "SELECT json_extract(payload,'$.members[1].provenance.generated_index'),
                json_extract(payload,'$.members[1].provenance.internal_event_id')
         FROM native_outbox WHERE id=2",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(old_member_index, Some(i64::from(generated_index + 1)));
    assert_eq!(
        old_member_internal_id.as_deref(),
        Some(old_scheduled_generated.internal_id.as_str()),
        "the scheduled receipt belongs to generated index 33"
    );
    let held_member_index: Option<i64> = sqlx::query_scalar(
        "SELECT json_extract(source_provenance,'$.provenance.generated_index')
         FROM native_batch_items WHERE batch_id=?",
    )
    .bind(&held_batch_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(held_member_index, Some(i64::from(generated_index)));
    let old_scheduled_contains_new_member: i64 = sqlx::query_scalar(
        "SELECT count(*)
         FROM native_outbox o, json_each(o.payload,'$.schedule.batch.events') member
         WHERE o.id=2 AND json_extract(member.value,'$.internal_event_id')=?",
    )
    .bind(&generated.internal_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        old_scheduled_contains_new_member, 0,
        "the old scheduled batch carries its earlier member, not the newly held event"
    );
    set_batch_decision(
        &mut evidence,
        generated_index,
        &function_id,
        CompactMatchDispositionV2::BatchStartedAndHeld {
            held_batch_id,
            scheduled: Some(Box::new(scheduled)),
        },
    );

    assert_insert_seals_v32_evidence(&pool, &terminal, &evidence).await;
}

#[tokio::test]
async fn v32_batch_preseal_rejects_coordinated_queue_item_id_rewrite() {
    let (pool, terminal, mut evidence, function_id) =
        seed_v32_insertable_fixture_with_input_count(16).await;
    let generated_index = 32;
    attach_v4_batch_child(
        &pool,
        &terminal,
        &mut evidence,
        &function_id,
        generated_index,
        false,
    )
    .await;
    let (outbox_id, batch_id) = evidence
        .matches
        .iter()
        .find_map(|decision| match &decision.disposition {
            CompactMatchDispositionV2::BatchScheduled { scheduled } => {
                Some((scheduled.scheduled.outbox.id, scheduled.batch_id.clone()))
            }
            _ => None,
        })
        .expect("the fixture contains one V4 batch schedule");
    let mut connection = pool.acquire().await.unwrap();
    crate::compact_terminal_evidence::validate_v32_batch_receipts_before_seal_in(
        &mut connection,
        &evidence,
    )
    .await
    .expect("the matched source, witness, and child run pass before tampering");
    drop(connection);

    let prepared_payload: String = sqlx::query_scalar(
        "SELECT prepared_payload FROM native_outbox WHERE id=?",
    )
    .bind(outbox_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    let mut prepared: Value = serde_json::from_str(&prepared_payload).unwrap();
    let wrong_item_id = native_step_state::queue_item::hash_id("coordinated-wrong-batch-item");
    let logical_key = format!(
        "{}-{}",
        native_step_state::queue_item::hash_id(&function_id),
        native_step_state::queue_item::hash_id(&batch_id),
    );
    let expected_item_id = native_step_state::queue_item::hash_id(&format!(
        "{function_id}:{logical_key}"
    ));
    assert_ne!(wrong_item_id, expected_item_id);
    prepared["item_id"] = json!(wrong_item_id);
    let mut queue_item: Value =
        serde_json::from_str(prepared["queue_args"][0].as_str().unwrap()).unwrap();
    queue_item["id"] = json!(wrong_item_id);
    prepared["queue_args"][0] = json!(serde_json::to_string(&queue_item).unwrap());
    let prepared_payload = serde_json::to_string(&prepared).unwrap();
    let prepared_sha256 = sha256(prepared_payload.as_bytes());

    permit_outbox_source_tampering_for_test(&pool).await;
    sqlx::query(
        "UPDATE native_outbox SET prepared_payload=?,prepared_sha256=? WHERE id=?",
    )
    .bind(prepared_payload)
    .bind(prepared_sha256)
    .bind(outbox_id)
    .execute(&pool)
    .await
    .unwrap();
    assert_v32_preseal_rejects_and_stays_unsealed(
        &pool,
        &terminal,
        &evidence,
        "coordinated item_id and queue_args retampering is rejected",
    )
    .await;
}

#[tokio::test]
async fn v32_batch_preseal_binds_source_internal_event_to_child_run() {
    let (pool, terminal, mut evidence, function_id) =
        seed_v32_insertable_fixture_with_input_count(16).await;
    let generated_index = 32;
    attach_v4_batch_child(
        &pool,
        &terminal,
        &mut evidence,
        &function_id,
        generated_index,
        false,
    )
    .await;
    let (outbox_id, batch_id) = evidence
        .matches
        .iter()
        .find_map(|decision| match &decision.disposition {
            CompactMatchDispositionV2::BatchScheduled { scheduled } => {
                Some((scheduled.scheduled.outbox.id, scheduled.batch_id.clone()))
            }
            _ => None,
        })
        .expect("the fixture contains one V4 batch schedule");

    let source_payload: String = sqlx::query_scalar("SELECT payload FROM native_outbox WHERE id=?")
        .bind(outbox_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    let mut source_json: Value = serde_json::from_str(&source_payload).unwrap();
    let original_primary_internal_id = source_json["schedule"]["internal_event_id"].clone();
    let original_primary_event = source_json["schedule"]["event"].clone();
    let first_batch_internal_id = source_json["schedule"]["batch"]["events"][0]
        ["internal_event_id"]
        .clone();
    let first_batch_event = source_json["schedule"]["batch"]["events"][0]["event"].clone();
    source_json["schedule"]["internal_event_id"] = first_batch_internal_id.clone();
    source_json["schedule"]["event"] = first_batch_event;
    source_json["schedule"]["batch"]["events"][0]["internal_event_id"] =
        original_primary_internal_id.clone();
    source_json["schedule"]["batch"]["events"][0]["event"] = original_primary_event;
    source_json["members"].as_array_mut().unwrap().swap(0, 1);
    let source: InternalScheduleBatchVersionedV4 =
        serde_json::from_value(source_json).unwrap();
    let source_payload = String::from_utf8(source.to_bytes().unwrap()).unwrap();
    let source_sha256 = sha256(source_payload.as_bytes());
    let source_for_witness = native_step_state::schedule::VersionedScheduleSource::from_bytes(
        &source.to_bytes().unwrap(),
    )
    .unwrap();
    let prepared = native_step_state::schedule::prepare_source_versioned(
        &source_for_witness,
        source.schedule.received_at_ms,
    )
    .unwrap();
    let prepared_payload = String::from_utf8(prepared.as_bytes().to_vec()).unwrap();
    let prepared_sha256 = prepared.digest().to_owned();

    permit_outbox_source_tampering_for_test(&pool).await;
    sqlx::query(
        "UPDATE native_outbox SET payload=?,prepared_payload=?,prepared_sha256=? WHERE id=?",
    )
    .bind(source_payload)
    .bind(prepared_payload)
    .bind(prepared_sha256)
    .bind(outbox_id)
    .execute(&pool)
    .await
    .unwrap();
    let scheduled = evidence
        .matches
        .iter_mut()
        .find_map(|decision| match &mut decision.disposition {
            CompactMatchDispositionV2::BatchScheduled { scheduled } => Some(scheduled),
            _ => None,
        })
        .unwrap();
    assert_eq!(scheduled.batch_id, batch_id);
    scheduled.scheduled.source_sha256 = source_sha256.clone();
    scheduled.scheduled.outbox.payload_sha256 = source_sha256;

    assert_v32_preseal_rejects_and_stays_unsealed(
        &pool,
        &terminal,
        &evidence,
        "source.internal_event_id must match the compact receipt and function_runs.event_id",
    )
    .await;
}

#[tokio::test]
async fn v32_batch_preseal_requires_function_run_batch_id_to_match_source() {
    let (pool, terminal, mut evidence, function_id) =
        seed_v32_insertable_fixture_with_input_count(16).await;
    let generated_index = 32;
    attach_v4_batch_child(
        &pool,
        &terminal,
        &mut evidence,
        &function_id,
        generated_index,
        false,
    )
    .await;
    let (run_rowid, batch_id) = evidence
        .matches
        .iter()
        .find_map(|decision| match &decision.disposition {
            CompactMatchDispositionV2::BatchScheduled { scheduled } => {
                Some((scheduled.scheduled.run.rowid, scheduled.batch_id.clone()))
            }
            _ => None,
        })
        .expect("the fixture contains one V4 batch schedule");
    let wrong_batch_id = Ulid::from_parts(1_700_000_004_000, 99_031).to_string();
    assert_ne!(batch_id, wrong_batch_id);
    sqlx::query("DROP TRIGGER native_terminal_run_update")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE function_runs SET batch_id=? WHERE rowid=?")
        .bind(crate::run_status::ulid_bytes(&wrong_batch_id).unwrap().as_slice())
        .bind(run_rowid)
        .execute(&pool)
        .await
        .unwrap();

    assert_v32_preseal_rejects_and_stays_unsealed(
        &pool,
        &terminal,
        &evidence,
        "function_runs.batch_id must equal the scheduled source batch ID",
    )
    .await;
}

#[tokio::test]
async fn v32_batch_held_direct_insert_rejects_tampered_parent_run_and_accepts_exact_provenance() {
    let bad_parent_run = Ulid::from_parts(1_700_000_003_000, 91_998).to_string();
    for (label, tampered_parent_run, batch_salt) in [
        ("matching parent run", false, 91_010),
        ("tampered parent run", true, 91_011),
    ] {
        let (pool, terminal, mut evidence, function_id) =
            seed_v32_insertable_fixture_with_input_count(16).await;
        let parent_schedule: ScheduleSourceV1 =
            serde_json::from_str(&terminal.source().source_payload).unwrap();
        configure_batch_function(
            &pool,
            &mut evidence,
            &function_id,
            &parent_schedule.identity.app_id,
        )
        .await;
        let generated_index = 32;
        let batch_id = Ulid::from_parts(1_700_000_002_000, batch_salt).to_string();
        let parent_run_override = tampered_parent_run.then_some(bad_parent_run.as_str());
        insert_held_batch_member_with_parent_run(
            &pool,
            &terminal,
            &evidence,
            generated_index,
            &function_id,
            &batch_id,
            parent_run_override,
        )
        .await;

        let actual_parent_run = Ulid::from_bytes(terminal.source().run_id).to_string();
        let stored_parent_run: String = sqlx::query_scalar(
            "SELECT json_extract(source_provenance,'$.provenance.parent_run_id')
             FROM native_batch_items WHERE batch_id=?",
        )
        .bind(&batch_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            stored_parent_run,
            parent_run_override.unwrap_or(&actual_parent_run),
            "only the held witness parent run is changed for {label}"
        );

        set_batch_decision(
            &mut evidence,
            generated_index,
            &function_id,
            CompactMatchDispositionV2::BatchHeld { batch_id },
        );
        if tampered_parent_run {
            assert_rejected_and_unsealed(
                &pool,
                &terminal.source().run_id,
                &serialize_evidence(&evidence),
                &format!("V32 rejects the held witness with {label}"),
            )
            .await;
        } else {
            assert_insert_seals_v32_evidence(&pool, &terminal, &evidence).await;
        }
    }
}

#[tokio::test]
async fn v32_batch_started_and_held_rejects_reused_prior_batch_or_inconsistent_child_run_snapshot() {
    // The parent-run case below checks a malformed child run snapshot. A same-run
    // parent/child fixture cannot reach the later distinct-run guard: the parent
    // requires a terminal native_run_status row, while scheduled children require
    // that same primary-keyed row to be queued.
    for (label, reuse_batch_id, reuse_parent_run) in [
        ("prior batch", true, false),
        ("child snapshot uses the terminal parent run ID", false, true),
    ] {
        let (pool, terminal, mut evidence, function_id) =
            seed_v32_insertable_fixture_with_input_count(16).await;
        let generated_index = 32;
        let held_batch_id = Ulid::from_parts(1_700_000_002_000, 91_008).to_string();
        let scheduled_batch_id = if reuse_batch_id {
            held_batch_id.clone()
        } else {
            Ulid::from_parts(1_700_000_002_000, 91_009).to_string()
        };
        let mut scheduled = attach_batch_child(
            &pool,
            &terminal,
            &mut evidence,
            &function_id,
            generated_index,
            &scheduled_batch_id,
            BatchChildFixtureOptions {
                source_generated_index: generated_index + 1,
                child_run_salt: 91_110,
                primary_only: false,
                include_v1_sibling: false,
                alternate_parent_run_id: None,
                alternate_generated_index: None,
                witness_run_salt: None,
            },
        )
        .await;
        insert_held_batch_member(
            &pool,
            &terminal,
            &evidence,
            generated_index,
            &function_id,
            &held_batch_id,
        )
        .await;
        if reuse_parent_run {
            scheduled.scheduled.run.run_id = terminal.source().run_id;
        }
        set_batch_decision(
            &mut evidence,
            generated_index,
            &function_id,
            CompactMatchDispositionV2::BatchStartedAndHeld {
                held_batch_id,
                scheduled: Some(Box::new(scheduled)),
            },
        );
        assert_rejected_and_unsealed(
            &pool,
            &terminal.source().run_id,
            &serialize_evidence(&evidence),
            &format!("V32 rejects a started-and-held receipt with {label}"),
        )
        .await;
    }
}

#[tokio::test]
async fn v32_batch_scheduled_rejects_alternate_parent_index_and_prepared_witness() {
    let alternate_parent = Ulid::from_parts(1_700_000_003_000, 91_999).to_string();
    for (label, alternate_parent_run_id, alternate_generated_index, witness_run_salt) in [
        ("alternate parent", Some(alternate_parent), None, None),
        ("alternate generated index", None, Some(31), None),
        ("prepared witness for another child", None, None, Some(92_999)),
    ] {
        let (pool, terminal, mut evidence, function_id) =
            seed_v32_insertable_fixture_with_input_count(16).await;
        let generated_index = 32;
        let batch_id = Ulid::from_parts(1_700_000_002_000, 91_005).to_string();
        let scheduled = attach_batch_child(
            &pool,
            &terminal,
            &mut evidence,
            &function_id,
            generated_index,
            &batch_id,
            BatchChildFixtureOptions {
                source_generated_index: generated_index,
                child_run_salt: 91_102,
                primary_only: false,
                include_v1_sibling: false,
                alternate_parent_run_id,
                alternate_generated_index,
                witness_run_salt,
            },
        )
        .await;
        set_batch_decision(
            &mut evidence,
            generated_index,
            &function_id,
            CompactMatchDispositionV2::BatchScheduled {
                scheduled: Box::new(scheduled),
            },
        );
        assert_rejected_and_unsealed(
            &pool,
            &terminal.source().run_id,
            &serialize_evidence(&evidence),
            &format!("V32 rejects a batch child with {label}"),
        )
        .await;
    }
}

#[tokio::test]
async fn v32_scheduled_compact_parent_children_reject_v1_index_parent_and_witness_mismatches() {
    let bad_parent = Ulid::from_parts(1_700_000_000_000, 900_000).to_string();
    for (label, provenance_version, provenance_index, parent, witness_salt, altered_index) in [
        ("inner V1 provenance", 1, 0, None, None, None),
        ("altered generated index", 2, 0, None, None, Some(2)),
        ("mismatched parent run", 2, 0, Some(bad_parent), None, None),
        (
            "prepared witness for a different source",
            2,
            0,
            None,
            Some(99_999),
            None,
        ),
    ] {
        let (pool, terminal, mut evidence, function_id) = seed_v32_insertable_fixture().await;
        attach_scheduled_child(
            &pool,
            &terminal,
            &mut evidence,
            &function_id,
            ScheduledChildFixtureOptions {
                generated_index: 0,
                provenance_version,
                provenance_generated_index: provenance_index,
                parent_run_override: parent,
                witness_run_salt: witness_salt,
                altered_index,
            },
        )
        .await;
        assert_rejected_and_unsealed(
            &pool,
            &terminal.source().run_id,
            &String::from_utf8(evidence.bounded_bytes().unwrap()).unwrap(),
            &format!("V32 rejects {label}"),
        )
        .await;
    }
}

#[tokio::test]
async fn v32_single_child_source_tampering_rejects_and_rolls_back() {
    #[derive(Clone, Copy)]
    enum Tampering {
        OuterVersionReal,
        ProvenanceVersionReal,
        Timestamp,
        Metadata,
        NonTextEventJson,
    }

    for (label, tampering) in [
        ("outer source v=2.0", Tampering::OuterVersionReal),
        ("inner provenance v=2.0", Tampering::ProvenanceVersionReal),
        ("generated event timestamp", Tampering::Timestamp),
        ("generated event metadata", Tampering::Metadata),
        ("non-text generated event_json", Tampering::NonTextEventJson),
    ] {
        let (pool, terminal, mut evidence, function_id) = seed_v32_insertable_fixture().await;
        let mut child = attach_scheduled_child(
            &pool,
            &terminal,
            &mut evidence,
            &function_id,
            ScheduledChildFixtureOptions {
                generated_index: 0,
                provenance_version: 2,
                provenance_generated_index: 0,
                parent_run_override: None,
                witness_run_salt: None,
                altered_index: None,
            },
        )
        .await;
        let mut source: Value = serde_json::from_str(&child.source_payload).unwrap();
        match tampering {
            Tampering::OuterVersionReal => source["v"] = serde_json::json!(2.0),
            Tampering::ProvenanceVersionReal => {
                source["provenance"]["v"] = serde_json::json!(2.0)
            }
            Tampering::Timestamp => {
                let event_json = source["event_json"].as_str().unwrap();
                let (prefix, timestamp) = event_json.rsplit_once(",\"ts\":").unwrap();
                let timestamp = timestamp.trim_end_matches('}').parse::<i64>().unwrap();
                source["event_json"] = serde_json::json!(
                    format!("{prefix},\"ts\":{}", timestamp + 1) + "}"
                );
            }
            Tampering::Metadata => {
                let mut event_json = source["event_json"].as_str().unwrap().to_owned();
                event_json.pop();
                event_json.push_str(",\"meta\":{\"sessions\":{\"tamper\":\"yes\"}}}");
                source["event_json"] = serde_json::json!(event_json);
            }
            Tampering::NonTextEventJson => {
                let event_json = source["event_json"].as_str().unwrap().to_owned();
                source["event_json"] = serde_json::from_str(&event_json).unwrap();
            }
        }
        rewrite_child_source_payload(&mut child, source);
        rebind_scheduled_child_evidence(&mut evidence, &child);
        permit_outbox_source_tampering_for_test(&pool).await;
        update_child_outbox_source(&pool, &child).await;

        assert_rejected_and_unsealed(
            &pool,
            &terminal.source().run_id,
            &String::from_utf8(evidence.bounded_bytes().unwrap()).unwrap(),
            &format!("V32 rejects {label}"),
        )
        .await;
    }
}

#[tokio::test]
async fn v32_altered_authentic_deferred_session_metadata_rejects_and_rolls_back() {
    let generated_index = 2_u16;
    let (pool, terminal, mut evidence, function_id) =
        seed_v32_insertable_fixture_with_deferred_sessions().await;
    let mut child = attach_scheduled_child(
        &pool,
        &terminal,
        &mut evidence,
        &function_id,
        ScheduledChildFixtureOptions {
            generated_index,
            provenance_version: 2,
            provenance_generated_index: generated_index,
            parent_run_override: None,
            witness_run_salt: None,
            altered_index: None,
        },
    )
    .await;
    let mut source: Value = serde_json::from_str(&child.source_payload).unwrap();
    let event_json = source["event_json"].as_str().unwrap();
    let altered_event_json = event_json.replace("authentic-session", "altered-session");
    assert_ne!(event_json, altered_event_json);
    source["event_json"] = serde_json::json!(altered_event_json);
    rewrite_child_source_payload(&mut child, source);
    rebind_scheduled_child_evidence(&mut evidence, &child);
    permit_outbox_source_tampering_for_test(&pool).await;
    update_child_outbox_source(&pool, &child).await;

    assert_rejected_and_unsealed(
        &pool,
        &terminal.source().run_id,
        &String::from_utf8(evidence.bounded_bytes().unwrap()).unwrap(),
        "V32 rejects an altered authentic deferred session while rolling back the sidecar",
    )
    .await;
}

#[tokio::test]
async fn v32_invalid_view_reports_trigger_index_and_duplicate_key_violations() {
    let (pool, terminal, mut evidence, _) = seed_v32_insertable_fixture().await;
    set_skipped_decision(
        &mut evidence,
        "unsupported_connect",
        Some(1),
        r#"{"fv":1,"triggers":[]}"#,
        vec![],
    );
    sqlx::query("DROP TRIGGER native_terminal_evidence_v2_insert")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO native_terminal_evidence_v2(run_id,evidence) VALUES(?,?)")
        .bind(terminal.source().run_id.as_slice())
        .bind(serialize_evidence(&evidence))
        .execute(&pool)
        .await
        .unwrap();
    let invalid_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM native_terminal_evidence_v2_invalid WHERE run_id=?",
    )
    .bind(terminal.source().run_id.as_slice())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        invalid_count, 1,
        "invalid empty-trigger disposition is visible"
    );

    let (pool, terminal, evidence, function_id) = seed_v32_insertable_fixture().await;
    let duplicate_key_evidence = serialize_evidence(&evidence).replacen(
        "\"app_id\":null,",
        &format!("\"function_id\":\"{function_id}\","),
        1,
    );
    sqlx::query("DROP TRIGGER native_terminal_evidence_v2_insert")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO native_terminal_evidence_v2(run_id,evidence) VALUES(?,?)")
        .bind(terminal.source().run_id.as_slice())
        .bind(duplicate_key_evidence)
        .execute(&pool)
        .await
        .unwrap();
    let invalid_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM native_terminal_evidence_v2_invalid WHERE run_id=?",
    )
    .bind(terminal.source().run_id.as_slice())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        invalid_count, 1,
        "duplicate JSON keys are visible to the invalid view"
    );

    let (pool, terminal, evidence, _) =
        seed_v32_insertable_fixture_with_parent_outbox(Some(ParentOutboxMismatch::Workspace)).await;
    sqlx::query("DROP TRIGGER native_terminal_evidence_v2_insert")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO native_terminal_evidence_v2(run_id,evidence) VALUES(?,?)")
        .bind(terminal.source().run_id.as_slice())
        .bind(String::from_utf8(evidence.bounded_bytes().unwrap()).unwrap())
        .execute(&pool)
        .await
        .unwrap();
    let invalid_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM native_terminal_evidence_v2_invalid WHERE run_id=?",
    )
    .bind(terminal.source().run_id.as_slice())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        invalid_count, 1,
        "source and parent outbox workspace must agree"
    );
}
