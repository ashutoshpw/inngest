use super::*;

const V32_SQL: &str = include_str!("../native_migrations/000032_terminal_compact_v2_matches.sql");

#[derive(Clone, Copy, Eq, PartialEq)]
enum ParentOutboxMismatch {
    Account,
    Workspace,
    Kind,
}

async fn apply_v32(pool: &sqlx::SqlitePool) {
    let markers = [
        "CREATE VIEW native_terminal_v2_matches(",
        "CREATE VIEW native_terminal_v2_expected_links AS",
        "DROP VIEW native_terminal_evidence_v2_invalid;",
        "CREATE VIEW native_terminal_evidence_v2_invalid AS",
        "DROP TRIGGER native_terminal_evidence_v2_insert;",
        "CREATE TRIGGER native_terminal_evidence_v2_insert",
    ];
    let mut starts = Vec::with_capacity(markers.len());
    let mut search_from = 0;
    for marker in markers {
        let relative = V32_SQL[search_from..].find(marker).unwrap();
        let start = search_from + relative;
        starts.push(start);
        search_from = start + marker.len();
    }
    for (index, start) in starts.iter().copied().enumerate() {
        let end = starts.get(index + 1).copied().unwrap_or(V32_SQL.len());
        sqlx::raw_sql(&V32_SQL[start..end])
            .execute(pool)
            .await
            .unwrap_or_else(|error| panic!("V32 statement {index} failed: {error}"));
    }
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
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap();
    crate::migrations::migrate(&pool).await.unwrap();
    apply_v32(&pool).await;

    let (schedule, source, metadata_identifier, prepared_payload, projection) =
        v31_source_fixture(V31FixtureMutation::None, 1);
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
