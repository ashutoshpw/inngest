use super::*;
use crate::compact_terminal_evidence::{CompactMatchDispositionV2, CompactMatchEvidenceV2};
use native_step_state::terminal::{InternalScheduleBatchVersionedV4, TerminalProvenanceWire};
use serde_json::{Value, json};
use sqlx::Connection;

const APP_ID: &str = "00000000-0000-4000-c000-000000000031";
const FUNCTION_ID: &str = "33333333-3333-4333-a333-333333333333";

type BatchItemRow = (i64, String, Vec<u8>, String, Option<String>);
type BatchItemRows = Vec<BatchItemRow>;

async fn insert_batch_function(pool: &sqlx::SqlitePool, max_size: i64) {
    super::insert_v2_test_function(
        pool,
        APP_ID,
        FUNCTION_ID,
        "serve",
        "inngest/deferred.schedule",
        "batch-child",
        Some(json!({"maxSize": max_size, "timeout": "1s"})),
    )
    .await;
}

fn generated_map(
    terminal: &native_step_state::terminal::TerminalPayloadView,
    index: u16,
) -> (
    native_step_state::terminal::TerminalGeneratedEventView,
    Value,
) {
    let generated = terminal.generated_at(index).unwrap().unwrap();
    let event: Value =
        native_step_state::terminal::ProjectionEventV1::from_json(&generated.delivery_event_json)
            .and_then(|event| event.map_json())
            .ok()
            .and_then(|map| serde_json::from_str(&map).ok())
            .unwrap();
    (generated, event)
}

async fn seed_deferred_spans(
    pool: &sqlx::SqlitePool,
    terminal: &native_step_state::terminal::TerminalPayloadView,
    tokens: &[&str],
    now_ms: i64,
) -> Vec<String> {
    let parent = ScheduleSource::from_bytes(terminal.source().source_payload.as_bytes()).unwrap();
    let identity = parent.identity();
    let trace_id = crate::run_trace::trace_id(&identity.run_id);
    let root_span_id = crate::run_trace::root_span_id(&identity.run_id);
    let mut span_ids = Vec::with_capacity(tokens.len());
    for (offset, token) in tokens.iter().enumerate() {
        let (generated, _) = generated_map(terminal, u16::try_from(offset + 2).unwrap());
        let delivery: Value = serde_json::from_str(&generated.delivery_event_json).unwrap();
        let deferred_hash = format!("single-pass-{token}");
        let span_id = delivery["data"]["_inngest"]["parent_defer_span"]["dsid"]
            .as_str()
            .unwrap()
            .to_owned();
        let attributes = json!({
            "dynamic.status": "Completed",
            "run.id": identity.run_id,
            "function.id": identity.function_id,
            "app.id": identity.app_id,
            "account.id": identity.account_id,
            "env.id": identity.env_id,
            "defer.hashed_id": deferred_hash,
            "defer.fn_slug": "handler",
            "defer.status": "after_run",
            "defer.event_id": generated.external_id,
        });
        sqlx::query(
            "INSERT INTO spans
             (span_id,trace_id,parent_span_id,name,start_time,end_time,attributes,links,
              dynamic_span_id,account_id,app_id,function_id,run_id,env_id,output,status,input,
              event_ids,is_deferred)
             VALUES (?, ?, ?, 'executor.defer', ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, NULL,
                     'Completed', NULL, NULL, FALSE)",
        )
        .bind(&span_id)
        .bind(&trace_id)
        .bind(&root_span_id)
        .bind(crate::intake::sqlite_timestamp(now_ms))
        .bind(crate::intake::sqlite_timestamp(now_ms))
        .bind(attributes.to_string())
        .bind(&span_id)
        .bind(&identity.account_id)
        .bind(&identity.app_id)
        .bind(&identity.function_id)
        .bind(&identity.run_id)
        .bind(&identity.env_id)
        .execute(pool)
        .await
        .unwrap();
        span_ids.push(span_id);
    }
    span_ids
}

async fn assert_no_event_reservations(
    connection: &mut sqlx::SqliteConnection,
    function_id: &str,
    generated_ids: &[String],
) {
    for event_id in generated_ids {
        let reservations: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_function_event_dedupe
             WHERE function_id=? AND event_id=?",
        )
        .bind(function_id)
        .bind(event_id)
        .fetch_one(&mut *connection)
        .await
        .unwrap();
        assert_eq!(reservations, 0, "batch members do not reserve per event");
    }
}

async fn batch_source_and_witness(
    pool: &sqlx::SqlitePool,
) -> (i64, String, String, String, String) {
    let (outbox_id, payload, prepared_payload, prepared_sha256): (i64, String, String, String) =
        sqlx::query_as(
            "SELECT id,payload,prepared_payload,prepared_sha256 FROM native_outbox
             WHERE kind='schedule_run' AND prepared_payload IS NOT NULL
             ORDER BY id DESC LIMIT 1",
        )
        .fetch_one(pool)
        .await
        .unwrap();
    let source = InternalScheduleBatchVersionedV4::from_bytes(
        payload.as_bytes(),
        &crate::operation_store::terminal_store::digest(payload.as_bytes()),
    )
    .expect("batch receipt is canonical versioned V4");
    assert_eq!(source.to_bytes().unwrap().as_slice(), payload.as_bytes());
    let witness = native_step_state::schedule::PreparedScheduleV1::from_bytes_versioned(
        prepared_payload.as_bytes(),
        &prepared_sha256,
    )
    .expect("batch prepared bytes are canonical");
    assert_eq!(witness.as_bytes(), prepared_payload.as_bytes());
    assert_eq!(
        witness.source_digest(),
        crate::operation_store::terminal_store::digest(payload.as_bytes())
    );
    let batch_id = &source.schedule.batch.as_ref().unwrap().id;
    let logical_key = format!(
        "{}-{}",
        native_step_state::queue_item::hash_id(&source.schedule.identity.function_id),
        native_step_state::queue_item::hash_id(batch_id),
    );
    assert_eq!(
        witness.item_id(),
        native_step_state::queue_item::hash_id(&format!(
            "{}:{logical_key}",
            source.schedule.identity.function_id
        ))
    );
    let run_id = source.schedule.identity.run_id.clone();
    assert_eq!(witness.run_id(), run_id);
    (
        outbox_id,
        payload,
        prepared_payload,
        prepared_sha256,
        run_id,
    )
}

async fn seed_near_limit_open_batch(
    pool: &sqlx::SqlitePool,
    terminal: &native_step_state::terminal::TerminalPayloadView,
    now_ms: i64,
) -> (String, Vec<String>) {
    const MAX_BATCH_EVENT_BYTES: usize = 96 * 1024;
    let config = crate::batch::Batch::from_config(&json!({"maxSize": 5, "timeout": "1s"})).unwrap();
    let internal_id = ulid::Ulid::from_parts(now_ms as u64, 90_001).to_bytes();
    let external_id = ulid::Ulid::from_parts(now_ms as u64, 90_002).to_string();
    let seed_delivery = json!({
        "id": external_id,
        "name": "test/seeded-batch-member",
        "data": {"pad": "seed"},
        "ts": now_ms,
    })
    .to_string();
    let seed_event = native_step_state::terminal::ProjectionEventV1::from_json(&seed_delivery)
        .and_then(|event| event.map_json())
        .ok()
        .and_then(|map| serde_json::from_str(&map).ok())
        .unwrap();
    let mut connection = pool.acquire().await.unwrap();
    let seeded = crate::batch::append_with_member_versioned(
        &mut connection,
        FUNCTION_ID,
        &config,
        &seed_event,
        &internal_id,
        now_ms,
        None,
    )
    .await
    .unwrap();
    let crate::batch::AppendedWithMember::Held { batch_id } = seeded else {
        panic!("seed member should open a batch")
    };

    let (earlier_generated, earlier_map) = generated_map(terminal, 2);
    let (current_generated, current_map) = generated_map(terminal, 3);
    let earlier_cost = batch_event_cost(&earlier_map);
    let current_cost = batch_event_cost(&current_map);
    let seed_cost = batch_event_cost(&seed_event);
    let remaining_existing_cost =
        MAX_BATCH_EVENT_BYTES - seed_cost - earlier_cost - current_cost + 1;
    let public_costs = [
        remaining_existing_cost / 2,
        remaining_existing_cost - remaining_existing_cost / 2,
    ];
    let mut previous_ids = vec![external_id];
    for (index, target_cost) in public_costs.into_iter().enumerate() {
        let suffix = 90_003 + (index as u128 * 2);
        let public_id = ulid::Ulid::from_parts(now_ms as u64, suffix).to_string();
        let empty_public = json!({
            "id": public_id,
            "name": "test/large-public-batch-member",
            "data": {"pad": ""},
            "ts": now_ms,
            "user": {},
        });
        let empty_cost = batch_event_cost(&empty_public);
        let pad_len = target_cost.saturating_sub(empty_cost);
        let public_event = json!({
            "id": empty_public["id"].as_str().unwrap(),
            "name": "test/large-public-batch-member",
            "data": {"pad": "x".repeat(pad_len)},
            "ts": now_ms,
            "user": {},
        });
        let public_cost = batch_event_cost(&public_event);
        assert_eq!(public_cost, target_cost);
        assert!(
            public_event.to_string().len() <= 65_536,
            "each earlier member must fit the direct schedule event limit"
        );
        let public_internal_id = ulid::Ulid::from_parts(now_ms as u64, suffix + 1).to_bytes();
        let appended = crate::batch::append_with_member_versioned(
            &mut connection,
            FUNCTION_ID,
            &config,
            &public_event,
            &public_internal_id,
            now_ms,
            None,
        )
        .await
        .unwrap();
        assert!(matches!(
            appended,
            crate::batch::AppendedWithMember::Held { batch_id: ref held } if held == &batch_id
        ));
        previous_ids.push(public_event["id"].as_str().unwrap().to_owned());
    }
    let event_bytes: i64 =
        sqlx::query_scalar("SELECT event_bytes FROM native_batches WHERE batch_id=?")
            .bind(&batch_id)
            .fetch_one(&mut *connection)
            .await
            .unwrap();
    assert_eq!(
        usize::try_from(event_bytes).unwrap(),
        MAX_BATCH_EVENT_BYTES - earlier_cost - current_cost + 1
    );
    assert!(usize::try_from(event_bytes).unwrap() <= MAX_BATCH_EVENT_BYTES);
    assert!(
        usize::try_from(event_bytes).unwrap() + earlier_cost <= MAX_BATCH_EVENT_BYTES,
        "the earlier generated member still fits in the original batch"
    );
    assert!(
        usize::try_from(event_bytes).unwrap() + earlier_cost + current_cost > MAX_BATCH_EVENT_BYTES,
        "the incoming member crosses the real aggregate batch limit"
    );
    let previous_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_batch_items WHERE batch_id=?")
            .bind(&batch_id)
            .fetch_one(&mut *connection)
            .await
            .unwrap();
    assert_eq!(
        previous_count, 3,
        "overflow includes all earlier held members"
    );
    assert_eq!(earlier_generated.generated_index, 2);
    assert_eq!(current_generated.generated_index, 3);
    (batch_id, previous_ids)
}

async fn seed_near_limit_public_batch(
    pool: &sqlx::SqlitePool,
    terminal: &native_step_state::terminal::TerminalPayloadView,
    now_ms: i64,
) -> (String, Vec<String>, Vec<String>, Vec<Value>) {
    const MAX_BATCH_EVENT_BYTES: usize = 96 * 1024;
    let config = crate::batch::Batch::from_config(&json!({"maxSize": 5, "timeout": "1s"})).unwrap();
    let first_internal_id = ulid::Ulid::from_parts(now_ms as u64, 91_001).to_bytes();
    let first_external_id = ulid::Ulid::from_parts(now_ms as u64, 91_002).to_string();
    let first_event: Value = serde_json::from_str(
        &native_step_state::terminal::ProjectionEventV1::from_json(
            &json!({
                "id": first_external_id,
                "name": "test/seeded-public-batch-member",
                "data": {"pad": "seed"},
                "ts": now_ms,
            })
            .to_string(),
        )
        .and_then(|event| event.map_json())
        .unwrap(),
    )
    .unwrap();
    let mut connection = pool.acquire().await.unwrap();
    let seeded = crate::batch::append_with_member_versioned(
        &mut connection,
        FUNCTION_ID,
        &config,
        &first_event,
        &first_internal_id,
        now_ms,
        None,
    )
    .await
    .unwrap();
    let crate::batch::AppendedWithMember::Held { batch_id } = seeded else {
        panic!("the first public member should open a batch")
    };

    let (_, generated_event) = generated_map(terminal, 2);
    let generated_cost = batch_event_cost(&generated_event);
    let first_cost = batch_event_cost(&first_event);
    let remaining_existing_cost = MAX_BATCH_EVENT_BYTES - generated_cost + 1 - first_cost;
    let public_costs = [
        remaining_existing_cost / 2,
        remaining_existing_cost - remaining_existing_cost / 2,
    ];
    let mut event_ids = vec![first_external_id];
    let mut internal_ids = vec![crate::intake::ulid_string(&first_internal_id)];
    let mut events = vec![first_event];
    for (index, target_cost) in public_costs.into_iter().enumerate() {
        let suffix = 91_003 + (index as u128 * 2);
        let public_id = ulid::Ulid::from_parts(now_ms as u64, suffix).to_string();
        let empty_public = json!({
            "id": public_id,
            "name": "test/large-public-batch-member",
            "data": {"pad": ""},
            "ts": now_ms,
            "user": {},
        });
        let empty_cost = batch_event_cost(&empty_public);
        let public_event = json!({
            "id": empty_public["id"].as_str().unwrap(),
            "name": "test/large-public-batch-member",
            "data": {"pad": "x".repeat(target_cost.saturating_sub(empty_cost))},
            "ts": now_ms,
            "user": {},
        });
        assert_eq!(batch_event_cost(&public_event), target_cost);
        assert!(public_event.to_string().len() <= 65_536);
        let public_internal_id = ulid::Ulid::from_parts(now_ms as u64, suffix + 1).to_bytes();
        let appended = crate::batch::append_with_member_versioned(
            &mut connection,
            FUNCTION_ID,
            &config,
            &public_event,
            &public_internal_id,
            now_ms,
            None,
        )
        .await
        .unwrap();
        assert!(matches!(
            appended,
            crate::batch::AppendedWithMember::Held { batch_id: ref held } if held == &batch_id
        ));
        event_ids.push(public_event["id"].as_str().unwrap().to_owned());
        internal_ids.push(crate::intake::ulid_string(&public_internal_id));
        events.push(public_event);
    }
    let event_bytes: i64 =
        sqlx::query_scalar("SELECT event_bytes FROM native_batches WHERE batch_id=?")
            .bind(&batch_id)
            .fetch_one(&mut *connection)
            .await
            .unwrap();
    assert_eq!(
        usize::try_from(event_bytes).unwrap(),
        MAX_BATCH_EVENT_BYTES - generated_cost + 1
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM native_batch_items WHERE batch_id=?",)
            .bind(&batch_id)
            .fetch_one(&mut *connection)
            .await
            .unwrap(),
        3,
        "the seeded batch contains public events only"
    );
    (batch_id, event_ids, internal_ids, events)
}

fn batch_event_cost(event: &Value) -> usize {
    event
        .to_string()
        .len()
        .max(native_step_state::go_json::go_json(event).unwrap().len())
        + 128
}

#[tokio::test]
async fn matcher_v2_batch_schedule_seals_exact_v4_source_and_preserves_defer_links() {
    let (_directory, pool) = super::super::super::super::tests::database().await;
    let now = 1_800_000_000_000;
    let tokens = ["batch-fill-0"];
    let token_refs = tokens.to_vec();
    let (_terminal, terminal_view, generated_ids) =
        super::terminal_v2_test_input(&pool, now, &token_refs).await;
    let span_ids = seed_deferred_spans(&pool, &terminal_view, &token_refs, now).await;
    crate::compact_terminal_evidence::apply_v32_test_migration(&pool).await;
    insert_batch_function(&pool, 1).await;

    let mut connection = pool.acquire().await.unwrap();
    let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await.unwrap();
    crate::operation_store::terminal_store::project_terminal_v2_for_test_in(
        &mut transaction,
        &terminal_view,
        now,
        false,
    )
    .await
    .unwrap();
    let evidence_bytes: String =
        sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
            .bind(terminal_view.source().run_id.as_slice())
            .fetch_one(&mut *transaction)
            .await
            .unwrap();
    let evidence = CompactMatchEvidenceV2::from_bounded_bytes(evidence_bytes.as_bytes()).unwrap();
    let batch_id = match &evidence.matches[2].disposition {
        CompactMatchDispositionV2::BatchScheduled { scheduled } => {
            assert_eq!(evidence.matches[2].generated_index, 2);
            scheduled.batch_id.clone()
        }
        other => panic!("the first generated member should start the batch: {other:?}"),
    };
    assert_eq!(evidence.matches[2].function_id, FUNCTION_ID);
    assert_eq!(evidence.generated_events.len(), 3);
    crate::compact_terminal_evidence::verify_v32_receipt_in(&mut transaction, &terminal_view)
        .await
        .unwrap();
    assert_no_event_reservations(&mut transaction, FUNCTION_ID, &generated_ids).await;
    transaction.commit().await.unwrap();

    let (outbox_id, payload, prepared_payload, prepared_sha256, run_id) =
        batch_source_and_witness(&pool).await;
    let source = InternalScheduleBatchVersionedV4::from_bytes(
        payload.as_bytes(),
        &crate::operation_store::terminal_store::digest(payload.as_bytes()),
    )
    .unwrap();
    let batch = source.schedule.batch.as_ref().unwrap();
    assert_eq!(batch.id, batch_id);
    assert_eq!(source.members.len(), 1);
    for (position, generated_index) in [2_u16].into_iter().enumerate() {
        let generated = terminal_view
            .generated_at(generated_index)
            .unwrap()
            .unwrap();
        let member = &source.members[position];
        assert_eq!(
            member.event_json.as_deref(),
            Some(generated.delivery_event_json.as_str())
        );
        let Some(TerminalProvenanceWire::V2(provenance)) = member.provenance.as_ref() else {
            panic!("terminal batch members keep V2 provenance")
        };
        assert_eq!(provenance.generated_index, generated_index);
        assert_eq!(provenance.external_event_id, generated.external_id);
        assert_eq!(provenance.internal_event_id, generated.internal_id);
        assert_eq!(
            provenance.parent_run_id,
            crate::intake::ulid_string(&terminal_view.source().run_id)
        );
    }
    let witness = native_step_state::schedule::PreparedScheduleV1::from_bytes_versioned(
        prepared_payload.as_bytes(),
        &prepared_sha256,
    )
    .unwrap();
    assert_eq!(
        witness.source_digest(),
        crate::operation_store::terminal_store::digest(payload.as_bytes())
    );
    let owner: String = sqlx::query_scalar("SELECT owner FROM native_run_owners WHERE outbox_id=?")
        .bind(outbox_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(owner, "legacy", "batch scheduling preserves run ownership");
    for span_id in span_ids {
        let child_run_id: Option<String> = sqlx::query_scalar(
            "SELECT json_extract(attributes,'$.\"defer.child_run_id\"')
             FROM spans WHERE span_id=?",
        )
        .bind(span_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(child_run_id.as_deref(), Some(run_id.as_str()));
    }

    sqlx::query("DELETE FROM functions WHERE id=?")
        .bind(FUNCTION_ID)
        .execute(&pool)
        .await
        .unwrap();
    let mut connection = pool.acquire().await.unwrap();
    crate::compact_terminal_evidence::verify_v32_receipt_in(&mut connection, &terminal_view)
        .await
        .expect("sealed matcher evidence replays after registry removal");
}

#[tokio::test]
async fn matcher_v2_batch_timeout_takes_then_replays_without_registry() {
    let (_directory, pool) = super::super::super::super::tests::database().await;
    let now = 1_800_000_000_000;
    let tokens = ["batch-timeout-0", "batch-timeout-1"];
    let token_refs = tokens.to_vec();
    let (_terminal, terminal_view, generated_ids) =
        super::terminal_v2_test_input(&pool, now, &token_refs).await;
    let span_ids = seed_deferred_spans(&pool, &terminal_view, &token_refs, now).await;
    crate::compact_terminal_evidence::apply_v32_test_migration(&pool).await;
    insert_batch_function(&pool, 5).await;
    let mut connection = pool.acquire().await.unwrap();
    let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await.unwrap();
    crate::operation_store::terminal_store::project_terminal_v2_for_test_in(
        &mut transaction,
        &terminal_view,
        now,
        false,
    )
    .await
    .unwrap();
    let evidence_bytes: String =
        sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
            .bind(terminal_view.source().run_id.as_slice())
            .fetch_one(&mut *transaction)
            .await
            .unwrap();
    let evidence = CompactMatchEvidenceV2::from_bounded_bytes(evidence_bytes.as_bytes()).unwrap();
    let batch_id = match &evidence.matches[2].disposition {
        CompactMatchDispositionV2::BatchHeld { batch_id } => batch_id.clone(),
        other => panic!("first member should be held: {other:?}"),
    };
    assert!(matches!(
        &evidence.matches[3].disposition,
        CompactMatchDispositionV2::BatchHeld { batch_id: held } if held == &batch_id
    ));
    crate::compact_terminal_evidence::verify_v32_receipt_in(&mut transaction, &terminal_view)
        .await
        .unwrap();
    assert_no_event_reservations(&mut transaction, FUNCTION_ID, &generated_ids).await;
    transaction.commit().await.unwrap();

    assert_eq!(
        crate::batch::fire_due_versioned(&pool, now + 5_000)
            .await
            .unwrap(),
        1
    );
    let (outbox_id, payload, _, _, run_id) = batch_source_and_witness(&pool).await;
    let source = InternalScheduleBatchVersionedV4::from_bytes(
        payload.as_bytes(),
        &crate::operation_store::terminal_store::digest(payload.as_bytes()),
    )
    .unwrap();
    assert_eq!(source.schedule.batch.as_ref().unwrap().id, batch_id);
    assert_eq!(source.members.len(), 2);
    let run = crate::run_status::ulid_bytes(&run_id).unwrap();
    let run_record: (Vec<u8>, Vec<u8>, Option<Vec<u8>>) =
        sqlx::query_as("SELECT run_id,event_id,batch_id FROM function_runs WHERE run_id=?")
            .bind(run.as_slice())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(run_record.0.as_slice(), run.as_slice());
    assert_eq!(
        run_record.1.as_slice(),
        crate::run_status::ulid_bytes(&source.schedule.internal_event_id)
            .unwrap()
            .as_slice()
    );
    assert_eq!(
        run_record.2.as_deref(),
        Some(
            ulid::Ulid::from_string(&batch_id)
                .unwrap()
                .to_bytes()
                .as_slice()
        )
    );
    let batch_rows: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_batches WHERE batch_id=?")
            .bind(&batch_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    let item_rows: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_batch_items WHERE batch_id=?")
            .bind(&batch_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        (batch_rows, item_rows),
        (0, 0),
        "timeout take deletes the open batch"
    );
    let owner: String = sqlx::query_scalar("SELECT owner FROM native_run_owners WHERE outbox_id=?")
        .bind(outbox_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(owner, "legacy");
    for span_id in span_ids {
        let child_run_id: Option<String> = sqlx::query_scalar(
            "SELECT json_extract(attributes,'$.\"defer.child_run_id\"')
             FROM spans WHERE span_id=?",
        )
        .bind(span_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(child_run_id.as_deref(), Some(run_id.as_str()));
    }
    sqlx::query("DELETE FROM functions WHERE id=?")
        .bind(FUNCTION_ID)
        .execute(&pool)
        .await
        .unwrap();
    let mut connection = pool.acquire().await.unwrap();
    crate::compact_terminal_evidence::verify_v32_receipt_in(&mut connection, &terminal_view)
        .await
        .expect("sealed BatchHeld decisions replay after take and deregistration");
}

#[tokio::test]
async fn matcher_v2_byte_overflow_keeps_old_receipt_distinct_from_current_hold() {
    let (_directory, pool) = super::super::super::super::tests::database().await;
    let now = 1_800_000_000_000;
    let (_terminal, terminal_view, generated_ids) =
        super::terminal_v2_test_input(&pool, now, &["batch-overflow-0", "batch-overflow-1"]).await;
    crate::compact_terminal_evidence::apply_v32_test_migration(&pool).await;
    insert_batch_function(&pool, 5).await;
    let (old_batch_id, mut previous_event_ids) =
        seed_near_limit_open_batch(&pool, &terminal_view, now).await;
    previous_event_ids.push(
        terminal_view
            .generated_at(2)
            .unwrap()
            .unwrap()
            .external_id
            .clone(),
    );

    let mut connection = pool.acquire().await.unwrap();
    let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await.unwrap();
    crate::operation_store::terminal_store::project_terminal_v2_for_test_in(
        &mut transaction,
        &terminal_view,
        now,
        false,
    )
    .await
    .unwrap();
    let evidence_bytes: String =
        sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
            .bind(terminal_view.source().run_id.as_slice())
            .fetch_one(&mut *transaction)
            .await
            .unwrap();
    let evidence = CompactMatchEvidenceV2::from_bounded_bytes(evidence_bytes.as_bytes()).unwrap();
    assert!(matches!(
        &evidence.matches[2].disposition,
        CompactMatchDispositionV2::BatchHeld { .. }
    ));
    let (held_batch_id, receipt_batch_id, outbox_id) = match &evidence.matches[3].disposition {
        CompactMatchDispositionV2::BatchStartedAndHeld {
            held_batch_id,
            scheduled: Some(scheduled),
        } => (
            held_batch_id.clone(),
            scheduled.batch_id.clone(),
            scheduled.scheduled.outbox.id,
        ),
        other => {
            panic!("byte overflow should take the old batch after the earlier hold: {other:?}")
        }
    };
    assert_eq!(receipt_batch_id, old_batch_id);
    assert_ne!(held_batch_id, receipt_batch_id);
    let old_source_payload: String =
        sqlx::query_scalar("SELECT payload FROM native_outbox WHERE id=?")
            .bind(outbox_id)
            .fetch_one(&mut *transaction)
            .await
            .unwrap();
    let old_source = InternalScheduleBatchVersionedV4::from_bytes(
        old_source_payload.as_bytes(),
        &crate::operation_store::terminal_store::digest(old_source_payload.as_bytes()),
    )
    .expect("the earlier terminal member requires the canonical V4 batch source");
    let mut scheduled_event_ids = vec![old_source.schedule.event.id.clone()];
    scheduled_event_ids.extend(
        old_source
            .schedule
            .batch
            .as_ref()
            .expect("the overflow receipt carries the taken batch")
            .events
            .iter()
            .map(|event| event.event.id.clone()),
    );
    assert_eq!(scheduled_event_ids, previous_event_ids);
    assert_eq!(old_source.members.len(), previous_event_ids.len());
    let Some(TerminalProvenanceWire::V2(provenance)) = old_source
        .members
        .last()
        .and_then(|member| member.provenance.as_ref())
    else {
        panic!("the earlier generated member keeps its V2 provenance");
    };
    assert_eq!(provenance.generated_index, 2);
    crate::compact_terminal_evidence::verify_v32_receipt_in(&mut transaction, &terminal_view)
        .await
        .unwrap();
    assert_no_event_reservations(&mut transaction, FUNCTION_ID, &generated_ids).await;
    let (batch_rows, held_event_rows): (i64, i64) = sqlx::query_as(
        "SELECT
            (SELECT count(*) FROM native_batches WHERE batch_id=?),
            (SELECT count(*) FROM native_batch_items WHERE batch_id=? AND event_id=?)",
    )
    .bind(&held_batch_id)
    .bind(&held_batch_id)
    .bind(&generated_ids[3])
    .fetch_one(&mut *transaction)
    .await
    .unwrap();
    assert_eq!((batch_rows, held_event_rows), (1, 1));
    transaction.commit().await.unwrap();

    // This compact V2 fixture has no legacy terminal intent; bind its sealed
    // parent receipt to the direct owner contract before ancestry replay.
    let parent_outbox_id = match &terminal_view.source().authority {
        native_step_state::operation::SourceAuthority::Schedule { outbox_id } => *outbox_id,
        _ => panic!("the terminal fixture uses a scheduled parent source"),
    };
    sqlx::query("DROP TRIGGER native_run_owners_owner_guard")
        .execute(&pool)
        .await
        .unwrap();
    let direct_owner_rows =
        sqlx::query("UPDATE native_run_owners SET owner='direct' WHERE run_id=? AND outbox_id=?")
            .bind(crate::intake::ulid_string(&terminal_view.source().run_id))
            .bind(parent_outbox_id)
            .execute(&pool)
            .await
            .unwrap()
            .rows_affected();
    assert_eq!(direct_owner_rows, 1);

    assert_eq!(
        crate::batch::fire_due_versioned(&pool, now + 5_000)
            .await
            .unwrap(),
        1,
        "the held batch is taken into a second V4 schedule"
    );
    let (held_outbox_id, held_payload, _, _, held_run_id) = batch_source_and_witness(&pool).await;
    let held_source = InternalScheduleBatchVersionedV4::from_bytes(
        held_payload.as_bytes(),
        &crate::operation_store::terminal_store::digest(held_payload.as_bytes()),
    )
    .unwrap();
    assert_eq!(
        held_source.schedule.batch.as_ref().unwrap().id,
        held_batch_id
    );
    let member_provenance = held_source.members[0]
        .provenance
        .as_ref()
        .expect("the taken held event retains its original V2 proof");
    let TerminalProvenanceWire::V2(member_provenance) = member_provenance else {
        panic!("the taken held member keeps full-width V2 provenance")
    };
    assert_eq!(member_provenance.generated_index, 3);
    assert_eq!(receipt_batch_id, old_batch_id);
    assert_ne!(receipt_batch_id, held_batch_id);
    let mut connection = pool.acquire().await.unwrap();
    let ancestry = crate::internal_source::verify_compact_parent_ancestry_v4_for_test(
        &mut connection,
        &held_payload,
        held_outbox_id,
        1,
    )
    .await
    .expect("the sealed BatchStartedAndHeld decision replays after take");
    assert_eq!(ancestry.len(), 1);
    assert_eq!(ancestry[0].generated_index, 3);
    assert_eq!(
        ancestry[0].selected_run_id,
        crate::run_status::ulid_bytes(&held_run_id).unwrap()
    );
}

#[tokio::test]
async fn matcher_v2_public_only_byte_overflow_replays_after_removal() {
    let (_directory, pool) = super::super::super::super::tests::database().await;
    let now = 1_800_000_000_000;
    let (_terminal, terminal_view, generated_ids) =
        super::terminal_v2_test_input(&pool, now, &["public-overflow"]).await;
    crate::compact_terminal_evidence::apply_v32_test_migration(&pool).await;
    insert_batch_function(&pool, 5).await;
    let (old_batch_id, event_ids, internal_ids, events) =
        seed_near_limit_public_batch(&pool, &terminal_view, now).await;

    let mut connection = pool.acquire().await.unwrap();
    let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await.unwrap();
    crate::operation_store::terminal_store::project_terminal_v2_for_test_in(
        &mut transaction,
        &terminal_view,
        now,
        false,
    )
    .await
    .unwrap();
    let evidence_bytes: String =
        sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
            .bind(terminal_view.source().run_id.as_slice())
            .fetch_one(&mut *transaction)
            .await
            .unwrap();
    let evidence = CompactMatchEvidenceV2::from_bounded_bytes(evidence_bytes.as_bytes()).unwrap();
    let decision = evidence
        .matches
        .iter()
        .find(|decision| decision.function_id == FUNCTION_ID && decision.generated_index == 2)
        .expect("the public batch overflow has a matched function decision");
    let (held_batch_id, receipt_batch_id, outbox_id, scheduled) = match &decision.disposition {
        CompactMatchDispositionV2::BatchStartedAndHeld {
            held_batch_id,
            scheduled: Some(scheduled),
        } => (
            held_batch_id.clone(),
            scheduled.batch_id.clone(),
            scheduled.scheduled.outbox.id,
            &scheduled.scheduled,
        ),
        other => panic!("public-only byte overflow should take the old batch: {other:?}"),
    };
    assert_eq!(receipt_batch_id, old_batch_id);
    assert_ne!(receipt_batch_id, held_batch_id);

    let (payload, prepared_payload, prepared_sha256, account_id, workspace_id): (
        String,
        String,
        String,
        String,
        String,
    ) = sqlx::query_as(
        "SELECT payload,prepared_payload,prepared_sha256,account_id,workspace_id
         FROM native_outbox WHERE id=?",
    )
    .bind(outbox_id)
    .fetch_one(&mut *transaction)
    .await
    .unwrap();
    let source_json: Value = serde_json::from_str(&payload).unwrap();
    assert_eq!(source_json["v"], 1);
    assert!(source_json.get("members").is_none());
    assert!(source_json.get("provenance").is_none());
    assert_eq!(source_json["batch"]["id"], old_batch_id);
    let ScheduleSource::PublicV1(source) = ScheduleSource::from_bytes(payload.as_bytes()).unwrap()
    else {
        panic!("the prior public-only batch must keep its V1 source")
    };
    assert_eq!(source.to_bytes().unwrap().as_slice(), payload.as_bytes());
    assert_eq!(source.internal_event_id, internal_ids[0]);
    assert_eq!(source.event.id, event_ids[0]);
    assert_eq!(
        source.event,
        serde_json::from_value(events[0].clone()).unwrap()
    );
    let source_batch = source.batch.as_ref().unwrap();
    assert_eq!(
        source_batch
            .events
            .iter()
            .map(|event| event.event.id.clone())
            .collect::<Vec<_>>(),
        event_ids[1..]
    );
    assert_eq!(
        source_batch
            .events
            .iter()
            .map(|event| event.internal_event_id.clone())
            .collect::<Vec<_>>(),
        internal_ids[1..]
    );
    assert_eq!(
        source_batch
            .events
            .iter()
            .map(|event| event.event.clone())
            .collect::<Vec<_>>(),
        events[1..]
            .iter()
            .map(|event| serde_json::from_value(event.clone()).unwrap())
            .collect::<Vec<native_step_state::schedule::ScheduleEvent>>()
    );
    let parent =
        ScheduleSource::from_bytes(terminal_view.source().source_payload.as_bytes()).unwrap();
    assert_eq!(source.identity.account_id, parent.identity().account_id);
    assert_eq!(source.identity.env_id, parent.identity().env_id);
    assert_eq!(source.identity.app_id, APP_ID);
    assert_eq!(source.identity.function_id, FUNCTION_ID);
    assert_eq!(source.function.version, decision.function_version.unwrap());
    assert_eq!(
        ulid::Ulid::from_string(&source.identity.run_id)
            .unwrap()
            .to_bytes(),
        scheduled.run.run_id
    );
    assert_eq!(account_id, source.identity.account_id);
    assert_eq!(workspace_id, source.identity.env_id);
    assert_eq!(
        scheduled.internal_event_id,
        ulid::Ulid::from_string(&source.internal_event_id)
            .unwrap()
            .to_bytes()
    );

    let witness = native_step_state::schedule::PreparedScheduleV1::from_bytes_versioned(
        prepared_payload.as_bytes(),
        &prepared_sha256,
    )
    .expect("public batch retains the canonical prepared queue witness");
    let expected_logical = format!(
        "{}-{}",
        native_step_state::queue_item::hash_id(FUNCTION_ID),
        native_step_state::queue_item::hash_id(&old_batch_id),
    );
    assert_eq!(
        witness.item_id(),
        native_step_state::queue_item::hash_id(&format!("{FUNCTION_ID}:{expected_logical}"))
    );
    assert_eq!(witness.run_id(), source.identity.run_id);
    let queue_item: native_step_state::queue_item::QueueItem =
        serde_json::from_str(witness.queue_item()).unwrap();
    assert_eq!(queue_item.data.identifier.event_ids, internal_ids);

    let current_generated_id = terminal_view.generated_at(2).unwrap().unwrap().external_id;
    let (old_batch_rows, held_member_rows): (i64, i64) = sqlx::query_as(
        "SELECT
            (SELECT count(*) FROM native_batches WHERE batch_id=?),
            (SELECT count(*) FROM native_batch_items WHERE batch_id=? AND event_id=?)",
    )
    .bind(&old_batch_id)
    .bind(&held_batch_id)
    .bind(current_generated_id)
    .fetch_one(&mut *transaction)
    .await
    .unwrap();
    assert_eq!((old_batch_rows, held_member_rows), (0, 1));
    assert_no_event_reservations(&mut transaction, FUNCTION_ID, &generated_ids).await;
    crate::compact_terminal_evidence::verify_v32_receipt_in(&mut transaction, &terminal_view)
        .await
        .unwrap();
    transaction.commit().await.unwrap();

    sqlx::query("DELETE FROM functions WHERE id=?")
        .bind(FUNCTION_ID)
        .execute(&pool)
        .await
        .unwrap();
    let mut connection = pool.acquire().await.unwrap();
    crate::compact_terminal_evidence::verify_v32_receipt_in(&mut connection, &terminal_view)
        .await
        .expect("the retained V1 overflow receipt replays after registry removal");
}

#[tokio::test]
async fn matcher_v2_public_overflow_seal_rejects_tampered_v1_source_and_rolls_back() {
    let (_directory, pool) = super::super::super::super::tests::database().await;
    let now = 1_800_000_000_000;
    let (_terminal, terminal_view, generated_ids) =
        super::terminal_v2_test_input(&pool, now, &["public-overflow-tamper"]).await;
    crate::compact_terminal_evidence::apply_v32_test_migration(&pool).await;
    insert_batch_function(&pool, 5).await;
    let (old_batch_id, _, _, _) = seed_near_limit_public_batch(&pool, &terminal_view, now).await;
    let before_items: BatchItemRows = sqlx::query_as(
        "SELECT seq,event_id,event_internal_id,event,source_provenance
         FROM native_batch_items WHERE batch_id=? ORDER BY seq",
    )
    .bind(&old_batch_id)
    .fetch_all(&pool)
    .await
    .unwrap();
    let before_outboxes: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_outbox WHERE kind='schedule_run'")
            .fetch_one(&pool)
            .await
            .unwrap();
    sqlx::query("DROP TRIGGER native_outbox_source_immutable")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("DROP TRIGGER native_outbox_prepared_immutable")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        "CREATE TRIGGER tamper_v1_overflow_source_before_seal
         AFTER INSERT ON native_terminal_links
         WHEN NEW.kind='source'
          AND NEW.role LIKE 'child:%:33333333-3333-4333-a333-333333333333'
          AND json_extract(
                (SELECT payload FROM native_outbox WHERE id=NEW.target_rowid), '$.v'
              )=1
         BEGIN
           UPDATE native_outbox
           SET payload=json_set(payload,'$.batch.id','01HF7YATZ8000000000000001D')
           WHERE id=NEW.target_rowid;
         END",
    )
    .execute(&pool)
    .await
    .unwrap();

    let mut connection = pool.acquire().await.unwrap();
    let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await.unwrap();
    assert!(matches!(
        crate::operation_store::terminal_store::project_terminal_v2_for_test_in(
            &mut transaction,
            &terminal_view,
            now,
            false,
        )
        .await,
        Err(crate::operation_store::StoreError::Sqlite(_))
    ));
    let after_items: BatchItemRows = sqlx::query_as(
        "SELECT seq,event_id,event_internal_id,event,source_provenance
         FROM native_batch_items WHERE batch_id=? ORDER BY seq",
    )
    .bind(&old_batch_id)
    .fetch_all(&mut *transaction)
    .await
    .unwrap();
    let after_outboxes: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_outbox WHERE kind='schedule_run'")
            .fetch_one(&mut *transaction)
            .await
            .unwrap();
    let batch_count: i64 = sqlx::query_scalar("SELECT count(*) FROM native_batches")
        .fetch_one(&mut *transaction)
        .await
        .unwrap();
    let sidecars: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_terminal_evidence_v2 WHERE run_id=?")
            .bind(terminal_view.source().run_id.as_slice())
            .fetch_one(&mut *transaction)
            .await
            .unwrap();
    assert_eq!(after_items, before_items);
    assert_eq!(after_outboxes, before_outboxes);
    assert_eq!(batch_count, 1);
    assert_eq!(sidecars, 0);
    assert_eq!(
        super::generated_event_row_count(&mut transaction, &generated_ids).await,
        0
    );
    transaction.rollback().await.unwrap();
}

#[tokio::test]
async fn matcher_v2_public_overflow_replay_rejects_tampered_queue_id_witness() {
    let (_directory, pool) = super::super::super::super::tests::database().await;
    let now = 1_800_000_000_000;
    let (_terminal, terminal_view, _) =
        super::terminal_v2_test_input(&pool, now, &["public-overflow-queue-tamper"]).await;
    crate::compact_terminal_evidence::apply_v32_test_migration(&pool).await;
    insert_batch_function(&pool, 5).await;
    let (old_batch_id, _, _, _) = seed_near_limit_public_batch(&pool, &terminal_view, now).await;
    let mut connection = pool.acquire().await.unwrap();
    let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await.unwrap();
    crate::operation_store::terminal_store::project_terminal_v2_for_test_in(
        &mut transaction,
        &terminal_view,
        now,
        false,
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();

    let (outbox_id, prepared_payload): (i64, String) = sqlx::query_as(
        "SELECT id,prepared_payload FROM native_outbox
         WHERE json_extract(payload,'$.v')=1 AND json_extract(payload,'$.batch.id')=?
         LIMIT 1",
    )
    .bind(&old_batch_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    let prepared_json: Value = serde_json::from_str(&prepared_payload).unwrap();
    let original_item_id = prepared_json["item_id"].as_str().unwrap();
    let wrong_item_id = native_step_state::queue_item::hash_id("wrong-public-batch-queue-id");
    assert_ne!(original_item_id, wrong_item_id);
    let old_field = format!("\"item_id\":\"{original_item_id}\"");
    let new_field = format!("\"item_id\":\"{wrong_item_id}\"");
    let tampered_payload = prepared_payload.replacen(&old_field, &new_field, 1);
    assert_ne!(tampered_payload, prepared_payload);
    let tampered_sha256 =
        crate::operation_store::terminal_store::digest(tampered_payload.as_bytes());
    sqlx::query("DROP TRIGGER native_outbox_prepared_immutable")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE native_outbox SET prepared_payload=?,prepared_sha256=? WHERE id=?")
        .bind(&tampered_payload)
        .bind(tampered_sha256)
        .bind(outbox_id)
        .execute(&pool)
        .await
        .unwrap();
    let mut connection = pool.acquire().await.unwrap();
    assert!(matches!(
        crate::compact_terminal_evidence::verify_v32_receipt_in(&mut connection, &terminal_view)
            .await,
        Err(crate::operation_store::StoreError::InvalidSnapshot)
    ));
}

#[tokio::test]
async fn matcher_v2_batch_run_started_at_tamper_is_rejected_by_snapshot_hash() {
    let (_directory, pool) = super::super::super::super::tests::database().await;
    let now = 1_800_000_000_000;
    let (_terminal, terminal_view, _) =
        super::terminal_v2_test_input(&pool, now, &["batch-run-time-tamper"]).await;
    crate::compact_terminal_evidence::apply_v32_test_migration(&pool).await;
    insert_batch_function(&pool, 1).await;
    let mut connection = pool.acquire().await.unwrap();
    let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await.unwrap();
    crate::operation_store::terminal_store::project_terminal_v2_for_test_in(
        &mut transaction,
        &terminal_view,
        now,
        false,
    )
    .await
    .unwrap();
    crate::compact_terminal_evidence::verify_v32_receipt_in(&mut transaction, &terminal_view)
        .await
        .unwrap();
    transaction.commit().await.unwrap();
    let (_, _, _, _, run_id) = batch_source_and_witness(&pool).await;
    let run_id = crate::run_status::ulid_bytes(&run_id).unwrap();
    sqlx::query("DROP TRIGGER native_terminal_run_update")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE function_runs SET run_started_at='2000-01-01 00:00:00.000Z' WHERE run_id=?",
    )
    .bind(run_id.as_slice())
    .execute(&pool)
    .await
    .unwrap();
    let mut connection = pool.acquire().await.unwrap();
    assert!(matches!(
        crate::compact_terminal_evidence::verify_v32_receipt_in(&mut connection, &terminal_view)
            .await,
        Err(crate::operation_store::StoreError::InvalidSnapshot)
    ));
}

#[tokio::test]
async fn matcher_v2_rejected_overflow_seal_restores_original_batch() {
    let (_directory, pool) = super::super::super::super::tests::database().await;
    let now = 1_800_000_000_000;
    let (_terminal, terminal_view, generated_ids) = super::terminal_v2_test_input(
        &pool,
        now,
        &["batch-overflow-rollback-0", "batch-overflow-rollback-1"],
    )
    .await;
    crate::compact_terminal_evidence::apply_v32_test_migration(&pool).await;
    insert_batch_function(&pool, 5).await;
    let (old_batch_id, _) = seed_near_limit_open_batch(&pool, &terminal_view, now).await;
    let before_items: BatchItemRows = sqlx::query_as(
        "SELECT seq,event_id,event_internal_id,event,source_provenance
         FROM native_batch_items WHERE batch_id=? ORDER BY seq",
    )
    .bind(&old_batch_id)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        before_items.len(),
        3,
        "the original batch has earlier held members"
    );
    let before_bytes: i64 =
        sqlx::query_scalar("SELECT event_bytes FROM native_batches WHERE batch_id=?")
            .bind(&old_batch_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    let before_outboxes: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_outbox WHERE kind='schedule_run'")
            .fetch_one(&pool)
            .await
            .unwrap();
    sqlx::query(
        "CREATE TRIGGER reject_batch_v2_test BEFORE INSERT ON native_terminal_evidence_v2
         BEGIN SELECT RAISE(ABORT,'injected batch V32 seal rejection'); END",
    )
    .execute(&pool)
    .await
    .unwrap();

    let mut connection = pool.acquire().await.unwrap();
    let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await.unwrap();
    assert!(matches!(
        crate::operation_store::terminal_store::project_terminal_v2_for_test_in(
            &mut transaction,
            &terminal_view,
            now,
            false,
        )
        .await,
        Err(crate::operation_store::StoreError::Sqlite(_))
    ));
    let after_items: BatchItemRows = sqlx::query_as(
        "SELECT seq,event_id,event_internal_id,event,source_provenance
         FROM native_batch_items WHERE batch_id=? ORDER BY seq",
    )
    .bind(&old_batch_id)
    .fetch_all(&mut *transaction)
    .await
    .unwrap();
    let after_bytes: i64 =
        sqlx::query_scalar("SELECT event_bytes FROM native_batches WHERE batch_id=?")
            .bind(&old_batch_id)
            .fetch_one(&mut *transaction)
            .await
            .unwrap();
    let after_outboxes: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_outbox WHERE kind='schedule_run'")
            .fetch_one(&mut *transaction)
            .await
            .unwrap();
    let batch_count: i64 = sqlx::query_scalar("SELECT count(*) FROM native_batches")
        .fetch_one(&mut *transaction)
        .await
        .unwrap();
    let sidecars: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_terminal_evidence_v2 WHERE run_id=?")
            .bind(terminal_view.source().run_id.as_slice())
            .fetch_one(&mut *transaction)
            .await
            .unwrap();
    assert_eq!(after_items, before_items);
    assert_eq!(after_bytes, before_bytes);
    assert_eq!(after_outboxes, before_outboxes);
    assert_eq!(
        batch_count, 1,
        "the old batch is restored and the new hold is removed"
    );
    assert_eq!(sidecars, 0);
    assert_eq!(
        super::generated_event_row_count(&mut transaction, &generated_ids).await,
        0
    );
    transaction.rollback().await.unwrap();
}
