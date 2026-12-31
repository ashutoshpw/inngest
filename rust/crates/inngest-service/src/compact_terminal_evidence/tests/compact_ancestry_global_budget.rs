use super::*;
use native_step_state::{
    schedule::{ScheduleBatch, ScheduleBatchEvent, ScheduleEvent, ScheduleSourceV1},
    terminal::{
        InternalBatchMemberVersioned, InternalScheduleBatchVersionedV4, InternalSourceVersionedV2,
        TerminalProvenanceWire,
    },
};
use serde_json::{Value, json};
use ulid::Ulid;

const GLOBAL_ANCESTRY_LIMIT: usize = 8;
const WIDE_BATCH_MEMBERS: usize = 1_000;

struct AncestryCandidate {
    pool: sqlx::SqlitePool,
    payload: String,
    outbox_id: i64,
    run_id: String,
}

fn schedule_template(terminal: &TerminalPayloadView) -> ScheduleSourceV1 {
    let source: Value =
        serde_json::from_slice(terminal.source().source_payload.as_bytes()).unwrap();
    let schedule = if source["v"] == 4 {
        source["schedule"].clone()
    } else {
        source
    };
    serde_json::from_value(schedule).unwrap()
}

fn make_internal_batch_source(
    parent: &TerminalPayloadView,
    evidence: &CompactMatchEvidenceV2,
    generated_indices: &[u16],
    member_count: usize,
    child_run_id: &str,
    batch_id: &str,
) -> InternalScheduleBatchVersionedV4 {
    assert!(member_count > generated_indices.len());
    assert!(member_count <= native_step_state::schedule::MAX_BATCH_EVENTS);
    let mut schedule = schedule_template(parent);
    let child_ms = i64::try_from(Ulid::from_string(child_run_id).unwrap().timestamp_ms()).unwrap();
    let received_at_ms = (parent.finished_at_ms() + 1).max(child_ms);
    schedule.identity.run_id = child_run_id.to_owned();
    schedule.internal_event_id = Ulid::from_parts(child_ms as u64, 80_000).to_string();
    schedule.received_at_ms = received_at_ms;
    schedule.scheduled_at_ms = received_at_ms;
    schedule.event = ScheduleEvent {
        id: Ulid::from_parts(child_ms as u64, 80_001).to_string(),
        name: "test/ancestry-primary".into(),
        data: json!({"primary": true}),
        ts: received_at_ms,
        v: None,
        user: json!({}),
        meta: None,
    };

    let mut batch_events = Vec::with_capacity(member_count - 1);
    let mut members = vec![InternalBatchMemberVersioned {
        event_json: None,
        provenance: None,
    }];
    for &generated_index in generated_indices {
        let generated = parent.generated_at(generated_index).unwrap().unwrap();
        batch_events.push(ScheduleBatchEvent {
            internal_event_id: generated.internal_id.clone(),
            event: generated_schedule_event(&generated).unwrap(),
        });
        members.push(InternalBatchMemberVersioned {
            event_json: Some(generated.delivery_event_json.clone()),
            provenance: Some(TerminalProvenanceWire::V2(test_terminal_provenance(
                parent, evidence, &generated,
            ))),
        });
    }

    for index in generated_indices.len()..member_count - 1 {
        let event_id = Ulid::from_parts(child_ms as u64, 81_000 + index as u128).to_string();
        let internal_event_id =
            Ulid::from_parts(child_ms as u64, 82_000 + index as u128).to_string();
        batch_events.push(ScheduleBatchEvent {
            internal_event_id,
            event: ScheduleEvent {
                id: event_id,
                name: "test/ancestry-public-member".into(),
                data: json!({"member": index}),
                ts: received_at_ms,
                v: None,
                user: json!({}),
                meta: None,
            },
        });
        members.push(InternalBatchMemberVersioned {
            event_json: None,
            provenance: None,
        });
    }
    schedule.batch = Some(ScheduleBatch {
        id: batch_id.to_owned(),
        events: batch_events,
    });

    let source = InternalScheduleBatchVersionedV4 {
        v: 4,
        schedule,
        members,
    };
    for (index, member) in source.members.iter().enumerate() {
        if let (Some(event_json), Some(provenance)) = (&member.event_json, &member.provenance) {
            let internal_event_id = if index == 0 {
                source.schedule.internal_event_id.clone()
            } else {
                source.schedule.batch.as_ref().unwrap().events[index - 1]
                    .internal_event_id
                    .clone()
            };
            let internal = InternalSourceVersionedV2 {
                v: 2,
                identity: source.schedule.identity.clone(),
                internal_event_id,
                function: source.schedule.function.clone(),
                event_json: event_json.clone(),
                received_at_ms: source.schedule.received_at_ms,
                scheduled_at_ms: source.schedule.scheduled_at_ms,
                provenance: provenance.clone(),
            };
            assert!(
                internal.to_bytes().is_ok(),
                "internal V4 member {index} must be a valid V2 source for child {} and parent {}",
                child_run_id,
                parent
                    .source()
                    .run_id
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect::<String>(),
            );
        }
    }
    source
}

async fn install_parent_batch_edges(
    pool: &sqlx::SqlitePool,
    parent: &TerminalPayloadView,
    mut evidence: CompactMatchEvidenceV2,
    generated_indices: &[u16],
    source: &InternalScheduleBatchVersionedV4,
    batch_id: &str,
) {
    for &generated_index in generated_indices {
        evidence.matches.push(CompactMatchDecisionV2 {
            generated_index,
            function_id: source.schedule.identity.function_id.clone(),
            app_id: Some(source.schedule.identity.app_id.clone()),
            function_version: Some(source.schedule.function.version),
            configuration_sha256: sha256(b"global ancestry budget regression"),
            matching_trigger_indices: vec![0],
            disposition: CompactMatchDispositionV2::BatchHeld {
                batch_id: batch_id.to_owned(),
            },
        });
    }
    evidence.matches.sort_by(|left, right| {
        (left.generated_index, &left.function_id).cmp(&(right.generated_index, &right.function_id))
    });
    save_v32_evidence(pool, parent, &evidence).await;
}

async fn insert_child_primary_event(pool: &sqlx::SqlitePool, schedule: &ScheduleSourceV1) {
    let mut row = parent_row_facts_for_test(schedule);
    row.rowid = sqlx::query_scalar("SELECT COALESCE(MAX(rowid),0)+1 FROM events")
        .fetch_one(pool)
        .await
        .unwrap();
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
    .execute(pool)
    .await
    .unwrap();
}

struct V4CandidateFixture<'a> {
    generated_indices: &'a [u16],
    member_count: usize,
    child_run_id: &'a str,
    batch_id: &'a str,
    rowid: i64,
    outbox_id: i64,
}

async fn create_v4_candidate_from_parent(
    pool: &sqlx::SqlitePool,
    parent: &TerminalPayloadView,
    fixture: V4CandidateFixture<'_>,
) -> (
    InternalScheduleBatchVersionedV4,
    String,
    RunSnapshot,
    Outbox,
) {
    let evidence_bytes: String =
        sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
            .bind(parent.source().run_id.as_slice())
            .fetch_one(pool)
            .await
            .unwrap();
    let evidence = read_compact_fixture_evidence(&evidence_bytes);
    let source = make_internal_batch_source(
        parent,
        &evidence,
        fixture.generated_indices,
        fixture.member_count,
        fixture.child_run_id,
        fixture.batch_id,
    );
    let payload = String::from_utf8(source.to_bytes().unwrap()).unwrap();
    let (run, outbox) = insert_v32_child_source(
        pool,
        payload.clone(),
        source.schedule.received_at_ms,
        Some(fixture.batch_id),
        fixture.rowid,
        fixture.outbox_id,
    )
    .await;
    insert_child_primary_event(pool, &source.schedule).await;
    install_parent_batch_edges(
        pool,
        parent,
        evidence,
        fixture.generated_indices,
        &source,
        fixture.batch_id,
    )
    .await;
    set_v32_run_owner(pool, fixture.child_run_id, "direct").await;
    (source, payload, run, outbox)
}

async fn seed_chain_candidate(edge_count: usize) -> AncestryCandidate {
    assert!(edge_count > 0);
    let (pool, mut parent) =
        seed_v31_reader_fixture_with_input_count(V31FixtureMutation::None, 129).await;
    set_v32_parent_direct_owner(&pool, &parent).await;

    let mut candidate = None;
    for level in 0..edge_count {
        let generated_index = if level == 0 { 258 } else { 2 };
        let child_run_id =
            Ulid::from_parts(1_700_000_003_000 + level as u64, 90_000 + level as u128).to_string();
        let batch_id =
            Ulid::from_parts(1_700_000_003_000 + level as u64, 91_000 + level as u128).to_string();
        let (source, payload, run, outbox) = create_v4_candidate_from_parent(
            &pool,
            &parent,
            V4CandidateFixture {
                generated_indices: &[generated_index],
                member_count: 2,
                child_run_id: &child_run_id,
                batch_id: &batch_id,
                rowid: level as i64 + 2,
                outbox_id: level as i64 + 2,
            },
        )
        .await;
        candidate = Some(AncestryCandidate {
            pool: pool.clone(),
            payload,
            outbox_id: outbox.id,
            run_id: child_run_id,
        });

        if level + 1 < edge_count {
            let (next_parent, _, sealed_run) =
                seal_v32_batch_terminal_for_nested_test_with_deferred_count(
                    &pool, &source, outbox.id, 1,
                )
                .await;
            set_v32_run_owner(
                &pool,
                &crate::intake::ulid_string(&sealed_run.run_id),
                "direct",
            )
            .await;
            parent = next_parent;
        } else {
            assert_eq!(
                run.run_id,
                crate::run_status::ulid_bytes(&candidate.as_ref().unwrap().run_id).unwrap()
            );
        }
    }
    candidate.unwrap()
}

pub(crate) async fn seed_nine_link_pending_recovery_fixture()
-> (sqlx::SqlitePool, TerminalPayloadView, [u8; 16]) {
    let candidate = seed_chain_candidate(GLOBAL_ANCESTRY_LIMIT + 1).await;
    let source = InternalScheduleBatchVersionedV4::from_bytes(
        candidate.payload.as_bytes(),
        &sha256(candidate.payload.as_bytes()),
    )
    .expect("the nine-link recovery source is a canonical V4 batch");
    let (terminal, _, run) = super::seal_v32_batch_terminal_for_nested_test(
        &candidate.pool,
        &source,
        candidate.outbox_id,
    )
    .await;
    assert_eq!(
        terminal.source().run_id,
        crate::run_status::ulid_bytes(&candidate.run_id).unwrap()
    );
    (candidate.pool, terminal, run.run_id)
}

#[tokio::test]
async fn global_ancestry_budget_accepts_eight_real_nested_edges_and_rejects_nine() {
    let eight = seed_chain_candidate(GLOBAL_ANCESTRY_LIMIT).await;
    let mut connection = eight.pool.acquire().await.unwrap();
    let edges = crate::internal_source::verify_compact_parent_ancestry_v4_for_test(
        &mut connection,
        &eight.payload,
        eight.outbox_id,
        GLOBAL_ANCESTRY_LIMIT,
    )
    .await
    .expect("an actual eight-edge chain fits the global ancestry budget");
    assert_eq!(edges.len(), GLOBAL_ANCESTRY_LIMIT);
    assert_eq!(
        edges
            .iter()
            .map(|edge| edge.parent_run_id.as_str())
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        GLOBAL_ANCESTRY_LIMIT,
        "the accepted edges must be a chain of distinct parents"
    );
    drop(connection);

    let nine = seed_chain_candidate(GLOBAL_ANCESTRY_LIMIT + 1).await;
    let mut connection = nine.pool.acquire().await.unwrap();
    let rejection = crate::internal_source::verify_compact_parent_ancestry_v4_for_test(
        &mut connection,
        &nine.payload,
        nine.outbox_id,
        GLOBAL_ANCESTRY_LIMIT,
    )
    .await;
    assert!(
        matches!(
            &rejection,
            Err(crate::operation_store::StoreError::UnsupportedSource)
        ),
        "a real nine-edge chain must fail specifically at the global budget: {rejection:?}"
    );
}

async fn seed_wide_batch_candidate(proof_count: usize) -> AncestryCandidate {
    let (pool, parent) =
        seed_v31_reader_fixture_with_input_count(V31FixtureMutation::None, 129).await;
    set_v32_parent_direct_owner(&pool, &parent).await;
    let generated_indices: Vec<u16> = (258..258 + proof_count as u16).collect();
    let child_run_id =
        Ulid::from_parts(1_700_000_004_000, 92_000 + proof_count as u128).to_string();
    let batch_id = Ulid::from_parts(1_700_000_004_000, 93_000 + proof_count as u128).to_string();
    let (source, payload, _run, outbox) = create_v4_candidate_from_parent(
        &pool,
        &parent,
        V4CandidateFixture {
            generated_indices: &generated_indices,
            member_count: WIDE_BATCH_MEMBERS,
            child_run_id: &child_run_id,
            batch_id: &batch_id,
            rowid: 2,
            outbox_id: 2,
        },
    )
    .await;

    let encoded = source.to_bytes().unwrap();
    let decoded = InternalScheduleBatchVersionedV4::from_bytes(&encoded, &sha256(&encoded))
        .expect("the independent V4 codec cap accepts all 1,000 ordered members");
    assert_eq!(decoded.members.len(), WIDE_BATCH_MEMBERS);
    assert_eq!(
        decoded.schedule.batch.as_ref().unwrap().events.len() + 1,
        WIDE_BATCH_MEMBERS
    );
    assert_eq!(
        decoded
            .members
            .iter()
            .filter(|member| member.provenance.is_some())
            .count(),
        proof_count
    );
    AncestryCandidate {
        pool,
        payload,
        outbox_id: outbox.id,
        run_id: child_run_id,
    }
}

#[tokio::test]
async fn global_ancestry_budget_checks_shared_parent_proofs_in_a_thousand_member_v4_batch() {
    let eight = seed_wide_batch_candidate(GLOBAL_ANCESTRY_LIMIT).await;
    let mut connection = eight.pool.acquire().await.unwrap();
    let edges = crate::internal_source::verify_compact_parent_ancestry_v4_for_test(
        &mut connection,
        &eight.payload,
        eight.outbox_id,
        GLOBAL_ANCESTRY_LIMIT,
    )
    .await
    .expect("eight valid internal proofs fit inside a 1,000-member V4 batch");
    assert_eq!(edges.len(), GLOBAL_ANCESTRY_LIMIT);
    assert!(
        edges
            .iter()
            .all(|edge| edge.parent_run_id == edges[0].parent_run_id)
    );
    assert_eq!(
        edges
            .iter()
            .map(|edge| edge.member_index)
            .collect::<Vec<_>>(),
        (1..=GLOBAL_ANCESTRY_LIMIT).collect::<Vec<_>>(),
        "every incoming sibling proof must be checked despite the shared-parent cache"
    );
    drop(connection);

    let tampered = InternalScheduleBatchVersionedV4::from_bytes(
        eight.payload.as_bytes(),
        &sha256(eight.payload.as_bytes()),
    )
    .unwrap();
    let mut tampered = tampered;
    let Some(TerminalProvenanceWire::V2(provenance)) =
        tampered.members[GLOBAL_ANCESTRY_LIMIT].provenance.as_mut()
    else {
        panic!("the final internal V4 member must carry V2 provenance")
    };
    provenance.event_rowid += 10_000;
    let tampered_payload = String::from_utf8(tampered.to_bytes().unwrap()).unwrap();
    replace_v32_child_source_payload(
        &eight.pool,
        &tampered_payload,
        tampered.schedule.received_at_ms,
    )
    .await;
    let parent_run = crate::run_status::ulid_bytes(&edges[0].parent_run_id).unwrap();
    let evidence_bytes: String =
        sqlx::query_scalar("SELECT evidence FROM native_terminal_evidence_v2 WHERE run_id=?")
            .bind(parent_run.as_slice())
            .fetch_one(&eight.pool)
            .await
            .unwrap();
    let mut parent_evidence = read_compact_fixture_evidence(&evidence_bytes);
    let tampered_sha256 = sha256(tampered_payload.as_bytes());
    for decision in &mut parent_evidence.matches {
        if let CompactMatchDispositionV2::BatchScheduled { scheduled } = &mut decision.disposition {
            scheduled.scheduled.source_sha256 = tampered_sha256.clone();
            scheduled.scheduled.outbox.payload_sha256 = tampered_sha256.clone();
        }
    }
    let evidence_bytes = parent_evidence.bounded_bytes().unwrap();
    sqlx::query("DROP TRIGGER IF EXISTS native_terminal_evidence_v2_update")
        .execute(&eight.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE native_terminal_evidence_v2 SET evidence=? WHERE run_id=?")
        .bind(String::from_utf8(evidence_bytes).unwrap())
        .bind(parent_run.as_slice())
        .execute(&eight.pool)
        .await
        .unwrap();

    let mut connection = eight.pool.acquire().await.unwrap();
    let late_tamper = crate::internal_source::verify_compact_parent_ancestry_v4_for_test(
        &mut connection,
        &tampered_payload,
        eight.outbox_id,
        GLOBAL_ANCESTRY_LIMIT,
    )
    .await;
    assert!(
        matches!(
            &late_tamper,
            Err(crate::operation_store::StoreError::InvalidSnapshot)
        ),
        "the eighth proof is within budget and must fail on its tampered parent snapshot: {late_tamper:?}"
    );
    drop(connection);

    let nine = seed_wide_batch_candidate(GLOBAL_ANCESTRY_LIMIT + 1).await;
    let nine_source = InternalScheduleBatchVersionedV4::from_bytes(
        nine.payload.as_bytes(),
        &sha256(nine.payload.as_bytes()),
    )
    .expect("the codec cap remains independent of the global eight-edge budget");
    assert_eq!(nine_source.members.len(), WIDE_BATCH_MEMBERS);
    assert_eq!(
        nine_source
            .members
            .iter()
            .filter(|member| member.provenance.is_some())
            .count(),
        GLOBAL_ANCESTRY_LIMIT + 1
    );
    let mut connection = nine.pool.acquire().await.unwrap();
    let sibling_rejection = crate::internal_source::verify_compact_parent_ancestry_v4_for_test(
        &mut connection,
        &nine.payload,
        nine.outbox_id,
        GLOBAL_ANCESTRY_LIMIT,
    )
    .await;
    assert!(
        matches!(
            &sibling_rejection,
            Err(crate::operation_store::StoreError::UnsupportedSource)
        ),
        "nine valid sibling proofs must fail specifically at the global budget: {sibling_rejection:?}"
    );
}
