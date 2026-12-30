//! Inactive compact-finalize codec checked against the exact Go finalizer
//! fixture. This module has no production/service callsites yet.
use native_step_state::{
    go_json::go_json,
    schedule::MAX_BATCH_EVENTS,
    terminal::{
        CompactDeferredEventV2, CompactGeneratedEventV2, CompactGeneratedRefV2,
        CompactLifecycleKindV2, CompactProjectionV2, CompactProjectionV2Input,
        MAX_COMPACT_FINALIZE_EVENTS, MAX_COMPACT_INPUT_BYTES, ProjectionEventV1, TerminalError,
        TerminalOutputV1, TerminalStatus,
    },
};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use ulid::Ulid;

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

#[derive(Deserialize)]
struct OracleFixture {
    version: u32,
    finished_at_ms: i64,
    function_slug: String,
    parent_run_id: String,
    input_events: Vec<String>,
    deferred_events: Vec<String>,
    cases: Vec<OracleCase>,
}

#[derive(Deserialize)]
struct OracleCase {
    name: String,
    status: String,
    cancel: bool,
    output_json: String,
    error_json: String,
    expected_events: Vec<Value>,
}

fn fixture() -> OracleFixture {
    serde_json::from_str(include_str!("fixtures/go-finalize-projection-v2.json")).unwrap()
}

fn compact_case(fixture: &OracleFixture, case: &OracleCase) -> CompactProjectionV2 {
    assert_eq!(fixture.version, 2);
    let status = match case.status.as_str() {
        "Completed" => TerminalStatus::Completed,
        "Failed" => TerminalStatus::Failed,
        "Cancelled" => {
            assert!(case.cancel);
            TerminalStatus::Cancelled
        }
        other => panic!("unknown fixture status {other}"),
    };
    let input_events = fixture
        .input_events
        .iter()
        .map(|raw| ProjectionEventV1::from_json(raw).unwrap())
        .collect::<Vec<_>>();
    let output = if case.output_json.is_empty() {
        TerminalOutputV1::Absent
    } else {
        TerminalOutputV1::Object(case.output_json.clone())
    };

    let deferred_count = fixture.deferred_events.len();
    let lifecycle_count = case.expected_events.len() - deferred_count;
    let mut lifecycle = Vec::with_capacity(lifecycle_count);
    let mut finished_ordinal = 0_u64;
    for (index, expected) in case.expected_events.iter().enumerate() {
        let name = expected["name"].as_str().unwrap();
        if index >= lifecycle_count {
            continue;
        }

        let input_id = expected["data"]["event"]["id"].as_str().unwrap();
        let input_index = fixture
            .input_events
            .iter()
            .position(|raw| {
                serde_json::from_str::<Value>(raw).is_ok_and(|event| event["id"] == input_id)
            })
            .unwrap();
        let kind = match name {
            "inngest/function.finished" => CompactLifecycleKindV2::Finished,
            "inngest/function.failed" => CompactLifecycleKindV2::Failed,
            "inngest/function.cancelled" => CompactLifecycleKindV2::Cancelled,
            other => panic!("unexpected lifecycle event {other}"),
        };
        let external_id = if kind == CompactLifecycleKindV2::Finished {
            let id = Ulid::from_parts(
                fixture.finished_at_ms as u64,
                100 + u128::from(finished_ordinal),
            )
            .to_string();
            finished_ordinal += 1;
            id
        } else {
            fixture.parent_run_id.clone()
        };
        let internal_id = Ulid::from_parts(
            fixture.finished_at_ms as u64,
            1_000 + lifecycle.len() as u128,
        )
        .to_string();
        lifecycle.push(CompactGeneratedRefV2 {
            input_index: u16::try_from(input_index).unwrap(),
            kind,
            external_id,
            internal_id,
        });
    }
    let error_json = (!case.error_json.is_empty()).then(|| case.error_json.clone());
    CompactProjectionV2::new(CompactProjectionV2Input {
        status,
        finished_at_ms: fixture.finished_at_ms,
        function_slug: fixture.function_slug.clone(),
        parent_run_id: fixture.parent_run_id.clone(),
        input_events,
        output,
        error_json,
        lifecycle,
        deferred_events: compact_deferred_events(fixture, case),
    })
    .unwrap()
}

fn set_deferred_external_id(event: &mut CompactDeferredEventV2, new_external_id: &str) {
    let old_encoded = serde_json::to_string(&event.external_id).unwrap();
    let new_encoded = serde_json::to_string(new_external_id).unwrap();
    for (wire_name, wire) in [
        ("delivery_event_json", &mut event.delivery_event_json),
        ("publication_json", &mut event.publication_json),
    ] {
        let matches = wire.match_indices(&old_encoded).count();
        assert_eq!(
            matches, 1,
            "expected one encoded external ID in deferred {wire_name}"
        );
        *wire = wire.replacen(&old_encoded, &new_encoded, 1);
    }
    event.external_id = new_external_id.to_owned();
}

#[test]
fn compact_projection_rejects_an_unproduced_deferred_event_version() {
    let fixture = fixture();
    let mut projection = compact_case(&fixture, &fixture.cases[0]);
    let deferred = projection
        .deferred_events
        .first_mut()
        .expect("the finalize fixture includes a deferred event");
    let event: Value = serde_json::from_str(&deferred.delivery_event_json).unwrap();
    let event_json = format!(
        "{{\"id\":{},\"name\":{},\"data\":{},\"ts\":{},\"v\":\"fabricated\"}}",
        serde_json::to_string(event["id"].as_str().unwrap()).unwrap(),
        serde_json::to_string(event["name"].as_str().unwrap()).unwrap(),
        go_json(&event["data"]).unwrap(),
        event["ts"].as_i64().unwrap(),
    );
    deferred.publication_json = format!(
        "{{\"internal_id\":{},\"account_id\":\"00000000-0000-0000-0000-000000000000\",\"workspace_id\":\"00000000-0000-0000-0000-000000000000\",\"event\":{event_json}}}",
        serde_json::to_string(&deferred.internal_id).unwrap(),
    );
    deferred.delivery_event_json = event_json;

    assert!(projection.as_bytes().is_err());
}

fn compact_deferred_events(
    fixture: &OracleFixture,
    case: &OracleCase,
) -> Vec<CompactDeferredEventV2> {
    let deferred_count = fixture.deferred_events.len();
    let lifecycle_count = case.expected_events.len() - deferred_count;
    case.expected_events[lifecycle_count..]
        .iter()
        .enumerate()
        .map(|(index, expected)| {
            let external_id = expected["id"].as_str().unwrap().to_owned();
            let internal_id = Ulid::from_parts(
                fixture.finished_at_ms as u64,
                10_000 + index as u128,
            )
            .to_string();
            let event_json = delivery_event_json(expected);
            let sql_data_json = go_json(&expected["data"]).unwrap();
            let publication_json = format!(
                "{{\"internal_id\":{},\"account_id\":\"00000000-0000-0000-0000-000000000000\",\"workspace_id\":\"00000000-0000-0000-0000-000000000000\",\"event\":{event_json}}}",
                serde_json::to_string(&internal_id).unwrap()
            );
            CompactDeferredEventV2 {
                external_id,
                internal_id,
                publication_json,
                delivery_event_json: event_json,
                sql_data_json,
                sql_user_json: "null".into(),
            }
        })
        .collect()
}

fn delivery_event_json(event: &Value) -> String {
    format!(
        "{{\"id\":{},\"name\":{},\"data\":{},\"ts\":{}}}",
        serde_json::to_string(event["id"].as_str().unwrap()).unwrap(),
        serde_json::to_string(event["name"].as_str().unwrap()).unwrap(),
        go_json(&event["data"]).unwrap(),
        event["ts"].as_i64().unwrap()
    )
}

fn normalized_generated(projection: &CompactProjectionV2) -> Vec<Value> {
    let mut events = Vec::new();
    projection
        .for_each_generated(|generated| {
            let mut value: Value = serde_json::from_str(&generated.delivery_event_json).unwrap();
            if value["name"] == "inngest/function.finished" {
                value["id"] = json!(format!(
                    "$finished-{}",
                    events
                        .iter()
                        .filter(|e: &&Value| e["name"] == "inngest/function.finished")
                        .count()
                ));
            }
            events.push(value);
            Ok(())
        })
        .unwrap();
    events
}

fn generated_by_index(projection: &CompactProjectionV2) -> Vec<CompactGeneratedEventV2> {
    (0..projection.generated_count())
        .map(|index| projection.generated_at(index).unwrap().unwrap())
        .collect()
}

fn generated_by_cursor(projection: &CompactProjectionV2) -> Vec<CompactGeneratedEventV2> {
    projection
        .generated_cursor()
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
}

fn large_index_projection(input_count: usize) -> CompactProjectionV2 {
    let finished_at_ms = 1_700_000_001_000_i64;
    let parent_run_id = Ulid::from_parts(finished_at_ms as u64 - 1, 7).to_string();
    let mut input_events = Vec::with_capacity(input_count);
    let mut lifecycle = Vec::with_capacity(input_count * 2);
    for index in 0..input_count {
        let raw = serde_json::to_string(&json!({
            "id": format!("input-{index}"),
            "name": "test/batched",
            "data": {"_inngest": {"correlation_id": format!("corr-{index}")}},
            "ts": finished_at_ms - 1,
        }))
        .unwrap();
        input_events.push(ProjectionEventV1::from_json(&raw).unwrap());

        let finished_ordinal = index as u128 + 1;
        lifecycle.push(CompactGeneratedRefV2 {
            input_index: u16::try_from(index).unwrap(),
            kind: CompactLifecycleKindV2::Finished,
            external_id: Ulid::from_parts(finished_at_ms as u64, finished_ordinal).to_string(),
            internal_id: Ulid::from_parts(finished_at_ms as u64, 20_000 + finished_ordinal)
                .to_string(),
        });
        lifecycle.push(CompactGeneratedRefV2 {
            input_index: u16::try_from(index).unwrap(),
            kind: CompactLifecycleKindV2::Failed,
            external_id: parent_run_id.clone(),
            internal_id: Ulid::from_parts(finished_at_ms as u64, 30_000 + finished_ordinal)
                .to_string(),
        });
    }
    CompactProjectionV2::new(CompactProjectionV2Input {
        status: TerminalStatus::Failed,
        finished_at_ms,
        function_slug: "test/function".into(),
        parent_run_id,
        input_events,
        output: TerminalOutputV1::Absent,
        error_json: None,
        lifecycle,
        deferred_events: vec![],
    })
    .unwrap()
}

#[test]
fn compact_projection_matches_go_order_ids_and_payloads_for_all_statuses() {
    let fixture = fixture();
    for case in &fixture.cases {
        let compact = compact_case(&fixture, case);
        let actual = normalized_generated(&compact);
        assert_eq!(actual, case.expected_events, "{}", case.name);
        assert_eq!(
            actual.len(),
            compact.lifecycle.len() + fixture.deferred_events.len(),
            "{} preserves all ordered generated rows",
            case.name
        );
        assert_eq!(
            &actual[actual.len() - fixture.deferred_events.len()..],
            &case.expected_events[case.expected_events.len() - fixture.deferred_events.len()..],
            "{} appends defers after lifecycle status rows",
            case.name
        );
    }
}

#[test]
fn compact_projection_matches_independent_v2_serialized_byte_golden() {
    let finished_at_ms = 1_700_000_001_000_i64;
    let input = ProjectionEventV1::from_json(
        r#"{"id":"golden-input","name":"test/golden","data":{"n":1},"ts":1700000000000}"#,
    )
    .unwrap();
    let projection = CompactProjectionV2::new(CompactProjectionV2Input {
        status: TerminalStatus::Completed,
        finished_at_ms,
        function_slug: "test/function".into(),
        parent_run_id: "01HF7YAT000000000000000001".into(),
        input_events: vec![input],
        output: TerminalOutputV1::Absent,
        error_json: None,
        lifecycle: vec![CompactGeneratedRefV2 {
            input_index: 0,
            kind: CompactLifecycleKindV2::Finished,
            external_id: "01HF7YATZ8000000000000001A".into(),
            internal_id: "01HF7YATZ8000000000000001B".into(),
        }],
        deferred_events: vec![],
    })
    .unwrap();

    let golden = include_str!("fixtures/compact-projection-v2-golden.json").trim_end();
    assert_eq!(projection.as_bytes().unwrap().as_slice(), golden.as_bytes());
}

#[test]
fn compact_projection_replays_canonically_and_rejects_tampering_or_truncation() {
    let fixture = fixture();
    let projection = compact_case(&fixture, &fixture.cases[1]);
    let bytes = projection.as_bytes().unwrap();
    let expected_digest = projection.digest().unwrap();
    let replayed = CompactProjectionV2::from_bytes(&bytes, &expected_digest).unwrap();
    assert_eq!(replayed.as_bytes().unwrap(), bytes);
    assert_eq!(
        normalized_generated(&replayed),
        fixture.cases[1].expected_events
    );

    assert_eq!(
        CompactProjectionV2::from_bytes(&bytes, &"0".repeat(64)).unwrap_err(),
        TerminalError::DigestMismatch
    );
    let truncated = &bytes[..bytes.len() - 1];
    assert!(CompactProjectionV2::from_bytes(truncated, &digest(truncated)).is_err());

    let mut malformed: Value = serde_json::from_slice(&bytes).unwrap();
    malformed["lifecycle"][0]["input_index"] = json!(1);
    let malformed = serde_json::to_vec(&malformed).unwrap();
    assert_eq!(
        CompactProjectionV2::from_bytes(&malformed, &digest(&malformed)).unwrap_err(),
        TerminalError::InvalidIdentity
    );

    let mut wrong_id: Value = serde_json::from_slice(&bytes).unwrap();
    wrong_id["lifecycle"][0]["external_id"] = json!(fixture.parent_run_id);
    let wrong_id = serde_json::to_vec(&wrong_id).unwrap();
    assert_eq!(
        CompactProjectionV2::from_bytes(&wrong_id, &digest(&wrong_id)).unwrap_err(),
        TerminalError::InvalidIdentity
    );

    let mut duplicate_internal: Value = serde_json::from_slice(&bytes).unwrap();
    duplicate_internal["lifecycle"][1]["internal_id"] =
        duplicate_internal["lifecycle"][0]["internal_id"].clone();
    let duplicate_internal = serde_json::to_vec(&duplicate_internal).unwrap();
    assert_eq!(
        CompactProjectionV2::from_bytes(&duplicate_internal, &digest(&duplicate_internal))
            .unwrap_err(),
        TerminalError::InvalidIdentity
    );

    let mut publication_scope: Value = serde_json::from_slice(&bytes).unwrap();
    let publication = publication_scope["deferred_events"][0]["publication_json"]
        .as_str()
        .unwrap()
        .replace(
            "00000000-0000-0000-0000-000000000000",
            "11111111-1111-1111-1111-111111111111",
        );
    publication_scope["deferred_events"][0]["publication_json"] = json!(publication);
    let publication_scope = serde_json::to_vec(&publication_scope).unwrap();
    assert_eq!(
        CompactProjectionV2::from_bytes(&publication_scope, &digest(&publication_scope))
            .unwrap_err(),
        TerminalError::InvalidIdentity
    );

    let mut non_null_user: Value = serde_json::from_slice(&bytes).unwrap();
    non_null_user["deferred_events"][0]["sql_user_json"] = json!("{}");
    let non_null_user = serde_json::to_vec(&non_null_user).unwrap();
    assert_eq!(
        CompactProjectionV2::from_bytes(&non_null_user, &digest(&non_null_user)).unwrap_err(),
        TerminalError::InvalidIdentity
    );

    let mut padded = bytes.clone();
    padded.push(b' ');
    assert_eq!(
        CompactProjectionV2::from_bytes(&padded, &digest(&padded)).unwrap_err(),
        TerminalError::NonCanonical
    );
}

#[test]
fn compact_projection_rejects_external_id_collisions_across_generated_events() {
    let fixture = fixture();
    let failed_case = fixture
        .cases
        .iter()
        .find(|case| case.status == "Failed")
        .unwrap();
    let completed_case = fixture
        .cases
        .iter()
        .find(|case| case.status == "Completed")
        .unwrap();

    let mut duplicate_finished = compact_case(&fixture, failed_case);
    let finished_indices = duplicate_finished
        .lifecycle
        .iter()
        .enumerate()
        .filter_map(|(index, reference)| {
            (reference.kind == CompactLifecycleKindV2::Finished).then_some(index)
        })
        .collect::<Vec<_>>();
    assert!(finished_indices.len() > 1, "the fixture has genuine fanout");
    duplicate_finished.lifecycle[finished_indices[1]].external_id = duplicate_finished.lifecycle
        [finished_indices[0]]
        .external_id
        .clone();
    assert_eq!(
        duplicate_finished.as_bytes().unwrap_err(),
        TerminalError::InvalidIdentity,
        "finished events need distinct external IDs"
    );

    let mut deferred_parent_collision = compact_case(&fixture, failed_case);
    let parent_run_id = deferred_parent_collision.parent_run_id.clone();
    set_deferred_external_id(
        &mut deferred_parent_collision.deferred_events[0],
        &parent_run_id,
    );
    assert_eq!(
        deferred_parent_collision.as_bytes().unwrap_err(),
        TerminalError::InvalidIdentity,
        "a deferred event cannot reuse a parent external ID"
    );

    let mut deferred_finished_collision = compact_case(&fixture, completed_case);
    let finished_id = deferred_finished_collision.lifecycle[0].external_id.clone();
    set_deferred_external_id(
        &mut deferred_finished_collision.deferred_events[0],
        &finished_id,
    );
    assert_eq!(
        deferred_finished_collision.as_bytes().unwrap_err(),
        TerminalError::InvalidIdentity,
        "deferred and lifecycle IDs share one uniqueness scope"
    );

    let mut duplicate_deferred = compact_case(&fixture, completed_case);
    let first_deferred_id = duplicate_deferred.deferred_events[0].external_id.clone();
    set_deferred_external_id(
        &mut duplicate_deferred.deferred_events[1],
        &first_deferred_id,
    );
    assert_eq!(
        duplicate_deferred.as_bytes().unwrap_err(),
        TerminalError::InvalidIdentity,
        "deferred events need distinct external IDs"
    );
}

#[test]
fn compact_projection_accepts_repeated_parent_ids_for_failed_and_cancelled_refs() {
    let fixture = fixture();
    for case in fixture
        .cases
        .iter()
        .filter(|case| matches!(case.status.as_str(), "Failed" | "Cancelled"))
    {
        let projection = compact_case(&fixture, case);
        let parent_references = projection
            .lifecycle
            .iter()
            .filter(|reference| reference.external_id == projection.parent_run_id)
            .count();
        assert!(
            parent_references > 1,
            "{} includes repeated parent IDs for each eligible input",
            case.status
        );

        let bytes = projection.as_bytes().unwrap();
        let replayed = CompactProjectionV2::from_bytes(&bytes, &digest(&bytes)).unwrap();
        assert_eq!(replayed.as_bytes().unwrap(), bytes);
    }
}

#[test]
fn compact_projection_accepts_admitted_small_batch_with_more_than_v1_count_and_no_loss() {
    let oracle = fixture();
    let finished_at_ms = 1_700_000_001_000_i64;
    let parent_run_id = Ulid::from_parts(finished_at_ms as u64 - 1, 7).to_string();
    let mut input_events = Vec::new();
    let mut lifecycle = Vec::new();
    let mut estimated_batch_bytes = 0_usize;
    for index in 0..16_u64 {
        let correlation_id = format!("corr-{index}");
        let raw = serde_json::to_string(&json!({
            "id": format!("input-{index}"),
            "name": "test/batched",
            "data": {
                "_inngest": {"correlation_id": correlation_id},
                "payload": "x".repeat(4 * 1024),
            },
            "ts": finished_at_ms - 1,
        }))
        .unwrap();
        estimated_batch_bytes += raw.len() + 128;
        input_events.push(ProjectionEventV1::from_json(&raw).unwrap());
        for kind in [
            CompactLifecycleKindV2::Finished,
            CompactLifecycleKindV2::Failed,
        ] {
            let index = lifecycle.len() as u64;
            let external_id = if kind == CompactLifecycleKindV2::Finished {
                Ulid::from_parts(finished_at_ms as u64, 100 + index as u128).to_string()
            } else {
                parent_run_id.clone()
            };
            lifecycle.push(CompactGeneratedRefV2 {
                input_index: index as u16 / 2,
                kind,
                external_id,
                internal_id: Ulid::from_parts(finished_at_ms as u64, 2_000 + index as u128)
                    .to_string(),
            });
        }
    }
    assert!(
        estimated_batch_bytes < 96 * 1024,
        "fixture should fit Rust batch byte cap"
    );
    let deferred_events = compact_deferred_events(&oracle, &oracle.cases[1]);
    let projection = CompactProjectionV2::new(CompactProjectionV2Input {
        status: TerminalStatus::Failed,
        finished_at_ms,
        function_slug: "test/function".into(),
        parent_run_id,
        input_events,
        output: TerminalOutputV1::Absent,
        error_json: None,
        lifecycle,
        deferred_events,
    })
    .unwrap();
    let mut event_count = 0_usize;
    let mut expanded_wire_bytes = 0_usize;
    projection
        .for_each_generated(|generated| {
            event_count += 1;
            expanded_wire_bytes += generated.delivery_event_json.len();
            Ok(())
        })
        .unwrap();
    assert_eq!(event_count, 52);
    assert!(event_count > 22);
    assert_eq!(MAX_COMPACT_FINALIZE_EVENTS, 2020);
    assert!(projection.as_bytes().unwrap().len() < expanded_wire_bytes);
    assert_eq!(
        generated_by_cursor(&projection),
        generated_by_index(&projection)
    );
}

#[test]
fn compact_projection_cursor_preserves_generated_indices_above_u8() {
    let projection = large_index_projection(140);
    let cursor = generated_by_cursor(&projection);
    let indexed = generated_by_index(&projection);
    assert_eq!(cursor.len(), 280);
    assert_eq!(cursor, indexed);
    assert_eq!(cursor[255].generated_index, 255);
    assert_eq!(cursor[256].generated_index, 256);
}

#[test]
fn compact_projection_cursor_stops_on_consumer_error_and_preflights_projection_errors() {
    let fixture = fixture();
    let projection = compact_case(&fixture, &fixture.cases[1]);
    let mut consumed = 0;
    assert_eq!(
        projection
            .for_each_generated(|_| {
                consumed += 1;
                Err(TerminalError::DeliveryBlocked)
            })
            .unwrap_err(),
        TerminalError::DeliveryBlocked
    );
    assert_eq!(consumed, 1);

    let mut invalid = compact_case(&fixture, &fixture.cases[0]);
    invalid.output = TerminalOutputV1::Object("not json".into());
    let indexed_error = invalid.generated_at(0).unwrap_err();
    let cursor_error = match invalid.generated_cursor() {
        Ok(_) => panic!("invalid projection unexpectedly created a cursor"),
        Err(error) => error,
    };
    assert_eq!(cursor_error, indexed_error);
}

#[test]
fn compact_projection_rejects_batch_above_current_admission_byte_cap() {
    let finished_at_ms = 1_700_000_001_000_i64;
    let parent_run_id = Ulid::from_parts(finished_at_ms as u64 - 1, 7).to_string();
    let mut input_events = Vec::new();
    let mut lifecycle = Vec::new();
    let mut admitted_bytes = 0_usize;
    for index in 0..32_u64 {
        let raw = serde_json::to_string(&json!({
            "id": format!("large-input-{index}"),
            "name": "test/batched",
            "data": {
                "_inngest": {"correlation_id": format!("corr-{index}")},
                "payload": "x".repeat(4 * 1024),
            },
            "ts": finished_at_ms - 1,
        }))
        .unwrap();
        admitted_bytes += raw.len() + 128;
        input_events.push(ProjectionEventV1::from_json(&raw).unwrap());
        let finished_ordinal = index as u128;
        lifecycle.push(CompactGeneratedRefV2 {
            input_index: index as u16,
            kind: CompactLifecycleKindV2::Finished,
            external_id: Ulid::from_parts(finished_at_ms as u64, finished_ordinal).to_string(),
            internal_id: Ulid::from_parts(finished_at_ms as u64, 20_000 + finished_ordinal)
                .to_string(),
        });
        lifecycle.push(CompactGeneratedRefV2 {
            input_index: index as u16,
            kind: CompactLifecycleKindV2::Failed,
            external_id: parent_run_id.clone(),
            internal_id: Ulid::from_parts(finished_at_ms as u64, 21_000 + finished_ordinal)
                .to_string(),
        });
    }
    assert!(admitted_bytes > MAX_COMPACT_INPUT_BYTES);
    assert_eq!(
        CompactProjectionV2::new(CompactProjectionV2Input {
            status: TerminalStatus::Failed,
            finished_at_ms,
            function_slug: "test/function".into(),
            parent_run_id,
            input_events,
            output: TerminalOutputV1::Absent,
            error_json: None,
            lifecycle,
            deferred_events: vec![],
        })
        .unwrap_err(),
        TerminalError::PayloadOversize
    );
}

#[test]
fn compact_projection_preflights_near_event_limit_before_materializing_maps() {
    let finished_at_ms = 1_700_000_001_000_i64;
    let parent_run_id = Ulid::from_parts(finished_at_ms as u64 - 1, 7).to_string();
    let mut data = serde_json::Map::new();
    for index in 0..30_000 {
        data.insert(format!("field-{index:05}"), json!("x".repeat(1024)));
    }
    let input = ProjectionEventV1 {
        id: "large-input".into(),
        name: "test/large".into(),
        data: Some(Value::Object(data)),
        ts: finished_at_ms - 1,
        v: String::new(),
        meta: Default::default(),
        user: None,
    };
    let lifecycle = vec![CompactGeneratedRefV2 {
        input_index: 0,
        kind: CompactLifecycleKindV2::Finished,
        external_id: Ulid::from_parts(finished_at_ms as u64, 1).to_string(),
        internal_id: Ulid::from_parts(finished_at_ms as u64, 2).to_string(),
    }];

    assert_eq!(
        CompactProjectionV2::new(CompactProjectionV2Input {
            status: TerminalStatus::Completed,
            finished_at_ms,
            function_slug: "test/function".into(),
            parent_run_id,
            input_events: vec![input],
            output: TerminalOutputV1::Absent,
            error_json: None,
            lifecycle,
            deferred_events: vec![],
        })
        .unwrap_err(),
        TerminalError::PayloadOversize
    );
}

#[test]
fn compact_projection_validates_output_before_expansion_or_replay() {
    let fixture = fixture();
    let mut projection = compact_case(&fixture, &fixture.cases[0]);
    projection.output = TerminalOutputV1::Object("not json".into());
    assert!(projection.as_bytes().is_err());

    let malformed = serde_json::to_vec(&projection).unwrap();
    assert!(CompactProjectionV2::from_bytes(&malformed, &digest(&malformed)).is_err());
}

#[test]
fn compact_projection_rejects_more_than_go_max_defers_without_truncating() {
    let fixture = fixture();
    let mut projection = compact_case(&fixture, &fixture.cases[0]);
    let mut extra = projection.deferred_events[0].clone();
    extra.internal_id = Ulid::from_parts(fixture.finished_at_ms as u64, 99_999).to_string();
    projection.deferred_events.push(extra);
    let bytes = serde_json::to_vec(&projection).unwrap();
    assert_eq!(
        CompactProjectionV2::from_bytes(&bytes, &digest(&bytes)).unwrap_err(),
        TerminalError::InvalidData
    );
}

#[test]
fn compact_projection_caps_the_full_lifecycle_and_defer_sequence_at_2020() {
    assert_eq!(MAX_COMPACT_FINALIZE_EVENTS, MAX_BATCH_EVENTS * 2 + 20);
    let finished_at_ms = 1_700_000_001_000_i64;
    let parent_run_id = Ulid::from_parts(finished_at_ms as u64 - 1, 7).to_string();
    let input = ProjectionEventV1::from_json(
        r#"{"id":"input","name":"test/input","data":{},"ts":1700000000000}"#,
    )
    .unwrap();
    let reference = CompactGeneratedRefV2 {
        input_index: 0,
        kind: CompactLifecycleKindV2::Finished,
        external_id: Ulid::from_parts(finished_at_ms as u64, 1).to_string(),
        internal_id: Ulid::from_parts(finished_at_ms as u64, 2).to_string(),
    };

    let exactly_at_limit = vec![reference.clone(); MAX_COMPACT_FINALIZE_EVENTS];
    assert_eq!(
        CompactProjectionV2::new(CompactProjectionV2Input {
            status: TerminalStatus::Completed,
            finished_at_ms,
            function_slug: "test/function".into(),
            parent_run_id: parent_run_id.clone(),
            input_events: vec![input.clone()],
            output: TerminalOutputV1::Absent,
            error_json: None,
            lifecycle: exactly_at_limit,
            deferred_events: vec![],
        })
        .unwrap_err(),
        TerminalError::InvalidIdentity,
        "the 2020 count is admitted to lifecycle validation"
    );

    let above_limit = vec![reference; MAX_COMPACT_FINALIZE_EVENTS + 1];
    assert_eq!(
        CompactProjectionV2::new(CompactProjectionV2Input {
            status: TerminalStatus::Completed,
            finished_at_ms,
            function_slug: "test/function".into(),
            parent_run_id,
            input_events: vec![input],
            output: TerminalOutputV1::Absent,
            error_json: None,
            lifecycle: above_limit,
            deferred_events: vec![],
        })
        .unwrap_err(),
        TerminalError::InvalidData
    );
}
