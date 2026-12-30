//! Primary owner of pure terminal byte/data contracts; no native/SQL effects.
use native_step_state::{
    operation::{OperationKind, SourceFacts, StorageEnvelopeV1},
    schedule::{
        RerunFromStepV1, RerunMemoizedStepV1, RerunProvenanceV1, ScheduleBatch, ScheduleBatchEvent,
        ScheduleEvent, ScheduleSourceRerunV3, ScheduleSourceV1, prepare,
    },
    terminal::*,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
fn sha(b: &[u8]) -> String {
    format!("{:x}", Sha256::digest(b))
}
fn literals() -> Vec<Value> {
    serde_json::from_str(include_str!("fixtures/terminal-v1/go-literals.json")).unwrap()
}
fn binding() -> TerminalBinding {
    let v: Value = serde_json::from_str(include_str!("fixtures/terminal-v1/binding.json")).unwrap();
    TerminalBinding::from_data(
        serde_json::from_value(v["source"].clone()).unwrap(),
        v["metadata_identifier"].as_str().unwrap().into(),
    )
    .unwrap()
}
fn input(c: &Value) -> ProjectionInputV1 {
    let i = &c["input"];
    let status = if i["Status"] == "Failed" {
        TerminalStatus::Failed
    } else {
        TerminalStatus::Completed
    };
    let rep = i["Representation"].as_str().unwrap();
    let raw = i["Raw"].as_str().unwrap();
    let output = match rep {
        "Absent" => TerminalOutputV1::Absent,
        "Empty" => TerminalOutputV1::Empty,
        "Text" => TerminalOutputV1::Text(raw.into()),
        "Object" => TerminalOutputV1::Object(c["finish_output"].as_str().unwrap().into()),
        "RawJson" => TerminalOutputV1::RawJson(raw.into()),
        _ => panic!("fixture representation"),
    };
    let event = ProjectionEventV1::from_json(i["Event"].as_str().unwrap()).unwrap();
    let suppressed = event.name.starts_with("inngest/function.");
    let mut pins = if suppressed {
        vec![]
    } else {
        vec![PinnedEventIdentityV1 {
            external_id: "01HF7YATZ8000000000000001A".into(),
            internal_id: "01HF7YATZ8000000000000001B".into(),
        }]
    };
    if !suppressed && status == TerminalStatus::Failed {
        pins.push(PinnedEventIdentityV1 {
            external_id: "01HF7YAT000000000000000001".into(),
            internal_id: "01HF7YATZ8000000000000001C".into(),
        });
    }
    ProjectionInputV1 {
        event,
        function_slug: "test/function".into(),
        parent_run_id: "01HF7YAT000000000000000001".into(),
        status,
        finished_at_ms: 1700000001000,
        output,
        error_json: i["error_json"].as_str().map(String::from),
        pinned_ids: pins,
    }
}
fn terminal_input(i: ProjectionInputV1) -> TerminalInputV1 {
    TerminalInputV1 {
        status: i.status,
        finished_at_ms: i.finished_at_ms,
        finished_at: "2023-11-14T22:13:21.000Z".into(),
        output: i.output,
        error_json: i.error_json,
        pinned_ids: i.pinned_ids,
        attempt: 0,
        group_id: None,
        history_result: None,
    }
}

#[test]
fn terminal_history_result_round_trips_canonically_and_rejects_tampering() {
    let b = binding();
    let mut terminal_input_value = terminal_input(input(&literals()[0]));
    terminal_input_value.status = TerminalStatus::Completed;
    terminal_input_value.history_result = Some(TerminalHistoryResultV1 {
        output: String::new(),
        raw_output: Value::String(r#"[{"op":"RunComplete","data":{"done":true}}]"#.into()),
    });
    let terminal = TerminalPayload::new(&b, terminal_input_value).unwrap();
    let bytes = terminal.as_bytes();
    let decoded = TerminalPayload::from_bytes(bytes, terminal.digest(), &b).unwrap();
    assert_eq!(decoded.as_bytes(), bytes);
    assert_eq!(
        decoded.payload().history_result,
        terminal.payload().history_result
    );

    let mut tampered = bytes.to_vec();
    let tampered_offset = tampered.len() / 2;
    tampered[tampered_offset] ^= 1;
    assert_eq!(
        TerminalPayload::from_bytes(&tampered, terminal.digest(), &b)
            .err()
            .unwrap(),
        TerminalError::DigestMismatch
    );

    let mut unknown: Value = serde_json::from_slice(bytes).unwrap();
    unknown["history_result"]["extra"] = json!(true);
    let unknown = serde_json::to_vec(&unknown).unwrap();
    assert_eq!(
        TerminalPayload::from_bytes(&unknown, &sha(&unknown), &b)
            .err()
            .unwrap(),
        TerminalError::InvalidData
    );

    let mut missing: Value = serde_json::from_slice(bytes).unwrap();
    missing["history_result"]
        .as_object_mut()
        .unwrap()
        .remove("raw_output");
    let missing = serde_json::to_vec(&missing).unwrap();
    assert_eq!(
        TerminalPayload::from_bytes(&missing, &sha(&missing), &b)
            .err()
            .unwrap(),
        TerminalError::InvalidData
    );

    let mut oversized = terminal_input(input(&literals()[0]));
    oversized.status = TerminalStatus::Completed;
    oversized.history_result = Some(TerminalHistoryResultV1 {
        output: "x".repeat(MAX_TERMINAL_HISTORY_RESULT_BYTES + 1),
        raw_output: Value::Null,
    });
    assert_eq!(
        TerminalPayload::new(&b, oversized).err().unwrap(),
        TerminalError::InvalidData
    );
}

#[test]
fn deferred_generated_events_round_trip_after_sdk_projection() {
    let b = binding();
    let payload_input = terminal_input(input(&literals()[0]));
    let event = GeneratedEventV1 {
        generated_index: 1,
        external_id: "01HF7YATZ8000000000000001D".into(),
        internal_id: "01HF7YATZ8000000000000001E".into(),
        publication_json: r#"{"internal_id":"01HF7YATZ8000000000000001E","account_id":"00000000-0000-0000-0000-000000000000","workspace_id":"00000000-0000-0000-0000-000000000000","event":{"id":"01HF7YATZ8000000000000001D","name":"inngest/deferred.schedule","data":{},"ts":1700000001000}}"#.into(),
        delivery_event_json: r#"{"id":"01HF7YATZ8000000000000001D","name":"inngest/deferred.schedule","data":{},"ts":1700000001000}"#.into(),
        sql_data_json: "{}".into(),
        sql_user_json: "null".into(),
    };
    let terminal =
        TerminalPayload::new_with_deferred_events(&b, payload_input, vec![event.clone()]).unwrap();
    assert_eq!(terminal.payload().generated_events.len(), 1);
    assert_eq!(
        terminal.payload().deferred_events,
        std::slice::from_ref(&event)
    );
    assert_eq!(
        terminal.payload().all_generated_events().count(),
        2,
        "SDK and deferred events share one ordered match stream"
    );
    let replay = TerminalPayload::from_bytes(terminal.as_bytes(), terminal.digest(), &b).unwrap();
    assert_eq!(replay.as_bytes(), terminal.as_bytes());
    assert_eq!(
        replay.payload().deferred_events,
        terminal.payload().deferred_events
    );

    let invalid = terminal_input(input(&literals()[0]));
    let mut out_of_order = event;
    out_of_order.generated_index = 0;
    assert_eq!(
        TerminalPayload::new_with_deferred_events(&b, invalid.clone(), vec![out_of_order])
            .unwrap_err(),
        TerminalError::InvalidIdentity
    );
}

#[test]
fn actual_go_finalize_reflection_publication_receiver_and_sql_literals() {
    let cases = literals();
    for c in cases {
        assert_eq!(c["completed_step_count"], json!(0));
        assert_eq!(c["finish_status"], c["input"]["Status"]);
        assert_eq!(c["finished_at"], json!("2023-11-14T22:13:21.000Z"));
        let i = input(&c);
        let name = c["input"]["Name"].as_str().unwrap();
        assert_eq!(
            i.event.map_json().unwrap(),
            c["embedded_event"].as_str().unwrap(),
            "Event.Map {name}"
        );
        assert_eq!(
            format!("[{}]", i.event.reflection_json().unwrap()),
            c["reflection_events"].as_str().unwrap(),
            "reflection events {name}"
        );
        let actual = project(&i);
        if !c["blocked"].as_str().unwrap().is_empty() {
            assert_eq!(
                actual.unwrap_err(),
                TerminalError::DeliveryBlocked,
                "receiver overflow {name}"
            );
            continue;
        }
        let actual = actual.unwrap();
        assert_eq!(
            actual.finish_output,
            c["finish_output"].as_str().unwrap(),
            "raw finish {name}"
        );
        let expected: Vec<GeneratedEventV1> = c["generated_events"]
            .as_array()
            .unwrap()
            .iter()
            .enumerate()
            .map(|(n, e)| {
                let mut e = e.clone();
                e["generated_index"] = json!(n);
                serde_json::from_value(e).unwrap()
            })
            .collect();
        assert_eq!(
            actual.generated_events, expected,
            "publication/delivery/SQL {name}"
        );
    }
}

#[test]
fn generated_lifecycle_events_omit_the_input_event_version() {
    let mut projection_input = input(&literals()[0]);
    projection_input.event.v = "input-version".into();

    let generated = project(&projection_input).unwrap().generated_events;
    assert_eq!(generated.len(), 1);
    let event: Value = serde_json::from_str(&generated[0].delivery_event_json).unwrap();
    let fields = event
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect::<Vec<_>>();
    assert_eq!(fields, ["data", "id", "name", "ts"]);
    assert!(event.get("v").is_none());
}

#[test]
fn independent_canonical_payload_vectors_reload_and_bind_data() {
    let binding = binding();
    for name in [
        "absent",
        "empty",
        "text",
        "raw-null",
        "object",
        "raw-array",
        "failed",
    ] {
        let c = literals()
            .into_iter()
            .find(|c| c["input"]["Name"] == name)
            .unwrap();
        let p = TerminalPayload::new(&binding, terminal_input(input(&c))).unwrap();
        let path =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/terminal-v1");
        let expected = std::fs::read(path.join(format!("{name}.json"))).unwrap();
        let digest = sha(&expected);
        assert_eq!(p.as_bytes(), expected, "canonical {name}");
        assert_eq!(p.digest(), digest);
        let loaded = TerminalPayload::from_bytes(&expected, &digest, &binding).unwrap();
        assert_eq!(loaded.as_bytes(), expected);
    }
}

#[test]
fn optional_attempt_and_group_history_fields_are_canonical_and_replay_stable() {
    let b = binding();
    let mut input = terminal_input(input(&literals()[0]));
    input.attempt = 2;
    input.group_id = Some("018f76f2-4c61-7b11-8c75-f4305d1cd101".into());
    let payload = TerminalPayload::new(&b, input.clone()).unwrap();
    let decoded: Value = serde_json::from_slice(payload.as_bytes()).unwrap();
    assert_eq!(decoded["attempt"], json!(2));
    assert_eq!(decoded["group_id"].as_str(), input.group_id.as_deref());
    let replay = TerminalPayload::from_bytes(payload.as_bytes(), payload.digest(), &b).unwrap();
    assert_eq!(replay.as_bytes(), payload.as_bytes());

    input.group_id = Some("018F76F2-4C61-7B11-8C75-F4305D1CD101".into());
    assert_eq!(
        TerminalPayload::new(&b, input).unwrap_err(),
        TerminalError::InvalidData,
        "new history bindings must use canonical lower-case UUID bytes"
    );
}

#[test]
fn batch_terminal_binding_accepts_complete_and_legacy_event_id_vectors() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/terminal-v1/binding.json")).unwrap();
    let mut source: ScheduleSourceV1 =
        serde_json::from_str(fixture["source"]["source_payload"].as_str().unwrap()).unwrap();
    let primary = source.internal_event_id.clone();
    let extra_one = "01HF7YAT000000000000000004".to_owned();
    let extra_two = "01HF7YAT000000000000000005".to_owned();
    let mut duplicate_primary_event = source.event.clone();
    duplicate_primary_event.id = "external-duplicate-primary".into();
    let mut extra_one_event = source.event.clone();
    extra_one_event.id = "external-second".into();
    let mut extra_two_event = source.event.clone();
    extra_two_event.id = "external-third".into();
    source.batch = Some(ScheduleBatch {
        id: "01HF7YAT000000000000000003".into(),
        events: vec![
            ScheduleBatchEvent {
                internal_event_id: primary.clone(),
                event: duplicate_primary_event,
            },
            ScheduleBatchEvent {
                internal_event_id: extra_one.clone(),
                event: extra_one_event,
            },
            ScheduleBatchEvent {
                internal_event_id: extra_two.clone(),
                event: extra_two_event,
            },
        ],
    });
    let prepared = prepare(&source, source.scheduled_at_ms).unwrap();
    let metadata_identifier = prepared.metadata()["id"].clone();
    let metadata: Value = serde_json::from_str(&metadata_identifier).unwrap();
    assert_eq!(
        metadata["eventIDs"],
        json!([primary.clone(), extra_one.clone(), extra_two.clone()]),
        "a source event repeated inside a batch should be bound once"
    );

    let mut facts: SourceFacts = serde_json::from_value(fixture["source"].clone()).unwrap();
    facts.source_payload = String::from_utf8(source.to_bytes().unwrap()).unwrap();
    facts.source_sha256 = sha(facts.source_payload.as_bytes());
    TerminalBinding::from_data(facts.clone(), metadata_identifier)
        .expect("new batch witnesses bind the full ordered source event vector");

    // Older prepared witnesses omit the queue_event_ids marker and carry only
    // the primary ID. Preserve that exact historical form.
    let mut legacy_identifier = metadata.clone();
    legacy_identifier["eventIDs"] = json!([source.internal_event_id.clone()]);
    TerminalBinding::from_data(
        facts.clone(),
        serde_json::to_string(&legacy_identifier).unwrap(),
    )
    .expect("marker-absent historical batch witnesses bind their primary ID");

    for event_ids in [
        json!([extra_one.clone(), primary.clone(), extra_two.clone()]),
        json!([source.internal_event_id.clone(), extra_one.clone()]),
    ] {
        let mut tampered = metadata.clone();
        tampered["eventIDs"] = event_ids;
        assert!(
            TerminalBinding::from_data(facts.clone(), serde_json::to_string(&tampered).unwrap(),)
                .is_err(),
            "reordered or partially missing batch IDs must fail closed"
        );
    }
}

#[test]
fn canonical_unknown_fields_tampering_and_fixed_source_identifier_refuse() {
    let b = binding();
    let p = TerminalPayload::new(&b, terminal_input(input(&literals()[0]))).unwrap();
    assert_eq!(
        TerminalPayload::from_bytes(p.as_bytes(), &"0".repeat(64), &b).unwrap_err(),
        TerminalError::DigestMismatch
    );
    let original: Value = serde_json::from_slice(p.as_bytes()).unwrap();
    for pointer in [
        "/v",
        "/completed_step_count",
        "/source/authority/outbox_id",
        "/source/run_id/0",
        "/source/schedule_sha256",
        "/metadata_identifier",
        "/finished_at",
        "/finish_output",
        "/generated_events/0/publication_json",
        "/generated_events/0/delivery_event_json",
        "/generated_events/0/sql_user_json",
        "/generated_events/0/generated_index",
    ] {
        let mut v = original.clone();
        let old = v.pointer_mut(pointer).unwrap();
        *old = if old.is_number() {
            json!(999)
        } else {
            json!("changed")
        };
        let raw = serde_json::to_vec(&v).unwrap();
        assert!(
            TerminalPayload::from_bytes(&raw, &sha(&raw), &b).is_err(),
            "tamper {pointer}"
        );
    }
    for pointer in [
        "",
        "/source",
        "/source/authority",
        "/output",
        "/generated_events/0",
    ] {
        let mut v = original.clone();
        v.pointer_mut(pointer)
            .unwrap()
            .as_object_mut()
            .unwrap()
            .insert("unknown".into(), json!(1));
        let raw = serde_json::to_vec(&v).unwrap();
        assert!(
            TerminalPayload::from_bytes(&raw, &sha(&raw), &b).is_err(),
            "unknown {pointer}"
        );
    }
    let padded = [p.as_bytes(), b" "].concat();
    assert_eq!(
        TerminalPayload::from_bytes(&padded, &sha(&padded), &b).unwrap_err(),
        TerminalError::NonCanonical
    );
    let source: Value =
        serde_json::from_str(include_str!("fixtures/terminal-v1/binding.json")).unwrap();
    let facts: SourceFacts = serde_json::from_value(source["source"].clone()).unwrap();
    let id = source["metadata_identifier"].as_str().unwrap();
    for needle in [
        "wv", "evtID", "wID", "runID", "aID", "wsID", "appID", "key", "pf",
    ] {
        let mut v: Value = serde_json::from_str(id).unwrap();
        v[needle] = json!("wrong");
        assert!(
            TerminalBinding::from_data(facts.clone(), v.to_string()).is_err(),
            "identifier {needle}"
        );
    }
    for outbox in [0, -1, 9_007_199_254_740_992] {
        let mut f = facts.clone();
        f.authority = native_step_state::operation::SourceAuthority::Schedule { outbox_id: outbox };
        assert!(TerminalBinding::from_data(f, id.into()).is_err());
    }
    for bad in [
        "2023-11-14T22:13:21Z",
        "2023-11-14T22:13:21.001Z",
        "2023-02-30T22:13:21.000Z",
        "2023-11-14T22:13:21+00:00",
        "éééééééééééé",
    ] {
        let mut i = terminal_input(input(&literals()[0]));
        i.finished_at = bad.into();
        assert!(TerminalPayload::new(&b, i).is_err());
    }
}
#[test]
fn representation_profile_blocks_before_delivery_without_poisoning_recursion() {
    let mut i = input(&literals()[0]);
    for raw in [
        "[1e999]",
        "\"\\ud800\"",
        &format!("{}0{}", "[".repeat(65), "]".repeat(65)),
    ] {
        i.output = TerminalOutputV1::RawJson(raw.into());
        assert_eq!(
            project(&i).unwrap_err(),
            TerminalError::DeliveryBlocked,
            "generated unsupported {raw}"
        );
        let mut recursive = i.clone();
        recursive.event.name = "inngest/function.finished".into();
        recursive.pinned_ids.clear();
        assert!(project(&recursive).unwrap().generated_events.is_empty());
    }
    let mut recursive = i.clone();
    recursive.event.name = "inngest/function.failed".into();
    recursive.pinned_ids.clear();
    recursive.output =
        TerminalOutputV1::RawJson(format!("{}0{}", "[".repeat(10000), "]".repeat(10000)));
    assert!(project(&recursive).is_ok());
    recursive.output =
        TerminalOutputV1::RawJson(format!("{}0{}", "[".repeat(10001), "]".repeat(10001)));
    assert_eq!(project(&recursive).unwrap_err(), TerminalError::InvalidData);
    for output in [
        TerminalOutputV1::Object("{\"n\":9007199254740993}".into()),
        TerminalOutputV1::Object("{} ".into()),
    ] {
        i.output = output;
        assert!(project(&i).is_err());
    }
    for event in [
        r#"{"name":"test","data":{},"meta":{"sessions":{"x":1}}}"#,
        r#"{"name":"test","data":{},"meta":{"propagated_sessions":{"x":"s"}}}"#,
        r#"{"name":"test","data":{},"meta":{"sessions":null}}"#,
    ] {
        assert!(ProjectionEventV1::from_json(event).is_err());
    }
    let mut i = input(&literals()[0]);
    i.pinned_ids[0].external_id = i.parent_run_id.clone();
    assert_eq!(project(&i).unwrap_err(), TerminalError::InvalidIdentity);
    let mut i = input(&literals()[15]);
    i.pinned_ids[1].internal_id = i.pinned_ids[0].internal_id.clone();
    assert_eq!(project(&i).unwrap_err(), TerminalError::InvalidIdentity);
}
#[test]
fn budgets_count_go_wrappers_escaping_and_complete_outer_operation() {
    let mut i = input(&literals()[0]);
    i.output = TerminalOutputV1::Text("x".repeat(MAX_FINISH_BYTES));
    let projected = project(&i);
    assert!(projected.is_ok(), "{:?}", projected.err());
    i.output = TerminalOutputV1::Text("x".repeat(MAX_FINISH_BYTES + 1));
    assert!(matches!(project(&i), Err(TerminalError::FinishOversize)));
    let raw = format!("\"{}\"", "<".repeat((MAX_FINISH_BYTES - 2) / 6));
    i.output = TerminalOutputV1::RawJson(raw);
    let projected = project(&i).unwrap();
    assert!(projected.generated_events[0].publication_json.len() <= MAX_EVENT_BYTES);
    let terminal = TerminalPayload::new(&binding(), terminal_input(i)).unwrap();
    assert!(terminal.as_bytes().len() <= MAX_TERMINAL_BYTES);
    let b = binding();
    let p = TerminalPayload::new(&b, terminal_input(input(&literals()[0]))).unwrap();
    let mut e: StorageEnvelopeV1 =
        serde_json::from_str(include_str!("fixtures/operation-storage-v1.json")).unwrap();
    e.kind = OperationKind::TerminalIntent;
    e.source = p.payload().source.clone();
    e.semantic.mutation = String::from_utf8(p.as_bytes().into()).unwrap();
    e.prestate = "\"\"".into();
    let overhead = p.check_operation_budget(&e).unwrap();
    e.prestate = format!(
        "\"{}\"",
        "x".repeat(native_step_state::operation::MAX_OPERATION_BYTES - overhead)
    );
    assert_eq!(
        p.check_operation_budget(&e).unwrap(),
        native_step_state::operation::MAX_OPERATION_BYTES
    );
    e.prestate.insert(1, 'x');
    assert_eq!(
        p.check_operation_budget(&e).unwrap_err(),
        TerminalError::OperationOversize
    );
    e.prestate =
        serde_json::to_string(&"\"".repeat(native_step_state::operation::MAX_OPERATION_BYTES / 4))
            .unwrap();
    assert!(e.prestate.len() < native_step_state::operation::MAX_OPERATION_BYTES);
    assert_eq!(
        p.check_operation_budget(&e).unwrap_err(),
        TerminalError::OperationOversize
    );
}
fn internal_source() -> InternalSourceV2 {
    let b: Value = serde_json::from_str(include_str!("fixtures/terminal-v1/binding.json")).unwrap();
    let f: SourceFacts = serde_json::from_value(b["source"].clone()).unwrap();
    let parent = ScheduleSourceV1::from_bytes(f.source_payload.as_bytes()).unwrap();
    let p = TerminalPayload::new(&binding(), terminal_input(input(&literals()[15]))).unwrap();
    let e = &p.payload().generated_events[0];
    let mut identity = parent.identity.clone();
    identity.run_id = "01HF7YATZ8000000000000001D".into();
    InternalSourceV2 {
        v: 2,
        identity,
        internal_event_id: e.internal_id.clone(),
        function: parent.function,
        event_json: e.delivery_event_json.clone(),
        received_at_ms: 1700000001000,
        scheduled_at_ms: 1700000001000,
        provenance: TerminalProvenanceV1 {
            v: 1,
            parent_run_id: parent.identity.run_id,
            parent_outbox_id: 1,
            parent_source_sha256: f.source_sha256,
            parent_schedule_sha256: f.schedule_sha256,
            terminal_sha256: p.digest().into(),
            status: TerminalStatus::Failed,
            generated_index: 0,
            event_rowid: 99,
            external_event_id: e.external_id.clone(),
            internal_event_id: e.internal_id.clone(),
        },
    }
}

fn deferred_batch_source() -> InternalScheduleBatchV4 {
    let b: Value = serde_json::from_str(include_str!("fixtures/terminal-v1/binding.json")).unwrap();
    let facts: SourceFacts = serde_json::from_value(b["source"].clone()).unwrap();
    let parent = ScheduleSourceV1::from_bytes(facts.source_payload.as_bytes()).unwrap();
    let child_run_id = "01HF7YATZ8000000000000001Z";
    let batch_id = "01HF7YATZ8000000000000001Y";
    let received_at_ms = 1_700_000_001_000;
    let mut schedule = parent.clone();
    schedule.identity.run_id = child_run_id.into();
    schedule.received_at_ms = received_at_ms;
    schedule.scheduled_at_ms = received_at_ms;

    let mut members = Vec::new();
    let mut events = Vec::new();
    for (index, (parent_run_id, external_id, internal_id, span_id)) in [
        (
            parent.identity.run_id.as_str(),
            "01HF7YATZ8000000000000001A",
            "01HF7YATZ8000000000000001B",
            "1000000000000001",
        ),
        (
            "01HF7YATZ8000000000000001C",
            "01HF7YATZ8000000000000001D",
            "01HF7YATZ8000000000000001E",
            "1000000000000002",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let run_trace_id = format!("{:032x}", index + 1);
        let root_span_id = format!("{:016x}", index + 10);
        let data = json!({
            "_inngest": {
                "fn_slug": parent.function.slug,
                "parent_app_id": parent.identity.app_id,
                "parent_defer_span": {
                    "tp": format!("00-{run_trace_id}-{span_id}-00"),
                    "dsid": span_id,
                    "dstp": format!("00-{run_trace_id}-{root_span_id}-00")
                },
                "parent_fn_id": parent.identity.function_id,
                "parent_fn_slug": parent.function.slug,
                "parent_run_id": parent_run_id
            }
        });
        let raw_event = format!(
            "{{\"id\":{},\"name\":\"inngest/deferred.schedule\",\"data\":{},\"ts\":{received_at_ms}}}",
            serde_json::to_string(external_id).unwrap(),
            serde_json::to_string(&data).unwrap(),
        );
        let receiver = ProjectionEventV1::from_json(&raw_event).unwrap();
        events.push(ScheduleBatchEvent {
            internal_event_id: internal_id.into(),
            event: ScheduleEvent {
                id: receiver.id.clone(),
                name: receiver.name.clone(),
                data: receiver.data.clone().unwrap(),
                ts: receiver.ts,
                v: None,
                user: json!({}),
                meta: None,
            },
        });
        let provenance = TerminalProvenanceV1 {
            v: 1,
            parent_run_id: parent_run_id.into(),
            parent_outbox_id: index as i64 + 1,
            parent_source_sha256: "a".repeat(64),
            parent_schedule_sha256: "b".repeat(64),
            terminal_sha256: "c".repeat(64),
            status: TerminalStatus::Completed,
            generated_index: 2,
            event_rowid: index as i64 + 1,
            external_event_id: external_id.into(),
            internal_event_id: internal_id.into(),
        };
        members.push(InternalBatchMemberV1 {
            event_json: Some(raw_event),
            provenance: Some(provenance),
        });
    }
    schedule.internal_event_id = events[0].internal_event_id.clone();
    schedule.event = events[0].event.clone();
    schedule.batch = Some(ScheduleBatch {
        id: batch_id.into(),
        events: events.into_iter().skip(1).collect(),
    });
    InternalScheduleBatchV4 {
        v: 4,
        schedule,
        members,
    }
}

fn compact_projection_with_failed_batch(input_count: usize) -> CompactProjectionV2 {
    let finished_at_ms = 1_700_000_001_000;
    let parent_run_id = "01HF7YAT000000000000000001".to_owned();
    let input_events = (0..input_count)
        .map(|index| {
            let id = ulid::Ulid::from_parts(finished_at_ms as u64, 10_000 + index as u128);
            let mut data = json!({});
            if index > 0 {
                data["_inngest"] = json!({"correlation_id": format!("invoke-{index}")});
            }
            ProjectionEventV1::from_json(&format!(
                "{{\"id\":{},\"name\":\"test/input\",\"data\":{},\"ts\":{}}}",
                serde_json::to_string(&id.to_string()).unwrap(),
                serde_json::to_string(&data).unwrap(),
                finished_at_ms - 1_000
            ))
            .unwrap()
        })
        .collect::<Vec<_>>();
    let mut lifecycle = Vec::with_capacity(input_count * 2);
    for index in 0..input_count {
        lifecycle.push(CompactGeneratedRefV2 {
            input_index: u16::try_from(index).unwrap(),
            kind: CompactLifecycleKindV2::Finished,
            external_id: ulid::Ulid::from_parts(finished_at_ms as u64, 20_000 + index as u128)
                .to_string(),
            internal_id: ulid::Ulid::from_parts(finished_at_ms as u64, 30_000 + index as u128 * 2)
                .to_string(),
        });
        lifecycle.push(CompactGeneratedRefV2 {
            input_index: u16::try_from(index).unwrap(),
            kind: CompactLifecycleKindV2::Failed,
            external_id: parent_run_id.clone(),
            internal_id: ulid::Ulid::from_parts(finished_at_ms as u64, 30_001 + index as u128 * 2)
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

fn compact_parent_source_at(
    projection: &CompactProjectionV2,
    generated_index: u16,
) -> InternalSourceVersionedV2 {
    let generated = projection
        .generated_at(usize::from(generated_index))
        .unwrap()
        .unwrap();
    let mut source = internal_source();
    source.event_json = generated.delivery_event_json;
    source.internal_event_id = generated.internal_id.clone();
    source.provenance.parent_run_id = projection.parent_run_id.clone();
    source.provenance.status = projection.status;
    source.provenance.terminal_sha256 = projection.digest().unwrap();
    source.provenance.external_event_id = generated.external_id;
    source.provenance.internal_event_id = generated.internal_id;
    let provenance = TerminalProvenanceV2::from_v1_for_compact_parent(&source.provenance);
    let mut provenance = provenance;
    provenance.generated_index = generated_index;
    let mut versioned = InternalSourceVersionedV2::from_legacy(source);
    versioned.provenance = TerminalProvenanceWire::V2(provenance);
    versioned
}

fn replace_terminal_input_events(source: &mut InternalSourceVersionedV2, events: Vec<Value>) {
    let mut terminal: Value = serde_json::from_str(&source.event_json).unwrap();
    terminal["data"]["events"] = Value::Array(events);
    source.event_json = format!(
        "{{\"id\":{},\"name\":{},\"data\":{},\"ts\":{}}}",
        serde_json::to_string(terminal["id"].as_str().unwrap()).unwrap(),
        serde_json::to_string(terminal["name"].as_str().unwrap()).unwrap(),
        serde_json::to_string(&terminal["data"]).unwrap(),
        terminal["ts"].as_i64().unwrap(),
    );
}

fn internal_source_for_batch_member(
    batch: &InternalScheduleBatchV4,
    member_index: usize,
) -> InternalSourceV2 {
    let member = &batch.members[member_index];
    InternalSourceV2 {
        v: 2,
        identity: batch.schedule.identity.clone(),
        internal_event_id: member
            .provenance
            .as_ref()
            .unwrap()
            .internal_event_id
            .clone(),
        function: batch.schedule.function.clone(),
        event_json: member.event_json.as_ref().unwrap().clone(),
        received_at_ms: batch.schedule.received_at_ms,
        scheduled_at_ms: batch.schedule.scheduled_at_ms,
        provenance: member.provenance.clone().unwrap(),
    }
}

#[test]
fn internal_v4_batch_preserves_per_event_defer_provenance_and_rejects_mismatch() {
    let source = deferred_batch_source();
    let bytes = source.to_bytes().unwrap();
    let decoded = InternalScheduleBatchV4::from_bytes(&bytes, &sha(&bytes)).unwrap();
    assert_eq!(decoded.to_bytes().unwrap(), bytes);

    let schedule_source = native_step_state::schedule::ScheduleSource::from_bytes(&bytes).unwrap();
    assert!(schedule_source.is_internal());
    assert_eq!(
        schedule_source.batch_id(),
        Some("01HF7YATZ8000000000000001Y")
    );
    let witness =
        native_step_state::schedule::prepare_source(&schedule_source, 1_700_000_001_000).unwrap();
    let queue_item: Value = serde_json::from_str(witness.queue_item()).unwrap();
    assert_eq!(
        queue_item["data"]["identifier"]["eventIDs"]
            .as_array()
            .unwrap()
            .len(),
        2
    );

    let mut mismatched = source.clone();
    mismatched.members[1]
        .event_json
        .as_mut()
        .unwrap()
        .replace_range(6..7, "X");
    assert!(mismatched.to_bytes().is_err());

    let mut mismatched_version = source.clone();
    mismatched_version.schedule.event.v = Some("tampered-version".into());
    assert!(mismatched_version.to_bytes().is_err());

    let mut mismatched_user = source.clone();
    mismatched_user.schedule.event.user = json!({"id": "tampered-user"});
    assert!(mismatched_user.to_bytes().is_err());

    let mut mismatched_meta = source.clone();
    mismatched_meta.schedule.event.meta = Some(json!({
        "sessions": {"session": "tampered-session"}
    }));
    assert!(mismatched_meta.to_bytes().is_err());

    let public = source.schedule.clone();
    assert!(
        public.to_bytes().is_err(),
        "V1 must not admit defer metadata"
    );
}

#[test]
fn versioned_single_codec_preserves_v1_bytes_and_hash_and_rejects_version_confusion() {
    let bytes = include_bytes!("fixtures/terminal-v1/internal-source-v2.json");
    let expected_hash = "437a94f7037a958b6198b76085de31cc2f0fe6cf2380f25e1c836d8793d6daa6";
    let decoded = InternalSourceVersionedV2::from_bytes(bytes, expected_hash).unwrap();
    assert_eq!(decoded.provenance.version(), 1);
    assert_eq!(decoded.to_bytes().unwrap(), bytes);
    assert_eq!(sha(&decoded.to_bytes().unwrap()), expected_hash);
    assert_eq!(
        InternalSourceV2::from_bytes(bytes, expected_hash)
            .unwrap()
            .to_bytes()
            .unwrap(),
        bytes
    );

    let projection = compact_projection_with_failed_batch(151);
    for generated_index in [32, 300] {
        let projected = projection
            .generated_at(usize::from(generated_index))
            .unwrap()
            .unwrap();
        let versioned = compact_parent_source_at(&projection, generated_index);
        let wire = versioned.to_bytes().unwrap();
        let digest = sha(&wire);
        let expected_digest = match generated_index {
            32 => "f8774dccd79b1fcde0719db270dc9ae3df3d824d8e55a9b2ab430b772305f5a3",
            300 => "6fe444dca0ed2c4538ac20e67a5cb1d60e8aceac65e6ed77873d7934dc462548",
            _ => unreachable!(),
        };
        assert_eq!(digest, expected_digest);
        assert_eq!(versioned.digest().unwrap(), expected_digest);
        let replay = InternalSourceVersionedV2::from_bytes(&wire, &digest).unwrap();
        assert_eq!(replay.to_bytes().unwrap(), wire);
        assert_eq!(replay.provenance.version(), 2);
        let TerminalProvenanceWire::V2(provenance) = replay.provenance else {
            panic!("compact parent must use V2 provenance")
        };
        assert_eq!(provenance.generated_index, generated_index);
        let actual: Value = serde_json::from_str(&replay.event_json).unwrap();
        assert_eq!(actual["id"], projected.external_id);
        assert_eq!(actual["name"], "inngest/function.finished");

        assert!(InternalSourceV2::from_bytes(&wire, &digest).is_err());
        assert!(versioned.clone().into_legacy().is_err());
    }

    let mut mismatched_lifecycle = compact_parent_source_at(&projection, 32);
    mismatched_lifecycle.event_json = mismatched_lifecycle
        .event_json
        .replace("inngest/function.finished", "inngest/function.failed");
    assert!(mismatched_lifecycle.to_bytes().is_err());

    let mut unsupported: Value = serde_json::from_slice(
        &compact_parent_source_at(&projection, 32)
            .to_bytes()
            .unwrap(),
    )
    .unwrap();
    unsupported["provenance"]["v"] = json!(3);
    let unsupported = serde_json::to_vec(&unsupported).unwrap();
    assert!(InternalSourceVersionedV2::from_bytes(&unsupported, &sha(&unsupported)).is_err());

    let mut variant_mismatch = compact_parent_source_at(&projection, 32);
    let TerminalProvenanceWire::V2(provenance) = variant_mismatch.provenance else {
        unreachable!()
    };
    variant_mismatch.provenance = TerminalProvenanceWire::V1(TerminalProvenanceV1 {
        v: 2,
        parent_run_id: provenance.parent_run_id,
        parent_outbox_id: provenance.parent_outbox_id,
        parent_source_sha256: provenance.parent_source_sha256,
        parent_schedule_sha256: provenance.parent_schedule_sha256,
        terminal_sha256: provenance.terminal_sha256,
        status: provenance.status,
        generated_index: u8::try_from(provenance.generated_index).unwrap(),
        event_rowid: provenance.event_rowid,
        external_event_id: provenance.external_event_id,
        internal_event_id: provenance.internal_event_id,
    });
    assert!(variant_mismatch.to_bytes().is_err());
}

#[test]
fn compact_v2_requires_canonical_reflection_at_selected_input_position() {
    let projection = compact_projection_with_failed_batch(2);

    let mut mismatched = compact_parent_source_at(&projection, 2);
    let terminal: Value = serde_json::from_str(&mismatched.event_json).unwrap();
    let mut events = terminal["data"]["events"].as_array().unwrap().clone();
    let canonical_selected = events[1].clone();
    let mut noncanonical_selected = canonical_selected.clone();
    noncanonical_selected["meta"] = json!({"sessions": {}});
    events[0] = canonical_selected;
    events[1] = noncanonical_selected;
    replace_terminal_input_events(&mut mismatched, events);
    assert!(
        mismatched.to_bytes().is_err(),
        "V2 must reject a selected input whose reflection only matches another position"
    );

    let mut valid = compact_parent_source_at(&projection, 2);
    let terminal: Value = serde_json::from_str(&valid.event_json).unwrap();
    let mut events = terminal["data"]["events"].as_array().unwrap().clone();
    let mut noncanonical_other = events[0].clone();
    noncanonical_other["meta"] = json!({"sessions": {}});
    events[0] = noncanonical_other;
    replace_terminal_input_events(&mut valid, events);
    let bytes = valid.to_bytes().unwrap();
    let digest = sha(&bytes);
    assert_eq!(
        InternalSourceVersionedV2::from_bytes(&bytes, &digest)
            .unwrap()
            .to_bytes()
            .unwrap(),
        bytes,
        "V2 accepts the canonical reflection at the selected position"
    );
}

#[test]
fn versioned_provenance_keeps_v1_limit_and_accepts_compact_u16_range() {
    let batch = deferred_batch_source();
    let mut legacy_member = internal_source_for_batch_member(&batch, 0);
    legacy_member.provenance.generated_index = 22;
    assert!(
        legacy_member.to_bytes().is_err(),
        "V1 keeps the existing <22 bound"
    );

    let deferred = internal_source_for_batch_member(&batch, 0);
    let mut compact = InternalSourceVersionedV2::from_legacy(deferred);
    let TerminalProvenanceWire::V1(old) = &compact.provenance else {
        unreachable!()
    };
    let mut provenance = TerminalProvenanceV2::from_v1_for_compact_parent(old);
    provenance.generated_index = 2019;
    compact.provenance = TerminalProvenanceWire::V2(provenance);
    let bytes = compact.to_bytes().unwrap();
    let digest = sha(&bytes);
    let replay = InternalSourceVersionedV2::from_bytes(&bytes, &digest).unwrap();
    assert_eq!(replay.to_bytes().unwrap(), bytes);
    assert_eq!(sha(&bytes), digest);
    assert!(InternalSourceV2::from_bytes(&bytes, &digest).is_err());

    let mut rejected = replay;
    let TerminalProvenanceWire::V2(too_large) = &mut rejected.provenance else {
        unreachable!()
    };
    too_large.generated_index = 2020;
    assert!(rejected.to_bytes().is_err());
}

#[test]
fn versioned_v4_batch_codec_round_trips_mixed_member_versions_without_dispatch() {
    let legacy = deferred_batch_source();
    let legacy_bytes = legacy.to_bytes().unwrap();
    let legacy_digest = sha(&legacy_bytes);
    let legacy_versioned =
        InternalScheduleBatchVersionedV4::from_bytes(&legacy_bytes, &legacy_digest).unwrap();
    assert_eq!(legacy_versioned.to_bytes().unwrap(), legacy_bytes);
    assert_eq!(legacy_versioned.digest().unwrap(), legacy_digest);
    assert_eq!(
        legacy_versioned
            .clone()
            .into_legacy()
            .unwrap()
            .to_bytes()
            .unwrap(),
        legacy_bytes
    );

    let mut mixed = InternalScheduleBatchVersionedV4::from_legacy(legacy.clone());
    let old = legacy.members[0].provenance.as_ref().unwrap();
    let mut compact = TerminalProvenanceV2::from_v1_for_compact_parent(old);
    compact.generated_index = 2019;
    mixed.members[0].provenance = Some(TerminalProvenanceWire::V2(compact));
    let bytes = mixed.to_bytes().unwrap();
    let digest = sha(&bytes);
    assert_eq!(mixed.digest().unwrap(), digest);
    let replay = InternalScheduleBatchVersionedV4::from_bytes(&bytes, &digest).unwrap();
    assert_eq!(replay.to_bytes().unwrap(), bytes);
    assert_eq!(replay.members[0].provenance.as_ref().unwrap().version(), 2);
    assert_eq!(replay.members[1].provenance.as_ref().unwrap().version(), 1);
    assert!(replay.clone().into_legacy().is_err());
    assert!(InternalScheduleBatchV4::from_bytes(&bytes, &digest).is_err());

    let mut too_large = replay;
    let Some(TerminalProvenanceWire::V2(provenance)) = too_large.members[0].provenance.as_mut()
    else {
        unreachable!()
    };
    provenance.generated_index = 2020;
    assert!(too_large.to_bytes().is_err());
}

#[test]
fn standalone_internal_v2_data_roundtrip_compact_provenance_and_no_current_reader_admission() {
    let s = internal_source();
    let bytes = s.to_bytes().unwrap();
    assert_eq!(
        bytes,
        include_bytes!("fixtures/terminal-v1/internal-source-v2.json")
    );
    let hash = sha(&bytes);
    let loaded = InternalSourceV2::from_bytes(&bytes, &hash).unwrap();
    assert_eq!(loaded.to_bytes().unwrap(), bytes);
    assert!(ScheduleSourceV1::from_bytes(&bytes).is_err());
    let v: Value = serde_json::from_slice(&bytes).unwrap();
    assert!(v["provenance"].get("source_payload").is_none());

    // These controls start with actual Go-delivered events. In particular, the
    // nil/empty data/user and metadata forms must stay distinct after reception.
    let mut positive_bodies = 0;
    let mut go_cases = literals();
    let source_float_cases: Vec<Value> = serde_json::from_str(include_str!(
        "fixtures/terminal-v1/repair-source-float-go.json"
    ))
    .unwrap();
    go_cases.extend(source_float_cases);
    for case in go_cases {
        let status = if case["input"]["Status"] == "Failed" {
            TerminalStatus::Failed
        } else {
            TerminalStatus::Completed
        };
        for (index, event) in case["generated_events"]
            .as_array()
            .unwrap()
            .iter()
            .enumerate()
        {
            let mut source = s.clone();
            source.event_json = event["delivery_event_json"].as_str().unwrap().into();
            source.internal_event_id = event["internal_id"].as_str().unwrap().into();
            source.provenance.internal_event_id = source.internal_event_id.clone();
            source.provenance.external_event_id = event["external_id"].as_str().unwrap().into();
            source.provenance.status = status;
            source.provenance.generated_index = index as u8;
            let encoded = source.to_bytes().unwrap_or_else(|e| {
                panic!("valid Go body {} / {index}: {e}", case["input"]["Name"])
            });
            assert_eq!(
                InternalSourceV2::from_bytes(&encoded, &sha(&encoded))
                    .unwrap()
                    .to_bytes()
                    .unwrap(),
                encoded
            );
            positive_bodies += 1;
        }
    }
    // Only the exact reserved names suppress Go generation; a case variant is
    // a valid source and guards against a broader reserved-prefix rejection.
    let mut case_variant = s.clone();
    case_variant.event_json = case_variant
        .event_json
        .replace("test/schedule", "inngest/function.Finished");
    let encoded = case_variant.to_bytes().unwrap();
    assert_eq!(
        InternalSourceV2::from_bytes(&encoded, &sha(&encoded))
            .unwrap()
            .to_bytes()
            .unwrap(),
        encoded
    );

    let triggering =
        ProjectionEventV1::from_json(literals()[15]["input"]["Event"].as_str().unwrap()).unwrap();
    let source_map = triggering.map_json().unwrap();
    let reflected = triggering.reflection_json().unwrap();
    let old_pair = format!("\"event\":{source_map},\"events\":[{reflected}]");
    assert!(s.event_json.contains(&old_pair));
    let replace_pair = |map: &str, reflection: &str| {
        let mut source = s.clone();
        source.event_json = source.event_json.replacen(
            &old_pair,
            &format!("\"event\":{map},\"events\":[{reflection}]"),
            1,
        );
        source
    };
    let mut invalid = vec![
        ("missing both embedded structures", replace_pair("{}", "{}")),
        ("missing Map fields", replace_pair("{}", &reflected)),
        ("missing reflection fields", replace_pair(&source_map, "{}")),
        (
            "Map name contradicts reflection",
            replace_pair(
                &source_map.replace("test/schedule", "other/source"),
                &reflected,
            ),
        ),
        (
            "Map id contradicts reflection",
            replace_pair(
                &source_map.replace("\"id\":\"external\"", "\"id\":\"other\""),
                &reflected,
            ),
        ),
        (
            "Map user must be an object",
            replace_pair(
                &source_map.replace("\"user\":{}", "\"user\":null"),
                &reflected,
            ),
        ),
        (
            "Map required user omitted",
            replace_pair(&source_map.replace(",\"user\":{}", ""), &reflected),
        ),
        (
            "Map extra field",
            replace_pair(
                &source_map.replace(",\"id\":", ",\"extra\":true,\"id\":"),
                &reflected,
            ),
        ),
        (
            "reflection extra field",
            replace_pair(
                &source_map,
                &reflected.replace(",\"id\":", ",\"extra\":true,\"id\":"),
            ),
        ),
        (
            "nil reflection user must be omitted",
            replace_pair(
                &source_map,
                &reflected.replace("\"user\":{}", "\"user\":null"),
            ),
        ),
        (
            "zero reflection meta must be omitted",
            replace_pair(
                &source_map,
                &reflected.replace(",\"name\":", ",\"meta\":{},\"name\":"),
            ),
        ),
        (
            "empty reflection version must be omitted",
            replace_pair(
                &source_map,
                &reflected.replace(",\"user\":{}", ",\"user\":{},\"v\":\"\""),
            ),
        ),
    ];
    for name in ["inngest/function.finished", "inngest/function.failed"] {
        invalid.push((
            name,
            replace_pair(
                &source_map.replace("test/schedule", name),
                &reflected.replace("test/schedule", name),
            ),
        ));
    }
    let nil_case = literals()
        .into_iter()
        .find(|c| c["input"]["Name"] == "nil-maps")
        .unwrap();
    let nil_source =
        ProjectionEventV1::from_json(nil_case["input"]["Event"].as_str().unwrap()).unwrap();
    let nil_map = nil_source.map_json().unwrap();
    let nil_reflection = nil_source.reflection_json().unwrap();
    for (name, field) in [
        ("Map data is required", "\"data\":{},"),
        ("Map id is required", "\"id\":\"\","),
        ("Map name is required", "\"name\":\"test/schedule\","),
        ("Map timestamp is required", "\"ts\":0,"),
        ("Map user is required", ",\"user\":{}"),
    ] {
        assert!(nil_map.contains(field));
        invalid.push((
            name,
            replace_pair(&nil_map.replacen(field, "", 1), &nil_reflection),
        ));
    }
    invalid.push((
        "nil source data becomes a Map object",
        replace_pair(
            &nil_map.replace("\"data\":{}", "\"data\":null"),
            &nil_reflection,
        ),
    ));
    invalid.push((
        "reflection nil data remains a required null",
        replace_pair(&nil_map, &nil_reflection.replace("\"data\":null,", "")),
    ));
    invalid.push((
        "reflection zero timestamp is omitted",
        replace_pair(
            &nil_map,
            &nil_reflection.replace(
                "\"name\":\"test/schedule\"",
                "\"name\":\"test/schedule\",\"ts\":0",
            ),
        ),
    ));
    invalid.push((
        "reflection empty id is omitted",
        replace_pair(
            &nil_map,
            &nil_reflection.replace(",\"name\":", ",\"id\":\"\",\"name\":"),
        ),
    ));
    let mut alias = s.clone();
    alias.internal_event_id = alias.provenance.parent_run_id.clone();
    alias.provenance.internal_event_id = alias.provenance.parent_run_id.clone();
    invalid.push(("tracked ID aliases parent run", alias));
    let mut child_alias = s.clone();
    child_alias.identity.run_id = child_alias.provenance.parent_run_id.clone();
    invalid.push(("child run aliases parent run", child_alias));
    let mut external_alias = s.clone();
    external_alias.provenance.external_event_id = external_alias.provenance.parent_run_id.clone();
    external_alias.event_json = external_alias.event_json.replacen(
        &format!("\"id\":\"{}\"", s.provenance.external_event_id),
        &format!("\"id\":\"{}\"", s.provenance.parent_run_id),
        1,
    );
    invalid.push(("finished external ID aliases parent run", external_alias));
    let invalid_bodies = invalid.len();
    let mut accepted = Vec::new();
    for (name, source) in invalid {
        // Serialize adversarial data directly so canonical reload is exercised
        // even after construction correctly refuses the body. This creates no proof.
        let raw = serde_json::to_vec(&source).unwrap();
        let constructed = source.to_bytes().is_ok();
        let reloaded = InternalSourceV2::from_bytes(&raw, &sha(&raw)).is_ok();
        if constructed || reloaded {
            accepted.push((name, constructed, reloaded));
        }
    }
    eprintln!(
        "INTERNAL_V2_REPAIR_COUNTS go_positive_bodies={positive_bodies} case_variant_positive_bodies=1 invalid_bodies={invalid_bodies} invalid_construct_reload_checks={}",
        invalid_bodies * 2
    );
    assert!(
        accepted.is_empty(),
        "locally impossible InternalV2 accepted (construction, exact-digest reload): {accepted:?}"
    );

    for pointer in [
        "/v",
        "/provenance/v",
        "/provenance/generated_index",
        "/provenance/event_rowid",
        "/provenance/parent_outbox_id",
        "/provenance/status",
        "/provenance/internal_event_id",
        "/provenance/parent_source_sha256",
        "/function/version",
        "/scheduled_at_ms",
    ] {
        let mut v = v.clone();
        let old = v.pointer_mut(pointer).unwrap();
        *old = if old.is_number() {
            json!(0)
        } else {
            json!("bad")
        };
        let b = serde_json::to_vec(&v).unwrap();
        assert!(
            InternalSourceV2::from_bytes(&b, &sha(&b)).is_err(),
            "internal tamper {pointer}"
        );
    }
    let mut padded = bytes.clone();
    padded.push(b' ');
    assert!(InternalSourceV2::from_bytes(&padded, &sha(&padded)).is_err());
    let large = vec![b' '; MAX_INTERNAL_SOURCE_BYTES + 1];
    assert_eq!(
        InternalSourceV2::from_bytes(&large, &sha(&large)).err(),
        Some(TerminalError::PayloadOversize)
    );
}

#[test]
fn internal_source_binding_retains_raw_overflow_for_suppressed_terminal_reload() {
    let v: Value =
        serde_json::from_str(include_str!("fixtures/terminal-v1/internal-binding.json")).unwrap();
    let b = TerminalBinding::from_data(
        serde_json::from_value(v["source"].clone()).unwrap(),
        v["metadata_identifier"].as_str().unwrap().into(),
    )
    .unwrap();
    let bytes = include_bytes!("fixtures/terminal-v1/internal-recursion.json");
    let p = TerminalPayload::from_bytes(bytes, &sha(bytes), &b).unwrap();
    assert_eq!(p.payload().finish_output, "[1e999]");
    assert!(p.payload().generated_events.is_empty());
    let oversized = vec![b' '; MAX_TERMINAL_BYTES + 1];
    assert_eq!(
        TerminalPayload::from_bytes(&oversized, &sha(&oversized), &b).unwrap_err(),
        TerminalError::PayloadOversize
    );
}

// New primary method table: expectations are immutable Go literals/local Q1 data.
fn error_literals() -> Value {
    serde_json::from_str(include_str!(
        "fixtures/terminal-error-v1/oracle-method-literals.json"
    ))
    .unwrap()
}
fn selected_standard(tokens: &Value) -> StandardErrorFieldsV1 {
    let string = |key: &str| {
        tokens
            .get(key)
            .map(|v| serde_json::from_str::<String>(v.as_str().unwrap()).unwrap())
            .unwrap_or_default()
    };
    StandardErrorFieldsV1 {
        error: string("error"),
        name: string("name"),
        message: string("message"),
        stack: string("stack"),
        cause_raw: tokens["cause"].as_str().map(str::to_owned),
    }
}
fn selected_user(tokens: &Value) -> UserErrorFieldsV1 {
    let string = |key: &str| {
        tokens
            .get(key)
            .map(|v| serde_json::from_str::<String>(v.as_str().unwrap()).unwrap())
            .unwrap_or_default()
    };
    UserErrorFieldsV1 {
        name: string("name"),
        message: string("message"),
        stack: string("stack"),
        data_raw: tokens["data"].as_str().map(str::to_owned),
        no_retry: tokens["noRetry"].as_str() == Some("true"),
        cause_raw: tokens["cause"].as_str().map(str::to_owned),
    }
}
fn driver_data(row: &Value) -> GoDriverOutputDataV1 {
    use GoDriverOutputDataV1 as O;
    use GoErrorFieldDataV1 as F;
    let i = &row["input"];
    let raw = i["payload"].as_str().unwrap();
    match i["kind"].as_str().unwrap() {
        "nil" => O::Nil,
        "string" => O::Text(raw.into()),
        "bytes" => O::Bytes(raw.as_bytes().into()),
        "raw" => O::RawJson(raw.into()),
        "number" => O::OtherJson(serde_json::from_str(raw).unwrap()),
        "standard" => O::TypedStandard(selected_standard(&row["typed_standard_tokens"])),
        "standard_raw" => O::RawJson(
            row["answer"]["actual_output_marshal"]["utf8"]
                .as_str()
                .unwrap()
                .into(),
        ),
        "map" | "parsed" => {
            let raw = if i["kind"] == "parsed" {
                row["answer"]["actual_output_marshal"]["utf8"]
                    .as_str()
                    .unwrap()
            } else {
                raw
            };
            let v: Value = serde_json::from_str(raw).unwrap();
            let mut m: std::collections::BTreeMap<_, _> = v
                .as_object()
                .unwrap()
                .iter()
                .map(|(k, v)| (k.clone(), F::Json(v.clone())))
                .collect();
            if let Some(key) = i["inner_key"].as_str() {
                match i["inner_kind"].as_str().unwrap() {
                    "bytes" => {
                        m.insert(
                            key.into(),
                            F::Bytes(v[key].as_str().unwrap().as_bytes().into()),
                        );
                    }
                    "raw" => {
                        m.insert(key.into(), F::RawJson(v[key].as_str().unwrap().into()));
                    }
                    "string" | "map" => {}
                    other => panic!("unexpected original dynamic field {other}"),
                }
            }
            O::Map(m)
        }
        other => panic!("unexpected original output type {other}"),
    }
}
#[test]
fn actual_go43_method_typed_raw_and_independent_finish_plus_local_q1() {
    let fixtures = error_literals();
    for row in fixtures["go43"].as_array().unwrap() {
        let a = &row["answer"];
        let name = a["id"].as_str().unwrap();
        let data = driver_data(row);
        let err = a["actual_err_pointer"].as_str();
        let actual =
            standard_error_from_driver_data(err, &data).unwrap_or_else(|e| panic!("{name}: {e:?}"));
        assert_eq!(
            actual.publication_json(),
            a["standard_error_json"]["utf8"].as_str().unwrap(),
            "method {name}"
        );
        let output = history_result_output_from_driver_data(err, &data);
        if !a["actual_output_marshal"]["error"]
            .as_str()
            .unwrap()
            .is_empty()
        {
            assert_eq!(
                output.unwrap_err(),
                TerminalError::ErrorData(ErrorDataError::InvalidResultRaw),
                "invalid complete marshal {name}"
            );
        } else {
            let output = output.unwrap_or_else(|e| panic!("finish {name}: {e:?}"));
            let mut i = input(&literals()[0]);
            i.output = output.clone();
            let projected = project(&i).unwrap();
            assert_eq!(
                projected.finish_output,
                a["history_and_finish"]["finish_output"]["utf8"]
                    .as_str()
                    .unwrap(),
                "finish {name}"
            );
            if !matches!(data, GoDriverOutputDataV1::Nil) {
                // Select the actual raw result token; do not generate an expectation with a Rust formatter.
                let publication: std::collections::BTreeMap<
                    String,
                    Box<serde_json::value::RawValue>,
                > = serde_json::from_str(&projected.generated_events[0].publication_json).unwrap();
                let event: std::collections::BTreeMap<String, Box<serde_json::value::RawValue>> =
                    serde_json::from_str(publication["event"].get()).unwrap();
                let map: std::collections::BTreeMap<String, Box<serde_json::value::RawValue>> =
                    serde_json::from_str(event["data"].get()).unwrap();
                assert_eq!(
                    map["result"].get(),
                    a["actual_output_marshal"]["utf8"].as_str().unwrap(),
                    "actual output marshal {name}"
                );
            }
        }
        if row.get("typed_user_tokens").is_some() {
            let user =
                TerminalErrorDataV1::from_user_fields(selected_user(&row["typed_user_tokens"]))
                    .unwrap();
            assert_eq!(
                user.publication_json(),
                a["typed_user_error_json"]["utf8"].as_str().unwrap(),
                "selected UserError {name}"
            );
        }
    }
    for row in fixtures["quote_local"]["variants"].as_array().unwrap() {
        let m = std::collections::BTreeMap::from([
            (
                "error".into(),
                GoErrorFieldDataV1::Json(json!(row["carrier_exact_text"].as_str().unwrap())),
            ),
            (
                "body".into(),
                GoErrorFieldDataV1::Json(json!({"name":"Body","message":"body fallback"})),
            ),
        ]);
        let actual =
            standard_error_from_driver_data(Some("driver sentinel"), &GoDriverOutputDataV1::Map(m));
        if row["effective_local_expectation"]["kind"] == "method_refusal" {
            assert!(
                actual.is_err(),
                "Q1 method refusal {}/{}",
                row["id"],
                row["variant"]
            );
            assert_eq!(
                actual.unwrap_err(),
                ErrorDataError::UnsupportedInnerQuote,
                "Q1 method refusal {}/{}",
                row["id"],
                row["variant"]
            );
        } else {
            assert_eq!(
                actual.unwrap().publication_json(),
                row["effective_local_expectation"]["json"].as_str().unwrap(),
                "Q1 method selection {}/{}",
                row["id"],
                row["variant"]
            );
        }
    }
}

fn replace_scalar(bytes: &[u8], pointer: &str, replacement: &Value) -> Vec<u8> {
    let v: Value = serde_json::from_slice(bytes).unwrap();
    let field = pointer.rsplit('/').next().unwrap();
    let old = format!(
        "\"{field}\":{}",
        serde_json::to_string(v.pointer(pointer).unwrap()).unwrap()
    );
    let new = format!(
        "\"{field}\":{}",
        serde_json::to_string(replacement).unwrap()
    );
    let text = std::str::from_utf8(bytes).unwrap();
    assert!(text.contains(&old));
    text.replacen(&old, &new, 1).into_bytes()
}

#[test]
fn typed_error_canonical_vectors_reload_tamper_and_stage_bytes() {
    let b = binding();
    let all = error_literals();
    for (name, n) in [("nested-standard", 14), ("typed-user", 41)] {
        let row = &all["go43"][n];
        let error = if n == 14 {
            standard_error_from_driver_data(Some("driver sentinel"), &driver_data(row)).unwrap()
        } else {
            TerminalErrorDataV1::from_user_fields(selected_user(&row["typed_user_tokens"])).unwrap()
        };
        let expected = std::fs::read(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join(format!("tests/fixtures/terminal-error-v1/{name}.json")),
        )
        .unwrap();
        let expected_digest = sha(&expected);
        let v: Value = serde_json::from_slice(&expected).unwrap();
        let mut i = terminal_input(input(&literals()[0]));
        i.output = serde_json::from_value(v["output"].clone()).unwrap();
        let p = TerminalPayload::new_with_error_data(&b, i, &error).unwrap();
        assert_eq!(p.as_bytes(), expected, "full canonical {name}");
        assert_eq!(p.digest(), expected_digest);
        assert_eq!(
            TerminalPayload::from_bytes(&expected, &expected_digest, &b)
                .unwrap()
                .as_bytes(),
            expected
        );
        assert!(
            p.payload().generated_events[0]
                .sql_data_json
                .contains("error")
        );
        // Correct independent digest does not authorize changed typed or derived fields.
        for (pointer, replacement) in [
            ("/error_encoding", json!("Other")),
            ("/error_encoding", Value::Null),
            ("/error_json", Value::Null),
            ("/error_json", json!("{}")),
            (
                "/error_json",
                json!(error.publication_json().replace("\"name\":", "\"NAME\":")),
            ),
            (
                "/error_json",
                json!(
                    error
                        .publication_json()
                        .replacen('{', "{\"unknown\":true,", 1)
                ),
            ),
            ("/finish_output", json!("different")),
            ("/generated_events/0/publication_json", json!("{}")),
            ("/generated_events/0/delivery_event_json", json!("{}")),
            ("/generated_events/0/sql_data_json", json!("{}")),
        ] {
            let bytes = replace_scalar(&expected, pointer, &replacement);
            assert!(
                TerminalPayload::from_bytes(&bytes, &sha(&bytes), &b).is_err(),
                "typed tamper {name}/{pointer}"
            );
        }
        // Deliver a nested body through the repaired InternalV2 DATA validator too.
        let mut internal = internal_source();
        let generated = &p.payload().generated_events[0];
        internal.event_json = generated.delivery_event_json.clone();
        internal.provenance.terminal_sha256 = p.digest().into();
        internal.provenance.status = TerminalStatus::Completed;
        let bytes = internal.to_bytes().unwrap();
        assert_eq!(
            InternalSourceV2::from_bytes(&bytes, &sha(&bytes))
                .unwrap()
                .to_bytes()
                .unwrap(),
            bytes
        );
    }
}
fn standard_with_cause(raw: &str) -> Result<TerminalErrorDataV1, ErrorDataError> {
    TerminalErrorDataV1::from_standard_fields(StandardErrorFieldsV1 {
        error: "e".into(),
        name: "n".into(),
        message: "m".into(),
        stack: String::new(),
        cause_raw: Some(raw.into()),
    })
}
#[test]
fn typed_intrinsic_profile_receiver_and_suppression_are_distinct() {
    for (raw, expected) in [
        ("{", ErrorDataError::InvalidErrorRaw),
        ("", ErrorDataError::InvalidErrorRaw),
        (r#"{"x":1,"\u0078":2}"#, ErrorDataError::DuplicateKey),
        (r#""\ud800""#, ErrorDataError::UnsupportedUnicode),
    ] {
        assert_eq!(
            standard_with_cause(raw).unwrap_err(),
            expected,
            "intrinsic {raw}"
        );
    }
    let valid = standard_with_cause("1e400").unwrap();
    let mut i = input(&literals()[0]);
    assert_eq!(
        project_with_error_data(&i, &valid).unwrap_err(),
        TerminalError::DeliveryBlocked
    );
    i.event.name = "inngest/function.finished".into();
    i.pinned_ids.clear();
    assert!(
        project_with_error_data(&i, &valid)
            .unwrap()
            .generated_events
            .is_empty()
    );
    // Real pinned internal lifecycle source lets exact suppressed typed reload be exercised.
    let raw: Value =
        serde_json::from_str(include_str!("fixtures/terminal-v1/internal-binding.json")).unwrap();
    let b = TerminalBinding::from_data(
        serde_json::from_value(raw["source"].clone()).unwrap(),
        raw["metadata_identifier"].as_str().unwrap().into(),
    )
    .unwrap();
    let mut t = terminal_input(i);
    t.output = TerminalOutputV1::RawJson("[1e999]".into());
    let p = TerminalPayload::new_with_error_data(&b, t, &valid).unwrap();
    assert!(
        TerminalPayload::from_bytes(p.as_bytes(), p.digest(), &b)
            .unwrap()
            .payload()
            .generated_events
            .is_empty()
    );
    let bytes = replace_scalar(
        p.as_bytes(),
        "/error_json",
        &json!(r#"{"error":"e","name":"n","message":"m","cause":{}"#),
    );
    assert_eq!(
        TerminalPayload::from_bytes(&bytes, &sha(&bytes), &b).unwrap_err(),
        TerminalError::ErrorData(ErrorDataError::InvalidErrorRaw),
        "typed suppressed malformed raw must not take legacy fallback"
    );
    // Removing marker creates different legacy DATA, never history/authenticity proof.
    let bytes = String::from_utf8(bytes)
        .unwrap()
        .replace(",\"error_encoding\":\"GoStandardError\"", "")
        .into_bytes();
    assert!(TerminalPayload::from_bytes(&bytes, &sha(&bytes), &b).is_ok());
    let overflow = GoDriverOutputDataV1::RawJson(
        r#"{"name":"Overflow","message":"retained message","cause":1e400}"#.into(),
    );
    assert_eq!(
        standard_error_from_driver_data(Some("sentinel"), &overflow).unwrap_err(),
        ErrorDataError::PartialGoDecodeUnsupported
    );
    let mut i = input(&literals()[0]);
    i.error_json = Some("{}".into());
    assert_eq!(
        project_with_error_data(&i, &valid).unwrap_err(),
        TerminalError::InvalidData
    );
}
#[test]
fn typed_resource_preflight_and_complete_wrapper_bounds() {
    // Complete borrowed-input bytes precede every intrinsic profile diagnostic.
    let mixed = |duplicate, size| {
        GoDriverOutputDataV1::Map(std::collections::BTreeMap::from([
            (
                "a".into(),
                GoErrorFieldDataV1::RawJson(
                    if duplicate {
                        r#"{"x":1,"x":2}"#
                    } else {
                        r#"{"x":1}"#
                    }
                    .into(),
                ),
            ),
            ("z".into(), GoErrorFieldDataV1::Bytes(vec![b'x'; size])),
        ]))
    };
    for (output, expected) in [
        (mixed(false, 5 * 1024 * 1024), ErrorDataError::InputOversize),
        (mixed(true, 1), ErrorDataError::DuplicateKey),
    ] {
        assert_eq!(
            standard_error_from_driver_data(None, &output).unwrap_err(),
            expected
        );
        assert_eq!(
            history_result_output_from_driver_data(None, &output).unwrap_err(),
            TerminalError::ErrorData(expected)
        );
    }
    let output = mixed(true, 5 * 1024 * 1024); // Over the 5 MiB aggregate input cap.
    assert_eq!(
        standard_error_from_driver_data(None, &output).unwrap_err(),
        ErrorDataError::InputOversize,
        "complete aggregate before raw profile"
    );
    assert_eq!(
        history_result_output_from_driver_data(None, &output).unwrap_err(),
        TerminalError::ErrorData(ErrorDataError::InputOversize)
    );

    let raw_limit = format!("{}null", " ".repeat(MAX_FINISH_BYTES + 1024 * 1024 - 4));
    let standard = StandardErrorFieldsV1 {
        error: "x".repeat(65537),
        name: "n".into(),
        message: "m".into(),
        stack: String::new(),
        cause_raw: Some(raw_limit.clone()),
    };
    assert_eq!(
        TerminalErrorDataV1::from_standard_fields(standard.clone()).unwrap_err(),
        ErrorDataError::InputOversize,
        "selected Standard fields complete size before StringLimit"
    );
    let output = GoDriverOutputDataV1::TypedStandard(standard);
    assert_eq!(
        standard_error_from_driver_data(None, &output).unwrap_err(),
        ErrorDataError::InputOversize
    );
    assert_eq!(
        history_result_output_from_driver_data(None, &output).unwrap_err(),
        TerminalError::ErrorData(ErrorDataError::InputOversize)
    );
    let user = |cause| UserErrorFieldsV1 {
        name: "n".into(),
        message: "m".into(),
        stack: String::new(),
        data_raw: Some(r#"{"x":1,"x":2}"#.into()),
        no_retry: false,
        cause_raw: cause,
    };
    assert_eq!(
        TerminalErrorDataV1::from_user_fields(user(None)).unwrap_err(),
        ErrorDataError::DuplicateKey
    );
    assert_eq!(
        TerminalErrorDataV1::from_user_fields(user(Some(raw_limit))).unwrap_err(),
        ErrorDataError::InputOversize,
        "selected User fields count later raw Cause before Data profile"
    );

    // Err, keys and already-materialized Value strings all contribute, even if a
    // first string would independently fail its intrinsic64KiB bound.
    let long = "x".repeat(65537);
    for (err, output) in [
        (
            Some(long.as_str()),
            GoDriverOutputDataV1::Bytes(vec![0; 5 * 1024 * 1024]),
        ),
        (
            None,
            GoDriverOutputDataV1::Map(std::collections::BTreeMap::from([(
                long.clone(),
                GoErrorFieldDataV1::Bytes(vec![0; 5 * 1024 * 1024]),
            )])),
        ),
        (
            None,
            GoDriverOutputDataV1::Map(std::collections::BTreeMap::from([
                (
                    "a".into(),
                    GoErrorFieldDataV1::Json(json!({"nested":[long]})),
                ),
                (
                    "z".into(),
                    GoErrorFieldDataV1::Bytes(vec![0; 5 * 1024 * 1024]),
                ),
            ])),
        ),
    ] {
        assert_eq!(
            standard_error_from_driver_data(err, &output).unwrap_err(),
            ErrorDataError::InputOversize
        );
        assert_eq!(
            history_result_output_from_driver_data(err, &output).unwrap_err(),
            TerminalError::ErrorData(ErrorDataError::InputOversize)
        );
    }
    let nested = |mut value, depth| {
        for _ in 0..depth {
            value = json!([value]);
        }
        GoDriverOutputDataV1::OtherJson(value)
    };
    // Leaf strings are at depth65 in both negatives; only one exceeds input size.
    let deep_large = nested(json!(vec!["x".repeat(65536); 81]), 64);
    assert_eq!(
        standard_error_from_driver_data(None, &deep_large).unwrap_err(),
        ErrorDataError::InputOversize,
        "complete materialized Value bytes before depth65 profile"
    );
    assert_eq!(
        history_result_output_from_driver_data(None, &deep_large).unwrap_err(),
        TerminalError::ErrorData(ErrorDataError::InputOversize)
    );
    assert_eq!(
        standard_error_from_driver_data(None, &nested(json!("ok"), 65)).unwrap_err(),
        ErrorDataError::DepthLimit
    );
    assert!(standard_error_from_driver_data(None, &nested(json!("ok"), 64)).is_ok());

    // Local carrier cap still precedes UTF-8, unlike complete aggregate admission.
    for (size, accepted) in [(32769, true), (32768, false)] {
        let output = GoDriverOutputDataV1::Map(std::collections::BTreeMap::from([
            ("error".into(), GoErrorFieldDataV1::Bytes(vec![0xff; size])),
            (
                "body".into(),
                GoErrorFieldDataV1::Json(json!({"name":"Body","message":"body fallback"})),
            ),
        ]));
        let result = standard_error_from_driver_data(Some("driver sentinel"), &output);
        if accepted {
            assert_eq!(
                result.unwrap().publication_json(),
                r#"{"error":"driver sentinel","name":"Body","message":"body fallback"}"#
            );
        } else {
            assert_eq!(result.unwrap_err(), ErrorDataError::UnsupportedUnicode);
        }
    }
    let raw = format!("{}{{}}", " ".repeat(5 * 1024 * 1024 - 2));
    assert!(
        standard_error_from_driver_data(None, &GoDriverOutputDataV1::RawJson(raw.clone())).is_ok()
    );
    assert_eq!(
        standard_error_from_driver_data(None, &GoDriverOutputDataV1::RawJson(format!(" {raw}")))
            .unwrap_err(),
        ErrorDataError::InputOversize
    );
    assert!(
        standard_error_from_driver_data(None, &GoDriverOutputDataV1::Text("x".repeat(65536)))
            .is_ok()
    );
    assert_eq!(
        standard_error_from_driver_data(None, &GoDriverOutputDataV1::Text("x".repeat(65537)))
            .unwrap_err(),
        ErrorDataError::StringLimit
    );
    assert!(
        standard_error_from_driver_data(
            None,
            &GoDriverOutputDataV1::OtherJson(json!(vec![Value::Null; 32767]))
        )
        .is_ok()
    );
    assert_eq!(
        standard_error_from_driver_data(
            None,
            &GoDriverOutputDataV1::OtherJson(json!(vec![Value::Null; 32768]))
        )
        .unwrap_err(),
        ErrorDataError::NodeLimit
    );
    for depth in [64, 65] {
        let mut v = Value::Null;
        for _ in 0..depth {
            v = json!([v]);
        }
        let actual = standard_error_from_driver_data(None, &GoDriverOutputDataV1::OtherJson(v));
        if depth == 64 {
            assert!(actual.is_ok());
        } else {
            assert_eq!(actual.unwrap_err(), ErrorDataError::DepthLimit);
        }
    }
    assert_eq!(
        standard_error_from_driver_data(None, &GoDriverOutputDataV1::Bytes(vec![0xff]))
            .unwrap_err(),
        ErrorDataError::UnsupportedUnicode
    );
    let make = |s: String| {
        TerminalErrorDataV1::from_standard_fields(StandardErrorFieldsV1 {
            error: "e".into(),
            name: "n".into(),
            message: s,
            stack: String::new(),
            cause_raw: None,
        })
    };
    let i = input(&literals()[0]);
    let edge = make("<".repeat(65536)).unwrap();
    let projected = project_with_error_data(&i, &edge).unwrap();
    assert!(projected.generated_events[0].publication_json.len() <= MAX_EVENT_BYTES);
    let too_large = vec![b' '; MAX_TERMINAL_BYTES + 1];
    assert_eq!(
        TerminalPayload::from_bytes(&too_large, &sha(&too_large), &binding()).unwrap_err(),
        TerminalError::PayloadOversize
    );
    let exact_raw = format!("\"{}\"", "x".repeat(MAX_FINISH_BYTES - 2));
    assert!(
        history_result_output_from_driver_data(
            None,
            &GoDriverOutputDataV1::RawJson(exact_raw.clone())
        )
        .is_ok()
    );
    let over_raw = format!("\"{}x\"", "x".repeat(MAX_FINISH_BYTES - 2));
    assert_eq!(
        history_result_output_from_driver_data(None, &GoDriverOutputDataV1::RawJson(over_raw))
            .unwrap_err(),
        TerminalError::FinishOversize
    );
    // Source/witness/SDK caps retain their existing owners; no invented constructor-positive at an unreachable terminal size.
}

// Go finalizeEvents: a run started by step.invoke (its event carries
// `_inngest.correlation_id`) finishes with function.finished (and
// function.failed) data carrying `correlation_id`; other runs do not.
#[test]
fn invoked_run_finish_events_carry_the_correlation_id() {
    let failed = &literals()[15];
    let mut i = input(failed);
    let mut data = i.event.data.clone().unwrap();
    data["_inngest"] =
        json!({"fn_id": "app-child", "correlation_id": "01HF7YAT000000000000000009.inv"});
    i.event.data = Some(data);
    let projected = project(&i).unwrap();
    assert_eq!(projected.generated_events.len(), 2);
    for g in &projected.generated_events {
        let event: Value = serde_json::from_str(&g.delivery_event_json).unwrap();
        assert_eq!(
            event["data"]["correlation_id"],
            json!("01HF7YAT000000000000000009.inv")
        );
        assert_eq!(
            event["data"]["event"]["data"]["_inngest"]["fn_id"],
            json!("app-child")
        );
    }
    // An internal child of that function.finished validates the same way.
    let mut source = internal_source();
    let g = &projected.generated_events[0];
    source.event_json = g.delivery_event_json.clone();
    source.internal_event_id = g.internal_id.clone();
    source.provenance.internal_event_id = g.internal_id.clone();
    source.provenance.external_event_id = g.external_id.clone();
    let encoded = source.to_bytes().unwrap();
    assert!(InternalSourceV2::from_bytes(&encoded, &sha(&encoded)).is_ok());
    // A correlation ID the triggering event does not carry is refused.
    source.event_json = g.delivery_event_json.replacen(
        "\"correlation_id\":\"01HF7YAT000000000000000009.inv\",",
        "",
        1,
    );
    assert_ne!(source.event_json, g.delivery_event_json);
    assert!(source.to_bytes().is_err(), "{}", source.event_json);
    // Without `_inngest` there is no correlation_id (unchanged Go literals).
    let plain = project(&input(failed)).unwrap();
    assert!(
        !plain.generated_events[0]
            .delivery_event_json
            .contains("correlation_id")
    );
}

/// Go Event.Map and the reflected event both carry the merged sessions.
#[test]
fn finished_events_keep_the_trigger_events_sessions() {
    let event = ProjectionEventV1::from_json(
        r#"{"id":"e","name":"test","data":{},"ts":1700000000000,"meta":{"sessions":{"c":"1"}}}"#,
    )
    .unwrap();
    assert_eq!(
        event.map_json().unwrap(),
        r#"{"data":{},"id":"e","meta":{"sessions":{"c":"1"}},"name":"test","ts":1700000000000,"user":{}}"#
    );
    assert!(
        event
            .reflection_json()
            .unwrap()
            .contains(r#""meta":{"sessions":{"c":"1"}}"#)
    );
}

fn public_schedule_source_for_wire_size(target: usize) -> ScheduleSourceV1 {
    let binding: Value =
        serde_json::from_str(include_str!("fixtures/terminal-v1/binding.json")).unwrap();
    let facts: SourceFacts = serde_json::from_value(binding["source"].clone()).unwrap();
    let mut source = ScheduleSourceV1::from_bytes(facts.source_payload.as_bytes()).unwrap();
    source.event.data["padding"] = json!("");

    let finished_at_ms = source.event.ts;
    let extra_events = (0..3)
        .map(|index| ScheduleBatchEvent {
            internal_event_id: ulid::Ulid::from_parts(
                finished_at_ms as u64,
                40_000 + index as u128,
            )
            .to_string(),
            event: ScheduleEvent {
                id: format!("batch-event-{index}"),
                name: "test/schedule".into(),
                data: json!({"padding": ""}),
                ts: finished_at_ms,
                v: None,
                user: json!({}),
                meta: None,
            },
        })
        .collect();
    source.batch = Some(ScheduleBatch {
        id: ulid::Ulid::from_parts(finished_at_ms as u64, 39_999).to_string(),
        events: extra_events,
    });

    let empty_len = serde_json::to_vec(&source).unwrap().len();
    let padding_bytes = target
        .checked_sub(empty_len)
        .expect("wire target must fit the unpadded public source");
    let event_count = source.batch.as_ref().unwrap().events.len() + 1;
    let padding_per_event = padding_bytes / event_count;
    let padding_remainder = padding_bytes % event_count;
    let first_padding = padding_per_event + if padding_remainder > 0 { 1 } else { 0 };
    source.event.data["padding"] = json!("x".repeat(first_padding));
    for (index, extra) in source.batch.as_mut().unwrap().events.iter_mut().enumerate() {
        let extra_padding = padding_per_event + if index + 1 < padding_remainder { 1 } else { 0 };
        extra.event.data["padding"] = json!("x".repeat(extra_padding));
    }
    assert_eq!(serde_json::to_vec(&source).unwrap().len(), target);
    source
}

fn rerun_source_for_wire_size(target: usize) -> ScheduleSourceRerunV3 {
    let binding: Value =
        serde_json::from_str(include_str!("fixtures/terminal-v1/binding.json")).unwrap();
    let facts: SourceFacts = serde_json::from_value(binding["source"].clone()).unwrap();
    let schedule = ScheduleSourceV1::from_bytes(facts.source_payload.as_bytes()).unwrap();
    let finished_at_ms = schedule.event.ts;
    let mut source = ScheduleSourceRerunV3 {
        v: 3,
        schedule,
        rerun: RerunProvenanceV1 {
            source_run_id: ulid::Ulid::from_parts(finished_at_ms as u64, 40_001).to_string(),
            original_run_id: ulid::Ulid::from_parts(finished_at_ms as u64, 40_002).to_string(),
            parent_outbox_id: 1,
            parent_source_sha256: "a".repeat(64),
            parent_schedule_sha256: None,
        },
        from_step: Some(RerunFromStepV1 {
            step_id: "current-step".into(),
            step_op: None,
            steps: vec![RerunMemoizedStepV1 {
                id: "cached-step".into(),
                data: Value::Array((0..16).map(|_| json!("")).collect()),
            }],
            input: None,
        }),
        debug_session_id: None,
        debug_run_id: None,
    };

    let empty_len = serde_json::to_vec(&source).unwrap().len();
    let padding_bytes = target
        .checked_sub(empty_len)
        .expect("wire target must fit the unpadded rerun source");
    let values = source.from_step.as_mut().unwrap().steps[0]
        .data
        .as_array_mut()
        .unwrap();
    let padding_per_value = padding_bytes / values.len();
    let padding_remainder = padding_bytes % values.len();
    for (index, value) in values.iter_mut().enumerate() {
        let padding = padding_per_value + if index < padding_remainder { 1 } else { 0 };
        assert!(padding <= 65_536, "rerun strings retain their field bound");
        *value = json!("x".repeat(padding));
    }
    assert_eq!(serde_json::to_vec(&source).unwrap().len(), target);
    source
}

#[test]
fn versioned_schedule_adapter_loads_compact_single_and_regenerates_witness() {
    let projection = compact_projection_with_failed_batch(151);
    let source = compact_parent_source_at(&projection, 256);
    let bytes = source.to_bytes().unwrap();
    let digest = sha(&bytes);

    assert!(
        native_step_state::schedule::ScheduleSource::from_bytes(&bytes).is_err(),
        "legacy dispatch parsing remains strict for V2 inner provenance"
    );
    let decoded =
        native_step_state::schedule::ScheduleSource::from_bytes_versioned(&bytes).unwrap();
    assert_eq!(decoded.to_bytes().unwrap(), bytes);
    assert_eq!(decoded.source_digest().unwrap(), digest);
    assert_eq!(decoded.run_id(), source.identity.run_id);
    let projected_external_id = projection.generated_at(256).unwrap().unwrap().external_id;
    assert_eq!(decoded.event().unwrap().id, projected_external_id);

    let prepared =
        native_step_state::schedule::prepare_source_versioned(&decoded, 1_700_000_002_000).unwrap();
    let witness: Value = serde_json::from_slice(prepared.as_bytes()).unwrap();
    assert_eq!(witness["v"], 2);
    assert_eq!(
        witness["source"],
        serde_json::from_slice::<Value>(&bytes).unwrap()
    );
    assert_eq!(witness["source_sha256"], digest);
    assert_eq!(
        serde_json::to_value(prepared.identity()).unwrap(),
        serde_json::to_value(&source.identity).unwrap()
    );
    let loaded = native_step_state::schedule::PreparedScheduleV1::from_bytes_versioned(
        prepared.as_bytes(),
        prepared.digest(),
    )
    .unwrap();
    assert_eq!(loaded.as_bytes(), prepared.as_bytes());
    assert_eq!(loaded.digest(), prepared.digest());
    assert_eq!(loaded.source_digest(), digest);
    assert_eq!(loaded.run_id(), source.identity.run_id);
    assert_eq!(
        serde_json::to_value(loaded.identity()).unwrap(),
        serde_json::to_value(&source.identity).unwrap()
    );
    assert_eq!(loaded.as_bytes(), prepared.as_bytes());

    let mut tampered: Value = serde_json::from_slice(prepared.as_bytes()).unwrap();
    tampered["item_id"] = json!("tampered-item");
    let tampered = serde_json::to_vec(&tampered).unwrap();
    assert!(
        native_step_state::schedule::PreparedScheduleV1::from_bytes_versioned(
            &tampered,
            &sha(&tampered),
        )
        .is_err()
    );
}

#[test]
fn versioned_schedule_adapter_accepts_mixed_v4_and_enforces_outer_limit() {
    let legacy = deferred_batch_source();
    let mut mixed = InternalScheduleBatchVersionedV4::from_legacy(legacy.clone());
    let legacy_member = legacy.members[0].provenance.as_ref().unwrap();
    let mut compact = TerminalProvenanceV2::from_v1_for_compact_parent(legacy_member);
    compact.generated_index = 2019;
    mixed.members[0].provenance = Some(TerminalProvenanceWire::V2(compact));
    let bytes = mixed.to_bytes().unwrap();
    let digest = sha(&bytes);

    assert!(
        native_step_state::schedule::ScheduleSource::from_bytes(&bytes).is_err(),
        "legacy dispatch parsing remains strict for mixed V4 provenance"
    );
    let decoded =
        native_step_state::schedule::ScheduleSource::from_bytes_versioned(&bytes).unwrap();
    assert_eq!(decoded.to_bytes().unwrap(), bytes);
    assert_eq!(decoded.source_digest().unwrap(), digest);
    assert_eq!(decoded.run_id(), mixed.schedule.identity.run_id);

    let prepared =
        native_step_state::schedule::prepare_source_versioned(&decoded, 1_700_000_002_000).unwrap();
    let witness: Value = serde_json::from_slice(prepared.as_bytes()).unwrap();
    assert_eq!(witness["v"], 4);
    assert_eq!(
        witness["source"],
        serde_json::from_slice::<Value>(&bytes).unwrap()
    );
    assert_eq!(witness["source_sha256"], digest);
    assert_eq!(
        serde_json::to_value(prepared.identity()).unwrap(),
        serde_json::to_value(&mixed.schedule.identity).unwrap()
    );
    let loaded = native_step_state::schedule::PreparedScheduleV1::from_bytes_versioned(
        prepared.as_bytes(),
        prepared.digest(),
    )
    .unwrap();
    assert_eq!(loaded.as_bytes(), prepared.as_bytes());
    assert_eq!(loaded.source_digest(), digest);
    assert_eq!(loaded.run_id(), mixed.schedule.identity.run_id);
    assert_eq!(
        serde_json::to_value(loaded.identity()).unwrap(),
        serde_json::to_value(&mixed.schedule.identity).unwrap()
    );
    assert_eq!(loaded.digest(), prepared.digest());

    let mut invalid: Value = serde_json::from_slice(&bytes).unwrap();
    invalid["members"][0]["provenance"]["generated_index"] = json!(2020);
    let invalid = serde_json::to_vec(&invalid).unwrap();
    assert!(native_step_state::schedule::ScheduleSource::from_bytes_versioned(&invalid).is_err());
    assert!(
        native_step_state::schedule::VersionedScheduleSource::from_bytes(&vec![
            b' ';
            native_step_state::terminal::MAX_INTERNAL_SOURCE_BYTES
                + 1
        ])
        .is_err()
    );
}

#[test]
fn versioned_schedule_source_preserves_public_and_internal_exact_byte_limits() {
    let public_limit = 128 * 1024;
    let public = public_schedule_source_for_wire_size(public_limit);
    let public_bytes = serde_json::to_vec(&public).unwrap();
    assert_eq!(public_bytes.len(), public_limit);
    assert_eq!(public.to_bytes().unwrap(), public_bytes);
    let decoded =
        native_step_state::schedule::VersionedScheduleSource::from_bytes(&public_bytes).unwrap();
    assert_eq!(decoded.to_bytes().unwrap(), public_bytes);
    let prepared =
        native_step_state::schedule::prepare_source_versioned(&decoded, 1_700_000_002_000).unwrap();
    assert!(prepared.as_bytes().len() > native_step_state::terminal::MAX_COMPACT_INPUT_BYTES);
    let loaded = native_step_state::schedule::PreparedScheduleV1::from_bytes_versioned(
        prepared.as_bytes(),
        prepared.digest(),
    )
    .unwrap();
    assert_eq!(loaded.as_bytes(), prepared.as_bytes());
    assert_eq!(loaded.digest(), prepared.digest());
    assert_eq!(loaded.source_digest(), sha(&public_bytes));

    let public_oversize = public_schedule_source_for_wire_size(public_limit + 1);
    let public_oversize_bytes = serde_json::to_vec(&public_oversize).unwrap();
    assert_eq!(public_oversize_bytes.len(), public_limit + 1);
    assert!(ScheduleSourceV1::from_bytes(&public_oversize_bytes).is_err());
    assert!(
        native_step_state::schedule::VersionedScheduleSource::from_bytes(&public_oversize_bytes)
            .is_err()
    );
    let decoded: native_step_state::schedule::VersionedScheduleSource =
        serde_json::from_slice(&public_oversize_bytes).unwrap();
    assert!(decoded.to_bytes().is_err());

    let internal_limit = native_step_state::terminal::MAX_INTERNAL_SOURCE_BYTES;
    let rerun = rerun_source_for_wire_size(internal_limit);
    let rerun_bytes = rerun.to_bytes().unwrap();
    assert_eq!(rerun_bytes.len(), internal_limit);
    let decoded =
        native_step_state::schedule::VersionedScheduleSource::from_bytes(&rerun_bytes).unwrap();
    assert_eq!(decoded.to_bytes().unwrap(), rerun_bytes);

    let rerun_oversize = rerun_source_for_wire_size(internal_limit + 1);
    let rerun_oversize_bytes = serde_json::to_vec(&rerun_oversize).unwrap();
    assert_eq!(rerun_oversize_bytes.len(), internal_limit + 1);
    assert!(rerun_oversize.to_bytes().is_err());
    assert!(
        native_step_state::schedule::VersionedScheduleSource::from_bytes(&rerun_oversize_bytes)
            .is_err()
    );
    let decoded: native_step_state::schedule::VersionedScheduleSource =
        serde_json::from_slice(&rerun_oversize_bytes).unwrap();
    assert!(decoded.to_bytes().is_err());
}

#[test]
fn versioned_prepared_adapter_keeps_v1_source_and_witness_compatibility() {
    let source_bytes = include_bytes!("fixtures/terminal-v1/internal-source-v2.json");
    let legacy = native_step_state::schedule::ScheduleSource::from_bytes(source_bytes).unwrap();
    let decoded =
        native_step_state::schedule::ScheduleSource::from_bytes_versioned(source_bytes).unwrap();
    assert_eq!(decoded.to_bytes().unwrap(), source_bytes);

    let prepared = native_step_state::schedule::prepare_source(&legacy, 1_700_000_002_000).unwrap();
    let legacy_loaded = native_step_state::schedule::PreparedScheduleV1::from_bytes(
        prepared.as_bytes(),
        prepared.digest(),
    )
    .unwrap();
    let versioned_loaded = native_step_state::schedule::PreparedScheduleV1::from_bytes_versioned(
        prepared.as_bytes(),
        prepared.digest(),
    )
    .unwrap();
    assert_eq!(legacy_loaded.as_bytes(), versioned_loaded.as_bytes());
    assert_eq!(legacy_loaded.digest(), versioned_loaded.digest());
    assert_eq!(
        legacy_loaded.source_digest(),
        versioned_loaded.source_digest()
    );
    assert_eq!(legacy_loaded.run_id(), versioned_loaded.run_id());
}
