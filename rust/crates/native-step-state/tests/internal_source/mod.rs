//! Real native reader boundary, sharing the existing authenticated store fixture.
//! SQL pedigree is separately owned by the service loader tests, never this data.
use super::*;
use native_step_state::schedule_inspect::{Inspection, ScheduleInspector};
use native_step_state::terminal::*;
fn internal(record: &Value) -> InternalSourceV2 {
    let mut s: InternalSourceV2 = serde_json::from_str(include_str!(
        "../fixtures/terminal-v1/internal-source-v2.json"
    ))
    .unwrap();
    let event: Value =
        serde_json::from_str(record["delivery_event_json"].as_str().unwrap()).unwrap();
    s.event_json = record["delivery_event_json"].as_str().unwrap().into();
    s.provenance.generated_index = record["generated_index"].as_u64().unwrap() as u8;
    s.provenance.status = if event["data"]["_inngest"]["status"] == "Failed" {
        TerminalStatus::Failed
    } else {
        TerminalStatus::Completed
    };
    s.provenance.external_event_id = event["id"].as_str().unwrap().into();
    s.internal_event_id = if s.provenance.generated_index == 0 {
        "01HF7YATZ8000000000000001B"
    } else {
        "01HF7YATZ8000000000000001C"
    }
    .into();
    s.provenance.internal_event_id = s.internal_event_id.clone();
    s.identity.run_id = if s.provenance.generated_index == 0 {
        "01HF7YATZ8000000000000001D"
    } else {
        "01HF7YATZ8000000000000001E"
    }
    .into();
    s
}
fn records() -> Vec<Value> {
    serde_json::from_str(include_str!("../fixtures/terminal-v1/bulk-events-go.json")).unwrap()
}
fn bytes(run: &str) -> [u8; 16] {
    let alphabet = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    run.bytes()
        .fold(0u128, |n, b| {
            n * 32 + alphabet.find(b as char).unwrap() as u128
        })
        .to_be_bytes()
}
fn facts(s: &InternalSourceV2, w: &PreparedScheduleV1, id: i64) -> SourceFacts {
    let payload = String::from_utf8(s.to_bytes().unwrap()).unwrap();
    SourceFacts {
        authority: SourceAuthority::Schedule { outbox_id: id },
        run_id: bytes(&s.identity.run_id),
        source_sha256: format!("{:x}", Sha256::digest(payload.as_bytes())),
        source_payload: payload,
        schedule_sha256: w.digest().into(),
    }
}
#[test]
fn internal_sources_use_actual_go_typed_receiver_adapter_bulk_bytes() {
    let records = records();
    assert!(records.len() > 30);
    for r in &records {
        let s = internal(r);
        let source = ScheduleSource::InternalV2(s.clone());
        let raw = source.to_bytes().unwrap();
        let w = prepare_source(&ScheduleSource::from_bytes(&raw).unwrap(), 1700000001000).unwrap();
        assert_eq!(
            w.events(),
            r["bulk_events_json"].as_str().unwrap(),
            "{}",
            r["case"]
        );
        let v: Value = serde_json::from_slice(w.as_bytes()).unwrap();
        assert_eq!(v["v"], 2);
        assert_eq!(v["effect_format"], 1);
        assert_eq!(v["source"]["event_json"], s.event_json);
        assert!(v["source"].get("event").is_none());
        let loaded = PreparedScheduleV1::from_bytes(w.as_bytes(), w.digest()).unwrap();
        assert_eq!(loaded.as_bytes(), w.as_bytes());
        let event: Value = serde_json::from_str(w.events()).unwrap();
        assert!(event[0].get("user").is_none());
        let mut wrong = v;
        wrong["v"] = json!(1);
        let wrong = serde_json::to_vec(&wrong).unwrap();
        assert!(
            PreparedScheduleV1::from_bytes(&wrong, &format!("{:x}", Sha256::digest(&wrong)))
                .is_err()
        );
    }
}
#[test]
fn internal_child_schedule_claim_started_and_recursive_t1_use_real_readers() {
    rt().block_on(async {
        let store = Store::new();
        let mut schedule = ScheduleClient::connect(&store.config).await.unwrap();
        let mut sources = vec![];
        for index in 0..2 {
            let r = records()
                .into_iter()
                .find(|r| r["case"] == "failed" && r["generated_index"] == index)
                .unwrap_or_else(|| {
                    records()
                        .into_iter()
                        .find(|r| r["generated_index"] == index)
                        .unwrap()
                });
            let s = internal(&r);
            let w = prepare_source(&ScheduleSource::InternalV2(s.clone()), 1700000001000).unwrap();
            let f = facts(&s, &w, index + 1);
            let bound = first_claim_envelope_bound(&f, &w).unwrap();
            let data = ValidatedSource::new(f.clone(), &w).unwrap();
            let claim = ClaimEnvelope::new(
                uuid::Uuid::new_v4().to_string(),
                schedule.server_time_ms().await.unwrap() + 30000,
            )
            .unwrap();
            assert_eq!(
                schedule.apply(&w, &claim, &mut store.policy()).await,
                ScheduleOutcome::Applied
            );
            let mut inspector = ScheduleInspector::connect(&store.config).await.unwrap();
            assert!(matches!(
                inspector.inspect_prepared(&w, None).await.unwrap(),
                Inspection::Proven(_)
            ));
            sources.push((s, w, data, bound, f));
        }
        let ids: Vec<Value> = sources
            .iter()
            .map(|(_, w, _, _, _)| serde_json::from_str::<Value>(&w.metadata()["id"]).unwrap())
            .collect();
        assert_ne!(
            ids[0]["key"], ids[1]["key"],
            "same function matched two generated events"
        );
        // The admitted native profile permits one active item per function. T1
        // retains ownership until T3; execute each source variant in its own store.
        for (s, w, data, bound, f) in sources {
            let store = Store::new();
            let mut queue = QueueClient::connect(&store.config).await.unwrap();
            let mut publisher = ScheduleClient::connect(&store.config).await.unwrap();
            let envelope = ClaimEnvelope::new(
                uuid::Uuid::new_v4().to_string(),
                publisher.server_time_ms().await.unwrap() + 30000,
            )
            .unwrap();
            assert_eq!(
                publisher.apply(&w, &envelope, &mut store.policy()).await,
                ScheduleOutcome::Applied
            );
            let candidates = queue.scan(ScanMode::Ready).await.unwrap();
            let candidate = candidates
                .into_iter()
                .find(|c| c.run_id() == s.identity.run_id)
                .unwrap();
            let request = queue.prepare_claim(&data, candidate).await.unwrap();
            assert!(request.as_bytes().len() <= bound);
            let outcome = queue.apply(&request, &mut store.policy()).await;
            let owner = request.owner(&outcome).unwrap();
            let mark = queue.prepare_mark_started(&owner).await.unwrap();
            let outcome = queue.apply(&mark, &mut store.policy()).await;
            let owner = mark.owner(&outcome).unwrap();
            assert!(
                queue
                    .authorize_http(&owner, &mut store.policy())
                    .await
                    .unwrap()
            );
            let binding = TerminalBinding::from_data(f, w.metadata()["id"].clone()).unwrap();
            let payload = TerminalPayload::new(
                &binding,
                TerminalInputV1 {
                    status: TerminalStatus::Completed,
                    finished_at_ms: 1700000002000,
                    finished_at: "2023-11-14T22:13:22.000Z".into(),
                    output: TerminalOutputV1::RawJson("[1e999]".into()),
                    error_json: None,
                    pinned_ids: vec![],
                    attempt: 0,
                    group_id: None,
                    history_result: None,
                },
            )
            .unwrap();
            assert!(
                payload.payload().generated_events.is_empty(),
                "recursive completion must not publish lifecycle events"
            );
            let terminal = queue.prepare_terminal(&owner, &payload).await.unwrap();
            let outcome = queue.apply(&terminal, &mut store.policy()).await;
            assert!(matches!(outcome, QueueOutcome::Applied(_)), "{outcome:?}");
            let mut inspector = OperationInspector::connect(&store.config).await.unwrap();
            assert!(matches!(
                inspector
                    .inspect_operation(terminal.stored())
                    .await
                    .unwrap(),
                OperationInspection::Proven(_)
            ));
        }
    })
}

// This is native DATA assembly. The SQL loader's opaque parent-T1 proof gate
// remains service-owned and is not supplied by this fixture.
fn retry_reader_source(v2: bool, wide: bool) -> (ScheduleSource, PreparedScheduleV1, SourceFacts) {
    let mut parent = source();
    if wide {
        // Cross the old V1 witness ceiling while staying inside accepted V2
        // source/event limits, exercising the historical reader after progress.
        parent.event.data["reader_padding"] = json!("\\".repeat(30000));
    }
    let parent_source = ScheduleSource::PublicV1(parent.clone());
    let parent_witness = prepare_source(&parent_source, 1700000000100).unwrap();
    let parent_raw = parent_source.to_bytes().unwrap();
    let parent_facts = SourceFacts {
        authority: SourceAuthority::Schedule { outbox_id: 1 },
        run_id: bytes(&parent.identity.run_id),
        source_sha256: format!("{:x}", Sha256::digest(&parent_raw)),
        source_payload: String::from_utf8(parent_raw).unwrap(),
        schedule_sha256: parent_witness.digest().into(),
    };
    if !v2 {
        return (parent_source, parent_witness, parent_facts);
    }
    let binding = TerminalBinding::from_data(
        parent_facts.clone(),
        parent_witness.metadata()["id"].clone(),
    )
    .unwrap();
    let terminal = TerminalPayload::new(
        &binding,
        TerminalInputV1 {
            status: TerminalStatus::Completed,
            finished_at_ms: 1700000001000,
            finished_at: "2023-11-14T22:13:21.000Z".into(),
            output: TerminalOutputV1::RawJson(if wide {
                serde_json::to_string(&"\\".repeat(10000)).unwrap()
            } else {
                "true".into()
            }),
            error_json: None,
            pinned_ids: vec![PinnedEventIdentityV1 {
                external_id: "01HF7YATZ8000000000000001A".into(),
                internal_id: "01HF7YATZ8000000000000001B".into(),
            }],
            attempt: 0,
            group_id: None,
            history_result: None,
        },
    )
    .unwrap();
    let terminal =
        TerminalPayload::from_bytes(terminal.as_bytes(), terminal.digest(), &binding).unwrap();
    let generated = &terminal.payload().generated_events[0];
    let mut identity = parent.identity.clone();
    identity.run_id = "01HF7YATZ8000000000000001D".into();
    let child = InternalSourceV2 {
        v: 2,
        identity,
        internal_event_id: generated.internal_id.clone(),
        function: parent.function,
        event_json: generated.delivery_event_json.clone(),
        received_at_ms: 1700000001000,
        scheduled_at_ms: 1700000001000,
        provenance: TerminalProvenanceV1 {
            v: 1,
            parent_run_id: parent.identity.run_id,
            parent_outbox_id: 1,
            parent_source_sha256: parent_facts.source_sha256,
            parent_schedule_sha256: parent_facts.schedule_sha256,
            terminal_sha256: terminal.digest().into(),
            status: terminal.payload().status,
            generated_index: generated.generated_index,
            event_rowid: 99,
            external_event_id: generated.external_id.clone(),
            internal_event_id: generated.internal_id.clone(),
        },
    };
    let source = ScheduleSource::InternalV2(child.clone());
    let witness = prepare_source(&source, 1700000001100).unwrap();
    if wide {
        assert!(
            witness.as_bytes().len() > 524288,
            "V2 witness must reach the distinct reader ceiling"
        );
    }
    eprintln!(
        "Retry source v2={v2} wide={wide}: source={} witness={} events={}",
        source.to_bytes().unwrap().len(),
        witness.as_bytes().len(),
        witness.events().len()
    );
    let f = facts(&child, &witness, 2);
    (source, witness, f)
}
async fn retry_reader_seed(store: &Store, w: &PreparedScheduleV1) {
    let mut publisher = ScheduleClient::connect(&store.config).await.unwrap();
    let envelope = ClaimEnvelope::new(
        uuid::Uuid::new_v4().to_string(),
        publisher.server_time_ms().await.unwrap() + 30000,
    )
    .unwrap();
    assert_eq!(
        publisher.apply(w, &envelope, &mut store.policy()).await,
        ScheduleOutcome::Applied
    );
}
async fn retry_reader_claim(
    store: &Store,
    q: &mut QueueClient,
    data: &ValidatedSource,
) -> (PreparedQueueOperation, OwnerLease) {
    let candidates = q.scan(ScanMode::Ready).await.unwrap();
    assert_eq!(candidates.len(), 1);
    let claim = q
        .prepare_claim(data, candidates.into_iter().next().unwrap())
        .await
        .unwrap();
    let outcome = q.apply(&claim, &mut store.policy()).await;
    let owner = claim
        .owner(&outcome)
        .unwrap_or_else(|| panic!("claim {outcome:?}"));
    (claim, owner)
}
#[test]
fn retry_reader_public_and_internal_sources_resume_and_retain_history() {
    use native_step_state::{continuation::OrdinaryStepRun, finalizing::*, retry::*};
    let go: Vec<Value> =
        serde_json::from_str(include_str!("../fixtures/retry-go-v1.json")).unwrap();
    for (v2, wide) in [(false, false), (true, false), (true, true)] {
        for (reason, expected_attempt) in
            [(RetryReason::Request, 1), (RetryReason::Infrastructure, 0)]
        {
            rt().block_on(async {
                let (source, w, f) = retry_reader_source(v2, wide);
                let data = ValidatedSource::new(f.clone(), &w).unwrap();
                let store = Store::new();
                retry_reader_seed(&store, &w).await;
                let mut q = QueueClient::connect(&store.config).await.unwrap();
                let (first_claim, owner) = retry_reader_claim(&store, &mut q, &data).await;
                let mark = q.prepare_mark_started(&owner).await.unwrap();
                let outcome = q.apply(&mark, &mut store.policy()).await;
                let owner = mark.owner(&outcome).unwrap();
                let before = item(&mut store.connection(), w.item_id());
                let retry = q
                    .prepare_retry(
                        &owner,
                        RetryFacts {
                            reason,
                            requested_at_ms: 1,
                            negotiated_request_version: None,
                        },
                    )
                    .await
                    .expect("actual source-version Retry preparation");
                let reload =
                    PreparedQueueOperation::from_bytes(retry.as_bytes(), retry.digest()).unwrap();
                assert_eq!(reload.as_bytes(), retry.as_bytes());
                assert_eq!(reload.digest(), retry.digest());
                assert_eq!(reload.stored().envelope(), retry.stored().envelope());
                assert_eq!(reload.stored().envelope().source, f);
                assert_eq!(reload.stored().envelope().semantic.explicit_keys.len(), 23);
                let capture: Value =
                    serde_json::from_str(&reload.stored().envelope().prestate).unwrap();
                assert_eq!(capture[0], 6);
                let outcome = q.apply(&reload, &mut store.policy()).await;
                assert!(
                    matches!(outcome, QueueOutcome::Applied(_)),
                    "v2={v2} {reason:?}: {outcome:?}"
                );
                assert!(
                    reload.owner(&outcome).is_none(),
                    "Retry DATA grants no owner"
                );
                let after = item(&mut store.connection(), w.item_id());
                assert_eq!(before["data"]["atts"], 0);
                assert_eq!(after["data"]["atts"], expected_attempt);
                assert_eq!(after["data"]["identifier"], before["data"]["identifier"]);
                assert_eq!(
                    after["data"]["payload"]["edge"]["incoming"],
                    source.function().step_id
                );
                assert_eq!(after["data"]["payload"]["edge"]["outgoing"], "$trigger");
                let accepted: Value =
                    serde_json::from_str(go[0]["args"][1].as_str().unwrap()).unwrap();
                assert_eq!(after["data"]["maxAtts"], accepted["data"]["maxAtts"]);
                assert_eq!(after["genID"], before["genID"].as_u64().unwrap() + 1);
                let (second_claim, next) = retry_reader_claim(&store, &mut q, &data).await;
                assert_eq!(next.item_id(), owner.item_id());
                assert!(q.authorize_http(&next, &mut store.policy()).await.unwrap());
                let second_mark = q.prepare_mark_started(&next).await.unwrap();
                let outcome = q.apply(&second_mark, &mut store.policy()).await;
                let next = second_mark.owner(&outcome).unwrap();
                let continuation = q
                    .prepare_continue(
                        &next,
                        OrdinaryStepRun {
                            id: "retry-reader-next",
                            raw_data: Some(b"true"),
                            negotiated_request_version: 0,
                            metadata_delta: 0,
                        },
                    )
                    .await
                    .unwrap();
                let outcome = q.apply(&continuation, &mut store.policy()).await;
                assert!(
                    matches!(outcome, QueueOutcome::Applied(_)),
                    "Continue {outcome:?}"
                );
                let mut history = vec![
                    first_claim,
                    mark,
                    retry,
                    second_claim,
                    second_mark,
                    continuation,
                ];
                if v2 && !wide {
                    // A single V2 recursive T1/T3 path covers the new composition;
                    // the existing cleanup tests continue owning the effect matrix.
                    let (edge_claim, edge) = retry_reader_claim(&store, &mut q, &data).await;
                    assert!(q.authorize_http(&edge, &mut store.policy()).await.unwrap());
                    let binding =
                        TerminalBinding::from_data(f.clone(), w.metadata()["id"].clone()).unwrap();
                    let terminal = TerminalPayload::new(
                        &binding,
                        TerminalInputV1 {
                            status: TerminalStatus::Completed,
                            finished_at_ms: 1700000002000,
                            finished_at: "2023-11-14T22:13:22.000Z".into(),
                            output: TerminalOutputV1::RawJson("[1e999]".into()),
                            error_json: None,
                            pinned_ids: vec![],
                            attempt: 0,
                            group_id: None,
                            history_result: None,
                        },
                    )
                    .unwrap();
                    assert!(terminal.payload().generated_events.is_empty());
                    let t1 = q.prepare_terminal(&edge, &terminal).await.unwrap();
                    let outcome = q.apply(&t1, &mut store.policy()).await;
                    let finalizing = t1.finalizing_owner(&outcome).unwrap();
                    let sql_data = TerminalReceiptBinding::from_data(TerminalReceiptBindingV1 {
                        v: 1,
                        parent_run_id: source.identity().run_id.clone(),
                        parent_outbox_id: 2,
                        source_sha256: f.source_sha256.clone(),
                        schedule_sha256: f.schedule_sha256.clone(),
                        terminal_sha256: terminal.digest().into(),
                        finished_at_ms: terminal.payload().finished_at_ms,
                        receipt_rowid: 17,
                        evidence_sha256: format!(
                            "{:x}",
                            Sha256::digest(b"caller DATA only, no SQL attestation")
                        ),
                    })
                    .unwrap();
                    let cleanup = q.prepare_cleanup(&finalizing, &sql_data).await.unwrap();
                    let outcome = q.apply(&cleanup, &mut store.policy()).await;
                    assert!(
                        matches!(outcome, QueueOutcome::Applied(_)),
                        "T3 {outcome:?}"
                    );
                    assert!(
                        !store
                            .connection()
                            .hexists::<_, _, bool>(key("items"), edge.item_id())
                            .unwrap()
                    );
                    history.extend([edge_claim, t1, cleanup]);
                }
                let mut inspector = OperationInspector::connect(&store.config).await.unwrap();
                let before = snap(&mut store.connection());
                for operation in &history {
                    let reloaded = PreparedQueueOperation::from_bytes(
                        operation.as_bytes(),
                        operation.digest(),
                    )
                    .unwrap();
                    assert!(
                        matches!(
                            inspector
                                .inspect_operation(reloaded.stored())
                                .await
                                .unwrap(),
                            OperationInspection::Proven(_)
                        ),
                        "v2={v2} {reason:?} historical {:?}",
                        operation.stored().envelope().kind
                    );
                }
                assert_eq!(
                    before,
                    snap(&mut store.connection()),
                    "historical reader wrote state"
                );
            });
        }
    }
}
#[test]
fn retry_reader_internal_source_retirement_binds_real_expiry_and_predecessor() {
    use native_step_state::retry::*;
    rt().block_on(async {
        let (_, w, f) = retry_reader_source(true, true);
        let data = ValidatedSource::new(f.clone(), &w).unwrap();
        let store = Store::new();
        retry_reader_seed(&store, &w).await;
        let mut q = QueueClient::connect(&store.config).await.unwrap();
        let (_, owner) = retry_reader_claim(&store, &mut q, &data).await;
        let mark = q.prepare_mark_started(&owner).await.unwrap();
        let outcome = q.apply(&mark, &mut store.policy()).await;
        let owner = mark.owner(&outcome).unwrap();
        let old = q
            .prepare_retry(
                &owner,
                RetryFacts {
                    reason: RetryReason::Request,
                    requested_at_ms: owner.state().exp + 60000,
                    negotiated_request_version: None,
                },
            )
            .await
            .unwrap();
        let original = item(&mut store.connection(), owner.item_id());
        let mut inspector = OperationInspector::connect(&store.config).await.unwrap();
        assert!(matches!(
            inspector.inspect_operation(old.stored()).await.unwrap(),
            OperationInspection::Wait { .. }
        ));
        let wait = (owner.state().exp - q.server_time_ms().await.unwrap() + 5).max(0) as u64;
        tokio::time::sleep(Duration::from_millis(wait)).await;
        let proof = match inspector.inspect_operation(old.stored()).await.unwrap() {
            OperationInspection::UnchangedExpired(p) => p,
            other => panic!("{other:?}"),
        };
        let replacement = q.prepare_retirement(&old, proof).await.unwrap();
        assert_eq!(replacement.predecessor(), old.stored());
        let next = replacement.operation();
        assert_eq!(next.stored().envelope().source, f);
        assert_eq!(next.stored().envelope().kind, OperationKind::Scavenge);
        let mut expected_capture: Vec<Value> =
            serde_json::from_str(&old.stored().envelope().prestate).unwrap();
        expected_capture.truncate(11);
        expected_capture[0] = json!(1);
        expected_capture[1].as_array_mut().unwrap().truncate(13);
        assert_eq!(
            serde_json::from_str::<Vec<Value>>(&next.stored().envelope().prestate).unwrap(),
            expected_capture
        );
        let semantic = &next.stored().envelope().semantic;
        assert!(semantic.saved_output.is_none());
        assert!(semantic.prepared_successor.is_none());
        let mutation: Value = serde_json::from_str(&semantic.mutation).unwrap();
        assert!(mutation.get("retry").is_none());
        assert!(mutation.get("continuation").is_none());
        let outcome = q.apply(next, &mut store.policy()).await;
        assert!(
            matches!(outcome, QueueOutcome::Applied(_)),
            "retirement {outcome:?}"
        );
        let after = item(&mut store.connection(), owner.item_id());
        assert_eq!(after["data"]["atts"], original["data"]["atts"]);
        assert_eq!(after["data"]["payload"], original["data"]["payload"]);
        assert_ne!(after["at"], owner.state().exp + 60000);
        assert_eq!(after["sc"], 1);
        let (_, next_owner) = retry_reader_claim(&store, &mut q, &data).await;
        assert_eq!(next_owner.state().epoch, owner.state().epoch + 1);
        assert_eq!(next_owner.item_id(), owner.item_id());
        assert!(
            q.authorize_http(&next_owner, &mut store.policy())
                .await
                .unwrap()
        );
        assert!(
            !matches!(
                inspector.inspect_operation(old.stored()).await.unwrap(),
                OperationInspection::Proven(_)
            ),
            "retirement must not manufacture the abandoned Retry result"
        );
    });
}

mod error_continuation;
