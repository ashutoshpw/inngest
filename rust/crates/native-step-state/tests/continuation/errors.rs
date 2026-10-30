//! Distinct Go error-save policy and raw error wire contracts.
use super::*;
fn error_facts<'a>(id: &'a str, raw: Option<&'a [u8]>) -> ErrorCheckpoint<'a> {
    ErrorCheckpoint {
        id,
        raw_error: raw,
        negotiated_request_version: 2,
        metadata_delta: 13,
    }
}
fn checkpoint_oracle() -> Value {
    serde_json::from_str(include_str!("../fixtures/error-checkpoint-go-v1.json")).unwrap()
}
#[test]
fn error_save_duplicates_and_discovery_match_go_owners_without_ordinary_policy() {
    let oracle = checkpoint_oracle();
    let expected = oracle["rows"][0]["saved_output"].as_str().unwrap();
    let error = expected
        .strip_prefix("{\"error\":")
        .unwrap()
        .strip_suffix('}')
        .unwrap();
    for save in ["new", "same", "different"] {
        for collision in ["new", "viable", "seen"] {
            let store = Store::with_config("hash-max-listpack-value 262144\n");
            let go = Store::with_config("hash-max-listpack-value 262144\n");
            rt().block_on(async {
                seed(&store).await;
                let mut q = QueueClient::connect(&store.config).await.unwrap();
                let (_, owner) = started(&store, &mut q).await;
                let mut c = store.connection();
                let _: usize = c.hset(key("metadata"), "state_size", 1000).unwrap();
                let _: usize = c
                    .hset(state_key("inputs"), "error-step", "retained input")
                    .unwrap();
                let _: usize = c.sadd(state_key("pending"), "error-step").unwrap();
                if save != "new" {
                    let first = if save == "same" {
                        expected
                    } else {
                        oracle["rows"][2]["saved_output"].as_str().unwrap()
                    };
                    // Actual Go SaveStep creates duplicate state, not a supplied decision.
                    assert_eq!(go_save(&mut c, "error-step", first, 17), [0]);
                }
                let initial = q
                    .prepare_error_continue(
                        &owner,
                        error_facts("error-step", Some(error.as_bytes())),
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    initial.continuation_kind(),
                    Some(ContinuationKind::ErrorCheckpoint)
                );
                assert_eq!(
                    initial
                        .stored()
                        .envelope()
                        .semantic
                        .prepared_successor
                        .as_deref(),
                    Some(go_successor(&initial).as_str())
                );
                let v = go_vector_kind(true, "error-step");
                let id = v["id"].as_str().unwrap();
                let mut retained = None;
                if collision == "viable" {
                    let mut item: Value = serde_json::from_str(&go_successor(&initial)).unwrap();
                    item["data"]["groupID"] = json!("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa");
                    for field in ["at", "wt", "eat"] {
                        item[field] = json!(item[field].as_i64().unwrap() - 27);
                    }
                    let raw = item.to_string();
                    retained = Some(raw.clone());
                    let _: usize = c.hset(key("items"), id, raw).unwrap();
                    for k in [
                        key("ready"),
                        key("run_index"),
                        format!("{{queue}}:queue:status:{FN}:in-progress"),
                    ] {
                        let _: usize = c.zadd(k, id, 1700000000000_i64).unwrap();
                    }
                }
                if collision != "new" {
                    let _: () = c
                        .set_ex(v["seen"].as_str().unwrap(), "preserved marker", 55)
                        .unwrap();
                }
                let request = q
                    .prepare_error_continue(
                        &owner,
                        error_facts("error-step", Some(error.as_bytes())),
                    )
                    .await
                    .unwrap();
                let loaded =
                    PreparedQueueOperation::from_bytes(request.as_bytes(), request.digest())
                        .unwrap();
                assert_eq!(loaded.as_bytes(), request.as_bytes());
                let capture: Value =
                    serde_json::from_str(&request.stored().envelope().prestate).unwrap();
                assert_eq!(capture[0], 7);
                assert_eq!(capture[11]["v"], 7);
                assert_eq!(continuation_mutation(&request)["v"], 3);
                clone_go_state(&store, &go);
                let answer = go_commit(&go, &request, owner.item_id(), "start", expected);
                assert_eq!(
                    answer[0],
                    match save {
                        "new" => 0,
                        "same" => -2,
                        _ => -1,
                    }
                );
                let before = go_snapshot(&store);
                let outcome = q.apply(&loaded, &mut store.policy()).await;
                let QueueOutcome::Applied(result) = &outcome else {
                    panic!("error duplicates refuse discovery {save}/{collision}: {outcome:?}")
                };
                let detail = result.continuation.as_ref().unwrap();
                assert_eq!(detail.v, 2);
                assert_eq!(detail.save, save);
                assert_eq!(detail.has_pending, Some(false));
                assert_eq!(
                    go_snapshot(&store),
                    go_snapshot(&go),
                    "Go effects {save}/{collision}"
                );
                if save == "different" {
                    assert!(
                        !detail.go_effects,
                        "different error output must never enqueue/ACK"
                    );
                    assert_eq!(
                        detail.blocked_reason.as_deref(),
                        Some("different_error_output")
                    );
                    assert_eq!(detail.successor, "not_applied");
                    assert_eq!(result.state.cur, owner.item_id());
                    assert_eq!(result.state.exp, owner.state().exp);
                    assert_eq!(before, go_snapshot(&store));
                } else {
                    assert!(detail.go_effects);
                    assert_eq!(result.state.exp, 0);
                    assert_eq!(
                        c.hget::<_, _, String>(state_key("actions"), "error-step")
                            .unwrap(),
                        expected
                    );
                    assert_eq!(
                        c.hget::<_, _, i64>(key("metadata"), "state_size").unwrap(),
                        1000 + expected.len() as i64 - 14
                    );
                    assert_eq!(
                        c.hget::<_, _, i64>(key("metadata"), "metadata_size")
                            .unwrap(),
                        if save == "new" { 13 } else { 17 }
                    );
                    assert_eq!(
                        c.hget::<_, _, usize>(key("metadata"), "step_count")
                            .unwrap(),
                        1
                    );
                    assert_eq!(
                        detail.successor,
                        if collision == "new" {
                            "new"
                        } else if collision == "viable" {
                            "preserved"
                        } else {
                            "none"
                        }
                    );
                }
                if let Some(raw) = retained {
                    assert_eq!(c.hget::<_, _, String>(key("items"), id).unwrap(), raw);
                }
                assert!(request.owner(&outcome).is_none());
                let before = dumps(&mut c);
                let mut inspector = OperationInspector::connect(&store.config).await.unwrap();
                assert!(
                    matches!(
                        inspector.inspect_operation(request.stored()).await.unwrap(),
                        OperationInspection::Proven(_)
                    ),
                    "error historical proof {save}/{collision}"
                );
                assert_eq!(
                    q.apply(&request, &mut store.policy()).await,
                    if save == "different" {
                        QueueOutcome::Blocked
                    } else {
                        QueueOutcome::Already(result.clone())
                    }
                );
                assert_eq!(before, dumps(&mut c));
            });
        }
    }
}
#[test]
fn error_raw_tokens_null_and_limits_keep_exact_actual_go_bytes() {
    let oracle = checkpoint_oracle();
    let mut cases: Vec<(String, Option<Vec<u8>>, String, bool)> = vec![];
    for (index, row) in oracle["rows"].as_array().unwrap().iter().enumerate() {
        if row["output_error"] != "" || !row["save_invoked"].as_bool().unwrap() {
            continue;
        }
        let output = row["saved_output"].as_str().unwrap().to_owned();
        let opcode = row["opcode_json"].as_str().unwrap();
        let raw = opcode
            .split_once("\"error\":")
            .map(|(_, s)| s.strip_suffix('}').unwrap().as_bytes().to_vec());
        if opcode.is_empty() {
            continue;
        }
        // Duplicate method rows own SaveStep policy in the oracle/matrix;
        // each distinct native byte input has one primary formatter row here.
        if !cases
            .iter()
            .any(|(_, previous, bytes, _)| previous == &raw && bytes == &output)
        {
            cases.push((format!("method-{index}"), raw, output, true));
        }
    }
    for row in go_error_oracle()["raw_cases"].as_array().unwrap() {
        let name = row["name"].as_str().unwrap();
        let error = row["error_object"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| {
                format!(
                    "{{\"name\":\"Error\",\"message\":\"raw\",\"data\":{}}}",
                    row["data"].as_str().unwrap()
                )
            });
        let expected = row["output"].as_str().unwrap();
        let admitted = !matches!(
            name,
            "depth9999" | "depth10000" | "output64k" | "output64kplus1" | "error-limit-1"
        );
        cases.push((
            name.into(),
            Some(error.into_bytes()),
            expected.into(),
            admitted,
        ));
    }
    for (name, raw, expected, admitted) in cases {
        let store = Store::with_config("hash-max-listpack-value 262144\n");
        rt().block_on(async {
            seed(&store).await;
            let mut q = QueueClient::connect(&store.config).await.unwrap();
            let (_, owner) = started(&store, &mut q).await;
            let before = dumps(&mut store.connection());
            let result = q
                .prepare_error_continue(&owner, error_facts("raw", raw.as_deref()))
                .await;
            if !admitted {
                assert!(matches!(result, Err(PrepareError::Invalid)), "{name}");
                assert_eq!(before, dumps(&mut store.connection()));
                return;
            }
            let request = result.unwrap_or_else(|e| panic!("{name}: {e:?}"));
            assert_eq!(
                request.stored().envelope().semantic.saved_output.as_deref(),
                Some(expected.as_str()),
                "actual Go error bytes {name}"
            );
            assert_eq!(before, dumps(&mut store.connection()));
            let loaded =
                PreparedQueueOperation::from_bytes(request.as_bytes(), request.digest()).unwrap();
            let outcome = q.apply(&loaded, &mut store.policy()).await;
            assert!(
                matches!(outcome, QueueOutcome::Applied(_)),
                "{name}: {outcome:?}"
            );
            assert_eq!(
                store
                    .connection()
                    .hget::<_, _, String>(state_key("actions"), "raw")
                    .unwrap(),
                expected
            );
            let mut inspector = OperationInspector::connect(&store.config).await.unwrap();
            assert!(
                matches!(
                    inspector.inspect_operation(loaded.stored()).await.unwrap(),
                    OperationInspection::Proven(_)
                ),
                "{name} historical"
            );
        });
    }
}
#[test]
fn unsupported_error_representations_refuse_before_effects_without_normalization() {
    let invalid: Vec<Vec<u8>> = vec![
        b"[]".to_vec(),
        b"{\"cause\": [}".to_vec(),
        b"{\"name\":7}".to_vec(),
        b"{\"cause\":null,\"cause\":null}".to_vec(),
        b"{\"unknown\":1}".to_vec(),
        b"{\"name\":\"\\ud800\"}".to_vec(),
        b"{\"name\":\"\xff\"}".to_vec(),
        b"{\"data\":\"totalUsage\"}".to_vec(),
        vec![b' '; 1024 * 1024 + 1],
    ];
    let store = Store::new();
    rt().block_on(async {
        seed(&store).await;
        let mut q = QueueClient::connect(&store.config).await.unwrap();
        let (_, owner) = started(&store, &mut q).await;
        for raw in invalid {
            let before = dumps(&mut store.connection());
            assert!(matches!(
                q.prepare_error_continue(&owner, error_facts("raw", Some(&raw)))
                    .await,
                Err(PrepareError::Invalid)
            ));
            assert_eq!(before, dumps(&mut store.connection()));
        }
        let mut facts = error_facts("raw", None);
        facts.negotiated_request_version = -2;
        assert!(q.prepare_error_continue(&owner, facts).await.is_err());
        facts = error_facts("raw", None);
        facts.metadata_delta = 9007199254740992;
        assert!(q.prepare_error_continue(&owner, facts).await.is_err());
    });
}

#[test]
fn error_discovery_unicode_and_maximum_opcode_id_use_actual_go_queue_bytes() {
    for id in ["<>&/\u{2028}".to_owned(), "a".repeat(1024)] {
        let store = Store::new();
        rt().block_on(async {
            seed(&store).await;
            let mut q = QueueClient::connect(&store.config).await.unwrap();
            let (_, owner) = started(&store, &mut q).await;
            let request = q
                .prepare_error_continue(&owner, error_facts(&id, None))
                .await
                .unwrap();
            assert_eq!(
                request
                    .stored()
                    .envelope()
                    .semantic
                    .prepared_successor
                    .as_deref(),
                Some(go_successor(&request).as_str())
            );
            let outcome = q.apply(&request, &mut store.policy()).await;
            assert!(matches!(outcome, QueueOutcome::Applied(_)), "{outcome:?}");
            let (_, _, next) = claim(&store, &mut q).await;
            assert!(q.authorize_http(&next, &mut store.policy()).await.unwrap());
            let before = dumps(&mut store.connection());
            let bad = "a".repeat(1025);
            assert!(matches!(
                q.prepare_error_continue(&next, error_facts(&bad, None))
                    .await,
                Err(PrepareError::Invalid)
            ));
            assert!(matches!(
                q.prepare_error_continue(&next, error_facts("", None)).await,
                Err(PrepareError::Invalid)
            ));
            assert_eq!(before, dumps(&mut store.connection()));
        });
    }
}

// All positive receipts/owners come from actual writers. Only the version of a
// retained real receipt is corrupted, so exact inspection and shared consumers
// must agree without granting a fresh claim or authorization.
#[test]
fn shared_continuation_subtypes_refuse_cross_mode_receipts_at_all_readers() {
    use native_step_state::schedule_inspect::{Inspection, ScheduleInspector};
    let mut failures = Vec::new();
    for corruption in [
        "version",
        "error-different",
        "save-not-applied",
        "effects",
        "zero-start",
    ] {
        for error in [false, true] {
            if corruption == "error-different" && !error {
                continue;
            }
            for preserved in [false, true] {
                for owned in [false, true] {
                    let store = Store::with_config("hash-max-listpack-value 262144\n");
                    rt().block_on(async {
                    let schedule = seed(&store).await;
                    let mut q = QueueClient::connect(&store.config).await.unwrap();
                    let (mark, owner) = started(&store, &mut q).await;
                    let mut c = store.connection();
                    if preserved {
                        let preview = prepare_variant(&mut q, error, &owner, facts("matrix", b"null")).await.unwrap();
                        let v = go_vector_kind(error, "matrix");
                        let id = v["id"].as_str().unwrap();
                        let _: usize = c.hset(key("items"), id, go_successor(&preview)).unwrap();
                        for k in [key("ready"), key("run_index"), format!("{{queue}}:queue:status:{FN}:in-progress")] {
                            let _: usize = c.zadd(k, id, 1700000000000_i64).unwrap();
                        }
                    }
                    let request = prepare_variant(&mut q, error, &owner, facts("matrix", b"null")).await.unwrap();
                    let outcome = q.apply(&request, &mut store.policy()).await;
                    let QueueOutcome::Applied(result) = &outcome else { panic!("genuine handoff {outcome:?}") };
                    assert_eq!(result.continuation.as_ref().unwrap().successor, if preserved { "preserved" } else { "new" });
                    assert_eq!(result.continuation.as_ref().unwrap().v, if error { 2 } else { 1 });
                    assert_eq!(result.lineage.as_ref().unwrap().current.as_ref().unwrap().kind, if error { "edge-error" } else { "edge" });
                    let current = if owned {
                        let (claim, _, next) = claim(&store, &mut q).await;
                        let renew = q.prepare_renew(&next).await.unwrap();
                        let outcome = q.apply(&renew, &mut store.policy()).await;
                        let renewed = renew.owner(&outcome).expect("genuine renewed successor");
                        assert!(q.authorize_http(&renewed, &mut store.policy()).await.unwrap());
                        Some((claim, renew, renewed))
                    } else { None };
                    let mut a = ScheduleInspector::connect(&store.config).await.unwrap();
                    let mut b = OperationInspector::connect(&store.config).await.unwrap();
                    for old in [&mark, &request] {
                        assert!(matches!(b.inspect_operation(old.stored()).await.unwrap(), OperationInspection::Proven(_)), "genuine history mutation={corruption} error={error} preserved={preserved} owned={owned}");
                    }
                    assert!(matches!(a.inspect_prepared(&schedule, None).await.unwrap(), Inspection::Proven(_)));
                    let envelope = ClaimEnvelope::new(uuid::Uuid::new_v4().to_string(), q.server_time_ms().await.unwrap() + 30000).unwrap();
                    let mut writer = ScheduleClient::connect(&store.config).await.unwrap();
                    assert!(matches!(writer.apply(&schedule, &envelope, &mut store.policy()).await, ScheduleOutcome::Already { .. }));
                    let field = format!("op:{}", request.id());
                    let raw: String = c.hget(key("native"), &field).unwrap();
                    let mut corrupt: Value = serde_json::from_str(&raw).unwrap();
                    match corruption {
                        "zero-start" => corrupt["result"]["started_at_ms"] = json!(0),
                        "version" => corrupt["result"]["continuation"]["v"] = json!(if error { 1 } else { 2 }),
                        "error-different" => corrupt["result"]["continuation"]["save"] = json!("different"),
                        "save-not-applied" => corrupt["result"]["continuation"]["save"] = json!("not_applied"),
                        _ => corrupt["result"]["continuation"]["go_effects"] = json!(false),
                    }
                    let _: usize = c.hset(key("native"), &field, corrupt.to_string()).unwrap();
                    let before = dumps(&mut c);
                    let schedule_proven = matches!(a.inspect_prepared(&schedule, None).await.unwrap(), Inspection::Proven(_));
                    assert!(matches!(b.inspect_operation(request.stored()).await.unwrap(), OperationInspection::Uncertain));
                    assert_eq!(before, dumps(&mut c), "readers must not mutate");
                    let mut renewed_prepared = false;
                    let mut claimed = false;
                    let authorized;
                    let replay_accepted;
                    if let Some((claim, renew, next)) = &current {
                        // A historical corrupt origin must close authorization even
                        // when the latest receipt itself is a genuine Claim/Renew.
                        let prepared = q.prepare_renew(next).await;
                        renewed_prepared = prepared.is_ok();
                        if let Err(e) = &prepared { assert!(matches!(e, PrepareError::Rejected(PreparationRejection::InvariantHalt)), "{e:?}"); }
                        let auth = q.authorize_http(next, &mut store.policy()).await;
                        authorized = matches!(auth, Ok(true));
                        let claim_proven = matches!(b.inspect_operation(claim.stored()).await.unwrap(), OperationInspection::Proven(_));
                        let renew_proven = matches!(b.inspect_operation(renew.stored()).await.unwrap(), OperationInspection::Proven(_));
                        if claim_proven || renew_proven { failures.push(format!("historical ownership mutation={corruption} error={error} preserved={preserved}: claim={claim_proven} renew={renew_proven}")); }
                        if let Ok(fresh) = prepared {
                            let outcome = q.apply(&fresh, &mut store.policy()).await;
                            let applied = matches!(outcome, QueueOutcome::Applied(_));
                            let fresh_authorized = if let Some(owner) = fresh.owner(&outcome) { q.authorize_http(&owner, &mut store.policy()).await.unwrap() } else { false };
                            if applied || fresh_authorized { failures.push(format!("fresh renewal mutation={corruption} error={error} preserved={preserved}: applied={applied} authorize={fresh_authorized}")); }
                        }
                        // Authorization may persist a policy halt. Replay is owned
                        // by the unowned row below, before any such policy denial.
                        replay_accepted = false;
                    } else {
                        let replay = writer.apply(&schedule, &envelope, &mut store.policy()).await;
                        replay_accepted = matches!(replay, ScheduleOutcome::Already { .. } | ScheduleOutcome::Applied);
                        if !replay_accepted { assert_eq!(replay, ScheduleOutcome::InvariantHalt); }
                        let candidates = q.scan(ScanMode::Ready).await.unwrap();
                        assert_eq!(candidates.len(), 1);
                        match q.prepare_claim(&validated(&store), candidates.into_iter().next().unwrap()).await {
                            Ok(next) => {
                                let outcome = q.apply(&next, &mut store.policy()).await;
                                claimed = matches!(outcome, QueueOutcome::Applied(_));
                                authorized = if let Some(owner) = next.owner(&outcome) { q.authorize_http(&owner, &mut store.policy()).await.unwrap() } else { false };
                            }
                            Err(e) => {
                                assert!(matches!(e, PrepareError::Rejected(PreparationRejection::InvariantHalt)), "{e:?}");
                                authorized = false;
                            }
                        }
                    }
                    println!("shared subtype mutation={corruption} error={error} preserved={preserved} owned={owned}: schedule={schedule_proven} replay={replay_accepted} claim={claimed} renew_prepared={renewed_prepared} authorize={authorized}");
                    if schedule_proven || replay_accepted || claimed || renewed_prepared || authorized || before != dumps(&mut c) {
                        failures.push(format!("mutation={corruption} error={error} preserved={preserved} owned={owned}: schedule={schedule_proven} replay={replay_accepted} claim={claimed} renew={renewed_prepared} authorize={authorized}"));
                    }
                });
                }
            }
        }
        assert!(
            failures.is_empty(),
            "shared continuation result compatibility violated: {failures:#?}"
        );
    }
}

#[test]
fn shared_subtype_pairing_preserves_blocked_predecessors_and_no_current_receipts() {
    use native_step_state::schedule_inspect::{Inspection, ScheduleInspector};
    let mut failures = Vec::new();
    for error in [false, true] {
        for no_current in [false, true] {
            for unstarted in [false, true] {
                for save in ["new", "same", "different", "not_applied"] {
                    if unstarted && (no_current || save != "new") {
                        continue;
                    }
                    if no_current && (save == "not_applied" || (error && save == "different")) {
                        continue;
                    }
                    let store = Store::with_config("hash-max-listpack-value 262144\n");
                    rt().block_on(async {
                    let schedule = seed(&store).await;
                    let mut q = QueueClient::connect(&store.config).await.unwrap();
                    let (mark, mut owner) = if unstarted {
                        let (claimed, _, owner) = claim(&store, &mut q).await;
                        (claimed, owner)
                    } else { started(&store, &mut q).await };
                    let mut previous = None;
                    if !no_current && !unstarted {
                        let first = prepare_variant(&mut q, !error, &owner, facts("first", b"null")).await.unwrap();
                        assert!(matches!(q.apply(&first, &mut store.policy()).await, QueueOutcome::Applied(_)));
                        owner = claim(&store, &mut q).await.2;
                        previous = Some(first);
                    }
                    let mut conn = store.connection();
                    if matches!(save, "same" | "different") {
                        let output = if save == "different" { r#"{"data":"earlier"}"# }
                            else if error { r#"{"error":null}"# } else { r#"{"data":null}"# };
                        assert_eq!(go_save(&mut conn, "matrix", output, 0), [0]);
                    }
                    if no_current {
                        let vector = go_vector_kind(error, "matrix");
                        let _: () = conn.set_ex(vector["seen"].as_str().unwrap(), "already seen", 60).unwrap();
                    } else if !unstarted {
                        let _: usize = conn.sadd(state_key("pending"), "unrelated").unwrap();
                        if save == "not_applied" {
                            let _: usize = conn.del(state_key("actions")).unwrap();
                            let _: () = conn.set(state_key("actions"), "unsupported type").unwrap();
                        }
                    }
                    let request = prepare_variant(&mut q, error, &owner, facts("matrix", b"null")).await.expect("blocked/predecessor profile must prepare");
                    let go_before = go_snapshot(&store);
                    let outcome = q.apply(&request, &mut store.policy()).await;
                    let QueueOutcome::Applied(result) = &outcome else { panic!("blocked/predecessor profile {outcome:?}") };
                    if unstarted {
                        assert_eq!(result.started_at_ms, 0);
                        assert_eq!(go_before, go_snapshot(&store), "unstarted must have no Go effects");
                    } else { assert!(result.started_at_ms > 0); }
                    let detail = result.continuation.as_ref().unwrap();
                    if unstarted { assert_eq!(detail.blocked_reason.as_deref(), Some("unstarted_continuation")); }
                    assert_eq!(detail.v, if error { 2 } else { 1 });
                    assert_eq!(detail.save, save);
                    assert_eq!(detail.successor, if no_current { "none" } else { "not_applied" });
                    assert_eq!(detail.go_effects, no_current);
                    assert_eq!(detail.has_pending, if save == "not_applied" { None } else { Some(!no_current && !unstarted && save != "different") });
                    if no_current { assert!(result.lineage.as_ref().unwrap().current.is_none()); }
                    else { assert_eq!(result.lineage.as_ref().unwrap().current.as_ref().unwrap().kind, if unstarted { "start" } else if error { "edge" } else { "edge-error" }); }
                    let before = dumps(&mut conn);
                    let mut a = ScheduleInspector::connect(&store.config).await.unwrap();
                    assert!(matches!(a.inspect_prepared(&schedule, None).await.unwrap(), Inspection::Proven(_)));
                    let mut b = OperationInspector::connect(&store.config).await.unwrap();
                    for old in [&mark, &request].into_iter().chain(previous.as_ref()) {
                        assert!(matches!(b.inspect_operation(old.stored()).await.unwrap(), OperationInspection::Proven(_)), "genuine blocked history error={error} no_current={no_current} unstarted={unstarted} save={save}");
                    }
                    assert_eq!(before, dumps(&mut conn));
                    // A mode-valid ordinary different discovery is intentionally
                    // retained above. Corrupt only combinations the writer cannot emit.
                    let field = format!("op:{}", request.id());
                    let raw: String = conn.hget(key("native"), &field).unwrap();
                    let original: Value = serde_json::from_str(&raw).unwrap();
                    let mut mutations = vec!["effects"];
                    if no_current { mutations.push("zero-start"); }
                    if no_current && error { mutations.push("error-different"); }
                    if !no_current && matches!(save, "not_applied" | "different") { mutations.push("pending"); }
                    for mutation in mutations {
                        let mut bad = original.clone();
                        match mutation {
                            "zero-start" => bad["result"]["started_at_ms"] = json!(0),
                            "error-different" => bad["result"]["continuation"]["save"] = json!("different"),
                            "pending" => bad["result"]["continuation"]["has_pending"] = json!(true),
                            _ => bad["result"]["continuation"]["go_effects"] = json!(!no_current),
                        }
                        let _: usize = conn.hset(key("native"), &field, bad.to_string()).unwrap();
                        let snapshot = dumps(&mut conn);
                        if matches!(a.inspect_prepared(&schedule, None).await.unwrap(), Inspection::Proven(_)) {
                            failures.push(format!("invalid result mode: error={error} no_current={no_current} unstarted={unstarted} save={save} mutation={mutation}"));
                        }
                        assert!(matches!(b.inspect_operation(request.stored()).await.unwrap(), OperationInspection::Uncertain));
                        assert_eq!(snapshot, dumps(&mut conn));
                    }
                    let _: usize = conn.hset(key("native"), &field, raw).unwrap();
                    assert!(matches!(a.inspect_prepared(&schedule, None).await.unwrap(), Inspection::Proven(_)));
                });
                }
            }
        }
    }
    assert!(
        failures.is_empty(),
        "closed continuation result modes violated: {failures:#?}"
    );
}
