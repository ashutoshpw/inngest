//! Primary storage effects, not SQL T2/T4: binding is explicitly caller DATA.
use super::super::continuation::{clone_go_state, go_lua, go_save, go_snapshot};
use super::*;
use native_step_state::continuation::OrdinaryStepRun;
use native_step_state::finalizing::*;
fn binding(t1: &PreparedQueueOperation, p: &TerminalPayloadView) -> TerminalReceiptBinding {
    let s = &t1.stored().envelope().source;
    TerminalReceiptBinding::from_data(TerminalReceiptBindingV1 {
        v: 1,
        parent_run_id: source().identity.run_id,
        parent_outbox_id: 1,
        source_sha256: s.source_sha256.clone(),
        schedule_sha256: s.schedule_sha256.clone(),
        terminal_sha256: p.digest().into(),
        finished_at_ms: p.finished_at_ms(),
        receipt_rowid: 17,
        evidence_sha256: format!(
            "{:x}",
            Sha256::digest(b"binding DATA only; no SQL storage attestation")
        ),
    })
    .unwrap()
}

#[tokio::test]
async fn t3_v2_finalizing_recovery_replays_exact_bytes_and_cleans_once() {
    let store = Store::new();
    let config = store.config.clone();
    let mut q = QueueClient::connect(&config).await.unwrap();
    let (witness, start, owner) = setup(&store, &mut q).await;
    let v1 = payload(&start, &witness, TerminalOutputV1::Text("done".into()));
    let terminal = q.prepare_terminal(&owner, &v1).await.unwrap();
    let terminal_outcome = q.apply(&terminal, &mut store.policy()).await;
    assert!(matches!(terminal_outcome, QueueOutcome::Applied(_)));
    let initial_owner = terminal.finalizing_owner(&terminal_outcome).unwrap();

    let (v2_bytes, v2_digest) = compact_v2_bytes(&v1);
    let v2_binding = TerminalBinding::from_data(
        v1.payload().source.clone(),
        v1.payload().metadata_identifier.clone(),
    )
    .unwrap();
    let v2_view = TerminalPayloadView::from_bytes(&v2_bytes, &v2_digest, &v2_binding).unwrap();
    assert_eq!(v2_view.version(), 2);
    assert_eq!(
        v2_view.generated_count(),
        v1.payload().generated_events.len()
    );
    let v2_text = String::from_utf8(v2_bytes.clone()).unwrap();
    let fin_at = v1.payload().finished_at_ms.to_string();
    let set_terminal = |connection: &mut redis::Connection, raw: &str, digest: &str| {
        let _: usize = connection.hset(key("native"), "term", raw).unwrap();
        let _: usize = connection.hset(key("native"), "term_sha", digest).unwrap();
        let _: usize = connection.hset(key("native"), "fin_at", &fin_at).unwrap();
    };
    let set_receipt_terminal = |connection: &mut redis::Connection, digest: &str, sha1: &str| {
        let receipt_key = format!("op:{}", terminal.id());
        let receipt: String = connection.hget(key("native"), &receipt_key).unwrap();
        let mut receipt: serde_json::Value = serde_json::from_str(&receipt).unwrap();
        receipt["result"]["terminal"]["sha256"] = serde_json::json!(digest);
        receipt["result"]["terminal"]["sha1"] = serde_json::json!(sha1);
        let _: usize = connection
            .hset(
                key("native"),
                receipt_key,
                serde_json::to_string(&receipt).unwrap(),
            )
            .unwrap();
    };
    let install_terminal = |connection: &mut redis::Connection, raw: &str, digest: &str| {
        set_terminal(connection, raw, digest);
        let sha1 = sha1_smol::Sha1::from(raw.as_bytes()).digest().to_string();
        set_receipt_terminal(connection, digest, &sha1);
    };
    {
        let mut admin = store.connection();
        // Model the durable bytes and matching historical receipt a V2 writer
        // would have produced atomically. Live terminal writers remain V1-only.
        install_terminal(&mut admin, &v2_text, &v2_digest);
    }

    let wait = (initial_owner.state().exp - q.server_time_ms().await.unwrap() + 10).max(0) as u64;
    tokio::time::sleep(Duration::from_millis(wait)).await;

    // The digest and both version layers are checked before a finalizing
    // candidate crosses the read boundary.
    {
        let mut admin = store.connection();
        let wrong_digest = "0".repeat(64);
        assert!(TerminalPayloadView::from_bytes(&v2_bytes, &wrong_digest, &v2_binding).is_err());
        set_terminal(&mut admin, &v2_text, &wrong_digest);
        assert!(matches!(
            q.scan_finalizing(ScanMode::Expired).await,
            Err(ScheduleError::InvalidWitness)
        ));

        let mut wrong_outer = v2_bytes.clone();
        assert!(wrong_outer.starts_with(b"{\"v\":2,"));
        wrong_outer[5] = b'3';
        let wrong_outer = String::from_utf8(wrong_outer).unwrap();
        let digest = terminal_digest(wrong_outer.as_bytes());
        assert!(
            TerminalPayloadView::from_bytes(wrong_outer.as_bytes(), &digest, &v2_binding).is_err()
        );
        install_terminal(&mut admin, &wrong_outer, &digest);
        assert!(matches!(
            q.scan_finalizing(ScanMode::Expired).await,
            Err(ScheduleError::InvalidWitness)
        ));

        let mut wrong_compact = v2_bytes.clone();
        let marker = b"\"compact_projection\":{\"v\":2";
        let marker_at = wrong_compact
            .windows(marker.len())
            .position(|window| window == marker)
            .unwrap();
        wrong_compact[marker_at + marker.len() - 1] = b'3';
        let wrong_compact = String::from_utf8(wrong_compact).unwrap();
        let digest = terminal_digest(wrong_compact.as_bytes());
        assert!(
            TerminalPayloadView::from_bytes(wrong_compact.as_bytes(), &digest, &v2_binding)
                .is_err()
        );
        install_terminal(&mut admin, &wrong_compact, &digest);
        assert!(matches!(
            q.scan_finalizing(ScanMode::Expired).await,
            Err(ScheduleError::InvalidWitness)
        ));

        install_terminal(&mut admin, &v2_text, &v2_digest);
    }

    let candidate = q
        .scan_finalizing(ScanMode::Expired)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(candidate.terminal().version(), 2);
    assert_eq!(candidate.terminal().as_bytes(), v2_bytes);
    assert_eq!(candidate.terminal().digest(), v2_digest);
    let scavenge = q
        .prepare_finalizing_scavenge(&validated(&store), candidate)
        .await
        .unwrap();
    let scavenged = q.apply(&scavenge, &mut store.policy()).await;
    assert!(
        matches!(scavenged, QueueOutcome::Applied(_)),
        "{scavenged:?}"
    );
    let candidate = q.scan_finalizing(ScanMode::Ready).await.unwrap().remove(0);
    assert_eq!(candidate.terminal().as_bytes(), v2_bytes);
    let claim = q
        .prepare_finalizing_claim(&validated(&store), candidate)
        .await
        .unwrap();
    let claimed = q.apply(&claim, &mut store.policy()).await;
    assert!(matches!(claimed, QueueOutcome::Applied(_)), "{claimed:?}");
    let finalizing_owner = claim.finalizing_owner(&claimed).unwrap();
    assert_eq!(finalizing_owner.terminal().as_bytes(), v2_bytes);

    let receipt_binding = binding(&terminal, finalizing_owner.terminal());
    let cleanup = q
        .prepare_cleanup(&finalizing_owner, &receipt_binding)
        .await
        .unwrap();
    let cleanup_outcome = q.apply(&cleanup, &mut store.policy()).await;
    assert!(matches!(cleanup_outcome, QueueOutcome::Applied(_)));
    assert!(matches!(
        q.apply(&cleanup, &mut store.policy()).await,
        QueueOutcome::Already(_)
    ));
    let mut admin = store.connection();
    let stored: String = admin.hget(key("native"), "term").unwrap();
    let stored_digest: String = admin.hget(key("native"), "term_sha").unwrap();
    assert_eq!(stored.as_bytes(), v2_bytes);
    assert_eq!(stored_digest, v2_digest);
}
async fn pin(
    store: &Store,
    q: &mut QueueClient,
    edge: bool,
) -> (
    PreparedScheduleV1,
    PreparedQueueOperation,
    OwnerLease,
    FinalizingOwner,
) {
    pin_with_opcode(store, q, edge, "saved").await
}
async fn pin_with_opcode(
    store: &Store,
    q: &mut QueueClient,
    edge: bool,
    opcode: &str,
) -> (
    PreparedScheduleV1,
    PreparedQueueOperation,
    OwnerLease,
    FinalizingOwner,
) {
    let (w, start, mut owner) = setup(store, q).await;
    if edge {
        let raw = serde_json::to_vec(&"x".repeat(65525)).unwrap();
        let c = q
            .prepare_continue(
                &owner,
                OrdinaryStepRun {
                    id: opcode,
                    raw_data: Some(&raw),
                    negotiated_request_version: 2,
                    metadata_delta: 0,
                },
            )
            .await
            .unwrap();
        assert!(matches!(
            q.apply(&c, &mut store.policy()).await,
            QueueOutcome::Applied(_)
        ));
        owner = claim(store, q).await.2;
    }
    let p = payload(&start, &w, TerminalOutputV1::Text("done/<>&".into()));
    let t1 = q.prepare_terminal(&owner, &p).await.unwrap();
    let out = q.apply(&t1, &mut store.policy()).await;
    let f = t1
        .finalizing_owner(&out)
        .unwrap_or_else(|| panic!("{out:?}"));
    assert!(t1.owner(&out).is_none());
    (w, t1, owner, f)
}
pub(super) fn state_keys() -> Vec<String> {
    let run = source().identity.run_id;
    let tag = format!("{{estate:{run}}}");
    vec![
        format!("{tag}:bulk-events:{FN}:{run}"),
        key("metadata"),
        format!("{tag}:actions:{FN}:{run}"),
        format!("{tag}:inputs:{FN}:{run}"),
        format!("{tag}:stack:{run}"),
        format!("{tag}:pending:{FN}:{run}"),
        format!("{tag}:defers-meta:{FN}:{run}"),
        format!("{tag}:defers-input:{FN}:{run}"),
        format!("{tag}:defers-control-meta:{FN}:{run}"),
    ]
}
fn go_cleanup(store: &Store, id: &str, kind: &str) {
    let mut c = store.connection();
    // Literal nine-key Delete contract from redis_state.go:1195. Fresh profile
    // has no Go idempotency key or pauses. Then execute actual unmodified Go Lua.
    let _: usize = redis::cmd("DEL").arg(state_keys()).query(&mut c).unwrap();
    let backlog = format!("fn:{FN}{}", if kind == "start" { ":start" } else { "" });
    let keys = vec![
        key("items"),
        key("partitions"),
        key("scavenger"),
        key("ready"),
        key("global"),
        key("accounts"),
        key("account_partitions"),
        "{queue}:shadows".into(),
        "{queue}:backlogs".into(),
        format!("{{queue}}:backlog:sorted:{backlog}"),
        format!("{{queue}}:shadow:sorted:{FN}"),
        "{queue}:shadow:sorted".into(),
        "{queue}:accounts:shadows:sorted".into(),
        format!("{{queue}}:accounts:{ACCOUNT}:shadows:sorted"),
        format!("{{queue}}:normalize:partition:{FN}:sorted"),
        format!("{{queue}}:queue:seen:{id}"),
        format!("{{queue}}:singleton-run:{}", source().identity.run_id),
        key("partition_scavenger"),
        format!("{{queue}}:queue:item:peek:{id}"),
        key("run_index"),
        format!(
            "{{queue}}:queue:status:{FN}:{}",
            if kind == "start" {
                "start"
            } else {
                "in-progress"
            }
        ),
    ];
    let n: i64 = redis::cmd("EVAL")
        .arg(go_lua("queue/dequeue.lua"))
        .arg(keys.len())
        .arg(&keys)
        .arg(id)
        .arg(FN)
        .arg(backlog)
        .arg(ACCOUNT)
        .arg(source().identity.run_id)
        .arg(3600)
        .query(&mut c)
        .unwrap();
    assert_eq!(n, 0);
}
#[test]
fn t3_go_delete_and_dequeue_matrix_preserves_pointers_other_jobs_and_seen_ttl() {
    for edge in [false, true] {
        for topology in ["single", "ready_pointer", "other_scavenger"] {
            let store = Store::new();
            let oracle = Store::new();
            rt().block_on(async {
                let mut q = QueueClient::connect(&store.config).await.unwrap();
                let (_, t1, _, owner) = pin(&store, &mut q, edge).await;
                let mut c = store.connection();
                let now = q.server_time_ms().await.unwrap();
                let state = state_keys();
                // Actual Go SaveResponse owns accounting/raw saved bytes and stack.
                for n in 0..if topology == "single" { 16 } else { 1 } {
                    let out = format!("{{\"data\":\"{}\"}}", "x".repeat(65525));
                    assert_eq!(out.len(), 65536);
                    go_save(&mut c, &format!("go-{n}"), &out, 0);
                }
                let _: usize = c
                    .hset(
                        &state[3],
                        "retained-input",
                        r#" {"a":9007199254740993,"a":1e3} "#,
                    )
                    .unwrap();
                let _: () = c
                    .set_ex(
                        format!("{{queue}}:queue:item:peek:{}", owner.item_id()),
                        "peek",
                        60,
                    )
                    .unwrap();
                if topology == "ready_pointer" {
                    let _: usize = c.zadd(key("ready"), "foreign-ready", now - 5000).unwrap();
                    for k in [key("global"), key("account_partitions")] {
                        let _: usize = c.zadd(k, FN, now as f64 / 1000.0 + 100.0).unwrap();
                    }
                    let _: usize = c
                        .zadd(
                            key("account_partitions"),
                            "another-function",
                            now as f64 / 1000.0 - 100.0,
                        )
                        .unwrap();
                    let raw: String = c.hget(key("partitions"), FN).unwrap();
                    let mut p: Value = serde_json::from_str(&raw).unwrap();
                    p["forceAtMS"] = json!(now + 100000);
                    let _: usize = c.hset(key("partitions"), FN, p.to_string()).unwrap();
                }
                if topology == "other_scavenger" {
                    let _: usize = c
                        .zadd(
                            key("partition_scavenger"),
                            "foreign-leased",
                            owner.state().exp + 5000,
                        )
                        .unwrap();
                }
                let b = binding(&t1, owner.terminal());
                let op = q
                    .prepare_cleanup(&owner, &b)
                    .await
                    .unwrap_or_else(|e| panic!("{edge}/{topology}: {e:?}"));
                assert_eq!(op.stored().envelope().semantic.explicit_keys.len(), 37);
                assert!(op.as_bytes().len() <= MAX_OPERATION_BYTES);
                // More than 1MiB of saved outputs is accepted when the actual outer fits.
                if topology == "single" {
                    assert!(op.stored().envelope().prestate.len() > 1024 * 1024);
                }
                let loaded =
                    PreparedQueueOperation::from_bytes(op.as_bytes(), op.digest()).unwrap();
                clone_go_state(&store, &oracle);
                go_cleanup(
                    &oracle,
                    owner.item_id(),
                    if edge { "edge" } else { "start" },
                );
                let hashes: Vec<String> = redis::cmd("HMGET")
                    .arg(key("native"))
                    .arg(&[
                        "events_sha1",
                        "item_sha1",
                        "metadata_sha1",
                        "term",
                        "term_sha",
                        "fin_at",
                    ])
                    .query(&mut c)
                    .unwrap();
                let outcome = q.apply(&loaded, &mut store.policy()).await;
                assert!(
                    matches!(outcome, QueueOutcome::Applied(_)),
                    "{edge}/{topology}: {outcome:?}"
                );
                assert!(loaded.owner(&outcome).is_none());
                assert!(loaded.finalizing_owner(&outcome).is_none());
                assert_eq!(
                    go_snapshot(&store),
                    go_snapshot(&oracle),
                    "Go cleanup mismatch {edge}/{topology}"
                );
                let after: Vec<String> = redis::cmd("HMGET")
                    .arg(key("native"))
                    .arg(&[
                        "events_sha1",
                        "item_sha1",
                        "metadata_sha1",
                        "term",
                        "term_sha",
                        "fin_at",
                    ])
                    .query(&mut c)
                    .unwrap();
                assert_eq!(hashes, after);
                let ttl: i64 = c
                    .pttl(format!("{{queue}}:queue:seen:{}", owner.item_id()))
                    .unwrap();
                assert!((3598000..=3600000).contains(&ttl), "{ttl}");
                assert_eq!(
                    redis::cmd("PEXPIRETIME")
                        .arg(key("native"))
                        .query::<i64>(&mut c)
                        .unwrap(),
                    -1
                );
            });
        }
    }
}
#[test]
fn t3_readonly_factory_history_after_cleanup_and_original_a_proof() {
    let store = Store::new();
    rt().block_on(async {
        let mut q = QueueClient::connect(&store.config).await.unwrap();
        let (w, t1, ordinary, owner) =
            pin_with_opcode(&store, &mut q, true, &"o".repeat(1024)).await;
        let b = binding(&t1, owner.terminal());
        let config = observer(&store);
        let mut ro = QueueClient::connect(&config).await.unwrap();
        let before = readback(&mut store.connection());
        let op = ro.prepare_cleanup(&owner, &b).await.unwrap();
        assert_read_only(&before, &readback(&mut store.connection()));
        let mut inspect = OperationInspector::connect(&config).await.unwrap();
        assert!(matches!(
            inspect
                .inspect_terminal_operation(op.stored(), &mut store.policy())
                .await
                .unwrap(),
            OperationInspection::Wait { .. }
        ));
        assert_read_only(&before, &readback(&mut store.connection()));
        let out = q.apply(&op, &mut store.policy()).await;
        assert!(matches!(out, QueueOutcome::Applied(_)), "{out:?}");
        let before = readback(&mut store.connection());
        for request in [&t1, &op] {
            assert!(matches!(
                inspect
                    .inspect_terminal_operation(request.stored(), &mut store.policy())
                    .await
                    .unwrap(),
                OperationInspection::Proven(_)
            ));
            assert!(matches!(
                q.apply(request, &mut store.policy()).await,
                QueueOutcome::Already(_)
            ));
        }
        let mut a = ScheduleClient::connect(&store.config).await.unwrap();
        let envelope = ClaimEnvelope::new(
            uuid::Uuid::new_v4().to_string(),
            a.server_time_ms().await.unwrap() + 30000,
        )
        .unwrap();
        assert_eq!(
            a.apply(&w, &envelope, &mut store.policy()).await,
            ScheduleOutcome::Already {
                phase: "finished".into()
            }
        );
        let mut ai = native_step_state::schedule_inspect::ScheduleInspector::connect(&config)
            .await
            .unwrap();
        assert!(matches!(
            ai.inspect_prepared(&w, None).await.unwrap(),
            native_step_state::schedule_inspect::Inspection::Proven(_)
        ));
        assert!(
            !q.authorize_http(&ordinary, &mut store.policy())
                .await
                .unwrap()
        );
        assert!(q.scan(ScanMode::Ready).await.unwrap().is_empty());
        assert!(q.scan_finalizing(ScanMode::Ready).await.unwrap().is_empty());
        assert_read_only(&before, &readback(&mut store.connection()));
    });
}
#[test]
fn t3_binding_data_and_canonical_reload_refuse_mismatched_locators_without_writes() {
    let store = Store::new();
    rt().block_on(async {
        let mut q = QueueClient::connect(&store.config).await.unwrap();
        let (_, t1, _, owner) = pin(&store, &mut q, false).await;
        let b = binding(&t1, owner.terminal());
        assert_eq!(
            TerminalReceiptBinding::from_bytes(b.as_bytes(), b.digest())
                .unwrap()
                .as_bytes(),
            b.as_bytes()
        );
        let before = readback(&mut store.connection());
        for field in [
            "parent_run_id",
            "parent_outbox_id",
            "source_sha256",
            "schedule_sha256",
            "terminal_sha256",
            "finished_at_ms",
        ] {
            let mut v = serde_json::to_value(b.data()).unwrap();
            v[field] = match field {
                "parent_run_id" => json!("01HF7YAT000000000000000099"),
                "parent_outbox_id" => json!(2),
                "finished_at_ms" => json!(1700000002000_i64),
                _ => json!("0".repeat(64)),
            };
            let data: TerminalReceiptBindingV1 = serde_json::from_value(v).unwrap();
            let other = TerminalReceiptBinding::from_data(data).unwrap();
            assert!(q.prepare_cleanup(&owner, &other).await.is_err(), "{field}");
        }
        for field in ["v", "receipt_rowid", "evidence_sha256"] {
            let mut v = serde_json::to_value(b.data()).unwrap();
            v[field] = if field == "evidence_sha256" {
                json!("bad")
            } else {
                json!(0)
            };
            assert!(TerminalReceiptBinding::from_data(serde_json::from_value(v).unwrap()).is_err());
        }
        let mut raw = b.as_bytes().to_vec();
        raw.push(b' ');
        assert!(
            TerminalReceiptBinding::from_bytes(&raw, &format!("{:x}", Sha256::digest(&raw)))
                .is_err()
        );
        let op = q.prepare_cleanup(&owner, &b).await.unwrap();
        let relay = Relay::new(store.config.address, Fault::MalformedCleanupBinding);
        let mut altered = relay.client(&store).await;
        assert_eq!(
            altered.apply(&op, &mut store.policy()).await,
            QueueOutcome::Preflight,
            "native canonical binding guard"
        );
        assert!(String::from_utf8_lossy(&relay.observed()).contains("PREFLIGHT"));
        assert_read_only(&before, &readback(&mut store.connection()));
        for change in ["key", "state", "term", "owner"] {
            let mut e = op.stored().envelope().clone();
            if change == "key" {
                e.semantic.explicit_keys[14].push_str("-other");
            } else if change == "owner" {
                let mut m: Value = serde_json::from_str(&e.semantic.mutation).unwrap();
                m["expected"]["phase"] = json!("scheduled");
                e.semantic.mutation = m.to_string();
            } else {
                let mut p: Value = serde_json::from_str(&e.prestate).unwrap();
                if change == "state" {
                    p[11][1] = json!([]);
                } else {
                    p[11][0][0] = json!("{}");
                }
                e.prestate = p.to_string();
            }
            let altered = StoredOperation::new(e).unwrap();
            assert!(
                PreparedQueueOperation::from_bytes(altered.as_bytes(), altered.sha256()).is_err(),
                "{change}"
            );
        }
        let renewal=q.prepare_finalizing_renew(&owner).await.unwrap();
        let mut malformed=renewal.stored().envelope().clone();malformed.prestate="[]".into();
        let mut mutation:Value=serde_json::from_str(&malformed.semantic.mutation).unwrap();
        mutation["finalizing"]=Value::Null;malformed.semantic.mutation=mutation.to_string();
        let malformed=StoredOperation::new(malformed).unwrap();
        let mut inspector=OperationInspector::connect(&observer(&store)).await.unwrap();
        assert!(inspector.inspect_terminal_operation(&malformed,&mut store.policy()).await.is_err());
        assert!(store.policy().0.exists(),"malformed finalizing journal must persist the shared block before returning decode error");
        assert_eq!(q.apply(&op,&mut store.policy()).await,QueueOutcome::Blocked);
        assert_read_only(&before, &readback(&mut store.connection()));
    });
}
#[test]
fn t3_full_prestate_types_source_and_unsupported_topology_refuse_before_writes() {
    for change in [
        "events",
        "metadata_id",
        "action",
        "action_raw",
        "input",
        "stack",
        "pending",
        "defer_meta",
        "defer_input",
        "defer_control",
        "extra_job",
        "seen_type",
        "state_type",
        "state_expiry",
        "backlog",
        "shadow",
        "normalization",
        "singleton",
        "go_idempotency",
        "legacy_events",
        "pause",
        "alternate_status",
        "head",
    ] {
        let store = Store::new();
        rt().block_on(async {
            let mut q = QueueClient::connect(&store.config).await.unwrap();
            let (_, t1, _, owner) = pin(&store, &mut q, false).await;
            let b = binding(&t1, owner.terminal());
            if change == "action_raw" {
                let _: usize = store
                    .connection()
                    .hset(&state_keys()[2], "raw", r#"{"data":1.0}"#)
                    .unwrap();
            }
            let op = q.prepare_cleanup(&owner, &b).await.unwrap();
            let keys = &op.stored().envelope().semantic.explicit_keys;
            let mut c = store.connection();
            match change {
                "events" => {
                    let _: () = c.set(&keys[13], "[{}]").unwrap();
                }
                "metadata_id" => {
                    let _: usize = c.hset(&keys[12], "id", "{}").unwrap();
                }
                "action_raw" => {
                    let _: usize = c.hset(&keys[14], "raw", r#"{"data":1e0}"#).unwrap();
                }
                "action" | "input" => {
                    let k = if change == "action" { 14 } else { 15 };
                    let _: usize = c
                        .hset(&keys[k], "new", r#" {"raw":9007199254740993} "#)
                        .unwrap();
                }
                "stack" => {
                    let _: usize = c.rpush(&keys[16], "new").unwrap();
                }
                "pending" => {
                    let _: usize = c.sadd(&keys[17], "pending").unwrap();
                }
                "defer_meta" | "defer_input" | "defer_control" => {
                    let i = match change {
                        "defer_meta" => 18,
                        "defer_input" => 19,
                        _ => 20,
                    };
                    let _: usize = c.hset(&keys[i], "defer", "opaque").unwrap();
                }
                "extra_job" => {
                    let _: usize = c
                        .zadd(key("run_index"), "other", 1700000000000_i64)
                        .unwrap();
                }
                "seen_type" => {
                    let _: usize = c.hset(&keys[21], "wrong", "type").unwrap();
                }
                "state_type" => {
                    let _: () = c.set(&keys[14], "wrong").unwrap();
                }
                "state_expiry" => {
                    let _: usize = c.hset(&keys[14], "x", "raw").unwrap();
                    let _: bool = c.pexpire(&keys[14], 30000).unwrap();
                }
                "backlog" | "shadow" | "normalization" => {
                    let i = match change {
                        "backlog" => 25,
                        "shadow" => 26,
                        _ => 30,
                    };
                    let _: usize = c.zadd(&keys[i], owner.item_id(), 1).unwrap();
                }
                "singleton" | "go_idempotency" => {
                    let i = if change == "singleton" { 31 } else { 33 };
                    let _: () = c.set(&keys[i], "foreign").unwrap();
                }
                "legacy_events" => {
                    let _: usize = c.rpush(&keys[34], "{}").unwrap();
                }
                "pause" => {
                    let _: usize = c.sadd(&keys[36], "pause").unwrap();
                }
                "alternate_status" => {
                    let _: usize = c.zadd(&keys[22], owner.item_id(), 1).unwrap();
                }
                "head" => {
                    let _: usize = c.zadd(key("ready"), "foreign", 1).unwrap();
                }
                _ => unreachable!(),
            }
            let before = readback(&mut c);
            let outcome = q.apply(&op, &mut store.policy()).await;
            assert!(
                !matches!(outcome, QueueOutcome::Applied(_) | QueueOutcome::Already(_)),
                "{change}: {outcome:?}"
            );
            assert_read_only(&before, &readback(&mut c));
            if !matches!(
                change,
                "action" | "action_raw" | "input" | "stack" | "state_expiry" | "head"
            ) {
                assert!(q.prepare_cleanup(&owner, &b).await.is_err(), "{change}");
                assert_read_only(&before, &readback(&mut c));
            }
        });
    }
}
#[test]
fn t3_lost_ack_and_partial_writes_use_positive_history_or_persistent_block() {
    for marker in [
        None,
        Some("redis.call('DEL',unpack(plan.state_keys))"),
        Some("owned_dequeue_write(plan,w,22)"),
        Some(
            "redis.call('HSET',KEYS[1],'phase','finished','cur','','tok','','exp','0','lease','','last_op',w.id)",
        ),
    ] {
        let store = Store::new();
        rt().block_on(async {
            let mut q = QueueClient::connect(&store.config).await.unwrap();
            let (_, t1, _, owner) = pin(&store, &mut q, false).await;
            let op = q
                .prepare_cleanup(&owner, &binding(&t1, owner.terminal()))
                .await
                .unwrap();
            let relay = Relay::new(
                store.config.address,
                marker.map(Fault::PostWriteAt).unwrap_or(Fault::DropAck),
            );
            let mut faulty = relay.client(&store).await;
            let outcome = faulty.apply(&op, &mut store.policy()).await;
            assert!(
                matches!(outcome, QueueOutcome::Unknown { .. }),
                "{outcome:?}"
            );
            assert!(store.policy().0.exists());
            let response = String::from_utf8_lossy(&relay.observed()).into_owned();
            let mut inspector = OperationInspector::connect(&observer(&store))
                .await
                .unwrap();
            let result = inspector
                .inspect_terminal_operation(op.stored(), &mut store.policy())
                .await
                .unwrap();
            if marker.is_none() {
                assert!(response.contains("APPLIED"));
                assert!(matches!(result, OperationInspection::Proven(_)));
            } else {
                assert!(response.contains("postwrite"));
                assert!(matches!(result, OperationInspection::Uncertain));
                assert!(
                    !store
                        .connection()
                        .hexists::<_, _, bool>(key("native"), format!("op:{}", op.id()))
                        .unwrap()
                );
            }
            assert!(
                matches!(
                    inspector
                        .inspect_terminal_operation(t1.stored(), &mut store.policy())
                        .await
                        .unwrap(),
                    OperationInspection::Proven(_)
                ),
                "T1 remains historical proof after partial cleanup"
            );
            let before = readback(&mut store.connection());
            let mut fresh = QueueClient::connect(&store.config).await.unwrap();
            assert_eq!(
                fresh.apply(&op, &mut store.policy()).await,
                QueueOutcome::Blocked
            );
            assert_read_only(&before, &readback(&mut store.connection()));
        });
    }
}
#[test]
fn t3_finalizing_takeover_renew_stale_epochs_and_history_bind_execution_time_hash_entropy() {
    let store = Store::new();
    rt().block_on(async {
        let mut q = QueueClient::connect(&store.config).await.unwrap();
        let (_, t1, ordinary, owner) = pin(&store, &mut q, true).await;
        let b = binding(&t1, owner.terminal());
        let old = q.prepare_cleanup(&owner, &b).await.unwrap();
        let renew = q.prepare_finalizing_renew(&owner).await.unwrap();
        let renewed = q.apply(&renew, &mut store.policy()).await;
        let next = renew.finalizing_owner(&renewed).unwrap();
        assert!(renew.owner(&renewed).is_none());
        assert_eq!(
            q.apply(&old, &mut store.policy()).await,
            QueueOutcome::Stale
        );
        assert!(q.prepare_cleanup(&owner, &b).await.is_err());
        let delayed = q.prepare_cleanup(&next, &b).await.unwrap();
        let wait = (next.state().exp - q.server_time_ms().await.unwrap() + 10).max(0) as u64;
        tokio::time::sleep(Duration::from_millis(wait)).await;
        assert!(q.scan(ScanMode::Expired).await.unwrap().is_empty());
        let expired = q
            .scan_finalizing(ScanMode::Expired)
            .await
            .unwrap()
            .remove(0);
        assert_eq!(expired.terminal().as_bytes(), owner.terminal().as_bytes());
        let scav = q
            .prepare_finalizing_scavenge(&validated(&store), expired)
            .await
            .unwrap();
        let scavenged = q.apply(&scav, &mut store.policy()).await;
        assert!(
            matches!(scavenged, QueueOutcome::Applied(_)),
            "{scavenged:?}"
        );
        assert!(scav.finalizing_owner(&scavenged).is_none());
        let candidate = q.scan_finalizing(ScanMode::Ready).await.unwrap().remove(0);
        let claim = q
            .prepare_finalizing_claim(&validated(&store), candidate)
            .await
            .unwrap();
        let claimed = q.apply(&claim, &mut store.policy()).await;
        // Closed finalizing claim cannot reload an already leased expected tuple.
        let mut impossible = claim.stored().envelope().clone();
        let mut mutation: Value = serde_json::from_str(&impossible.semantic.mutation).unwrap();
        mutation["expected"] = serde_json::to_value(next.state()).unwrap();
        impossible.semantic.mutation = mutation.to_string();
        let impossible = StoredOperation::new(impossible).unwrap();
        assert!(
            PreparedQueueOperation::from_bytes(impossible.as_bytes(), impossible.sha256()).is_err()
        );
        let latest = claim.finalizing_owner(&claimed).unwrap();
        assert_eq!(latest.state().epoch, next.state().epoch + 1);
        assert_eq!(
            q.apply(&delayed, &mut store.policy()).await,
            QueueOutcome::Stale
        );
        assert!(
            !q.authorize_http(&ordinary, &mut store.policy())
                .await
                .unwrap()
        );
        let renew2 = q.prepare_finalizing_renew(&latest).await.unwrap();
        let renewal = q.apply(&renew2, &mut store.policy()).await;
        let latest = renew2.finalizing_owner(&renewal).unwrap();
        let cleanup = q.prepare_cleanup(&latest, &b).await.unwrap();
        assert!(matches!(
            q.apply(&cleanup, &mut store.policy()).await,
            QueueOutcome::Applied(_)
        ));
        let mut inspect = OperationInspector::connect(&observer(&store))
            .await
            .unwrap();
        for op in [&t1, &renew, &scav, &claim, &renew2, &cleanup] {
            assert!(
                matches!(
                    inspect.inspect_operation(op.stored()).await.unwrap(),
                    OperationInspection::Proven(_)
                ),
                "history {}",
                op.id()
            );
            assert!(matches!(
                q.apply(op, &mut store.policy()).await,
                QueueOutcome::Already(_)
            ));
        }
        // Tamper actual historical stored receipts only after later renew+T3.
        // No fabricated receipt supplies a positive path. Exact original bytes
        // are restored between controls, with explicit offline fixture unblock.
        for (op, field) in [
            (&scav, "time"),
            (&scav, "hash"),
            (&scav, "generation"),
            (&claim, "entropy"),
            (&claim, "time"),
            (&renew, "hash"),
            (&t1, "unexpected_time"),
            (&claim, "unexpected_time"),
            (&cleanup, "unexpected_time"),
            (&scav, "ineligible_time"),
            (&scav, "null_time"),
            (&claim, "null_time"),
        ] {
            let mut c = store.connection();
            let key = key("native");
            let name = format!("op:{}", op.id());
            let raw: String = c.hget(&key, &name).unwrap();
            let mut v: Value = serde_json::from_str(&raw).unwrap();
            match field {
                "null_time" => {
                    v["result"]["finalizing_at_ms"] = Value::Null;
                }
                "unexpected_time" => {
                    v["result"]["finalizing_at_ms"] = json!(owner.state().exp);
                }
                "ineligible_time" => {
                    v["result"]["finalizing_at_ms"] = json!(next.state().exp - 1);
                }
                "time" if op.id() == scav.id() => {
                    v["result"]["finalizing_at_ms"] =
                        json!(op.stored().envelope().send_deadline_ms);
                }
                "time" => {
                    v["result"]["state"]["exp"] = json!(owner.state().exp);
                }
                "hash" => {
                    v["result"]["item_sha1"] = json!("0".repeat(40));
                    if v["result"]["lineage"].is_object() {
                        v["result"]["lineage"]["current"]["sha1"] = json!("0".repeat(40));
                    }
                }
                "generation" => {
                    v["result"]["generation"] = json!(99);
                    if v["result"]["lineage"].is_object() {
                        v["result"]["lineage"]["current"]["generation"] = json!(99);
                    }
                }
                "entropy" => {
                    let s = v["result"]["state"]["lease"].as_str().unwrap();
                    v["result"]["state"]["lease"] = json!(format!(
                        "{}{}",
                        &s[..25],
                        if s.ends_with('Z') { "Y" } else { "Z" }
                    ));
                }
                _ => unreachable!(),
            }
            if field == "unexpected_time" && op.id() != cleanup.id() {
                let original: Value = serde_json::from_str(&raw).unwrap();
                let genuine: OperationResult =
                    serde_json::from_value(original["result"].clone()).unwrap();
                assert!(
                    op.finalizing_owner(&QueueOutcome::Already(genuine))
                        .is_some(),
                    "genuine historical tuple reconstruction"
                );
                let altered: OperationResult = serde_json::from_value(v["result"].clone()).unwrap();
                assert!(
                    op.finalizing_owner(&QueueOutcome::Already(altered))
                        .is_none(),
                    "Rust result guard rejects unexpected execution TIME"
                );
            }
            let _: usize = c.hset(&key, &name, v.to_string()).unwrap();
            assert!(
                matches!(
                    inspect.inspect_operation(op.stored()).await.unwrap(),
                    OperationInspection::Uncertain
                ),
                "{field}"
            );
            assert_eq!(
                q.apply(op, &mut store.policy()).await,
                QueueOutcome::InvariantHalt,
                "{field}"
            );
            assert!(store.policy().0.exists());
            let _: usize = c.hset(&key, &name, raw).unwrap();
            fs::remove_file(store.policy().0).unwrap();
            assert!(
                matches!(
                    inspect.inspect_operation(op.stored()).await.unwrap(),
                    OperationInspection::Proven(_)
                ),
                "restored {field}"
            );
        }
    });
}

#[test]
fn t3_actual_escaped_outer_and_existing_collection_profile_bounds_are_readonly() {
    for profile in [
        "escaped_outer_large",
        "budget_overflow",
        "hash_cardinality",
        "stack_cardinality",
    ] {
        let store = Store::new();
        rt().block_on(async {
            let mut q = QueueClient::connect(&store.config).await.unwrap();
            let (_, t1, _, owner) = pin(&store, &mut q, false).await;
            let keys = state_keys();
            let mut c = store.connection();
            match profile {
                "escaped_outer_large" => {
                    let _: usize = c.hset(&keys[2], "escaped", "\"".repeat(1_100_000)).unwrap();
                }
                "budget_overflow" => {
                    let _: usize = c
                        .hset(&keys[2], "escaped", "x".repeat(MAX_RAW_SNAPSHOT_BYTES))
                        .unwrap();
                }
                "hash_cardinality" => {
                    for n in 0..=native_step_state::MAX_STEP_COUNT {
                        let _: usize = c.hset(&keys[2], n, "null").unwrap();
                    }
                }
                "stack_cardinality" => {
                    let _: usize = c
                        .rpush(
                            &keys[4],
                            vec!["opcode"; native_step_state::MAX_STEP_COUNT + 1],
                        )
                        .unwrap();
                }
                _ => unreachable!(),
            }
            let before = readback(&mut c);
            let result = q
                .prepare_cleanup(&owner, &binding(&t1, owner.terminal()))
                .await;
            if profile == "escaped_outer_large" {
                let op = result.unwrap();
                assert!(op.as_bytes().len() > 4 * 1024 * 1024);
                assert!(op.as_bytes().len() <= MAX_OPERATION_BYTES);
                assert_eq!(
                    PreparedQueueOperation::from_bytes(op.as_bytes(), op.digest())
                        .unwrap()
                        .as_bytes(),
                    op.as_bytes()
                );
            } else {
                let failure = match result {
                    Ok(_) => panic!("{profile}"),
                    Err(failure) => failure,
                };
                if profile == "budget_overflow" {
                    assert!(
                        matches!(
                            failure,
                            PrepareError::Rejected(PreparationRejection::InvariantHalt)
                        ),
                        "{failure:?}"
                    );
                }
            }
            assert_read_only(&before, &readback(&mut c));
        });
    }
}

// Transparent RESP observer: public scans execute against the actual readonly
// authenticated store, and this helper records frame sizes without altering IO.
struct ScanWire {
    config: ScheduleStoreConfig,
    replies: std::sync::mpsc::Receiver<usize>,
    thread: thread::JoinHandle<()>,
}
impl ScanWire {
    fn new(config: &ScheduleStoreConfig) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let upstream = config.address;
        let (tx, replies) = std::sync::mpsc::channel();
        let thread = thread::spawn(move || {
            let (mut down, _) = listener.accept().unwrap();
            down.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            let mut input = BufReader::new(down.try_clone().unwrap());
            let mut up = TcpStream::connect(upstream).unwrap();
            up.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            let mut responses = BufReader::new(up.try_clone().unwrap());
            while let Ok(request) = frame(&mut input) {
                up.write_all(&request).unwrap();
                let reply = frame(&mut responses).unwrap();
                tx.send(reply.len()).unwrap();
                if down.write_all(&reply).is_err() {
                    break;
                }
            }
        });
        Self {
            config: ScheduleStoreConfig {
                address,
                password: config.password.clone(),
                username: config.username.clone(),
                uri: None,
            },
            replies,
            thread,
        }
    }
    fn drain(&self) -> Vec<usize> {
        self.replies.try_iter().collect()
    }
}
#[test]
fn t3_scan_bounds_terminal_fields_atomically_before_transfer() {
    let store = Store::new();
    rt().block_on(async {
        let mut writer = QueueClient::connect(&store.config).await.unwrap();
        let (w, start, owner) = setup(&store, &mut writer).await;
        let data = payload(&start, &w, TerminalOutputV1::Text("x".repeat(60 * 1024)));
        assert!(
            data.as_bytes().len() > 64 * 1024,
            "valid large terminal control"
        );
        let t1 = writer.prepare_terminal(&owner, &data).await.unwrap();
        let outcome = writer.apply(&t1, &mut store.policy()).await;
        let owner = t1.finalizing_owner(&outcome).unwrap();
        let wait = (owner.state().exp - writer.server_time_ms().await.unwrap() + 10).max(0) as u64;
        tokio::time::sleep(Duration::from_millis(wait)).await;
        let mut admin = store.connection();
        let before = readback(&mut admin);
        let wire = ScanWire::new(&observer(&store));
        let mut scanner = QueueClient::connect(&wire.config).await.unwrap();
        wire.drain(); // Auth/topology replies precede the public scan boundary.
        let candidates = scanner.scan_finalizing(ScanMode::Expired).await.unwrap();
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].terminal().as_bytes(), data.as_bytes());
        let replies = wire.drain();
        drop(scanner);
        tokio::task::yield_now().await;
        wire.thread.join().unwrap();
        assert!(
            replies.iter().any(|n| *n >= data.as_bytes().len()),
            "observer must see real terminal bytes"
        );
        assert!(
            replies
                .iter()
                .all(|n| *n <= MAX_TERMINAL_BYTES + 64 + 16 + 128)
        );
        assert_read_only(&before, &readback(&mut admin));
        let mut failures = Vec::new();
        for (field, size) in [
            ("term_sha", 524_288),
            ("fin_at", 524_288),
            ("term", MAX_TERMINAL_BYTES + 1),
        ] {
            let original: String = admin.hget(key("native"), field).unwrap();
            let _: usize = admin.hset(key("native"), field, "x".repeat(size)).unwrap();
            let before = readback(&mut admin);
            let wire = ScanWire::new(&observer(&store));
            let mut scanner = QueueClient::connect(&wire.config).await.unwrap();
            wire.drain(); // Auth/topology replies precede the public scan boundary.
            assert!(
                matches!(
                    scanner.scan_finalizing(ScanMode::Expired).await,
                    Err(ScheduleError::InvalidWitness)
                ),
                "{field}"
            );
            let replies = wire.drain();
            drop(scanner);
            tokio::task::yield_now().await;
            wire.thread.join().unwrap();
            let largest = replies.iter().copied().max().unwrap();
            eprintln!(
                "scan resource field={field} stored_bytes={size} largest_reply_bytes={largest}"
            );
            // No terminal values should cross the wire on these refusals. The
            // fixture's other discovery frames fit 4KiB; this is an observed
            // test bound, not a new production terminal/data cap.
            if largest > 4096 {
                failures.push((field, largest));
            }
            assert_read_only(&before, &readback(&mut admin));
            let _: usize = admin.hset(key("native"), field, original).unwrap();
        }
        let before = readback(&mut admin);
        let wire = ScanWire::new(&observer(&store));
        let mut scanner = QueueClient::connect(&wire.config).await.unwrap();
        wire.drain(); // Auth/topology replies precede the public scan boundary.
        assert_eq!(
            scanner.scan_finalizing(ScanMode::Expired).await.unwrap()[0]
                .terminal()
                .as_bytes(),
            data.as_bytes()
        );
        let _ = wire.drain();
        drop(scanner);
        tokio::task::yield_now().await;
        wire.thread.join().unwrap();
        assert_read_only(&before, &readback(&mut admin));
        assert!(
            failures.is_empty(),
            "finalizing scan exceeded rejected-field reply bound: {failures:?}"
        );
    });
}
