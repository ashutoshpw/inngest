//! T1's primary owner is the public native API against real authenticated AOF
//! Valkey. Codec projections stay with terminal_codec; no positive receipt fixture.
use super::*;
use native_step_state::terminal::*;
use serde::Serialize;

#[derive(Serialize)]
struct CompactTerminalPayloadV2Test {
    v: u32,
    source: SourceFacts,
    metadata_identifier: String,
    status: TerminalStatus,
    completed_step_count: u32,
    finished_at_ms: i64,
    finished_at: String,
    output: TerminalOutputV1,
    error_json: Option<String>,
    finish_output: String,
    compact_projection: CompactProjectionV2,
    #[serde(skip_serializing_if = "is_zero_i64_test")]
    attempt: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    group_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    history_result: Option<TerminalHistoryResultV1>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error_encoding: Option<TerminalErrorEncodingV1>,
}

fn is_zero_i64_test(value: &i64) -> bool {
    *value == 0
}

fn terminal_digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn compact_v2_bytes(payload: &TerminalPayload) -> (Vec<u8>, String) {
    let old = payload.payload();
    let source = ScheduleSourceV1::from_bytes(old.source.source_payload.as_bytes()).unwrap();
    let input =
        ProjectionEventV1::from_json(&serde_json::to_string(&source.event).unwrap()).unwrap();
    let lifecycle = old
        .generated_events
        .iter()
        .map(|event| {
            let delivery: Value = serde_json::from_str(&event.delivery_event_json).unwrap();
            let kind = match delivery["name"].as_str().unwrap() {
                "inngest/function.finished" => CompactLifecycleKindV2::Finished,
                "inngest/function.failed" => CompactLifecycleKindV2::Failed,
                "inngest/function.cancelled" => CompactLifecycleKindV2::Cancelled,
                name => panic!("unexpected lifecycle event {name}"),
            };
            CompactGeneratedRefV2 {
                input_index: 0,
                kind,
                external_id: event.external_id.clone(),
                internal_id: event.internal_id.clone(),
            }
        })
        .collect();
    let compact_projection = CompactProjectionV2::new(
        old.status,
        old.finished_at_ms,
        source.function.slug.clone(),
        source.identity.run_id.clone(),
        vec![input],
        old.output.clone(),
        old.error_json.clone(),
        lifecycle,
        vec![],
    )
    .unwrap();
    let wire = CompactTerminalPayloadV2Test {
        v: 2,
        source: old.source.clone(),
        metadata_identifier: old.metadata_identifier.clone(),
        status: old.status,
        completed_step_count: old.completed_step_count,
        finished_at_ms: old.finished_at_ms,
        finished_at: old.finished_at.clone(),
        output: old.output.clone(),
        error_json: old.error_json.clone(),
        finish_output: old.finish_output.clone(),
        compact_projection,
        attempt: old.attempt,
        group_id: old.group_id.clone(),
        history_result: old.history_result.clone(),
        error_encoding: old.error_encoding,
    };
    let bytes = serde_json::to_vec(&wire).unwrap();
    let digest = terminal_digest(&bytes);
    (bytes, digest)
}

fn payload(
    request: &PreparedQueueOperation,
    w: &PreparedScheduleV1,
    output: TerminalOutputV1,
) -> TerminalPayload {
    let binding = TerminalBinding::from_data(
        request.stored().envelope().source.clone(),
        w.metadata()["id"].clone(),
    )
    .unwrap();
    TerminalPayload::new(
        &binding,
        TerminalInputV1 {
            status: TerminalStatus::Completed,
            finished_at_ms: 1700000001000,
            finished_at: "2023-11-14T22:13:21.000Z".into(),
            output,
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
    .unwrap()
}
async fn setup(
    store: &Store,
    client: &mut QueueClient,
) -> (PreparedScheduleV1, PreparedQueueOperation, OwnerLease) {
    let w = seed(store).await;
    let (_, _, owner) = claim(store, client).await;
    let start = client.prepare_mark_started(&owner).await.unwrap();
    let outcome = client.apply(&start, &mut store.policy()).await;
    let owner = start.owner(&outcome).unwrap();
    (w, start, owner)
}
fn observer(store: &Store) -> ScheduleStoreConfig {
    let password = uuid::Uuid::new_v4().to_string();
    let _: () = redis::cmd("ACL")
        .arg("SETUSER")
        .arg("terminal-reader")
        .arg("on")
        .arg(format!(">{password}"))
        .arg("~*")
        .arg("+@all")
        .arg("-@write")
        .arg("-eval")
        .arg("-evalsha")
        .query(&mut store.connection())
        .unwrap();
    ScheduleStoreConfig {
        address: store.config.address,
        password,
        username: Some("terminal-reader".into()),
        uri: None,
    }
}

struct Readback {
    facts: BTreeMap<String, (String, i64, String)>,
    dumps: BTreeMap<String, Vec<u8>>,
}
fn readback(c: &mut redis::Connection) -> Readback {
    // Read DUMPs first, then independently read sorted logical contents, TYPE
    // and absolute expiry. Redis hash rehashing can change only serialization.
    let dumps = dumps(c);
    let logical = snap(c);
    let facts = logical
        .into_iter()
        .map(|(key, value)| {
            let kind: String = redis::cmd("TYPE").arg(&key).query(c).unwrap();
            let expiry: i64 = redis::cmd("PEXPIRETIME").arg(&key).query(c).unwrap();
            let hash = format!("{:x}", Sha256::digest(serde_json::to_vec(&value).unwrap()));
            (key, (kind, expiry, hash))
        })
        .collect();
    Readback { facts, dumps }
}
fn assert_read_only(before: &Readback, after: &Readback) {
    assert_eq!(
        before.facts, after.facts,
        "logical content/type/absolute expiry changed"
    );
    for (key, bytes) in &before.dumps {
        if after.dumps.get(key) != Some(bytes) {
            let old = format!("{:x}", Sha256::digest(bytes));
            let new = after
                .dumps
                .get(key)
                .map(|b| format!("{:x}", Sha256::digest(b)));
            eprintln!(
                "DUMP serialization only: key={key} before={old} after={new:?}; identical canonical logical/type/expiry facts"
            );
        }
    }
}
fn state_raw_charge(c: &mut redis::Connection) -> usize {
    let keys = cleanup::state_keys();
    let kinds = [
        "string", "hash", "hash", "hash", "list", "set", "hash", "hash", "hash",
    ];
    let mut charge = 0usize;
    for (key, kind) in keys.iter().zip(kinds) {
        let actual: String = redis::cmd("TYPE").arg(key).query(c).unwrap();
        if actual == "none" {
            continue;
        }
        assert_eq!(actual, kind, "unexpected type for {key}");
        match kind {
            "string" => {
                charge += redis::cmd("STRLEN").arg(key).query::<usize>(c).unwrap();
            }
            "hash" => {
                let mut fields: Vec<String> = redis::cmd("HKEYS").arg(key).query(c).unwrap();
                fields.sort();
                assert!(
                    fields.len() <= native_step_state::MAX_STEP_COUNT,
                    "hash cardinality"
                );
                for field in fields {
                    assert!(field.len() <= 1024, "hash field size");
                    let value_len: usize =
                        redis::cmd("HSTRLEN").arg(key).arg(&field).query(c).unwrap();
                    charge += field.len() + value_len;
                }
            }
            "list" => {
                let count: usize = redis::cmd("LLEN").arg(key).query(c).unwrap();
                assert!(
                    count <= native_step_state::MAX_STEP_COUNT,
                    "list cardinality"
                );
                for n in 0..count {
                    let value: String = redis::cmd("LINDEX").arg(key).arg(n).query(c).unwrap();
                    assert!(value.len() <= 1024, "list value size");
                    charge += value.len();
                }
            }
            "set" => {
                let mut members: Vec<String> = redis::cmd("SMEMBERS").arg(key).query(c).unwrap();
                members.sort();
                assert!(members.len() <= 1000, "set cardinality");
                for member in members {
                    assert!(member.len() <= 1024, "set member size");
                    charge += member.len();
                }
            }
            _ => unreachable!(),
        }
    }
    charge
}
#[test]
fn t1_canonical_factory_atomic_pin_readonly_inspection_and_schedule_lineage() {
    let store = Store::new();
    rt().block_on(async {
        let mut writer = QueueClient::connect(&store.config).await.unwrap();
        let (w, start, owner) = setup(&store, &mut writer).await;
        // T1 must not inherit draft cleanup limits that reject admitted saved output.
        let actions = format!(
            "{{estate:{}}}:actions:{FN}:{}",
            owner.run_id(),
            owner.run_id()
        );
        let mut admin = store.connection();
        let _: usize = admin
            .hset(
                &actions,
                "saved",
                format!("{{\"data\":\"{}\"}}", "x".repeat(65525)),
            )
            .unwrap();
        let config = observer(&store);
        let mut reader = QueueClient::connect(&config).await.unwrap();
        let data = payload(&start, &w, TerminalOutputV1::Text("done/<>&".into()));
        let before = readback(&mut admin);
        let operation = reader.prepare_terminal(&owner, &data).await.unwrap();
        assert_read_only(&before, &readback(&mut admin));
        assert_eq!(
            operation.stored().envelope().kind,
            OperationKind::TerminalIntent
        );
        assert_eq!(
            operation.stored().envelope().send_deadline_ms,
            owner.state().exp
        );
        let reloaded =
            PreparedQueueOperation::from_bytes(operation.as_bytes(), operation.digest()).unwrap();
        assert_eq!(reloaded.as_bytes(), operation.as_bytes());
        assert_eq!(reloaded.digest(), operation.digest());
        let mut inspector = OperationInspector::connect(&config).await.unwrap();
        assert!(matches!(
            inspector
                .inspect_terminal_operation(operation.stored(), &mut store.policy())
                .await
                .unwrap(),
            OperationInspection::Wait { .. }
        ));
        assert_read_only(&before, &readback(&mut admin));
        let result = writer.apply(&reloaded, &mut store.policy()).await;
        let QueueOutcome::Applied(result) = result else {
            panic!("{result:?}")
        };
        let mut expected = owner.state().clone();
        expected.phase = "finalizing".into();
        assert_eq!(result.state, expected);
        assert_eq!(result.terminal.as_ref().unwrap().sha256, data.digest());
        assert!(
            reloaded
                .owner(&QueueOutcome::Applied(result.clone()))
                .is_none()
        );
        assert_eq!(
            admin
                .hget::<_, _, String>(key("native"), "term")
                .unwrap()
                .as_bytes(),
            data.as_bytes()
        );
        assert_eq!(
            admin
                .hget::<_, _, String>(key("native"), "term_sha")
                .unwrap(),
            data.digest()
        );
        assert_eq!(
            admin.hget::<_, _, String>(key("native"), "fin_at").unwrap(),
            "1700000001000"
        );
        let mut after_without_native = readback(&mut admin);
        after_without_native.facts.remove(&key("native"));
        after_without_native.dumps.remove(&key("native"));
        let mut before_without_native = before;
        before_without_native.facts.remove(&key("native"));
        before_without_native.dumps.remove(&key("native"));
        assert_read_only(&before_without_native, &after_without_native);
        let before = readback(&mut admin);
        let OperationInspection::Proven(proof) = inspector
            .inspect_terminal_operation(operation.stored(), &mut store.policy())
            .await
            .unwrap()
        else {
            panic!("missing T1 proof")
        };
        assert_eq!(proof.operation(), operation.stored());
        assert_eq!(proof.result(), &result);
        assert_eq!(
            writer.apply(&reloaded, &mut store.policy()).await,
            QueueOutcome::Already(result)
        );
        assert_read_only(&before, &readback(&mut admin));
        let mut schedule = ScheduleClient::connect(&store.config).await.unwrap();
        let claim = ClaimEnvelope::new(
            uuid::Uuid::new_v4().to_string(),
            schedule.server_time_ms().await.unwrap() + 30000,
        )
        .unwrap();
        assert_eq!(
            schedule.apply(&w, &claim, &mut store.policy()).await,
            ScheduleOutcome::Already {
                phase: "finalizing".into()
            }
        );
        let mut a = native_step_state::schedule_inspect::ScheduleInspector::connect(&config)
            .await
            .unwrap();
        // A's opaque proof checks shared permanent lineage without reading Go state.
        assert!(matches!(
            a.inspect_prepared(&w, None).await.unwrap(),
            native_step_state::schedule_inspect::Inspection::Proven(_)
        ));
        assert_read_only(&before, &readback(&mut admin));
        assert!(
            !writer
                .authorize_http(&owner, &mut store.policy())
                .await
                .unwrap()
        );
        assert!(matches!(
            writer.prepare_mark_started(&owner).await,
            Err(PrepareError::Rejected(PreparationRejection::Stale))
        ));
        assert!(matches!(
            writer.prepare_renew(&owner).await,
            Err(PrepareError::Rejected(PreparationRejection::Stale))
        ));
        let different = payload(&start, &w, TerminalOutputV1::Text("other".into()));
        assert!(matches!(
            writer.prepare_terminal(&owner, &different).await,
            Err(PrepareError::Rejected(PreparationRejection::Conflict))
        ));
        assert_read_only(&before, &readback(&mut admin));
        assert!(!store.policy().0.exists());
    });
}
#[test]
fn t1_all_mutation_dependencies_refuse_before_any_write() {
    for change in [
        "raw",
        "term",
        "term_sha",
        "fin_at",
        "metadata_id",
        "metadata_sat",
        "epoch",
        "tok",
        "exp",
        "lease",
        "source",
        "sched",
        "partition",
        "membership",
        "ttl",
        "type",
        "receipt",
    ] {
        let store = Store::with_config("hash-max-listpack-value 262144\n");
        rt().block_on(async {
            let mut client = QueueClient::connect(&store.config).await.unwrap();
            let (w, start, owner) = setup(&store, &mut client).await;
            let data = payload(&start, &w, TerminalOutputV1::Empty);
            let request = client.prepare_terminal(&owner, &data).await.unwrap();
            let mut c = store.connection();
            match change {
                "raw" => {
                    let mut v = item(&mut c, w.item_id());
                    v["data"]["atts"] = json!(1);
                    let _: usize = c.hset(key("items"), w.item_id(), v.to_string()).unwrap();
                }
                "term" | "term_sha" | "fin_at" => {
                    let _: usize = c.hset(key("native"), change, "conflicting").unwrap();
                }
                "metadata_id" => {
                    let mut v: Value = serde_json::from_str(
                        &c.hget::<_, _, String>(key("metadata"), "id").unwrap(),
                    )
                    .unwrap();
                    v["key"] = json!("other");
                    let _: usize = c.hset(key("metadata"), "id", v.to_string()).unwrap();
                }
                "metadata_sat" => {
                    let _: usize = c.hset(key("metadata"), "sat", "1700000002000").unwrap();
                }
                "epoch" => {
                    let _: usize = c
                        .hset(key("native"), "epoch", owner.state().epoch + 1)
                        .unwrap();
                }
                "tok" => {
                    let _: usize = c
                        .hset(key("native"), "tok", uuid::Uuid::new_v4().to_string())
                        .unwrap();
                }
                "exp" => {
                    let _: usize = c.hset(key("native"), "exp", owner.state().exp + 1).unwrap();
                }
                "lease" => {
                    let _: usize = c
                        .hset(key("native"), "lease", "01HF7YAT000000000000000002")
                        .unwrap();
                }
                "source" | "sched" => {
                    let _: usize = c.hset(key("native"), change, "0".repeat(64)).unwrap();
                }
                "partition" => {
                    let _: usize = c.hset(key("partitions"), FN, "{}").unwrap();
                }
                "membership" => {
                    let _: usize = c.zrem(key("run_index"), w.item_id()).unwrap();
                }
                "ttl" => {
                    let _: bool = c.pexpire(key("metadata"), 60000).unwrap();
                }
                "type" => {
                    let _: usize = c.del(key("metadata")).unwrap();
                    let _: () = c.set(key("metadata"), "wrong-type").unwrap();
                }
                "receipt" => {
                    let _: usize = c
                        .hset(key("native"), format!("op:{}", request.id()), "{}")
                        .unwrap();
                }
                _ => unreachable!(),
            }
            let before = dumps(&mut c);
            let outcome = client.apply(&request, &mut store.policy()).await;
            assert!(
                matches!(
                    outcome,
                    QueueOutcome::InvariantHalt
                        | QueueOutcome::Foreign
                        | QueueOutcome::Stale
                        | QueueOutcome::Conflict
                ),
                "{change}: {outcome:?}"
            );
            assert_eq!(before, dumps(&mut c), "{change}");
        });
    }
}
#[test]
fn t1_reload_and_factory_refuse_changed_source_digest_finish_and_capture() {
    let store = Store::with_config("hash-max-listpack-value 262144\n");
    rt().block_on(async {
        let mut client = QueueClient::connect(&store.config).await.unwrap();
        let (w, start, owner) = setup(&store, &mut client).await;
        let data = payload(&start, &w, TerminalOutputV1::Empty);
        let request = client.prepare_terminal(&owner, &data).await.unwrap();
        for field in [
            "sha256",
            "finished_at_ms",
            "payload",
            "source",
            "prestate",
            "deadline",
        ] {
            let mut e = request.stored().envelope().clone();
            let mut m: Value = serde_json::from_str(&e.semantic.mutation).unwrap();
            match field {
                "sha256" => m["terminal"][field] = json!("0".repeat(64)),
                "finished_at_ms" => m["terminal"][field] = json!(1700000001001_i64),
                "payload" => {
                    m["terminal"][field] = json!(format!(
                        "{} ",
                        String::from_utf8(data.as_bytes().to_vec()).unwrap()
                    ))
                }
                "source" => {
                    e.source.authority = SourceAuthority::Schedule { outbox_id: 2 };
                }
                "prestate" => {
                    let mut p: Value = serde_json::from_str(&e.prestate).unwrap();
                    p[11][0] = json!("nonempty");
                    e.prestate = p.to_string();
                }
                "deadline" => e.send_deadline_ms = owner.state().exp + 1,
                _ => unreachable!(),
            }
            e.semantic.mutation = m.to_string();
            if let Ok(stored) = StoredOperation::new(e) {
                assert!(
                    PreparedQueueOperation::from_bytes(stored.as_bytes(), stored.sha256()).is_err(),
                    "{field}"
                );
            }
        }
        let mut e = start.stored().envelope().clone();
        e.source.authority = SourceAuthority::Schedule { outbox_id: 2 };
        let binding = TerminalBinding::from_data(e.source, w.metadata()["id"].clone()).unwrap();
        let wrong = TerminalPayload::new(
            &binding,
            TerminalInputV1 {
                status: TerminalStatus::Completed,
                finished_at_ms: 1700000001000,
                finished_at: "2023-11-14T22:13:21.000Z".into(),
                output: TerminalOutputV1::Empty,
                error_json: None,
                pinned_ids: data
                    .payload()
                    .generated_events
                    .iter()
                    .map(|e| PinnedEventIdentityV1 {
                        external_id: e.external_id.clone(),
                        internal_id: e.internal_id.clone(),
                    })
                    .collect(),
                attempt: data.payload().attempt,
                group_id: data.payload().group_id.clone(),
                history_result: None,
            },
        )
        .unwrap();
        let before = dumps(&mut store.connection());
        assert!(matches!(
            client.prepare_terminal(&owner, &wrong).await,
            Err(PrepareError::Codec(_))
        ));
        assert_eq!(before, dumps(&mut store.connection()));
    });
}
#[test]
fn t1_lost_ack_and_historical_receipt_precede_obsolete_live_item_metadata() {
    let store = Store::with_config("hash-max-listpack-value 262144\n");
    rt().block_on(async {
        let mut client = QueueClient::connect(&store.config).await.unwrap();
        let (w, start, owner) = setup(&store, &mut client).await;
        let data = payload(&start, &w, TerminalOutputV1::Empty);
        let request = client.prepare_terminal(&owner, &data).await.unwrap();
        let relay = Relay::new(store.config.address, Fault::DropAck);
        let mut dropping = relay.client(&store).await;
        assert!(matches!(
            dropping.apply(&request, &mut store.policy()).await,
            QueueOutcome::Unknown {
                reason: UnknownReason::Transport
            }
        ));
        let _ = relay.observed();
        assert!(
            store.policy().0.exists(),
            "unknown T1 did not close persistent policy"
        );
        let config = observer(&store);
        let mut inspector = OperationInspector::connect(&config).await.unwrap();
        let OperationInspection::Proven(proof) = inspector
            .inspect_terminal_operation(request.stored(), &mut store.policy())
            .await
            .unwrap()
        else {
            panic!("lost ACK was not recovered")
        };
        assert_eq!(proof.operation(), request.stored());
        let mut admin = store.connection();
        let _: usize = admin.hdel(key("items"), w.item_id()).unwrap();
        let _: usize = admin.del(key("metadata")).unwrap();
        let _: usize = admin.hset(key("native"), "cur", "obsolete").unwrap();
        let before = dumps(&mut admin);
        assert!(matches!(
            inspector
                .inspect_terminal_operation(request.stored(), &mut store.policy())
                .await
                .unwrap(),
            OperationInspection::Proven(_)
        ));
        assert!(store.policy().0.exists());
        assert_eq!(before, dumps(&mut admin));
    });
}
#[test]
fn t1_partial_write_is_unresolved_and_persistently_blocks_fresh_clients() {
    let store = Store::with_config("hash-max-listpack-value 262144\n");
    rt().block_on(async {
        let mut client=QueueClient::connect(&store.config).await.unwrap();
        let (w,start,owner)=setup(&store,&mut client).await;
        let request=client.prepare_terminal(&owner,&payload(&start,&w,TerminalOutputV1::Empty)).await.unwrap();
        let relay=Relay::new(store.config.address,Fault::PostWriteAt("redis.call('HSET',KEYS[1],'phase','finalizing','term',w.terminal.payload,'term_sha',w.terminal.sha256,'fin_at',decimal(w.terminal.finished_at_ms),'last_op',w.id)"));
        let mut faulty=relay.client(&store).await;
        assert_eq!(faulty.apply(&request,&mut store.policy()).await,QueueOutcome::Unknown{reason:UnknownReason::ScriptError});
        assert!(store.policy().0.exists());
        assert!(!store.connection().hexists::<_,_,bool>(key("native"),format!("op:{}",request.id())).unwrap());
        let before=dumps(&mut store.connection());
        let mut fresh=QueueClient::connect(&store.config).await.unwrap();
        assert_eq!(fresh.apply(&request,&mut store.policy()).await,QueueOutcome::Blocked);
        let mut inspector=OperationInspector::connect(&observer(&store)).await.unwrap();
        assert!(matches!(inspector.inspect_terminal_operation(request.stored(),&mut store.policy()).await.unwrap(),OperationInspection::Uncertain));
        assert_eq!(before,dumps(&mut store.connection()));
    });
}
#[test]
fn t1_old_owner_command_is_stale_and_finalizing_excludes_expired_ordinary_scavenge() {
    let store = Store::with_config("hash-max-listpack-value 262144\n");
    rt().block_on(async {
        let mut client = QueueClient::connect(&store.config).await.unwrap();
        let (w, start, owner) = setup(&store, &mut client).await;
        let data = payload(&start, &w, TerminalOutputV1::Empty);
        let stale = client.prepare_terminal(&owner, &data).await.unwrap();
        let renewal = client.prepare_renew(&owner).await.unwrap();
        let renewed = client.apply(&renewal, &mut store.policy()).await;
        let next = renewal.owner(&renewed).unwrap();
        let before = dumps(&mut store.connection());
        assert_eq!(
            client.apply(&stale, &mut store.policy()).await,
            QueueOutcome::Stale
        );
        assert_eq!(before, dumps(&mut store.connection()));
        let ready = client.scan(ScanMode::Ready).await.unwrap();
        assert!(ready.is_empty());
        let terminal = client.prepare_terminal(&next, &data).await.unwrap();
        assert!(matches!(
            client.apply(&terminal, &mut store.policy()).await,
            QueueOutcome::Applied(_)
        ));
        let wait = (next.state().exp - client.server_time_ms().await.unwrap() + 10).max(0) as u64;
        tokio::time::sleep(Duration::from_millis(wait)).await;
        assert!(client.scan(ScanMode::Expired).await.unwrap().is_empty());
        assert!(matches!(
            client.prepare_mark_started(&next).await,
            Err(PrepareError::Rejected(PreparationRejection::Stale))
        ));
        assert!(
            !client
                .authorize_http(&next, &mut store.policy())
                .await
                .unwrap()
        );
        assert!(matches!(
            client.apply(&terminal, &mut store.policy()).await,
            QueueOutcome::Already(_)
        ));
    });
}
#[test]
fn t1_expired_absence_never_mints_unchanged_proof_and_delayed_send_cannot_write() {
    let store = Store::with_config("hash-max-listpack-value 262144\n");
    rt().block_on(async {
        let mut client = QueueClient::connect(&store.config).await.unwrap();
        let (w, start, owner) = setup(&store, &mut client).await;
        let request = client
            .prepare_terminal(&owner, &payload(&start, &w, TerminalOutputV1::Empty))
            .await
            .unwrap();
        let wait = (owner.state().exp - client.server_time_ms().await.unwrap() + 10).max(0) as u64;
        tokio::time::sleep(Duration::from_millis(wait)).await;
        let before = dumps(&mut store.connection());
        assert_eq!(
            client.apply(&request, &mut store.policy()).await,
            QueueOutcome::Deadline
        );
        let mut inspector = OperationInspector::connect(&observer(&store))
            .await
            .unwrap();
        assert!(matches!(
            inspector
                .inspect_terminal_operation(request.stored(), &mut store.policy())
                .await
                .unwrap(),
            OperationInspection::Uncertain
        ));
        assert!(store.policy().0.exists());
        assert_eq!(before, dumps(&mut store.connection()));
    });
}
#[test]
fn t1_after_continue_preserves_current_lineage_and_all_original_schedule_hashes() {
    use native_step_state::continuation::OrdinaryStepRun;
    let store = Store::with_config("hash-max-listpack-value 262144\n");
    rt().block_on(async {
        let mut client=QueueClient::connect(&store.config).await.unwrap();
        let (w,start,owner)=setup(&store,&mut client).await;
        let saved = format!("\"{}\"", "x".repeat(65525));
        assert_eq!(saved.len()+9,65536);
        let handoff=client.prepare_continue(&owner,OrdinaryStepRun{id:"step-one",raw_data:Some(saved.as_bytes()),negotiated_request_version:0,metadata_delta:0}).await.unwrap();
        assert!(matches!(client.apply(&handoff,&mut store.policy()).await,QueueOutcome::Applied(_)));
        let action_key=format!("{{estate:{}}}:actions:{FN}:{}",owner.run_id(),owner.run_id());
        let saved_len:usize=redis::cmd("HSTRLEN").arg(&action_key).arg("step-one").query(&mut store.connection()).unwrap();
        assert_eq!(saved_len,65536,"actual saved StepRun includes its nine-byte data wrapper");
        let (_,_,owner)=claim(&store,&mut client).await;
        assert_ne!(owner.item_id(),w.item_id());
        let mut admin=store.connection();
        let original:Vec<String>=native_hashes(&mut admin);
        let terminal=client.prepare_terminal(&owner,&payload(&start,&w,TerminalOutputV1::Empty)).await.unwrap();
        let outcome=client.apply(&terminal,&mut store.policy()).await;
        let QueueOutcome::Applied(ref result)=outcome else{panic!("{outcome:?}")};
        assert_eq!(result.state.cur,owner.item_id());
        assert_eq!(result.result_version,Some(2));
        assert_eq!(result.lineage.as_ref().unwrap().current.as_ref().unwrap().id,owner.item_id());
        assert_eq!(original,native_hashes(&mut admin));
        let before=dumps(&mut admin);
        let mut inspector=OperationInspector::connect(&observer(&store)).await.unwrap();
        for op in [&start,&handoff,&terminal] { assert!(matches!(inspector.inspect_operation(op.stored()).await.unwrap(),OperationInspection::Proven(_))); }
        assert!(matches!(client.apply(&terminal,&mut store.policy()).await,QueueOutcome::Already(_)));
        let mut a=native_step_state::schedule_inspect::ScheduleInspector::connect(&observer(&store)).await.unwrap();
        assert!(matches!(a.inspect_prepared(&w,None).await.unwrap(),native_step_state::schedule_inspect::Inspection::Proven(p) if p.phase()==native_step_state::schedule_inspect::ReceiptPhase::Finalizing));
        assert_eq!(before,dumps(&mut admin));
    });
}
#[test]
fn t1_finalizing_rejects_cached_ordinary_acquisition_and_permanent_terminal_corruption() {
    let store = Store::with_config("hash-max-listpack-value 262144\n");
    rt().block_on(async {
        let mut client = QueueClient::connect(&store.config).await.unwrap();
        let w = seed(&store).await;
        let candidate = client.scan(ScanMode::Ready).await.unwrap().remove(0);
        let (start, _, owner) = claim(&store, &mut client).await;
        let terminal = client
            .prepare_terminal(&owner, &payload(&start, &w, TerminalOutputV1::Empty))
            .await
            .unwrap();
        assert!(matches!(
            client.apply(&terminal, &mut store.policy()).await,
            QueueOutcome::Applied(_)
        ));
        let before = dumps(&mut store.connection());
        assert!(matches!(
            client
                .prepare_claim(&validated(&store), candidate.clone())
                .await,
            Err(PrepareError::Rejected(PreparationRejection::Stale))
        ));
        assert!(matches!(
            client.prepare_scavenge(&validated(&store), candidate).await,
            Err(PrepareError::Rejected(PreparationRejection::Stale))
        ));
        assert_eq!(before, dumps(&mut store.connection()));
        let mut c = store.connection();
        for field in ["term", "term_sha", "fin_at"] {
            let original: String = c.hget(key("native"), field).unwrap();
            let _: usize = c.hset(key("native"), field, "corrupted").unwrap();
            let before = dumps(&mut c);
            let mut inspector = OperationInspector::connect(&observer(&store))
                .await
                .unwrap();
            assert!(
                matches!(
                    inspector
                        .inspect_operation(terminal.stored())
                        .await
                        .unwrap(),
                    OperationInspection::Uncertain
                ),
                "{field}"
            );
            assert_eq!(
                client.apply(&terminal, &mut store.policy()).await,
                QueueOutcome::Conflict,
                "{field}"
            );
            let mut a =
                native_step_state::schedule_inspect::ScheduleInspector::connect(&observer(&store))
                    .await
                    .unwrap();
            assert!(
                matches!(
                    a.inspect_prepared(&w, None).await.unwrap(),
                    native_step_state::schedule_inspect::Inspection::Uncertain { .. }
                ),
                "{field}"
            );
            assert_eq!(before, dumps(&mut c));
            let _: usize = c.hset(key("native"), field, original).unwrap();
        }
        let _: usize = c.hdel(key("items"), w.item_id()).unwrap();
        let _: usize = c.del(key("metadata")).unwrap();
        let _: usize = c.hset(key("native"), "cur", "obsolete").unwrap();
        let before = dumps(&mut c);
        assert!(matches!(
            client.apply(&terminal, &mut store.policy()).await,
            QueueOutcome::Already(_)
        ));
        assert_eq!(before, dumps(&mut c));
    });
}

fn native_hashes(c: &mut redis::Connection) -> Vec<String> {
    redis::cmd("HMGET")
        .arg(key("native"))
        .arg(&[
            "sched",
            "source",
            "events_sha1",
            "item_sha1",
            "metadata_sha1",
        ])
        .query(c)
        .unwrap()
}

// Distinct reader/actual nested-envelope contract, not a second codec/effect matrix.
// The receipt binding below is the existing conditional T3 component DATA fixture;
// no SQL T2/ConfirmedT2/service Failed authority is fabricated.
#[test]
fn typed_error_payload_survives_native_catalog_finalizing_cleanup_and_nested_budget() {
    use native_step_state::finalizing::{TerminalReceiptBinding, TerminalReceiptBindingV1};
    for user in [false, true] {
        let store = Store::new();
        rt().block_on(async {
            let mut q = QueueClient::connect(&store.config).await.unwrap();
            let (w, start, ordinary) = setup(&store, &mut q).await;
            let b = TerminalBinding::from_data(
                start.stored().envelope().source.clone(),
                w.metadata()["id"].clone(),
            )
            .unwrap();
            let error = if user {
                TerminalErrorDataV1::from_user_fields(UserErrorFieldsV1 {
                    name: "User".into(),
                    message: "nested".into(),
                    stack: String::new(),
                    data_raw: Some(r#"{"n":9007199254740993}"#.into()),
                    no_retry: true,
                    cause_raw: Some(r#"{"nested":[null,3]}"#.into()),
                })
                .unwrap()
            } else {
                TerminalErrorDataV1::from_standard_fields(StandardErrorFieldsV1 {
                    error: "sentinel".into(),
                    name: "Error".into(),
                    message: "nested".into(),
                    stack: String::new(),
                    cause_raw: Some(r#"{"nested":[null,3]}"#.into()),
                })
                .unwrap()
            };
            let old = payload(
                &start,
                &w,
                TerminalOutputV1::RawJson("[1.00,9007199254740993]".into()),
            );
            let p = TerminalPayload::new_with_error_data(
                &b,
                TerminalInputV1 {
                    status: TerminalStatus::Completed,
                    finished_at_ms: old.payload().finished_at_ms,
                    finished_at: old.payload().finished_at.clone(),
                    output: old.payload().output.clone(),
                    error_json: None,
                    pinned_ids: old
                        .payload()
                        .generated_events
                        .iter()
                        .map(|e| PinnedEventIdentityV1 {
                            external_id: e.external_id.clone(),
                            internal_id: e.internal_id.clone(),
                        })
                        .collect(),
                    attempt: old.payload().attempt,
                    group_id: old.payload().group_id.clone(),
                    history_result: None,
                },
                &error,
            )
            .unwrap();
            let config = observer(&store);
            let mut ro = QueueClient::connect(&config).await.unwrap();
            let mut inspector = OperationInspector::connect(&config).await.unwrap();
            let before = readback(&mut store.connection());
            let t1 = ro.prepare_terminal(&ordinary, &p).await.unwrap();
            assert_read_only(&before, &readback(&mut store.connection()));
            assert_eq!(
                t1.as_bytes().len(),
                serde_json::to_vec(t1.stored().envelope()).unwrap().len()
            );
            let mutation: Value =
                serde_json::from_str(&t1.stored().envelope().semantic.mutation).unwrap();
            assert_eq!(
                mutation["terminal"]["payload"],
                std::str::from_utf8(p.as_bytes()).unwrap()
            );
            assert!(t1.as_bytes().len() > p.as_bytes().len());
            let loaded = PreparedQueueOperation::from_bytes(t1.as_bytes(), t1.digest()).unwrap();
            let out = q.apply(&loaded, &mut store.policy()).await;
            assert!(matches!(out, QueueOutcome::Applied(_)), "{out:?}");
            let mut owner = loaded.finalizing_owner(&out).unwrap();
            assert_eq!(owner.terminal().as_bytes(), p.as_bytes());
            assert_eq!(
                store
                    .connection()
                    .hget::<_, _, String>(key("native"), "term")
                    .unwrap()
                    .as_bytes(),
                p.as_bytes()
            );
            assert!(matches!(
                inspector
                    .inspect_terminal_operation(t1.stored(), &mut store.policy())
                    .await
                    .unwrap(),
                OperationInspection::Proven(_)
            ));
            if user {
                // Actual expiry/scan/scavenge/claim exercise the direct retained-struct reader.
                let wait =
                    (owner.state().exp - q.server_time_ms().await.unwrap() + 10).max(0) as u64;
                tokio::time::sleep(Duration::from_millis(wait)).await;
                let c = ro
                    .scan_finalizing(ScanMode::Expired)
                    .await
                    .unwrap()
                    .remove(0);
                assert_eq!(c.terminal().as_bytes(), p.as_bytes());
                let scav = q
                    .prepare_finalizing_scavenge(&validated(&store), c)
                    .await
                    .unwrap();
                let out = q.apply(&scav, &mut store.policy()).await;
                assert!(matches!(out, QueueOutcome::Applied(_)), "{out:?}");
                let c = ro.scan_finalizing(ScanMode::Ready).await.unwrap().remove(0);
                assert_eq!(c.terminal().as_bytes(), p.as_bytes());
                let claim = q
                    .prepare_finalizing_claim(&validated(&store), c)
                    .await
                    .unwrap();
                let out = q.apply(&claim, &mut store.policy()).await;
                owner = claim.finalizing_owner(&out).unwrap();
            }
            let facts = &t1.stored().envelope().source;
            let binding = TerminalReceiptBinding::from_data(TerminalReceiptBindingV1 {
                v: 1,
                parent_run_id: source().identity.run_id,
                parent_outbox_id: 1,
                source_sha256: facts.source_sha256.clone(),
                schedule_sha256: facts.schedule_sha256.clone(),
                terminal_sha256: p.digest().into(),
                finished_at_ms: p.payload().finished_at_ms,
                receipt_rowid: 17,
                evidence_sha256: format!(
                    "{:x}",
                    Sha256::digest(b"binding DATA only; no SQL storage attestation")
                ),
            })
            .unwrap();
            if !user {
                let keys = cleanup::state_keys();
                let actions = &keys[2];
                let mut admin = store.connection();
                let _: usize = admin.hset(actions, "budget", "").unwrap();
                let base = state_raw_charge(&mut admin);
                let raw_snapshot_bytes = 5 * 1024 * 1024;
                let remaining = raw_snapshot_bytes - base;
                let value = "x".repeat(remaining);
                let _: usize = admin.hset(actions, "budget", &value).unwrap();
                assert_eq!(state_raw_charge(&mut admin), raw_snapshot_bytes);
                let before = readback(&mut admin);
                let exact = ro.prepare_cleanup(&owner, &binding).await.unwrap();
                assert!(exact.as_bytes().len() > 4 * 1024 * 1024);
                assert!(exact.as_bytes().len() <= MAX_OPERATION_BYTES);
                assert_eq!(
                    PreparedQueueOperation::from_bytes(exact.as_bytes(), exact.digest())
                        .unwrap()
                        .as_bytes(),
                    exact.as_bytes()
                );
                assert_read_only(&before, &readback(&mut admin));
            }
            let before = readback(&mut store.connection());
            let cleanup = ro.prepare_cleanup(&owner, &binding).await.unwrap();
            assert_read_only(&before, &readback(&mut store.connection()));
            let cleanup =
                PreparedQueueOperation::from_bytes(cleanup.as_bytes(), cleanup.digest()).unwrap();
            let result = q.apply(&cleanup, &mut store.policy()).await;
            assert!(matches!(result, QueueOutcome::Applied(_)), "{result:?}");
            let before = readback(&mut store.connection());
            for request in [&t1, &cleanup] {
                let OperationInspection::Proven(proof) = inspector
                    .inspect_terminal_operation(request.stored(), &mut store.policy())
                    .await
                    .unwrap()
                else {
                    panic!("missing genuine historical proof after typed cleanup")
                };
                assert_eq!(proof.operation(), request.stored());
            }
            assert_read_only(&before, &readback(&mut store.connection()));
            assert!(
                !q.authorize_http(&ordinary, &mut store.policy())
                    .await
                    .unwrap()
            );
            assert!(!store.policy().0.exists());
        });
    }
}

mod cleanup;
