//! Retry lifecycle at the actual authenticated Valkey owner boundary.
use super::*;
use native_step_state::retry::{RetryFacts, RetryReason};

#[test]
fn retry_releases_same_item_and_claim_resumes_both_attempt_policies() {
    for (reason, expected) in [(RetryReason::Request, 1), (RetryReason::Infrastructure, 0)] {
        let store = Store::new();
        rt().block_on(async {
            let schedule = seed(&store).await;
            let mut client = QueueClient::connect(&store.config).await.unwrap();
            let (_, _, owner) = claim(&store, &mut client).await;
            let start = client.prepare_mark_started(&owner).await.unwrap();
            let started = client.apply(&start, &mut store.policy()).await;
            assert!(
                matches!(started, QueueOutcome::Applied(_)),
                "start {started:?}"
            );
            let facts = RetryFacts {
                reason,
                requested_at_ms: 1,
                negotiated_request_version: None,
            };
            let request = client.prepare_retry(&owner, facts).await.unwrap();
            let reload =
                PreparedQueueOperation::from_bytes(request.as_bytes(), request.digest()).unwrap();
            let outcome = client.apply(&reload, &mut store.policy()).await;
            assert!(
                matches!(outcome, QueueOutcome::Applied(_)),
                "retry {outcome:?}"
            );
            assert!(request.owner(&outcome).is_none());
            let mut c = store.connection();
            let i = item(&mut c, schedule.item_id());
            assert_eq!(i["data"]["atts"], expected);
            assert_eq!(i["data"]["maxAtts"], 4);
            assert_eq!(i["genID"], 2);
            assert_eq!(i["data"]["payload"]["edge"]["incoming"], "step");
            assert_eq!(i["data"]["payload"]["edge"]["outgoing"], "$trigger");
            assert!(i.get("leaseID").is_none());
            let (_, _, next) = claim(&store, &mut client).await;
            assert_eq!(next.item_id(), schedule.item_id());
            assert!(
                client
                    .authorize_http(&next, &mut store.policy())
                    .await
                    .unwrap()
            );
            let mark = client.prepare_mark_started(&next).await.unwrap();
            let marked = client.apply(&mark, &mut store.policy()).await;
            assert!(
                matches!(marked, QueueOutcome::Applied(_)),
                "mark {marked:?}"
            );
            assert!(matches!(
                client.apply(&request, &mut store.policy()).await,
                QueueOutcome::Already(_)
            ));
            let mut inspector = OperationInspector::connect(&store.config).await.unwrap();
            assert!(matches!(
                inspector.inspect_operation(request.stored()).await.unwrap(),
                OperationInspection::Proven(_)
            ));
        });
    }
}

#[test]
fn unchanged_retry_retires_only_after_real_owner_expiry_without_transplanting_intent() {
    let store = Store::new();
    rt().block_on(async {
        let schedule = seed(&store).await;
        let mut client = QueueClient::connect(&store.config).await.unwrap();
        let (_, _, owner) = claim(&store, &mut client).await;
        let mark = client.prepare_mark_started(&owner).await.unwrap();
        assert!(matches!(
            client.apply(&mark, &mut store.policy()).await,
            QueueOutcome::Applied(_)
        ));
        let old = client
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
        let pre_item = item(&mut store.connection(), schedule.item_id());
        let mut inspector = OperationInspector::connect(&store.config).await.unwrap();
        assert!(matches!(
            inspector.inspect_operation(old.stored()).await.unwrap(),
            OperationInspection::Wait { .. }
        ));
        // Expiring the immutable send deadline is not enough to retire a live owner.
        let mut short_envelope = old.stored().envelope().clone();
        short_envelope.send_deadline_ms = client.server_time_ms().await.unwrap() + 200;
        let short_stored = StoredOperation::new(short_envelope).unwrap();
        let short =
            PreparedQueueOperation::from_bytes(short_stored.as_bytes(), short_stored.sha256())
                .unwrap();
        tokio::time::sleep(Duration::from_millis(250)).await;
        let early = match inspector.inspect_operation(short.stored()).await.unwrap() {
            OperationInspection::UnchangedExpired(p) => p,
            other => panic!("{other:?}"),
        };
        assert!(early.observed_at_ms() < owner.state().exp);
        let before = dumps(&mut store.connection());
        assert!(client.prepare_retirement(&short, early).await.is_err());
        assert_eq!(before, dumps(&mut store.connection()));
        let wait = (owner.state().exp - client.server_time_ms().await.unwrap() + 5).max(0) as u64;
        tokio::time::sleep(Duration::from_millis(wait)).await;
        let proof = match inspector.inspect_operation(old.stored()).await.unwrap() {
            OperationInspection::UnchangedExpired(p) => p,
            other => panic!("{other:?}"),
        };
        let replacement = client.prepare_retirement(&old, proof).await.unwrap();
        assert_eq!(replacement.predecessor(), old.stored());
        assert_eq!(
            replacement.operation().stored().envelope().kind,
            OperationKind::Scavenge
        );
        assert!(
            replacement
                .operation()
                .stored()
                .envelope()
                .semantic
                .saved_output
                .is_none()
        );
        assert!(
            replacement
                .operation()
                .stored()
                .envelope()
                .semantic
                .prepared_successor
                .is_none()
        );
        let applied = client
            .apply(replacement.operation(), &mut store.policy())
            .await;
        assert!(matches!(applied, QueueOutcome::Applied(_)), "{applied:?}");
        let after = item(&mut store.connection(), schedule.item_id());
        assert_eq!(after["data"]["atts"], pre_item["data"]["atts"]);
        assert_ne!(after["at"], owner.state().exp + 60000);
        assert_eq!(after["data"]["payload"], pre_item["data"]["payload"]);
        let (_, _, new_owner) = claim(&store, &mut client).await;
        assert_eq!(new_owner.item_id(), owner.item_id());
        assert_eq!(new_owner.state().epoch, owner.state().epoch + 1);
        // The real scavenge added one to sc. A later Retry must preserve it,
        // and its complete item and queue effects still match Go Requeue.
        let mut c = store.connection();
        let old_item = item(&mut c, new_owner.item_id());
        assert_eq!(old_item["sc"], 1);
        let next = client
            .prepare_retry(
                &new_owner,
                RetryFacts {
                    reason: RetryReason::Request,
                    requested_at_ms: 1,
                    negotiated_request_version: None,
                },
            )
            .await
            .unwrap();
        let packet: Value =
            serde_json::from_str(include_str!("../fixtures/retry-go-v1.json")).unwrap();
        let row = &packet[0];
        let expected = go_retry_expected(row, &old_item, &next, 1);
        let m: Value = serde_json::from_str(&next.stored().envelope().semantic.mutation).unwrap();
        let r = &m["retry"];
        let id = new_owner.item_id();
        let keys: Vec<String> = row["keys"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().replace("oracle-item", id))
            .collect();
        let mut args: Vec<String> = row["args"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_owned())
            .collect();
        args[0] = id.into();
        args[1] = expected.clone();
        args[2] = r["due_at_ms"].to_string();
        args[6] = r["prepared_at_ms"].to_string();
        let go_store = Store::new();
        continuation::clone_go_state(&store, &go_store);
        let go: i64 = redis::cmd("EVAL")
            .arg(continuation::go_lua("queue/requeue.lua"))
            .arg(keys.len())
            .arg(&keys)
            .arg(&args)
            .query(&mut go_store.connection())
            .unwrap();
        assert_eq!(go, 0);
        let applied = client.apply(&next, &mut store.policy()).await;
        assert!(matches!(applied, QueueOutcome::Applied(_)), "{applied:?}");
        let actual: String = c.hget(key("items"), id).unwrap();
        assert_eq!(actual, expected);
        assert_eq!(
            continuation::go_snapshot(&store),
            continuation::go_snapshot(&go_store)
        );
    });
}

// Frozen Go public Requeue answers own the replacement bytes and effect oracle.
// Only inputs whose values are generated by the live owner (ID, group, clock,
// context, generation, optional zero priority/sc) are substituted.
fn go_retry_expected(
    row: &Value,
    old: &Value,
    request: &PreparedQueueOperation,
    requested: i64,
) -> String {
    let m: Value = serde_json::from_str(&request.stored().envelope().semantic.mutation).unwrap();
    let r = &m["retry"];
    let input = &row["input"];
    let due = requested.max(r["prepared_at_ms"].as_i64().unwrap());
    assert_eq!(r["requested_at_ms"], requested);
    assert_eq!(r["due_at_ms"], due);
    let mut raw = row["args"][1].as_str().unwrap().to_owned();
    raw = raw.replace("oracle-item", old["id"].as_str().unwrap());
    raw = raw.replace(
        "11111111-1111-4111-8111-111111111111",
        old["data"]["groupID"].as_str().unwrap(),
    );
    raw = raw.replace("http-step", "step");
    if old["data"]["kind"] == "edge" {
        raw = raw.replace(
            "previous-step",
            old["data"]["payload"]["edge"]["outgoing"].as_str().unwrap(),
        );
    }
    if raw.contains("\"context-preserved\"") {
        let out = serde_json::to_string(old["data"]["metadata"]["user-otel-ctx"].as_str().unwrap())
            .unwrap();
        raw = raw.replace("\"context-preserved\"", &out);
    }
    raw = raw.replace(
        &format!("\"genID\":{}", input["item"]["genID"].as_u64().unwrap() + 1),
        &format!("\"genID\":{}", old["genID"].as_u64().unwrap() + 1),
    );
    raw = raw.replace(
        &format!("\"at\":{}", row["args"][2].as_str().unwrap()),
        &format!("\"at\":{due}"),
    );
    raw = raw.replace(
        &format!("\"wt\":{}", row["args"][2].as_str().unwrap()),
        &format!("\"wt\":{due}"),
    );
    raw = raw.replace(
        &format!("\"eat\":{}", input["now_ms"]),
        &format!("\"eat\":{}", r["prepared_at_ms"]),
    );
    if old["data"]["identifier"]
        .get("pf")
        .is_some_and(|v| !v.is_null())
    {
        raw = raw.replace(
            "\"appID\":\"00000000-0000-4000-c000-000000000000\"},\"atts\"",
            "\"appID\":\"00000000-0000-4000-c000-000000000000\",\"pf\":0},\"atts\"",
        );
    }
    if old["data"].get("pf").is_some_and(|v| !v.is_null()) && !raw.contains("\"pf\":0},\"eat\":") {
        raw = raw.replace("},\"eat\":", ",\"pf\":0},\"eat\":");
    }
    match old.get("sc").and_then(Value::as_u64).unwrap_or(0) {
        0 => raw = raw.replace(",\"sc\":2}", "}"),
        n => raw = raw.replace(",\"sc\":2}", &format!(",\"sc\":{n}}}")),
    }
    raw
}

#[test]
fn frozen_go_requeue_ready_matrix_matches_native_effects() {
    let packet: Value = serde_json::from_str(include_str!("../fixtures/retry-go-v1.json")).unwrap();
    for row in packet.as_array().unwrap() {
        let name = row["input"]["name"].as_str().unwrap();
        let store = Store::new();
        let go_store = Store::new();
        rt().block_on(async {
            let _schedule=seed(&store).await;
            let mut client=QueueClient::connect(&store.config).await.unwrap();
            let (_,_,initial)=claim(&store,&mut client).await;
            let started=client.prepare_mark_started(&initial).await.unwrap();
            assert!(matches!(client.apply(&started,&mut store.policy()).await,QueueOutcome::Applied(_)));
            let mut owner=initial;
            if name!="resolved-start-user" {
                let step=native_step_state::continuation::OrdinaryStepRun {id:"first",raw_data:Some(b"true"),negotiated_request_version:0,metadata_delta:0};
                let cont=client.prepare_continue(&owner,step).await.unwrap();
                let applied=client.apply(&cont,&mut store.policy()).await;
                assert!(matches!(applied,QueueOutcome::Applied(_)),"{name}: {applied:?}");
                let (_,_,next)=claim(&store,&mut client).await;owner=next;
                let advance=if name=="edge-user" {2} else {0};
                for _ in 0..advance {
                    let r=client.prepare_retry(&owner,RetryFacts {reason:RetryReason::Request,requested_at_ms:1,negotiated_request_version:None}).await.unwrap();
                    let applied=client.apply(&r,&mut store.policy()).await;
                    assert!(matches!(applied,QueueOutcome::Applied(_)),"{name}: {applied:?}");
                    let (_,_,next)=claim(&store,&mut client).await;owner=next;
                }
            }
            let mut c=store.connection();
            let id=owner.item_id().to_owned();
            if name=="edge-backlog" {
                let backlog=format!("{{queue}}:backlog:sorted:fn:{FN}");
                let _:usize=redis::cmd("ZADD").arg(backlog).arg(1).arg(&id).query(&mut c).unwrap();
                let before=dumps(&mut c);
                let rejected=client.prepare_retry(&owner,RetryFacts {reason:RetryReason::Infrastructure,requested_at_ms:1,negotiated_request_version:None}).await;
                assert!(matches!(rejected,Err(PrepareError::Rejected(PreparationRejection::Preflight))),"backlog must refuse before effects");
                assert_eq!(before,dumps(&mut c));
                return;
            }
            if row["input"]["alternate_head"]==true {
                let now=client.server_time_ms().await.unwrap();
                let _:usize=redis::cmd("ZADD").arg(key("ready")).arg(now-1000).arg("other").query(&mut c).unwrap();
                let _:usize=redis::cmd("ZADD").arg(key("account_partitions")).arg((now-2000) as f64/1000.0).arg("00000000-0000-0000-0000-000000000002").query(&mut c).unwrap();
            }
            let old=item(&mut c,&id);
            let selected=row["input"]["item"]["data"]["atts"].as_u64().unwrap();
            let reason=if name=="edge-infrastructure-zero" {RetryReason::Infrastructure} else {RetryReason::Request};
            assert_eq!(old["data"]["atts"].as_u64().unwrap()+u64::from(reason!=RetryReason::Infrastructure),selected);
            let delta=(row["input"]["requested_due_ms"].as_i64().unwrap()-row["input"]["now_ms"].as_i64().unwrap()).max(0);
            let mut chosen=None;
            for trial in 0..400 {
                let force=if name.starts_with("force-") {
                    let ms:i64=redis::cmd("EVAL").arg("local t=redis.call('TIME');local n=tonumber(t[1])*1000+math.floor(tonumber(t[2])/1000);local p=cjson.decode(redis.call('HGET',KEYS[1],ARGV[1]));p.forceAtMS=n-tonumber(ARGV[2]);redis.call('HSET',KEYS[1],ARGV[1],cjson.encode(p));return n-tonumber(ARGV[2])").arg(1).arg(key("partitions")).arg(FN).arg(if name=="force-equal" {-(1 + trial % 4)} else {1}).query(&mut c).unwrap();
                    Some(ms)
                } else {None};
                let now=client.server_time_ms().await.unwrap();
                let requested=if delta==0 {1} else {now+delta};
                let request=client.prepare_retry(&owner,RetryFacts {reason,requested_at_ms:requested,negotiated_request_version:None}).await.unwrap();
                let m:Value=serde_json::from_str(&request.stored().envelope().semantic.mutation).unwrap();
                let at=m["retry"]["prepared_at_ms"].as_i64().unwrap();
                if name!="force-equal" || force==Some(at) {chosen=Some((request,requested));break}
            }
            let (request,requested)=chosen.expect("actual same-millisecond force boundary");
            let expected=go_retry_expected(row,&old,&request,requested);
            let m:Value=serde_json::from_str(&request.stored().envelope().semantic.mutation).unwrap();
            let r=&m["retry"];
            let keys:Vec<String>=row["keys"].as_array().unwrap().iter().map(|v|v.as_str().unwrap().replace("oracle-item",&id)).collect();
            let mut args:Vec<String>=row["args"].as_array().unwrap().iter().map(|v|v.as_str().unwrap().to_owned()).collect();
            args[0]=id.clone();args[1]=expected.clone();args[2]=r["due_at_ms"].to_string();args[6]=r["prepared_at_ms"].to_string();
            continuation::clone_go_state(&store,&go_store);
            let mut gc=go_store.connection();
            let go_result:i64=redis::cmd("EVAL").arg(continuation::go_lua("queue/requeue.lua")).arg(keys.len()).arg(&keys).arg(&args).query(&mut gc).unwrap();
            assert_eq!(go_result,0,"{name}");
            let outcome=client.apply(&request,&mut store.policy()).await;
            assert!(matches!(outcome,QueueOutcome::Applied(_)),"{name}: {outcome:?}");
            let actual:String=c.hget(key("items"),&id).unwrap();
            assert_eq!(actual,expected,"{name} exact Go QueueItem bytes");
            assert_eq!(continuation::go_snapshot(&store),continuation::go_snapshot(&go_store),"{name} actual Go key effects");
            let mut expiry_keys=keys.clone();expiry_keys.push(format!("{{queue}}:queue:seen:{id}"));
            for k in expiry_keys {
                let actual_expiry:i64=redis::cmd("PEXPIRETIME").arg(&k).query(&mut c).unwrap();
                let expected_expiry:i64=redis::cmd("PEXPIRETIME").arg(&k).query(&mut gc).unwrap();
                assert_eq!(actual_expiry,expected_expiry,"{name} absolute expiry {k}");
            }
        });
    }
}

#[test]
fn preserved_legacy_successor_claims_then_retries_with_go_omissions() {
    let store = Store::new();
    let go_store = Store::new();
    rt().block_on(async {
        let schedule=seed(&store).await;
        let mut client=QueueClient::connect(&store.config).await.unwrap();
        let (_,_,owner)=claim(&store,&mut client).await;
        let mark=client.prepare_mark_started(&owner).await.unwrap();
        assert!(matches!(client.apply(&mark,&mut store.policy()).await,QueueOutcome::Applied(_)));
        let step=native_step_state::continuation::OrdinaryStepRun {id:"first",raw_data:Some(b"true"),negotiated_request_version:0,metadata_delta:0};
        let draft=client.prepare_continue(&owner,step).await.unwrap();
        let m:Value=serde_json::from_str(&draft.stored().envelope().semantic.mutation).unwrap();
        let c=&m["continuation"];
        let id=c["successor_id"].as_str().unwrap();
        let score=c["successor_args"][2].as_str().unwrap().parse::<i64>().unwrap();
        let metadata:Value=serde_json::from_str(schedule.metadata().get("id").unwrap()).unwrap();
        let job=format!("{FN}:{}-first",metadata["key"].as_str().unwrap());
        let mut raw:Value=serde_json::from_str(draft.stored().envelope().semantic.prepared_successor.as_ref().unwrap()).unwrap();
        raw["jobID"]=json!(job); raw["sc"]=json!(0);raw["data"]["metadata"]=json!({});
        let mut conn=store.connection();
        let _:usize=conn.hset(key("items"),id,raw.to_string()).unwrap();
        for k in [key("ready"),key("run_index"),format!("{{queue}}:queue:status:{FN}:in-progress")] {
            let _:usize=conn.zadd(k,id,score).unwrap();
        }
        let retryable=client.prepare_continue(&owner,step).await.unwrap();
        let result=client.apply(&retryable,&mut store.policy()).await;
        assert!(matches!(&result,QueueOutcome::Applied(r) if r.continuation.as_ref().is_some_and(|v|v.successor=="preserved")),"{result:?}");
        let (_,_,edge_owner)=claim(&store,&mut client).await;
        let old=item(&mut conn,id);
        assert!(old.get("jobID").is_some());assert_eq!(old["sc"],0);assert_eq!(old["data"]["metadata"],json!({}));
        let retry=client.prepare_retry(&edge_owner,RetryFacts {reason:RetryReason::Request,requested_at_ms:1,negotiated_request_version:None}).await.unwrap();
        let packet:Value=serde_json::from_str(include_str!("../fixtures/retry-go-provenance-v1.json")).unwrap();
        let row=&packet[0];let expected=go_retry_expected(row,&old,&retry,1);
        let mutation:Value=serde_json::from_str(&retry.stored().envelope().semantic.mutation).unwrap();let r=&mutation["retry"];
        let keys:Vec<String>=row["keys"].as_array().unwrap().iter().map(|v|v.as_str().unwrap().replace("oracle-item",id)).collect();
        let mut args:Vec<String>=row["args"].as_array().unwrap().iter().map(|v|v.as_str().unwrap().to_owned()).collect();
        args[0]=id.into();args[1]=expected.clone();args[2]=r["due_at_ms"].to_string();args[6]=r["prepared_at_ms"].to_string();
        continuation::clone_go_state(&store,&go_store);let mut gc=go_store.connection();
        let go:i64=redis::cmd("EVAL").arg(continuation::go_lua("queue/requeue.lua")).arg(keys.len()).arg(&keys).arg(&args).query(&mut gc).unwrap();assert_eq!(go,0);
        let applied=client.apply(&retry,&mut store.policy()).await;
        assert!(matches!(applied,QueueOutcome::Applied(_)),"{applied:?}");
        let actual:String=conn.hget(key("items"),id).unwrap();assert_eq!(actual,expected,"legacy exact Go QueueItem bytes");
        assert_eq!(continuation::go_snapshot(&store),continuation::go_snapshot(&go_store),"legacy Go effects");
        let after=item(&mut conn,id);
        assert!(after.get("jobID").is_none());assert!(after.get("sc").is_none());assert!(after["data"].get("metadata").is_none());
        assert_eq!(after["data"]["atts"],1);
    });
}

#[test]
fn user_retry_budget_refuses_without_changing_real_store() {
    let store = Store::new();
    rt().block_on(async {
        seed(&store).await;
        let mut client = QueueClient::connect(&store.config).await.unwrap();
        let (_, _, mut owner) = claim(&store, &mut client).await;
        let mark = client.prepare_mark_started(&owner).await.unwrap();
        assert!(matches!(
            client.apply(&mark, &mut store.policy()).await,
            QueueOutcome::Applied(_)
        ));
        for expected in 1..=3 {
            let r = client
                .prepare_retry(
                    &owner,
                    RetryFacts {
                        reason: RetryReason::Request,
                        requested_at_ms: 1,
                        negotiated_request_version: None,
                    },
                )
                .await
                .unwrap();
            let result = client.apply(&r, &mut store.policy()).await;
            assert!(matches!(result, QueueOutcome::Applied(_)), "{result:?}");
            assert_eq!(
                item(&mut store.connection(), owner.item_id())["data"]["atts"],
                expected
            );
            owner = claim(&store, &mut client).await.2;
        }
        let mut c = store.connection();
        let before = dumps(&mut c);
        assert!(
            client
                .prepare_retry(
                    &owner,
                    RetryFacts {
                        reason: RetryReason::Request,
                        requested_at_ms: 1,
                        negotiated_request_version: None
                    }
                )
                .await
                .is_err()
        );
        assert_eq!(before, dumps(&mut c));
    });
}

#[test]
fn retried_start_continues_and_all_receipts_remain_historical_proof() {
    for reason in [RetryReason::Request, RetryReason::Infrastructure] {
        let store = Store::new();
        rt().block_on(async {
            let schedule = seed(&store).await;
            let mut client = QueueClient::connect(&store.config).await.unwrap();
            let (first_claim, _, owner) = claim(&store, &mut client).await;
            let mark = client.prepare_mark_started(&owner).await.unwrap();
            assert!(matches!(
                client.apply(&mark, &mut store.policy()).await,
                QueueOutcome::Applied(_)
            ));
            let retry = client
                .prepare_retry(
                    &owner,
                    RetryFacts {
                        reason,
                        requested_at_ms: 1,
                        negotiated_request_version: None,
                    },
                )
                .await
                .unwrap();
            assert!(matches!(
                client.apply(&retry, &mut store.policy()).await,
                QueueOutcome::Applied(_)
            ));
            let (second_claim, _, next) = claim(&store, &mut client).await;
            let step = native_step_state::continuation::OrdinaryStepRun {
                id: "next",
                raw_data: Some(b"true"),
                negotiated_request_version: 0,
                metadata_delta: 0,
            };
            let continuation = client.prepare_continue(&next, step).await.unwrap();
            let applied = client.apply(&continuation, &mut store.policy()).await;
            assert!(matches!(applied, QueueOutcome::Applied(_)), "{applied:?}");
            let mut inspector = OperationInspector::connect(&store.config).await.unwrap();
            for operation in [&first_claim, &mark, &retry, &second_claim, &continuation] {
                assert!(
                    matches!(
                        inspector
                            .inspect_operation(operation.stored())
                            .await
                            .unwrap(),
                        OperationInspection::Proven(_)
                    ),
                    "{:?}",
                    operation.stored().envelope().kind
                );
            }
            assert!(matches!(
                client.apply(&continuation, &mut store.policy()).await,
                QueueOutcome::Already(_)
            ));
            replay_schedule(&store, &schedule).await;
        });
    }
}

#[test]
fn retry_lost_applied_ack_binds_exact_eval_and_historical_proof() {
    let store = Store::new();
    rt().block_on(async {
        seed(&store).await;
        let mut client = QueueClient::connect(&store.config).await.unwrap();
        let (_, _, owner) = claim(&store, &mut client).await;
        let mark = client.prepare_mark_started(&owner).await.unwrap();
        assert!(matches!(
            client.apply(&mark, &mut store.policy()).await,
            QueueOutcome::Applied(_)
        ));
        let request = client
            .prepare_retry(
                &owner,
                RetryFacts {
                    reason: RetryReason::Request,
                    requested_at_ms: 1,
                    negotiated_request_version: None,
                },
            )
            .await
            .unwrap();
        let relay = Relay::new(store.config.address, Fault::DropAck);
        let mut lost = relay.client(&store).await;
        assert_eq!(
            lost.apply(&request, &mut store.policy()).await,
            QueueOutcome::Unknown {
                reason: UnknownReason::Transport
            }
        );
        assert!(String::from_utf8_lossy(&relay.observed()).contains("APPLIED"));
        let sent = relay.sent();
        let n = std::str::from_utf8(&sent[2])
            .unwrap()
            .parse::<usize>()
            .unwrap();
        assert_eq!(n, 23);
        assert_eq!(sent[3 + n], request.as_bytes());
        assert_eq!(sent[4 + n], request.digest().as_bytes());
        let reloaded = PreparedQueueOperation::from_bytes(
            &sent[3 + n],
            std::str::from_utf8(&sent[4 + n]).unwrap(),
        )
        .unwrap();
        let (_, _, next) = claim(&store, &mut client).await;
        assert_eq!(
            item(&mut store.connection(), next.item_id())["data"]["atts"],
            1
        );
        let before = dumps(&mut store.connection());
        let mut inspector = OperationInspector::connect(&store.config).await.unwrap();
        let proof = match inspector
            .inspect_operation(reloaded.stored())
            .await
            .unwrap()
        {
            OperationInspection::Proven(p) => p,
            other => panic!("{other:?}"),
        };
        assert_eq!(proof.operation(), request.stored());
        assert!(
            reloaded
                .owner(&QueueOutcome::Already(proof.result().clone()))
                .is_none()
        );
        assert!(matches!(
            client.apply(&reloaded, &mut store.policy()).await,
            QueueOutcome::Already(_)
        ));
        assert_eq!(before, dumps(&mut store.connection()));
    });
}

#[test]
fn retry_partial_effect_and_malformed_reply_close_policy_with_real_inspection() {
    for malformed in [false, true] {
        let store = Store::new();
        rt().block_on(async {
            seed(&store).await;
            let mut client = QueueClient::connect(&store.config).await.unwrap();
            let (_, _, owner) = claim(&store, &mut client).await;
            let mark = client.prepare_mark_started(&owner).await.unwrap();
            assert!(matches!(
                client.apply(&mark, &mut store.policy()).await,
                QueueOutcome::Applied(_)
            ));
            let request = client
                .prepare_retry(
                    &owner,
                    RetryFacts {
                        reason: RetryReason::Request,
                        requested_at_ms: 1,
                        negotiated_request_version: None,
                    },
                )
                .await
                .unwrap();
            let before = dumps(&mut store.connection());
            let relay = Relay::new(
                store.config.address,
                if malformed {
                    Fault::MalformedReply
                } else {
                    Fault::PostWriteAt("redis.call('HSET',KEYS[2],w.item_id,r.requeue_raw)")
                },
            );
            let mut faulty = relay.client(&store).await;
            let outcome = faulty.apply(&request, &mut store.policy()).await;
            assert_eq!(
                outcome,
                QueueOutcome::Unknown {
                    reason: if malformed {
                        UnknownReason::InvalidReply
                    } else {
                        UnknownReason::ScriptError
                    }
                }
            );
            let actual = relay.observed();
            assert!(String::from_utf8_lossy(&actual).contains(if malformed {
                "APPLIED"
            } else {
                "unexpected postwrite fault"
            }));
            assert!(store.policy().0.exists());
            let mut c = store.connection();
            assert_ne!(before, dumps(&mut c));
            let after = dumps(&mut c);
            let mut inspector = OperationInspector::connect(&store.config).await.unwrap();
            let inspected = inspector.inspect_operation(request.stored()).await.unwrap();
            if malformed {
                assert!(matches!(inspected, OperationInspection::Proven(_)))
            } else {
                assert!(matches!(inspected, OperationInspection::Uncertain));
                assert!(
                    !c.hexists::<_, _, bool>(key("native"), format!("op:{}", request.id()))
                        .unwrap()
                )
            }
            let mut fresh = QueueClient::connect(&store.config).await.unwrap();
            assert_eq!(
                fresh.apply(&request, &mut store.policy()).await,
                QueueOutcome::Blocked
            );
            assert_eq!(after, dumps(&mut c));
        });
    }
}

#[test]
fn retry_readonly_acl_preserves_peek_absolute_expiry_and_inspection() {
    let store = Store::new();
    rt().block_on(async {
        seed(&store).await;
        let mut writer = QueueClient::connect(&store.config).await.unwrap();
        let (_, _, owner) = claim(&store, &mut writer).await;
        let mark = writer.prepare_mark_started(&owner).await.unwrap();
        assert!(matches!(
            writer.apply(&mark, &mut store.policy()).await,
            QueueOutcome::Applied(_)
        ));
        let mut c = store.connection();
        let peek = format!("{{queue}}:queue:item:peek:{}", owner.item_id());
        let expiry = writer.server_time_ms().await.unwrap() + 120000;
        let _: () = redis::cmd("SET")
            .arg(&peek)
            .arg("held")
            .arg("PXAT")
            .arg(expiry)
            .query(&mut c)
            .unwrap();
        let password = uuid::Uuid::new_v4().to_string();
        let _: () = redis::cmd("ACL")
            .arg("SETUSER")
            .arg("retry-reader")
            .arg("on")
            .arg(format!(">{password}"))
            .arg("~*")
            .arg("+@all")
            .arg("-@write")
            .arg("-eval")
            .arg("-evalsha")
            .query(&mut c)
            .unwrap();
        let config = ScheduleStoreConfig {
            address: store.config.address,
            username: Some("retry-reader".into()),
            password,
            uri: None,
        };
        let mut denied = store.connection();
        let _: () = redis::cmd("AUTH")
            .arg("retry-reader")
            .arg(&config.password)
            .query(&mut denied)
            .unwrap();
        let denied_eval: redis::RedisResult<i64> =
            redis::cmd("EVAL").arg("return 1").arg(0).query(&mut denied);
        assert_eq!(denied_eval.unwrap_err().code(), Some("NOPERM"));
        let denied_write: redis::RedisResult<usize> = denied.hset("forbidden", "field", "value");
        assert_eq!(denied_write.unwrap_err().code(), Some("NOPERM"));
        let mut reader = QueueClient::connect(&config).await.unwrap();
        let before = dumps(&mut c);
        let logical_before = snap(&mut c);
        let mut facts_before = BTreeMap::new();
        for k in before.keys() {
            let kind: String = redis::cmd("TYPE").arg(k).query(&mut c).unwrap();
            let exp: i64 = redis::cmd("PEXPIRETIME").arg(k).query(&mut c).unwrap();
            facts_before.insert(k.clone(), (kind, exp));
        }
        let r = reader
            .prepare_retry(
                &owner,
                RetryFacts {
                    reason: RetryReason::Infrastructure,
                    requested_at_ms: 1,
                    negotiated_request_version: None,
                },
            )
            .await
            .unwrap();
        let mut inspector = OperationInspector::connect(&config).await.unwrap();
        assert!(matches!(
            inspector.inspect_operation(r.stored()).await.unwrap(),
            OperationInspection::Wait { .. }
        ));
        assert_eq!(
            before.keys().collect::<Vec<_>>(),
            dumps(&mut c).keys().collect::<Vec<_>>()
        );
        assert_eq!(logical_before, snap(&mut c));
        for (k, (kind, exp)) in facts_before {
            let actual_kind: String = redis::cmd("TYPE").arg(&k).query(&mut c).unwrap();
            let actual_exp: i64 = redis::cmd("PEXPIRETIME").arg(&k).query(&mut c).unwrap();
            assert_eq!((actual_kind, actual_exp), (kind, exp), "{k}");
        }
        let at: i64 = redis::cmd("PEXPIRETIME").arg(&peek).query(&mut c).unwrap();
        assert_eq!(at, expiry);
        assert!(matches!(
            writer.apply(&r, &mut store.policy()).await,
            QueueOutcome::Applied(_)
        ));
        assert!(matches!(
            inspector.inspect_operation(r.stored()).await.unwrap(),
            OperationInspection::Proven(_)
        ));
        let at: i64 = redis::cmd("PEXPIRETIME").arg(&peek).query(&mut c).unwrap();
        assert_eq!(at, -2);
    });
}

#[test]
fn retry_delayed_apply_does_not_redraw_due_or_cross_deadline() {
    let store = Store::new();
    rt().block_on(async {
        seed(&store).await;
        let mut client = QueueClient::connect(&store.config).await.unwrap();
        let (_, _, owner) = claim(&store, &mut client).await;
        let mark = client.prepare_mark_started(&owner).await.unwrap();
        assert!(matches!(
            client.apply(&mark, &mut store.policy()).await,
            QueueOutcome::Applied(_)
        ));
        let request = client
            .prepare_retry(
                &owner,
                RetryFacts {
                    reason: RetryReason::Request,
                    requested_at_ms: 1,
                    negotiated_request_version: None,
                },
            )
            .await
            .unwrap();
        let mut e = request.stored().envelope().clone();
        e.send_deadline_ms = client.server_time_ms().await.unwrap() + 200;
        let stored = StoredOperation::new(e).unwrap();
        let request =
            PreparedQueueOperation::from_bytes(stored.as_bytes(), stored.sha256()).unwrap();
        let before = dumps(&mut store.connection());
        let (release, held) = std::sync::mpsc::channel();
        let relay = Relay::new(
            store.config.address,
            Fault::Hold(std::sync::Arc::new(std::sync::Mutex::new(held))),
        );
        let mut delayed = relay.client(&store).await;
        assert_eq!(
            delayed.apply(&request, &mut store.policy()).await,
            QueueOutcome::Unknown {
                reason: UnknownReason::Transport
            }
        );
        let mut inspector = OperationInspector::connect(&store.config).await.unwrap();
        assert!(matches!(
            inspector.inspect_operation(request.stored()).await.unwrap(),
            OperationInspection::UnchangedExpired(_)
        ));
        release.send(()).unwrap();
        assert!(String::from_utf8_lossy(&relay.observed()).contains("DEADLINE"));
        assert_eq!(before, dumps(&mut store.connection()));
    });
}

#[test]
fn retry_metadata_negotiation_and_reason_restrictions_follow_go_owner() {
    for old_rv in ["-1", "1"] {
        let store = Store::new();
        let go_store = Store::new();
        rt().block_on(async {
            seed(&store).await;
            let mut client = QueueClient::connect(&store.config).await.unwrap();
            let (_, _, owner) = claim(&store, &mut client).await;
            let mark = client.prepare_mark_started(&owner).await.unwrap();
            assert!(matches!(
                client.apply(&mark, &mut store.policy()).await,
                QueueOutcome::Applied(_)
            ));
            let mut c = store.connection();
            let _: usize = redis::cmd("HSET")
                .arg(key("metadata"))
                .arg("rv")
                .arg(old_rv)
                .arg("die")
                .arg("1")
                .query(&mut c)
                .unwrap();
            let before = snap(&mut c);
            for reason in [RetryReason::Request, RetryReason::Infrastructure] {
                assert!(
                    client
                        .prepare_retry(
                            &owner,
                            RetryFacts {
                                reason,
                                requested_at_ms: 1,
                                negotiated_request_version: Some(2)
                            }
                        )
                        .await
                        .is_err()
                );
                assert_eq!(before, snap(&mut c));
            }
            let r = client
                .prepare_retry(
                    &owner,
                    RetryFacts {
                        reason: RetryReason::StepError,
                        requested_at_ms: 1,
                        negotiated_request_version: Some(2),
                    },
                )
                .await
                .unwrap();
            continuation::clone_go_state(&store, &go_store);
            let mut gc = go_store.connection();
            if old_rv == "-1" {
                let sat: String = gc.hget(key("metadata"), "sat").unwrap();
                let code: i64 = redis::cmd("EVAL")
                    .arg(continuation::go_lua("updateMetadata.lua"))
                    .arg(1)
                    .arg(key("metadata"))
                    .arg("1")
                    .arg("2")
                    .arg(sat)
                    .arg("0")
                    .query(&mut gc)
                    .unwrap();
                assert_eq!(code, 0);
            }
            let result = client.apply(&r, &mut store.policy()).await;
            assert!(matches!(result, QueueOutcome::Applied(_)), "{result:?}");
            let expected: BTreeMap<String, String> = gc.hgetall(key("metadata")).unwrap();
            let actual: BTreeMap<String, String> = c.hgetall(key("metadata")).unwrap();
            assert_eq!(actual, expected);
        });
    }
}

#[test]
fn retry_stale_owner_and_delayed_success_keep_original_time_and_fence() {
    let store = Store::new();
    rt().block_on(async {
        seed(&store).await;
        let mut client = QueueClient::connect(&store.config).await.unwrap();
        let (_, _, owner) = claim(&store, &mut client).await;
        let mark = client.prepare_mark_started(&owner).await.unwrap();
        assert!(matches!(
            client.apply(&mark, &mut store.policy()).await,
            QueueOutcome::Applied(_)
        ));
        let stale = client
            .prepare_retry(
                &owner,
                RetryFacts {
                    reason: RetryReason::Request,
                    requested_at_ms: 1,
                    negotiated_request_version: None,
                },
            )
            .await
            .unwrap();
        let renewal = client.prepare_renew(&owner).await.unwrap();
        let renewed = client.apply(&renewal, &mut store.policy()).await;
        let latest = renewal.owner(&renewed).unwrap();
        let before = dumps(&mut store.connection());
        assert!(matches!(
            client.apply(&stale, &mut store.policy()).await,
            QueueOutcome::Stale
        ));
        assert_eq!(before, dumps(&mut store.connection()));
        let requested = client.server_time_ms().await.unwrap() + 5000;
        let pinned = client
            .prepare_retry(
                &latest,
                RetryFacts {
                    reason: RetryReason::Request,
                    requested_at_ms: requested,
                    negotiated_request_version: None,
                },
            )
            .await
            .unwrap();
        let m: Value = serde_json::from_str(&pinned.stored().envelope().semantic.mutation).unwrap();
        let prepared = m["retry"]["prepared_at_ms"].as_i64().unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert!(matches!(
            client.apply(&pinned, &mut store.policy()).await,
            QueueOutcome::Applied(_)
        ));
        let item = item(&mut store.connection(), latest.item_id());
        assert_eq!(item["at"], requested.max(prepared));
        assert_eq!(item["wt"], requested.max(prepared));
        assert_eq!(item["eat"], prepared);
    });
}

#[test]
fn retry_immutable_mutation_and_receipt_corruption_reject_after_progress() {
    let store = Store::new();
    rt().block_on(async {
        let schedule = seed(&store).await;
        let mut client = QueueClient::connect(&store.config).await.unwrap();
        let (_, _, owner) = claim(&store, &mut client).await;
        let mark = client.prepare_mark_started(&owner).await.unwrap();
        assert!(matches!(
            client.apply(&mark, &mut store.policy()).await,
            QueueOutcome::Applied(_)
        ));
        let request = client
            .prepare_retry(
                &owner,
                RetryFacts {
                    reason: RetryReason::Request,
                    requested_at_ms: 1,
                    negotiated_request_version: None,
                },
            )
            .await
            .unwrap();
        assert!(matches!(
            client.apply(&request, &mut store.policy()).await,
            QueueOutcome::Applied(_)
        ));
        let (_, _, next) = claim(&store, &mut client).await;
        let step = native_step_state::continuation::OrdinaryStepRun {
            id: "proof",
            raw_data: Some(b"true"),
            negotiated_request_version: 0,
            metadata_delta: 0,
        };
        let cont = client.prepare_continue(&next, step).await.unwrap();
        assert!(matches!(
            client.apply(&cont, &mut store.policy()).await,
            QueueOutcome::Applied(_)
        ));
        let (_, _, terminal_owner) = claim(&store, &mut client).await;
        use native_step_state::finalizing::{TerminalReceiptBinding, TerminalReceiptBindingV1};
        use native_step_state::terminal::{
            PinnedEventIdentityV1, TerminalBinding, TerminalInputV1, TerminalOutputV1,
            TerminalPayload, TerminalStatus,
        };
        let binding = TerminalBinding::from_data(
            request.stored().envelope().source.clone(),
            schedule.metadata()["id"].clone(),
        )
        .unwrap();
        let payload = TerminalPayload::new(
            &binding,
            TerminalInputV1 {
                status: TerminalStatus::Completed,
                finished_at_ms: 1700000001000,
                finished_at: "2023-11-14T22:13:21.000Z".into(),
                output: TerminalOutputV1::Text("done".into()),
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
        let t1 = client
            .prepare_terminal(&terminal_owner, &payload)
            .await
            .unwrap();
        let pinned = client.apply(&t1, &mut store.policy()).await;
        let final_owner = t1.finalizing_owner(&pinned).expect("actual T1");
        let source = &request.stored().envelope().source;
        let receipt_binding = TerminalReceiptBinding::from_data(TerminalReceiptBindingV1 {
            v: 1,
            parent_run_id: schedule.run_id().into(),
            parent_outbox_id: 1,
            source_sha256: source.source_sha256.clone(),
            schedule_sha256: source.schedule_sha256.clone(),
            terminal_sha256: payload.digest().into(),
            finished_at_ms: payload.payload().finished_at_ms,
            receipt_rowid: 17,
            evidence_sha256: format!(
                "{:x}",
                Sha256::digest(b"binding DATA only; no SQL attestation")
            ),
        })
        .unwrap();
        let cleanup = client
            .prepare_cleanup(&final_owner, &receipt_binding)
            .await
            .unwrap();
        assert!(matches!(
            client.apply(&cleanup, &mut store.policy()).await,
            QueueOutcome::Applied(_)
        ));
        let mut c = store.connection();
        let field = format!("op:{}", request.id());
        let original: String = c.hget(key("native"), &field).unwrap();
        let mut inspector = OperationInspector::connect(&store.config).await.unwrap();
        assert!(matches!(
            inspector.inspect_operation(request.stored()).await.unwrap(),
            OperationInspection::Proven(_)
        ));
        for field in [
            "requested_at_ms",
            "prepared_at_ms",
            "due_at_ms",
            "old_attempt",
            "next_attempt",
            "old_generation",
            "next_generation",
        ] {
            let mut e = request.stored().envelope().clone();
            let mut m: Value = serde_json::from_str(&e.semantic.mutation).unwrap();
            let n = m["retry"][field].as_i64().unwrap();
            m["retry"][field] = json!(n + 1);
            e.semantic.mutation = m.to_string();
            let stored = StoredOperation::new(e).unwrap();
            if field == "requested_at_ms" {
                let altered =
                    PreparedQueueOperation::from_bytes(stored.as_bytes(), stored.sha256()).unwrap();
                assert!(matches!(
                    inspector.inspect_operation(&stored).await.unwrap(),
                    OperationInspection::Uncertain
                ));
                assert_eq!(
                    client.apply(&altered, &mut store.policy()).await,
                    QueueOutcome::Conflict
                );
            } else {
                assert!(
                    PreparedQueueOperation::from_bytes(stored.as_bytes(), stored.sha256()).is_err(),
                    "{field}"
                );
                assert!(
                    matches!(
                        inspector.inspect_operation(&stored).await,
                        Err(InspectError::InvalidReply)
                    ),
                    "{field}"
                );
            }
        }
        let mut altered = request.stored().envelope().clone();
        let mut mutation: Value = serde_json::from_str(&altered.semantic.mutation).unwrap();
        let raw = format!("{} ", mutation["retry"]["requeue_raw"].as_str().unwrap());
        mutation["retry"]["requeue_raw"] = json!(raw);
        altered.semantic.mutation = mutation.to_string();
        let stored = StoredOperation::new(altered).unwrap();
        assert!(matches!(
            inspector.inspect_operation(&stored).await,
            Err(InspectError::InvalidReply)
        ));
        for mode in ["hash", "generation"] {
            let mut receipt: Value = serde_json::from_str(&original).unwrap();
            if mode == "hash" {
                receipt["result"]["item_sha1"] = json!("0000000000000000000000000000000000000000");
                receipt["result"]["lineage"]["current"]["sha1"] =
                    receipt["result"]["item_sha1"].clone();
            } else {
                let n = receipt["result"]["generation"].as_u64().unwrap() + 1;
                receipt["result"]["generation"] = json!(n);
                receipt["result"]["lineage"]["current"]["generation"] = json!(n);
            }
            let _: usize = c.hset(key("native"), &field, receipt.to_string()).unwrap();
            assert!(
                matches!(
                    inspector.inspect_operation(request.stored()).await.unwrap(),
                    OperationInspection::Uncertain
                ),
                "{mode}"
            );
            let _: usize = c.hset(key("native"), &field, &original).unwrap();
            assert!(
                matches!(
                    inspector.inspect_operation(request.stored()).await.unwrap(),
                    OperationInspection::Proven(_)
                ),
                "{mode}"
            );
        }
    });
}
