//! Continue owns effects at the real authenticated AOF-Valkey boundary. Parent
//! ownership cases own old four-kind semantics; support is shared without
//! repeating their tests or manufacturing positive proof.
use super::*;
use native_step_state::continuation::{
    HoldStep, INVOKE_TIMEOUT_OUTPUT, MAX_PARALLEL_STEPS, OrdinaryStepRun, PlanBatch, PlanStep,
    PlanWake, SleepStep,
};
use native_step_state::retry::{RetryFacts, RetryReason};

// Go's scripts as build.rs embeds them, to seed state the way Go writes it.
const SAVE_LUA: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/saveResponse.lua"));
const ENQUEUE_LUA: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/enqueue.lua"));

mod errors;
mod item_leases;
use native_step_state::error_continuation::{ContinuationKind, ErrorCheckpoint};
async fn prepare_variant(
    client: &mut QueueClient,
    error: bool,
    owner: &OwnerLease,
    facts: OrdinaryStepRun<'_>,
) -> Result<PreparedQueueOperation, PrepareError> {
    if error {
        client
            .prepare_error_continue(
                owner,
                ErrorCheckpoint {
                    id: facts.id,
                    raw_error: None,
                    negotiated_request_version: facts.negotiated_request_version,
                    metadata_delta: facts.metadata_delta,
                },
            )
            .await
    } else {
        client.prepare_continue(owner, facts).await
    }
}
fn go_error_oracle() -> Value {
    serde_json::from_str(include_str!("../fixtures/error-continuation-go-v1.json")).unwrap()
}
fn go_vector_kind(error: bool, op: &str) -> Value {
    if !error {
        return go_vector(op);
    }
    go_error_oracle()["queue"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["opcode"] == op)
        .unwrap()
        .clone()
}

fn facts<'a>(id: &'a str, data: &'a [u8]) -> OrdinaryStepRun<'a> {
    OrdinaryStepRun {
        id,
        raw_data: Some(data),
        negotiated_request_version: 0,
        metadata_delta: 7,
    }
}
async fn started(store: &Store, client: &mut QueueClient) -> (PreparedQueueOperation, OwnerLease) {
    let (_, _, owner) = claim(store, client).await;
    let start = client.prepare_mark_started(&owner).await.unwrap();
    let outcome = client.apply(&start, &mut store.policy()).await;
    (start.owner(&outcome).map(|_| start).unwrap(), owner)
}
fn state_key(kind: &str) -> String {
    let run = "01HF7YAT000000000000000001";
    if kind == "stack" {
        format!("{{estate:{run}}}:stack:{run}")
    } else {
        format!("{{estate:{run}}}:{kind}:{FN}:{run}")
    }
}
#[test]
fn atomic_successor_handoff_releases_owner_and_preserves_historical_a_b_proofs() {
    let store = Store::with_config("hash-max-listpack-value 262144\n");
    rt().block_on(async {
        let schedule = seed(&store).await;
        let mut client = QueueClient::connect(&store.config).await.unwrap();
        let (start, owner) = started(&store, &mut client).await;
        let request = client
            .prepare_continue(
                &owner,
                facts("first", br#"{"n":9007199254740993,"s":"<>&"}"#),
            )
            .await
            .unwrap();
        let outcome = client.apply(&request, &mut store.policy()).await;
        assert!(matches!(outcome, QueueOutcome::Applied(_)), "{outcome:?}");
        assert!(request.owner(&outcome).is_none());
        let result = match &outcome {
            QueueOutcome::Applied(r) => r,
            _ => unreachable!(),
        };
        assert!(result.state.tok.is_empty());
        let mut c = store.connection();
        assert_eq!(
            c.hget::<_, _, String>(state_key("actions"), "first")
                .unwrap(),
            r#"{"data":{"n":9007199254740993,"s":"\u003c\u003e\u0026"}}"#
        );
        assert!(
            !c.hexists::<_, _, bool>(key("items"), schedule.item_id())
                .unwrap()
        );
        assert_eq!(c.zcard::<_, usize>(key("run_index")).unwrap(), 1);
        let before = dumps(&mut c);
        let replay = client.apply(&request, &mut store.policy()).await;
        assert!(
            matches!(replay, QueueOutcome::Already(_)),
            "replay: {replay:?}"
        );
        assert_eq!(before, dumps(&mut c));
        replay_schedule(&store, &schedule).await;
        let mut inspector = OperationInspector::connect(&store.config).await.unwrap();
        for old in [&start, &request] {
            assert!(matches!(
                inspector.inspect_operation(old.stored()).await.unwrap(),
                OperationInspection::Proven(_)
            ));
        }
        let (_, _, next) = claim(&store, &mut client).await;
        assert!(
            client
                .authorize_http(&next, &mut store.policy())
                .await
                .unwrap()
        );
        assert!(
            !client
                .authorize_http(&owner, &mut store.policy())
                .await
                .unwrap()
        );
        let second = client
            .prepare_continue(&next, facts("second", b"true"))
            .await
            .unwrap();
        let outcome = client.apply(&second, &mut store.policy()).await;
        assert!(matches!(outcome, QueueOutcome::Applied(_)), "{outcome:?}");
        replay_schedule(&store, &schedule).await;
        for old in [&start, &request, &second] {
            assert!(matches!(
                inspector.inspect_operation(old.stored()).await.unwrap(),
                OperationInspection::Proven(_)
            ));
        }
        assert!(!store.policy().0.exists());
    });
}

#[test]
fn sleep_continuation_saves_null_and_enqueues_the_successor_at_the_wake_time() {
    // Go handleGeneratorSleep: the post-sleep edge is enqueued at now+duration,
    // so it is neither scanned nor claimable before then.
    let store = Store::with_config("hash-max-listpack-value 262144\n");
    rt().block_on(async {
        seed(&store).await;
        let mut client = QueueClient::connect(&store.config).await.unwrap();
        let (_, owner) = started(&store, &mut client).await;
        let run_at = client.server_time_ms().await.unwrap() + 3_000;
        let request = client
            .prepare_sleep_continue(
                &owner,
                SleepStep {
                    id: "nap",
                    run_at_ms: run_at,
                    negotiated_request_version: 0,
                },
            )
            .await
            .unwrap();
        let outcome = client.apply(&request, &mut store.policy()).await;
        assert!(matches!(outcome, QueueOutcome::Applied(_)), "{outcome:?}");
        let mut c = store.connection();
        assert_eq!(
            c.hget::<_, _, String>(state_key("actions"), "nap").unwrap(),
            r#"{"data":null}"#
        );
        let successor = match &outcome {
            QueueOutcome::Applied(r) => r.state.cur.clone(),
            _ => unreachable!(),
        };
        let stored: Value =
            serde_json::from_str(&c.hget::<_, _, String>(key("items"), &successor).unwrap())
                .unwrap();
        assert_eq!(stored["data"]["kind"], "edge");
        assert_eq!(stored["data"]["payload"]["edge"]["outgoing"], "nap");
        assert_eq!(stored["at"], run_at);
        assert_eq!(stored["wt"], run_at);
        assert_eq!(
            c.zscore::<_, _, f64>(key("ready"), &successor).unwrap(),
            run_at as f64
        );
        assert!(client.scan(ScanMode::Ready).await.unwrap().is_empty());
    });
}
#[test]
fn sleeping_successor_made_due_by_score_is_claimed_with_its_bytes_unchanged() {
    // Go Lease admits a queue item by its score; item at/wt keep the wake
    // time. Cancellation makes a sleeping run's edge due this way.
    let store = Store::with_config("hash-max-listpack-value 262144\n");
    rt().block_on(async {
        seed(&store).await;
        let mut client = QueueClient::connect(&store.config).await.unwrap();
        let (_, owner) = started(&store, &mut client).await;
        let run_at = client.server_time_ms().await.unwrap() + 60_000;
        let request = client
            .prepare_sleep_continue(
                &owner,
                SleepStep {
                    id: "nap",
                    run_at_ms: run_at,
                    negotiated_request_version: 0,
                },
            )
            .await
            .unwrap();
        let outcome = client.apply(&request, &mut store.policy()).await;
        let successor = match &outcome {
            QueueOutcome::Applied(r) => r.state.cur.clone(),
            other => panic!("{other:?}"),
        };
        let mut c = store.connection();
        let raw: String = c.hget(key("items"), &successor).unwrap();
        let now = client.server_time_ms().await.unwrap();
        let status = format!("{{queue}}:queue:status:{FN}:in-progress");
        for index in [key("ready"), key("run_index"), status] {
            let _: usize = redis::cmd("ZADD")
                .arg(index)
                .arg("XX")
                .arg(now)
                .arg(&successor)
                .query(&mut c)
                .unwrap();
        }
        for (index, member) in [
            (key("global"), FN),
            (key("account_partitions"), FN),
            (key("accounts"), ACCOUNT),
        ] {
            let _: usize = redis::cmd("ZADD")
                .arg(index)
                .arg("XX")
                .arg("LT")
                .arg(now / 1000)
                .arg(member)
                .query(&mut c)
                .unwrap();
        }
        let (claimed, claim_outcome, _) = claim(&store, &mut client).await;
        assert!(matches!(claim_outcome, QueueOutcome::Applied(ref r) if r.state.cur == successor));
        let item: Value = serde_json::from_str(&raw).unwrap();
        let after = super::item(&mut c, &successor);
        assert_eq!(
            (after["at"].clone(), after["wt"].clone()),
            (item["at"].clone(), item["wt"].clone())
        );
        assert_eq!(after["at"], run_at);
        let mut inspector = OperationInspector::connect(&store.config).await.unwrap();
        assert!(matches!(
            inspector.inspect_operation(claimed.stored()).await.unwrap(),
            OperationInspection::Proven(_)
        ));
        assert!(!store.policy().0.exists());
    });
}
#[test]
fn hold_continuation_saves_null_and_scores_the_runnable_successor_at_the_timeout() {
    // WaitForEvent: the successor item is runnable now (at/wt) but its ready
    // score and pointer are the timeout, so it is not scanned until then.
    let store = Store::with_config("hash-max-listpack-value 262144\n");
    rt().block_on(async {
        seed(&store).await;
        let mut client = QueueClient::connect(&store.config).await.unwrap();
        let (_, owner) = started(&store, &mut client).await;
        let hold_until = client.server_time_ms().await.unwrap() + 3_000;
        let request = client
            .prepare_hold_continue(
                &owner,
                HoldStep {
                    id: "wait",
                    hold_until_ms: hold_until,
                    negotiated_request_version: 0,
                    invoke: false,
                },
            )
            .await
            .unwrap();
        let outcome = client.apply(&request, &mut store.policy()).await;
        assert!(matches!(outcome, QueueOutcome::Applied(_)), "{outcome:?}");
        let mut c = store.connection();
        assert_eq!(
            c.hget::<_, _, String>(state_key("actions"), "wait")
                .unwrap(),
            r#"{"data":null}"#
        );
        let successor = match &outcome {
            QueueOutcome::Applied(r) => r.state.cur.clone(),
            _ => unreachable!(),
        };
        let stored: Value =
            serde_json::from_str(&c.hget::<_, _, String>(key("items"), &successor).unwrap())
                .unwrap();
        assert_eq!(stored["data"]["kind"], "edge");
        assert_eq!(stored["data"]["payload"]["edge"]["outgoing"], "wait");
        assert!(stored["at"].as_i64().unwrap() < hold_until);
        assert_eq!(
            c.zscore::<_, _, f64>(key("ready"), &successor).unwrap(),
            hold_until as f64
        );
        assert!(client.scan(ScanMode::Ready).await.unwrap().is_empty());
    });
}

#[test]
fn accepted_continuation_resets_the_function_attempt_to_zero() {
    let runtime = rt();
    runtime.block_on(async {
        for kind in ["ordinary", "sleep", "wait", "plan"] {
            let store = Store::with_config("hash-max-listpack-value 262144\n");
            let schedule = seed(&store).await;
            let mut client = QueueClient::connect(&store.config).await.unwrap();
            let (_, first_owner) = started(&store, &mut client).await;
            let retry = client
                .prepare_retry(
                    &first_owner,
                    RetryFacts {
                        reason: RetryReason::Request,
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
            let (_, owner) = started(&store, &mut client).await;
            assert_eq!(
                item(&mut store.connection(), schedule.item_id())["data"]["atts"],
                json!(1)
            );
            let continue_at_ms = client.server_time_ms().await.unwrap() + 1_000;
            let request = match kind {
                "ordinary" => client
                    .prepare_continue(&owner, facts("after-retry", b"null"))
                    .await
                    .unwrap(),
                "sleep" => client
                    .prepare_sleep_continue(
                        &owner,
                        SleepStep {
                            id: "sleep-after-retry",
                            run_at_ms: continue_at_ms,
                            negotiated_request_version: 0,
                        },
                    )
                    .await
                    .unwrap(),
                "wait" => client
                    .prepare_hold_continue(
                        &owner,
                        HoldStep {
                            id: "wait-after-retry",
                            hold_until_ms: continue_at_ms,
                            negotiated_request_version: 0,
                            invoke: false,
                        },
                    )
                    .await
                    .unwrap(),
                "plan" => client
                    .prepare_plan_continue(
                        &owner,
                        PlanBatch {
                            steps: &[
                                PlanStep {
                                    id: "planned-after-retry-a",
                                    wake: PlanWake::Run,
                                },
                                PlanStep {
                                    id: "planned-after-retry-b",
                                    wake: PlanWake::Run,
                                },
                            ],
                            parent_outgoing: "",
                            negotiated_request_version: 2,
                        },
                    )
                    .await
                    .unwrap(),
                _ => unreachable!(),
            };
            let outcome = client.apply(&request, &mut store.policy()).await;
            let result = match outcome {
                QueueOutcome::Applied(result) => result,
                other => panic!("{kind} continuation failed: {other:?}"),
            };
            let mut connection = store.connection();
            if kind == "plan" {
                for planned in continuation_mutation(&request)["plan"]
                    .as_array()
                    .unwrap()
                {
                    assert_eq!(
                        item(
                            &mut connection,
                            planned["successor_id"].as_str().unwrap()
                        )["data"]["atts"],
                        json!(0),
                        "{kind} successor {} must start a fresh function attempt",
                        planned["opcode_id"].as_str().unwrap()
                    );
                }
            } else {
                assert_eq!(
                    item(&mut connection, &result.state.cur)["data"]["atts"],
                    json!(0),
                    "{kind} successor must start a fresh function attempt"
                );
            }
        }
    });
}

#[test]
fn invoke_hold_saves_the_timeout_error_and_holds_an_edge_successor() {
    // Go handleGeneratorInvokeFunction + handlePauseTimeout: the timed-out
    // invoke resumes with the InngestInvokeTimeoutError step error and an
    // ordinary edge (not edge-error), so the SDK throws it from step.invoke.
    let store = Store::with_config("hash-max-listpack-value 262144\n");
    rt().block_on(async {
        seed(&store).await;
        let mut client = QueueClient::connect(&store.config).await.unwrap();
        let (_, owner) = started(&store, &mut client).await;
        let hold_until = client.server_time_ms().await.unwrap() + 3_000;
        let request = client
            .prepare_hold_continue(
                &owner,
                HoldStep {
                    id: "inv",
                    hold_until_ms: hold_until,
                    negotiated_request_version: 0,
                    invoke: true,
                },
            )
            .await
            .unwrap();
        let outcome = client.apply(&request, &mut store.policy()).await;
        assert!(matches!(outcome, QueueOutcome::Applied(_)), "{outcome:?}");
        let mut c = store.connection();
        assert_eq!(
            c.hget::<_, _, String>(state_key("actions"), "inv").unwrap(),
            INVOKE_TIMEOUT_OUTPUT
        );
        let successor = match &outcome {
            QueueOutcome::Applied(r) => r.state.cur.clone(),
            _ => unreachable!(),
        };
        let stored: Value =
            serde_json::from_str(&c.hget::<_, _, String>(key("items"), &successor).unwrap())
                .unwrap();
        assert_eq!(stored["data"]["kind"], "edge");
        assert_eq!(stored["data"]["payload"]["edge"]["outgoing"], "inv");
        assert_eq!(
            c.zscore::<_, _, f64>(key("ready"), &successor).unwrap(),
            hold_until as f64
        );
    });
}
#[test]
fn parallel_plan_enqueues_each_step_and_discovers_once_after_the_last() {
    // Go HandleGeneratorResponse: SavePending, one item per step and no
    // discovery until shouldEnqueueDiscovery sees nothing pending.
    let store = Store::with_config("hash-max-listpack-value 262144\n");
    rt().block_on(async {
        seed(&store).await;
        let mut client = QueueClient::connect(&store.config).await.unwrap();
        let (_, owner) = started(&store, &mut client).await;
        let predecessor = owner.state().cur.clone();
        let mut c = store.connection();
        let run_at = client.server_time_ms().await.unwrap() + 1_500;
        let steps = [
            PlanStep {
                id: "a",
                wake: PlanWake::Run,
            },
            PlanStep {
                id: "b",
                wake: PlanWake::Run,
            },
            PlanStep {
                id: "nap",
                wake: PlanWake::SleepUntil(run_at),
            },
        ];
        let request = client
            .prepare_plan_continue(
                &owner,
                PlanBatch {
                    steps: &steps,
                    parent_outgoing: "",
                    negotiated_request_version: 2,
                },
            )
            .await
            .unwrap();
        assert_eq!(
            request.continuation_kind(),
            Some(ContinuationKind::ParallelPlan)
        );
        let outcome = client.apply(&request, &mut store.policy()).await;
        let QueueOutcome::Applied(result) = &outcome else {
            panic!("{outcome:?}")
        };
        let continuation = result.continuation.as_ref().unwrap();
        assert_eq!(continuation.successor, "planned");
        assert_eq!(continuation.has_pending, Some(true));
        assert_eq!(result.state.cur, predecessor);
        assert_eq!(result.state.exp, 0);
        let mut pending: Vec<String> = c.smembers(state_key("pending")).unwrap();
        pending.sort();
        assert_eq!(pending, ["a", "b", "nap"]);
        assert_eq!(c.hget::<_, _, String>(key("metadata"), "die").unwrap(), "1");
        assert_eq!(c.hget::<_, _, String>(key("metadata"), "rv").unwrap(), "2");
        assert!(!c.hexists::<_, _, bool>(key("items"), &predecessor).unwrap());
        assert_eq!(c.zcard::<_, usize>(key("run_index")).unwrap(), 3);
        let replay = client.apply(&request, &mut store.policy()).await;
        assert!(matches!(replay, QueueOutcome::Already(_)), "{replay:?}");

        // The two planned steps are claimable in either order; take the second
        // first and fail it, then complete the other.
        let mut finished = Vec::new();
        for error in [true, false] {
            let candidates = client.scan(ScanMode::Ready).await.unwrap();
            assert_eq!(candidates.len(), 2 - finished.len());
            let claim =
                prepared_claim(candidates.into_iter().last().unwrap(), &store, &mut client).await;
            let outcome = client.apply(&claim, &mut store.policy()).await;
            assert!(matches!(outcome, QueueOutcome::Applied(_)), "{outcome:?}");
            let replay = client.apply(&claim, &mut store.policy()).await;
            assert!(matches!(replay, QueueOutcome::Already(_)), "{replay:?}");
            let owner = claim.owner(&outcome).unwrap();
            // A renewal carries the lineage the sibling claim started.
            let renew = client.prepare_renew(&owner).await.unwrap();
            let outcome = client.apply(&renew, &mut store.policy()).await;
            assert!(matches!(outcome, QueueOutcome::Applied(_)), "{outcome:?}");
            let owner = renew.owner(&outcome).unwrap();
            let stored = item(&mut c, &owner.state().cur);
            let step = stored["data"]["payload"]["edge"]["gen"]
                .as_str()
                .unwrap()
                .to_owned();
            assert_eq!(stored["data"]["payload"]["edge"]["outgoing"], "$trigger");
            let request = prepare_variant(&mut client, error, &owner, facts(&step, br#""done""#))
                .await
                .unwrap();
            let outcome = client.apply(&request, &mut store.policy()).await;
            let QueueOutcome::Applied(result) = &outcome else {
                panic!("{outcome:?}")
            };
            let continuation = result.continuation.as_ref().unwrap();
            assert_eq!(continuation.successor, "pending");
            assert_eq!(continuation.has_pending, Some(true));
            let replay = client.apply(&request, &mut store.policy()).await;
            assert!(matches!(replay, QueueOutcome::Already(_)), "{replay:?}");
            assert!(
                !c.sismember::<_, _, bool>(state_key("pending"), &step)
                    .unwrap()
            );
            assert!(
                c.hexists::<_, _, bool>(state_key("actions"), &step)
                    .unwrap()
            );
            finished.push(step);
        }
        finished.sort();
        assert_eq!(finished, ["a", "b"]);
        // Only the parked sleep item is left: no discovery was enqueued.
        assert_eq!(c.zcard::<_, usize>(key("run_index")).unwrap(), 1);
        assert_eq!(c.hlen::<_, usize>(key("items")).unwrap(), 1);
        assert!(client.scan(ScanMode::Ready).await.unwrap().is_empty());

        tokio::time::sleep(std::time::Duration::from_millis(1_600)).await;
        let (_, _, owner) = claim(&store, &mut client).await;
        assert_eq!(
            item(&mut c, &owner.state().cur)["data"]["payload"]["edge"]["outgoing"],
            "nap"
        );
        let request = client
            .prepare_continue(&owner, facts("nap", b"null"))
            .await
            .unwrap();
        let outcome = client.apply(&request, &mut store.policy()).await;
        let QueueOutcome::Applied(result) = &outcome else {
            panic!("{outcome:?}")
        };
        assert_eq!(result.continuation.as_ref().unwrap().successor, "new");
        assert_eq!(c.scard::<_, usize>(state_key("pending")).unwrap(), 0);
        assert_eq!(c.hget::<_, _, String>(key("metadata"), "die").unwrap(), "0");
        assert_eq!(c.hlen::<_, usize>(key("items")).unwrap(), 1);
        assert_eq!(
            item(&mut c, &result.state.cur)["data"]["payload"]["edge"]["outgoing"],
            "nap"
        );
        assert_eq!(
            c.lrange::<_, Vec<String>>(state_key("stack"), 0, -1)
                .unwrap()
                .len(),
            3
        );
    });
}
#[test]
fn largest_parallel_plan_fits_the_journaled_operation() {
    let store = Store::with_config("hash-max-listpack-value 262144\n");
    rt().block_on(async {
        seed(&store).await;
        let mut client = QueueClient::connect(&store.config).await.unwrap();
        let (_, owner) = started(&store, &mut client).await;
        let ids: Vec<String> = (0..=MAX_PARALLEL_STEPS)
            .map(|n| format!("{n:040x}"))
            .collect();
        let steps: Vec<PlanStep> = ids
            .iter()
            .map(|id| PlanStep {
                id,
                wake: PlanWake::Run,
            })
            .collect();
        let batch = |steps| PlanBatch {
            steps,
            parent_outgoing: "",
            negotiated_request_version: 2,
        };
        assert!(
            client
                .prepare_plan_continue(&owner, batch(&steps))
                .await
                .is_err()
        );
        let request = client
            .prepare_plan_continue(&owner, batch(&steps[..MAX_PARALLEL_STEPS]))
            .await
            .unwrap();
        let outcome = client.apply(&request, &mut store.policy()).await;
        assert!(matches!(outcome, QueueOutcome::Applied(_)), "{outcome:?}");
        let (_, _, owner) = {
            let candidate = client.scan(ScanMode::Ready).await.unwrap().remove(0);
            let claim = prepared_claim(candidate, &store, &mut client).await;
            let outcome = client.apply(&claim, &mut store.policy()).await;
            assert!(matches!(outcome, QueueOutcome::Applied(_)), "{outcome:?}");
            let owner = claim.owner(&outcome).unwrap();
            (claim, outcome, owner)
        };
        assert!(
            store
                .connection()
                .hexists::<_, _, bool>(key("items"), &owner.state().cur)
                .unwrap()
        );
    });
}
fn oracle() -> Value {
    serde_json::from_str(include_str!("../fixtures/ordinary-continuation-go-v1.json")).unwrap()
}
fn go_vector(op: &str) -> Value {
    oracle()["queue"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["opcode"] == op)
        .unwrap()
        .clone()
}
fn continuation_mutation(request: &PreparedQueueOperation) -> Value {
    serde_json::from_str::<Value>(&request.stored().envelope().semantic.mutation).unwrap()["continuation"].clone()
}
fn go_successor(request: &PreparedQueueOperation) -> String {
    let m = continuation_mutation(request);
    let vector = go_vector_kind(
        request.continuation_kind() == Some(ContinuationKind::ErrorCheckpoint),
        m["opcode_id"].as_str().unwrap(),
    );
    vector["raw"]
        .as_str()
        .unwrap()
        .replace(
            "1700000000100",
            &m["generated"]["prepared_at_ms"].to_string(),
        )
        .replace(
            "11111111-1111-4111-8111-111111111111",
            m["generated"]["group"].as_str().unwrap(),
        )
        .replace("2222222222222222", m["generated"]["span"].as_str().unwrap())
        .replace(
            "33333333333333333333333333333333",
            m["generated"]["trace"].as_str().unwrap(),
        )
}
pub(super) fn go_lua(name: &str) -> String {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../pkg/execution/state/redis_state/lua");
    let mut raw = fs::read_to_string(root.join(name)).unwrap();
    let includes: Vec<String> = raw
        .lines()
        .filter_map(|s| {
            s.trim()
                .strip_prefix("-- $include(")
                .and_then(|s| s.strip_suffix(')'))
                .map(str::to_owned)
        })
        .collect();
    for file in includes {
        raw = raw.replace(
            &format!("-- $include({file})"),
            &fs::read_to_string(root.join("includes").join(file)).unwrap(),
        );
    }
    raw
}
pub(super) fn clone_go_state(from: &Store, into: &Store) {
    let mut from = from.connection();
    let mut into = into.connection();
    for (key, bytes) in dumps(&mut from) {
        if key.contains(":native:run:") {
            continue;
        }
        let expiry: i64 = redis::cmd("PEXPIRETIME")
            .arg(&key)
            .query(&mut from)
            .unwrap();
        let mut cmd = redis::cmd("RESTORE");
        cmd.arg(key)
            .arg(if expiry < 0 { 0 } else { expiry })
            .arg(bytes);
        if expiry >= 0 {
            cmd.arg("ABSTTL");
        }
        cmd.query::<()>(&mut into).unwrap();
    }
}
pub(super) fn go_snapshot(store: &Store) -> BTreeMap<String, Value> {
    snap(&mut store.connection())
        .into_iter()
        .filter(|(k, _)| !k.contains(":native:run:"))
        .collect()
}
pub(super) fn go_save(c: &mut redis::Connection, op: &str, out: &str, delta: i64) -> Vec<i64> {
    redis::cmd("EVAL")
        .arg(SAVE_LUA)
        .arg(5)
        .arg(state_key("actions"))
        .arg(key("metadata"))
        .arg(state_key("stack"))
        .arg(state_key("inputs"))
        .arg(state_key("pending"))
        .arg(op)
        .arg(out)
        .arg(delta)
        .query(c)
        .unwrap()
}
fn go_commit(
    store: &Store,
    request: &PreparedQueueOperation,
    predecessor: &str,
    predecessor_kind: &str,
    out: &str,
) -> Vec<i64> {
    let mut c = store.connection();
    let m = continuation_mutation(request);
    let op = m["opcode_id"].as_str().unwrap();
    let error = request.continuation_kind() == Some(ContinuationKind::ErrorCheckpoint);
    let v = go_vector_kind(error, op);
    let result = go_save(&mut c, op, out, m["metadata_delta"].as_i64().unwrap());
    // Method-level SaveStep is executed; caller return-before-enqueue is source-inspected.
    if error && result == [-1] {
        return result;
    }
    let rv: String = c.hget(key("metadata"), "rv").unwrap();
    let sat: String = c.hget(key("metadata"), "sat").unwrap();
    let _: i64 = redis::cmd("EVAL")
        .arg(go_lua("updateMetadata.lua"))
        .arg(1)
        .arg(key("metadata"))
        .arg("0")
        .arg(if rv == "-1" {
            m["negotiated_rv"].to_string()
        } else {
            rv
        })
        .arg(sat)
        .arg("0")
        .query(&mut c)
        .unwrap();
    let queue_id = v["id"].as_str().unwrap();
    let now = m["generated"]["prepared_at_ms"].as_i64().unwrap();
    let qkeys = [
        key("items"),
        key("partitions"),
        key("global"),
        key("accounts"),
        key("account_partitions"),
        v["seen"].as_str().unwrap().into(),
        key("ready"),
        "{queue}:backlog:sorted:-".into(),
        "{queue}:backlogs".into(),
        "{queue}:shadow:sorted".into(),
        "{queue}:shadow:sorted:".into(),
        "{queue}:shadows".into(),
        "{queue}:accounts:shadows:sorted".into(),
        format!("{{queue}}:accounts:{ACCOUNT}:shadows:sorted"),
        "{queue}:backlog:sorted:-".into(),
        "{queue}:normalize:-".into(),
        format!("{{queue}}:normalize:accounts:{ACCOUNT}:sorted"),
        "{queue}:normalize:sorted".into(),
        "{queue}:singleton-run:01HF7YAT000000000000000001".into(),
        "{queue}:singleton:-".into(),
        key("run_index"),
        format!("{{queue}}:queue:status:{FN}:in-progress"),
    ];
    let partition =
        format!(r#"{{"id":"{FN}","wid":"{FN}","aID":"{ACCOUNT}","last":0,"forceAtMS":0}}"#);
    let enqueue_result: i64 = redis::cmd("EVAL")
        .arg(ENQUEUE_LUA)
        .arg(qkeys.len())
        .arg(&qkeys)
        .arg(go_successor(request))
        .arg(queue_id)
        .arg(v["score"].as_i64().unwrap())
        .arg(now / 1000)
        .arg(now)
        .arg(partition)
        .arg(FN)
        .arg(ACCOUNT)
        .arg("01HF7YAT000000000000000001")
        .arg("0")
        .arg(r#"{"fv":0}"#)
        .arg("{}")
        .arg("")
        .arg("")
        .query(&mut c)
        .unwrap();
    assert!(
        enqueue_result == 0 || enqueue_result == 1,
        "Go enqueue: {enqueue_result}"
    );
    let backlog = if predecessor_kind == "start" {
        v["predecessor_backlog"].as_str().unwrap()
    } else {
        v["successor_backlog"].as_str().unwrap()
    };
    let keys = [
        key("items"),
        key("partitions"),
        key("scavenger"),
        key("ready"),
        key("global"),
        key("accounts"),
        key("account_partitions"),
        "{queue}:shadows".into(),
        "{queue}:backlogs".into(),
        backlog.into(),
        format!("{{queue}}:shadow:sorted:{FN}"),
        "{queue}:shadow:sorted".into(),
        "{queue}:accounts:shadows:sorted".into(),
        format!("{{queue}}:accounts:{ACCOUNT}:shadows:sorted"),
        v["normalize"].as_str().unwrap().into(),
        format!("{{queue}}:queue:seen:{predecessor}"),
        "{queue}:singleton-run:01HF7YAT000000000000000001".into(),
        key("partition_scavenger"),
        format!("{{queue}}:queue:item:peek:{predecessor}"),
        key("run_index"),
        format!(
            "{{queue}}:queue:status:{FN}:{}",
            if predecessor_kind == "start" {
                "start"
            } else {
                "in-progress"
            }
        ),
    ];
    let ack: i64 = redis::cmd("EVAL")
        .arg(go_lua("queue/dequeue.lua"))
        .arg(keys.len())
        .arg(&keys)
        .arg(predecessor)
        .arg(FN)
        .arg(backlog.strip_prefix("{queue}:backlog:sorted:").unwrap())
        .arg(ACCOUNT)
        .arg("01HF7YAT000000000000000001")
        .arg(3600)
        .query(&mut c)
        .unwrap();
    assert_eq!(ack, 0);
    result
}

#[test]
fn go_effect_matrix_preserves_first_save_input_and_viable_successor_bytes() {
    for save in ["new", "same", "different"] {
        for collision in ["new", "viable", "seen", "foreign", "self"] {
            let store = Store::with_config("hash-max-listpack-value 262144\n");
            let oracle_store = Store::with_config("hash-max-listpack-value 262144\n");
            rt().block_on(async {
                let schedule = seed(&store).await;
                let mut client = QueueClient::connect(&store.config).await.unwrap();
                let (_, mut owner) = started(&store, &mut client).await;
                let op = if collision == "self" {
                    "self"
                } else {
                    "matrix"
                };
                if collision == "self" {
                    let first = client
                        .prepare_continue(&owner, facts(op, b"null"))
                        .await
                        .unwrap();
                    assert!(matches!(
                        client.apply(&first, &mut store.policy()).await,
                        QueueOutcome::Applied(_)
                    ));
                    owner = claim(&store, &mut client).await.2;
                }
                let mut c = store.connection();
                // Seed the three SaveStep dispositions as actual Go state. The
                // self-collision row starts from a naturally advanced edge; the
                // action fixture is then independently varied, not a supplied
                // continuation decision or positive proof.
                let _: usize = c.hdel(state_key("actions"), op).unwrap();
                let _: usize = c.del(state_key("stack")).unwrap();
                let _: usize = c.hset(key("metadata"), "step_count", 0).unwrap();
                let _: usize = c.hset(key("metadata"), "state_size", 1000).unwrap();
                let _: usize = c.hset(key("metadata"), "metadata_size", 0).unwrap();
                let _: usize = c.hset(state_key("inputs"), op, "retained input").unwrap();
                let _: usize = c.sadd(state_key("pending"), op).unwrap();
                let expected = r#"{"data":{"n":9007199254740993,"same":1.00,"same":1e3}}"#;
                if save != "new" {
                    go_save(
                        &mut c,
                        op,
                        if save == "same" {
                            expected
                        } else {
                            r#"{"data":"first-wins"}"#
                        },
                        13,
                    );
                }
                let initial = client
                    .prepare_continue(
                        &owner,
                        facts(op, br#" {"n":9007199254740993,"same":1.00,"same":1e3} "#),
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    initial
                        .stored()
                        .envelope()
                        .semantic
                        .prepared_successor
                        .as_deref(),
                    Some(go_successor(&initial).as_str())
                );
                let vector = go_vector(op);
                let successor = vector["id"].as_str().unwrap();
                let mut existing = None;
                match collision {
                    "viable" => {
                        let mut raw: Value = serde_json::from_str(&go_successor(&initial)).unwrap();
                        raw["data"]["groupID"] = json!("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa");
                        raw["at"] = json!(raw["at"].as_i64().unwrap() - 27);
                        raw["wt"] = json!(raw["wt"].as_i64().unwrap() - 27);
                        raw["eat"] = json!(raw["eat"].as_i64().unwrap() - 27);
                        raw["data"]["metadata"]["user-otel-ctx"] =
                            json!("retained unrelated trace");
                        let raw = raw.to_string();
                        existing = Some(raw.clone());
                        let _: () = c
                            .set_ex(vector["seen"].as_str().unwrap(), "viable-marker", 55)
                            .unwrap();
                        let _: () = c
                            .set_ex(vector["peek"].as_str().unwrap(), "retained-peek", 55)
                            .unwrap();
                        let _: usize = c.hset(key("items"), successor, &raw).unwrap();
                        for k in [
                            key("ready"),
                            key("run_index"),
                            format!("{{queue}}:queue:status:{FN}:in-progress"),
                        ] {
                            let _: usize = c.zadd(k, successor, 1700000000000_i64).unwrap();
                        }
                    }
                    "seen" => {
                        let _: () = c
                            .set_ex(vector["seen"].as_str().unwrap(), "foreign-marker", 55)
                            .unwrap();
                    }
                    "foreign" => {
                        let mut raw: Value = serde_json::from_str(&go_successor(&initial)).unwrap();
                        raw["data"]["identifier"]["runID"] = json!("01HF7YAT000000000000000099");
                        let raw = raw.to_string();
                        existing = Some(raw.clone());
                        let _: usize = c.hset(key("items"), successor, &raw).unwrap();
                    }
                    _ => {}
                }
                let request = client
                    .prepare_continue(
                        &owner,
                        facts(op, br#" {"n":9007199254740993,"same":1.00,"same":1e3} "#),
                    )
                    .await
                    .unwrap();
                clone_go_state(&store, &oracle_store);
                let go_result = go_commit(
                    &oracle_store,
                    &request,
                    owner.item_id(),
                    if collision == "self" { "edge" } else { "start" },
                    expected,
                );
                assert_eq!(
                    go_result[0],
                    match save {
                        "new" => 0,
                        "same" => -2,
                        _ => -1,
                    }
                );
                let outcome = client.apply(&request, &mut store.policy()).await;
                let result = match &outcome {
                    QueueOutcome::Applied(r) => r,
                    _ => panic!("{save}/{collision}: {outcome:?}"),
                };
                let detail = result.continuation.as_ref().unwrap();
                assert_eq!(detail.save, save);
                assert_eq!(detail.has_pending, Some(false));
                assert_eq!(
                    go_snapshot(&store),
                    go_snapshot(&oracle_store),
                    "{save}/{collision}"
                );
                assert_eq!(
                    c.hget::<_, _, String>(state_key("inputs"), op).unwrap(),
                    "retained input"
                );
                assert_eq!(
                    c.lrange::<_, Vec<String>>(state_key("stack"), 0, -1)
                        .unwrap(),
                    vec![op]
                );
                assert_eq!(
                    c.hget::<_, _, u64>(key("metadata"), "step_count").unwrap(),
                    1
                );
                assert_eq!(
                    c.hget::<_, _, i64>(key("metadata"), "metadata_size")
                        .unwrap(),
                    if save == "new" { 7 } else { 13 }
                );
                assert_eq!(result.state.exp, 0);
                assert!(request.owner(&outcome).is_none());
                let expiry: i64 = redis::cmd("PEXPIRETIME")
                    .arg(format!("{{queue}}:queue:seen:{}", owner.item_id()))
                    .query(&mut c)
                    .unwrap();
                let now = client.server_time_ms().await.unwrap();
                assert!(expiry > now + 3_599_000 && expiry <= now + 3_600_000);
                if let Some(raw) = existing {
                    assert_eq!(
                        c.hget::<_, _, String>(key("items"), successor).unwrap(),
                        raw
                    );
                }
                if matches!(collision, "self" | "seen" | "foreign") {
                    assert_eq!(result.state.phase, "blocked");
                    assert!(result.state.cur.is_empty());
                    assert!(result.item_sha1.is_none() && result.generation.is_none());
                    assert_eq!(
                        detail.blocked_reason.as_deref(),
                        Some("duplicate_no_viable_successor")
                    );
                } else {
                    assert_eq!(result.state.cur, successor);
                }
                let before = dumps(&mut c);
                let replay = client.apply(&request, &mut store.policy()).await;
                assert_eq!(
                    replay,
                    QueueOutcome::Already(result.clone()),
                    "{save}/{collision}"
                );
                assert_eq!(before, dumps(&mut c));
                if result.state.phase == "blocked" {
                    let mut a = ScheduleClient::connect(&store.config).await.unwrap();
                    let env = ClaimEnvelope::new(
                        uuid::Uuid::new_v4().to_string(),
                        a.server_time_ms().await.unwrap() + 30000,
                    )
                    .unwrap();
                    assert_eq!(
                        a.apply(&schedule, &env, &mut store.policy()).await,
                        ScheduleOutcome::Already {
                            phase: "blocked".into()
                        }
                    );
                    let mut ai = native_step_state::schedule_inspect::ScheduleInspector::connect(
                        &store.config,
                    )
                    .await
                    .unwrap();
                    assert!(matches!(
                        ai.inspect_prepared(&schedule, None).await.unwrap(),
                        native_step_state::schedule_inspect::Inspection::Proven(_)
                    ));
                } else {
                    replay_schedule(&store, &schedule).await;
                }
            });
        }
    }
}

#[test]
fn raw_go_output_tokens_use_one_native_sql_codec_and_real_store_without_number_decoding() {
    type RawCase = (String, String, Option<Vec<u8>>, String, bool);
    let mut cases: Vec<RawCase> = oracle()["raw_cases"]
        .as_array()
        .unwrap()
        .iter()
        .map(|case| {
            let name = case["name"].as_str().unwrap().to_owned();
            let admitted = !matches!(name.as_str(), "depth10000");
            (
                name,
                "raw".into(),
                Some(case["data"].as_str().unwrap().as_bytes().to_vec()),
                case["output"].as_str().unwrap().to_owned(),
                admitted,
            )
        })
        .collect();
    // Reuse accepted actual Go response/output fixtures through the real SDK
    // decoder. This covers the decoded-facts -> journal -> persistence bridge,
    // while the existing output_bridge suite owns pure formatting behavior.
    let existing: Value = serde_json::from_str(include_str!(
        "../../../sdk-transport/tests/fixtures/response-v1/go-oracles.json"
    ))
    .unwrap();
    for name in [
        "raw-data",
        "lower-op",
        "opts-invalid-input-ignored",
        "unicode-whitespace",
    ] {
        let case = existing["Generators"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["Name"] == name)
            .unwrap();
        let decoded =
            sdk_transport::sdk_response::decode(sdk_transport::sdk_http::SdkHttpResponse {
                status: 206,
                body: case["Body"].as_str().unwrap().as_bytes().to_vec(),
                sdk_version: Some("inngest-js:v3.0.0".into()),
                request_version: 0,
                is_sdk: true,
                no_retry: false,
                retry_after: None,
                retry_at_ms: None,
                content_type: Some("application/json".into()),
            })
            .unwrap();
        let sdk_transport::sdk_response::SdkDisposition::StepRun(op) = decoded.disposition else {
            panic!("{name}")
        };
        cases.push((
            name.into(),
            op.id,
            op.data.map(|d| d.get().as_bytes().to_vec()),
            case["Ops"][0]["Output"].as_str().unwrap().to_owned(),
            true,
        ));
    }
    for (name, id, data, expected, admitted) in cases {
        let store = Store::with_config("hash-max-listpack-value 262144\n");
        rt().block_on(async {
            seed(&store).await;
            let mut client = QueueClient::connect(&store.config).await.unwrap();
            let (_, owner) = started(&store, &mut client).await;
            let before = dumps(&mut store.connection());
            let result = client
                .prepare_continue(
                    &owner,
                    OrdinaryStepRun {
                        id: &id,
                        raw_data: data.as_deref(),
                        negotiated_request_version: 0,
                        metadata_delta: 0,
                    },
                )
                .await;
            if !admitted {
                assert!(matches!(result, Err(PrepareError::Invalid)), "{name}");
                assert_eq!(before, dumps(&mut store.connection()));
                return;
            }
            let request = result.unwrap();
            assert_eq!(
                request.stored().envelope().semantic.saved_output.as_deref(),
                Some(expected.as_str()),
                "{name}"
            );
            let loaded =
                PreparedQueueOperation::from_bytes(request.as_bytes(), request.digest()).unwrap();
            assert_eq!(loaded.as_bytes(), request.as_bytes());
            assert_eq!(loaded.stored(), request.stored());
            assert_eq!(
                before,
                dumps(&mut store.connection()),
                "preparation wrote raw state"
            );
            let result = client.apply(&loaded, &mut store.policy()).await;
            assert!(
                matches!(result, QueueOutcome::Applied(_)),
                "{name}: {result:?}"
            );
            assert_eq!(
                store
                    .connection()
                    .hget::<_, _, String>(state_key("actions"), &id)
                    .unwrap(),
                expected
            );
            let before = dumps(&mut store.connection());
            let mut inspector = OperationInspector::connect(&store.config).await.unwrap();
            assert!(matches!(
                inspector.inspect_operation(loaded.stored()).await.unwrap(),
                OperationInspection::Proven(_)
            ));
            assert_eq!(before, dumps(&mut store.connection()));
        });
    }
}

#[test]
fn unsupported_topology_blocks_only_native_lineage_and_preserves_actual_go_pending_answer() {
    for error in [false, true] {
        for case in [
            "same_target_pending",
            "different_target_pending",
            "new_unrelated_pending",
            "same_unrelated_pending",
            "leased_successor",
            "leased_foreign_successor",
            "foreign_mismatched_id",
            "malformed_successor",
            "decimal_successor",
            "duplicate_successor_key",
            "orphan_successor_ready",
            "orphan_successor_status",
            "orphan_successor_scavenger",
            "extra_run_member",
            "wrong_action_type",
            "wrong_input_type",
            "wrong_stack_type",
            "wrong_pending_type",
            "wrong_successor_seen_type",
            "actual_start_backlog",
            "actual_normalize",
            "state_overflow",
            "state_underflow",
            "metadata_overflow",
            "step_overflow",
            "stack_capacity",
            "ai_profile",
        ] {
            let store = Store::with_config("hash-max-listpack-value 262144\n");
            rt().block_on(async {
                let schedule = seed(&store).await;
                let mut client = QueueClient::connect(&store.config).await.unwrap();
                let (_, owner) = started(&store, &mut client).await;
                let mut c = store.connection();
                let vector = go_vector_kind(error, "matrix");
                let successor = vector["id"].as_str().unwrap();
                let valid = prepare_variant(&mut client, error, &owner, facts("matrix", b"true"))
                    .await
                    .unwrap();
                match case {
                    "same_target_pending"
                    | "same_unrelated_pending"
                    | "different_target_pending" => {
                        go_save(
                            &mut c,
                            "matrix",
                            if case == "different_target_pending" {
                                r#"{"data":false}"#
                            } else {
                                if error {
                                    r#"{"error":null}"#
                                } else {
                                    r#"{"data":true}"#
                                }
                            },
                            0,
                        );
                        let _: usize = c
                            .sadd(
                                state_key("pending"),
                                if case == "same_unrelated_pending" {
                                    "unrelated"
                                } else {
                                    "matrix"
                                },
                            )
                            .unwrap();
                    }
                    "new_unrelated_pending" => {
                        let _: usize = c.sadd(state_key("pending"), "unrelated").unwrap();
                    }
                    "leased_successor"
                    | "leased_foreign_successor"
                    | "foreign_mismatched_id"
                    | "malformed_successor"
                    | "decimal_successor"
                    | "duplicate_successor_key" => {
                        let mut raw = go_successor(&valid);
                        if matches!(case, "leased_successor" | "leased_foreign_successor") {
                            let mut v: Value = serde_json::from_str(&raw).unwrap();
                            v["leaseID"] = json!(owner.state().lease);
                            if case == "leased_foreign_successor" {
                                v["data"]["identifier"]["runID"] =
                                    json!("01HF7YAT000000000000000099");
                            }
                            raw = v.to_string();
                        }
                        if case == "foreign_mismatched_id" {
                            let mut v: Value = serde_json::from_str(&raw).unwrap();
                            v["id"] = json!("mismatch");
                            v["data"]["identifier"]["runID"] = json!("01HF7YAT000000000000000099");
                            raw = v.to_string();
                        }
                        if case == "malformed_successor" {
                            raw = "{bad".into();
                        }
                        if case == "decimal_successor" {
                            raw = raw.replace("\"genID\":1", "\"genID\":1.0");
                        }
                        if case == "duplicate_successor_key" {
                            raw = raw.replacen("{", r#"{"genID":1,"#, 1);
                        }
                        let _: usize = c.hset(key("items"), successor, raw).unwrap();
                        for k in [
                            key("ready"),
                            key("run_index"),
                            format!("{{queue}}:queue:status:{FN}:in-progress"),
                        ] {
                            let _: usize = c.zadd(k, successor, 1700000000000_i64).unwrap();
                        }
                    }
                    "orphan_successor_ready"
                    | "orphan_successor_status"
                    | "orphan_successor_scavenger" => {
                        let k = match case {
                            "orphan_successor_ready" => key("ready"),
                            "orphan_successor_scavenger" => key("partition_scavenger"),
                            _ => format!("{{queue}}:queue:status:{FN}:in-progress"),
                        };
                        let _: usize = c.zadd(k, successor, 1700000000000_i64).unwrap();
                    }
                    "extra_run_member" => {
                        let _: usize = c
                            .zadd(key("run_index"), "extra-work", 1700000000042_i64)
                            .unwrap();
                    }
                    "actual_start_backlog" => {
                        let _: usize = c
                            .zadd(
                                vector["predecessor_backlog"].as_str().unwrap(),
                                owner.item_id(),
                                1,
                            )
                            .unwrap();
                    }
                    "actual_normalize" => {
                        let _: usize = c
                            .zadd(
                                vector["normalize"].as_str().unwrap(),
                                format!("fn:{FN}:start"),
                                1,
                            )
                            .unwrap();
                    }
                    "state_overflow" => {
                        let _: usize = c.hset(key("metadata"), "state_size", 33554432).unwrap();
                    }
                    "state_underflow" => {
                        let _: usize = c.hset(key("metadata"), "state_size", 0).unwrap();
                        let _: usize = c
                            .hset(state_key("inputs"), "matrix", "long retained input")
                            .unwrap();
                    }
                    "metadata_overflow" => {
                        let _: usize = c
                            .hset(key("metadata"), "metadata_size", 9007199254740991_i64)
                            .unwrap();
                    }
                    "step_overflow" => {
                        let _: usize = c.hset(key("metadata"), "step_count", 2147483647).unwrap();
                    }
                    "stack_capacity" => {
                        let mut pipeline = redis::pipe();
                        for n in 0..native_step_state::MAX_STEP_COUNT {
                            pipeline
                                .cmd("EVAL")
                                .arg(SAVE_LUA)
                                .arg(5)
                                .arg(state_key("actions"))
                                .arg(key("metadata"))
                                .arg(state_key("stack"))
                                .arg(state_key("inputs"))
                                .arg(state_key("pending"))
                                .arg(format!("done-{n}"))
                                .arg(r#"{"data":null}"#)
                                .arg(0)
                                .ignore();
                        }
                        pipeline.query::<()>(&mut c).unwrap();
                        assert_eq!(
                            c.llen::<_, usize>(state_key("stack")).unwrap(),
                            native_step_state::MAX_STEP_COUNT
                        );
                        assert_eq!(
                            c.hget::<_, _, usize>(key("metadata"), "step_count")
                                .unwrap(),
                            native_step_state::MAX_STEP_COUNT
                        );
                    }
                    "ai_profile" => {
                        let _: usize = c.hset(key("metadata"), "hasAI", "true").unwrap();
                    }
                    _ => {
                        let k = match case {
                            "wrong_action_type" => state_key("actions"),
                            "wrong_input_type" => state_key("inputs"),
                            "wrong_stack_type" => state_key("stack"),
                            "wrong_pending_type" => state_key("pending"),
                            _ => vector["seen"].as_str().unwrap().into(),
                        };
                        let _: usize = c.del(&k).unwrap();
                        if case == "wrong_successor_seen_type" {
                            let _: usize = c.hset(k, "wrong", "type").unwrap();
                        } else {
                            let _: () = c.set(k, "wrong-type").unwrap();
                        }
                    }
                }
                let go_pending = if case.contains("pending") && !case.starts_with("wrong") {
                    let independent = Store::with_config("hash-max-listpack-value 262144\n");
                    clone_go_state(&store, &independent);
                    let answer = go_save(
                        &mut independent.connection(),
                        "matrix",
                        if error {
                            r#"{"error":null}"#
                        } else {
                            r#"{"data":true}"#
                        },
                        7,
                    );
                    Some(match answer.as_slice() {
                        [-2, n] => *n == 1,
                        [1] => true,
                        _ => false,
                    })
                } else {
                    None
                };
                let before = go_snapshot(&store);
                let request = prepare_variant(&mut client, error, &owner, facts("matrix", b"true"))
                    .await
                    .unwrap();
                assert_eq!(before, go_snapshot(&store), "prepare: {case}");
                let outcome = client.apply(&request, &mut store.policy()).await;
                let r = match &outcome {
                    QueueOutcome::Applied(r) => r,
                    _ => panic!("{case}: {outcome:?}"),
                };
                assert_eq!(r.state.phase, "blocked", "{case}");
                assert_eq!(r.state.cur, owner.item_id(), "{case}");
                assert_eq!(r.state.exp, owner.state().exp);
                assert_eq!(
                    r.item_sha1.as_deref(),
                    Some(
                        sha1_smol::Sha1::from(
                            c.hget::<_, _, Vec<u8>>(key("items"), owner.item_id())
                                .unwrap()
                        )
                        .digest()
                        .to_string()
                        .as_str()
                    )
                );
                let detail = r.continuation.as_ref().unwrap();
                assert_eq!(detail.successor, "not_applied");
                if let Some(go_pending) = go_pending {
                    assert_eq!(detail.has_pending, Some(go_pending), "{case}");
                }
                assert_eq!(before, go_snapshot(&store), "Go effects changed: {case}");
                assert!(
                    store.policy().0.exists(),
                    "missing durable shared block: {case}"
                );
                assert!(request.owner(&outcome).is_none());
                assert!(
                    !client
                        .authorize_http(&owner, &mut store.policy())
                        .await
                        .unwrap()
                );
                let mut inspector = OperationInspector::connect(&store.config).await.unwrap();
                let before = dumps(&mut c);
                assert!(
                    matches!(
                        inspector.inspect_operation(request.stored()).await.unwrap(),
                        OperationInspection::Proven(_)
                    ),
                    "{case}"
                );
                assert_eq!(before, dumps(&mut c));
                let mut a =
                    native_step_state::schedule_inspect::ScheduleInspector::connect(&store.config)
                        .await
                        .unwrap();
                assert!(
                    matches!(
                        a.inspect_prepared(&schedule, None).await.unwrap(),
                        native_step_state::schedule_inspect::Inspection::Proven(_)
                    ),
                    "{case}"
                );
            });
        }
    }
}

#[test]
fn metadata_negotiation_reset_and_owner_delta_follow_actual_loaded_go_configuration() {
    for error in [false, true] {
        for (rv, die, response, expected_rv, expected_die) in [
            (-1, "false", 0, "0", "0"),
            (-1, "true", 1, "1", "1"),
            (-1, "true", 2, "2", "0"),
            (1, "true", 2, "1", "true"),
            (2, "true", 0, "2", "0"),
            (2, "false", 0, "2", "false"),
            (-1, "false", 2147483647, "2147483647", "0"),
            (-1, "false", -1, "-1", "0"),
        ] {
            for delta in [-17, 0, 23] {
                let store = Store::with_config("hash-max-listpack-value 262144\n");
                rt().block_on(async {
                    seed(&store).await;
                    let mut client = QueueClient::connect(&store.config).await.unwrap();
                    let (_, owner) = started(&store, &mut client).await;
                    let mut c = store.connection();
                    let _: usize = c.hset(key("metadata"), "rv", rv).unwrap();
                    let _: usize = c.hset(key("metadata"), "die", die).unwrap();
                    let sat: String = c.hget(key("metadata"), "sat").unwrap();
                    let request = prepare_variant(
                        &mut client,
                        error,
                        &owner,
                        OrdinaryStepRun {
                            id: "matrix",
                            raw_data: Some(b"null"),
                            negotiated_request_version: response,
                            metadata_delta: delta,
                        },
                    )
                    .await
                    .unwrap();
                    let outcome = client.apply(&request, &mut store.policy()).await;
                    assert!(matches!(outcome, QueueOutcome::Applied(_)), "{outcome:?}");
                    assert_eq!(
                        c.hget::<_, _, String>(key("metadata"), "rv").unwrap(),
                        expected_rv
                    );
                    assert_eq!(
                        c.hget::<_, _, String>(key("metadata"), "die").unwrap(),
                        expected_die
                    );
                    assert_eq!(c.hget::<_, _, String>(key("metadata"), "sat").unwrap(), sat);
                    assert_eq!(
                        c.hget::<_, _, i64>(key("metadata"), "metadata_size")
                            .unwrap(),
                        delta.max(0)
                    );
                });
            }
        }
    }
}

#[test]
fn lost_continue_ack_binds_exact_wire_and_survives_successor_progress_without_double_save() {
    for error in [false, true] {
        let store = Store::with_config("hash-max-listpack-value 262144\n");
        rt().block_on(async {
            let schedule = seed(&store).await;
            let mut client = QueueClient::connect(&store.config).await.unwrap();
            let (_, owner) = started(&store, &mut client).await;
            let request = prepare_variant(&mut client, error, &owner, facts("first", b"true"))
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
            assert_eq!(n, 31);
            assert_eq!(sent[3 + n], request.as_bytes());
            assert_eq!(sent[4 + n], request.digest().as_bytes());
            let loaded = PreparedQueueOperation::from_bytes(
                &sent[3 + n],
                std::str::from_utf8(&sent[4 + n]).unwrap(),
            )
            .unwrap();
            let (_, _, successor) = claim(&store, &mut client).await;
            assert!(
                client
                    .authorize_http(&successor, &mut store.policy())
                    .await
                    .unwrap()
            );
            let next = prepare_variant(&mut client, error, &successor, facts("second", b"false"))
                .await
                .unwrap();
            assert!(matches!(
                client.apply(&next, &mut store.policy()).await,
                QueueOutcome::Applied(_)
            ));
            let before = dumps(&mut store.connection());
            let mut inspector = OperationInspector::connect(&store.config).await.unwrap();
            let proof = match inspector.inspect_operation(loaded.stored()).await.unwrap() {
                OperationInspection::Proven(p) => p,
                other => panic!("{other:?}"),
            };
            assert_eq!(proof.operation(), request.stored());
            assert_eq!(proof.result().state.exp, 0);
            assert_eq!(
                client.apply(&loaded, &mut store.policy()).await,
                QueueOutcome::Already(proof.result().clone())
            );
            assert_eq!(before, dumps(&mut store.connection()));
            let mut c = store.connection();
            assert_eq!(
                c.lrange::<_, Vec<String>>(state_key("stack"), 0, -1)
                    .unwrap(),
                ["first", "second"]
            );
            assert_eq!(
                c.hget::<_, _, usize>(key("metadata"), "step_count")
                    .unwrap(),
                2
            );
            let receipt: String = c
                .hget(key("native"), format!("op:{}", request.id()))
                .unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(&receipt).unwrap()["digest"],
                request.digest()
            );
            replay_schedule(&store, &schedule).await;
        });
    }
}

#[test]
fn partial_continue_errors_leave_no_receipt_and_persistently_close_the_shared_queue() {
    for error in [false, true] {
        for marker in [
            "redis.call('HSET',KEYS[13],'state_size',decimal(plan.next_size),'step_count',decimal(plan.next_count))",
            "redis.call('HSET',KEYS[14],c.opcode_id,e.semantic.saved_output)",
            "redis.call('HSET',KEYS[2],c.successor_id,plan.raw)",
            "redis.call('HDEL',KEYS[2],w.item_id)",
            "redis.call('HSET',KEYS[1],'phase',state.phase,'cur',state.cur,'epoch',decimal(state.epoch),'tok',state.tok,'exp',decimal(state.exp),'lease',state.lease,'last_op',w.id)",
        ] {
            let store = Store::with_config("hash-max-listpack-value 262144\n");
            rt().block_on(async {
                let schedule = seed(&store).await;
                let mut client = QueueClient::connect(&store.config).await.unwrap();
                let (_, owner) = started(&store, &mut client).await;
                let request = prepare_variant(&mut client, error, &owner, facts("first", b"true"))
                    .await
                    .unwrap();
                let before = go_snapshot(&store);
                let relay = Relay::new(store.config.address, Fault::PostWriteAt(marker));
                let mut faulty = relay.client(&store).await;
                assert_eq!(
                    faulty.apply(&request, &mut store.policy()).await,
                    QueueOutcome::Unknown {
                        reason: UnknownReason::ScriptError
                    }
                );
                assert!(
                    String::from_utf8_lossy(&relay.observed())
                        .contains("unexpected postwrite fault")
                );
                assert_ne!(
                    before,
                    go_snapshot(&store),
                    "fault failed to reach effects: {marker}"
                );
                let mut c = store.connection();
                assert!(
                    !c.hexists::<_, _, bool>(key("native"), format!("op:{}", request.id()))
                        .unwrap()
                );
                assert!(store.policy().0.exists());
                let before = dumps(&mut c);
                let mut inspector = OperationInspector::connect(&store.config).await.unwrap();
                assert!(
                    matches!(
                        inspector.inspect_operation(request.stored()).await.unwrap(),
                        OperationInspection::Uncertain
                    ),
                    "{marker}"
                );
                assert_eq!(before, dumps(&mut c));
                let mut fresh = QueueClient::connect(&store.config).await.unwrap();
                assert_eq!(
                    fresh.apply(&request, &mut store.policy()).await,
                    QueueOutcome::Blocked
                );
                let mut a = ScheduleClient::connect(&store.config).await.unwrap();
                let env = ClaimEnvelope::new(
                    uuid::Uuid::new_v4().to_string(),
                    a.server_time_ms().await.unwrap() + 30000,
                )
                .unwrap();
                assert_eq!(
                    a.apply(&schedule, &env, &mut store.policy()).await,
                    ScheduleOutcome::Blocked
                );
                assert_eq!(before, dumps(&mut c));
            });
        }
    }
}

fn shortened(request: &PreparedQueueOperation, deadline: i64) -> PreparedQueueOperation {
    let mut e = request.stored().envelope().clone();
    e.send_deadline_ms = deadline;
    let stored = StoredOperation::new(e).unwrap();
    PreparedQueueOperation::from_bytes(stored.as_bytes(), stored.sha256()).unwrap()
}
#[test]
fn expired_continue_retires_by_capture_projection_only_after_owner_expiry_and_never_transplants_output()
 {
    for error in [false, true] {
        let store = Store::with_config("hash-max-listpack-value 262144\n");
        rt().block_on(async {
            let schedule = seed(&store).await;
            let mut client = QueueClient::connect(&store.config).await.unwrap();
            let (initial_claim, _, owner) = claim(&store, &mut client).await;
            let start = client.prepare_mark_started(&owner).await.unwrap();
            assert!(matches!(
                client.apply(&start, &mut store.policy()).await,
                QueueOutcome::Applied(_)
            ));
            let committed = prepare_variant(&mut client, error, &owner, facts("first", b"true"))
                .await
                .unwrap();
            assert!(matches!(
                client.apply(&committed, &mut store.policy()).await,
                QueueOutcome::Applied(_)
            ));
            let (successor_claim, _, successor) = claim(&store, &mut client).await;
            let renew = client.prepare_renew(&successor).await.unwrap();
            let outcome = client.apply(&renew, &mut store.policy()).await;
            let current = renew.owner(&outcome).unwrap();
            let original = prepare_variant(
                &mut client,
                error,
                &current,
                facts("abandoned", br#"{"never":"transplant"}"#),
            )
            .await
            .unwrap();
            let old = shortened(&original, client.server_time_ms().await.unwrap() + 60);
            let mut inspector = OperationInspector::connect(&store.config).await.unwrap();
            assert!(matches!(
                inspector.inspect_operation(old.stored()).await.unwrap(),
                OperationInspection::Wait { .. }
            ));
            tokio::time::sleep(Duration::from_millis(80)).await;
            let proof = match inspector.inspect_operation(old.stored()).await.unwrap() {
                OperationInspection::UnchangedExpired(p) => p,
                other => panic!("{other:?}"),
            };
            assert!(proof.observed_at_ms() < current.state().exp);
            assert!(
                client.prepare_retirement(&old, proof).await.is_err(),
                "short send deadline retired a live owner"
            );
            let before = dumps(&mut store.connection());
            assert_eq!(
                client.apply(&old, &mut store.policy()).await,
                QueueOutcome::Deadline
            );
            assert_eq!(before, dumps(&mut store.connection()));
            let wait =
                (current.state().exp - client.server_time_ms().await.unwrap() + 5).max(0) as u64;
            tokio::time::sleep(Duration::from_millis(wait)).await;
            let proof = match inspector.inspect_operation(old.stored()).await.unwrap() {
                OperationInspection::UnchangedExpired(p) => p,
                other => panic!("{other:?}"),
            };
            let replacement = client.prepare_retirement(&old, proof).await.unwrap();
            assert_eq!(replacement.predecessor(), old.stored());
            assert_eq!(
                replacement.predecessor().envelope().semantic.saved_output,
                old.stored().envelope().semantic.saved_output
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
            assert_eq!(
                replacement.operation().stored().envelope().source,
                old.stored().envelope().source
            );
            assert_eq!(
                replacement.operation().stored().envelope().kind,
                OperationKind::Scavenge
            );
            let outcome = client
                .apply(replacement.operation(), &mut store.policy())
                .await;
            assert!(matches!(outcome, QueueOutcome::Applied(_)), "{outcome:?}");
            let (takeover_claim, _, takeover) = claim(&store, &mut client).await;
            assert!(takeover.state().epoch > current.state().epoch);
            assert!(
                !client
                    .authorize_http(&current, &mut store.policy())
                    .await
                    .unwrap()
            );
            let final_continue =
                prepare_variant(&mut client, error, &takeover, facts("second", b"false"))
                    .await
                    .unwrap();
            assert!(matches!(
                client.apply(&final_continue, &mut store.policy()).await,
                QueueOutcome::Applied(_)
            ));
            let mut c = store.connection();
            assert!(
                !c.hexists::<_, _, bool>(state_key("actions"), "abandoned")
                    .unwrap()
            );
            assert_eq!(
                c.hget::<_, _, String>(state_key("actions"), "second")
                    .unwrap(),
                if error {
                    r#"{"error":null}"#
                } else {
                    r#"{"data":false}"#
                }
            );
            let before = dumps(&mut c);
            for historic in [
                &initial_claim,
                &start,
                &committed,
                &successor_claim,
                &renew,
                replacement.operation(),
                &takeover_claim,
                &final_continue,
            ] {
                assert!(
                    matches!(
                        inspector
                            .inspect_operation(historic.stored())
                            .await
                            .unwrap(),
                        OperationInspection::Proven(_)
                    ),
                    "historical {}",
                    historic.id()
                );
            }
            assert!(matches!(
                inspector.inspect_operation(old.stored()).await.unwrap(),
                OperationInspection::Uncertain
            ));
            assert_eq!(before, dumps(&mut c));
            replay_schedule(&store, &schedule).await;
            assert_eq!(
                c.hget::<_, _, String>(key("native"), "sched").unwrap(),
                schedule.digest()
            );
            assert_eq!(
                c.hget::<_, _, String>(key("native"), "item_sha1").unwrap(),
                sha1_smol::Sha1::from(schedule.queue_item().as_bytes())
                    .digest()
                    .to_string()
            );
        });
    }
}

#[test]
fn continuation_prepare_and_historical_inspection_require_only_real_read_acl() {
    for error in [false, true] {
        let store = Store::with_config("hash-max-listpack-value 262144\n");
        rt().block_on(async {
            seed(&store).await;
            let mut writer = QueueClient::connect(&store.config).await.unwrap();
            let (_, owner) = started(&store, &mut writer).await;
            let mut c = store.connection();
            let password = uuid::Uuid::new_v4().to_string();
            let _: () = redis::cmd("ACL")
                .arg("SETUSER")
                .arg("reader")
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
                username: Some("reader".into()),
                password,
                uri: None,
            };
            let mut reader = QueueClient::connect(&config).await.unwrap();
            let before = dumps(&mut c);
            let request = prepare_variant(&mut reader, error, &owner, facts("first", b"true"))
                .await
                .unwrap();
            let mut inspector = OperationInspector::connect(&config).await.unwrap();
            assert!(matches!(
                inspector.inspect_operation(request.stored()).await.unwrap(),
                OperationInspection::Wait { .. }
            ));
            assert_eq!(before, dumps(&mut c));
            assert!(matches!(
                writer.apply(&request, &mut store.policy()).await,
                QueueOutcome::Applied(_)
            ));
            claim(&store, &mut writer).await;
            let before = dumps(&mut c);
            assert!(matches!(
                inspector.inspect_operation(request.stored()).await.unwrap(),
                OperationInspection::Proven(_)
            ));
            assert_eq!(before, dumps(&mut c));
            let _: () = redis::cmd("AUTH")
                .arg("reader")
                .arg(&config.password)
                .query(&mut c)
                .unwrap();
            let eval: redis::RedisResult<i64> =
                redis::cmd("EVAL").arg("return 1").arg(0).query(&mut c);
            assert_eq!(eval.unwrap_err().code(), Some("NOPERM"));
            let hset: redis::RedisResult<usize> = c.hset("forbidden", "field", "value");
            assert_eq!(hset.unwrap_err().code(), Some("NOPERM"));
        });
    }
}

#[test]
fn every_expanded_mutation_dependency_is_captured_before_effects_and_inspection_is_read_only() {
    for error in [false, true] {
        for dependency in [
            "action",
            "input",
            "stack_bytes",
            "pending",
            "state_size",
            "metadata_size",
            "step_count",
            "rv",
            "die",
            "mdid_key",
            "successor_item",
            "successor_ready",
            "successor_run_index",
            "successor_status",
            "successor_seen",
            "successor_peek_expiry",
            "predecessor_seen",
            "predecessor_peek",
            "partition",
            "global",
            "account_pointer",
            "scavenger",
            "dequeue_backlog",
            "shadow_metadata",
            "normalize",
        ] {
            let store = Store::with_config("hash-max-listpack-value 262144\n");
            rt().block_on(async {
                seed(&store).await;
                let mut client = QueueClient::connect(&store.config).await.unwrap();
                let (_, owner) = started(&store, &mut client).await;
                let mut c = store.connection();
                let vector = go_vector_kind(error, "matrix");
                let successor = vector["id"].as_str().unwrap();
                // A valid prior completed step makes same-length stack replacement
                // a genuine dependency, independent from LLEN or step_count drift.
                go_save(&mut c, "earlier", r#"{"data":0}"#, 0);
                let _: () = c
                    .set_ex(vector["peek"].as_str().unwrap(), "peek", 60)
                    .unwrap();
                let request = prepare_variant(&mut client, error, &owner, facts("matrix", b"true"))
                    .await
                    .unwrap();
                match dependency {
                    "action" | "input" => {
                        let _: usize = c
                            .hset(
                                state_key(if dependency == "action" {
                                    "actions"
                                } else {
                                    "inputs"
                                }),
                                "matrix",
                                "changed",
                            )
                            .unwrap();
                    }
                    "stack_bytes" => {
                        let _: () = c.lset(state_key("stack"), 0, "different").unwrap();
                    }
                    "pending" => {
                        let _: usize = c.sadd(state_key("pending"), "matrix").unwrap();
                    }
                    "state_size" | "metadata_size" | "step_count" => {
                        let _: i64 = c.hincr(key("metadata"), dependency, 1).unwrap();
                    }
                    "rv" => {
                        let _: usize = c.hset(key("metadata"), "rv", 2).unwrap();
                    }
                    "die" => {
                        let _: usize = c.hset(key("metadata"), "die", "true").unwrap();
                    }
                    "mdid_key" => {
                        let raw: String = c.hget(key("metadata"), "id").unwrap();
                        let mut id: Value = serde_json::from_str(&raw).unwrap();
                        id["key"] = json!("changed-source-key");
                        let _: usize = c.hset(key("metadata"), "id", id.to_string()).unwrap();
                    }
                    "successor_item" => {
                        let _: usize = c
                            .hset(key("items"), successor, go_successor(&request))
                            .unwrap();
                    }
                    "successor_ready" => {
                        let _: usize = c.zadd(key("ready"), successor, 1700000000042_i64).unwrap();
                    }
                    "successor_run_index" => {
                        let _: usize = c
                            .zadd(key("run_index"), successor, 1700000000042_i64)
                            .unwrap();
                    }
                    "successor_status" => {
                        let _: usize = c
                            .zadd(
                                format!("{{queue}}:queue:status:{FN}:in-progress"),
                                successor,
                                1700000000042_i64,
                            )
                            .unwrap();
                    }
                    "successor_seen" => {
                        let _: () = c.set_ex(vector["seen"].as_str().unwrap(), "", 60).unwrap();
                    }
                    "successor_peek_expiry" => {
                        let _: bool = c.pexpire(vector["peek"].as_str().unwrap(), 120000).unwrap();
                    }
                    "predecessor_seen" => {
                        let _: () = c
                            .set_ex(format!("{{queue}}:queue:seen:{}", owner.item_id()), "", 60)
                            .unwrap();
                    }
                    "predecessor_peek" => {
                        let _: () = c
                            .set_ex(
                                format!("{{queue}}:queue:item:peek:{}", owner.item_id()),
                                "peek",
                                60,
                            )
                            .unwrap();
                    }
                    "partition" => {
                        let raw: String = c.hget(key("partitions"), FN).unwrap();
                        let mut v: Value = serde_json::from_str(&raw).unwrap();
                        v["forceAtMS"] = json!(1);
                        let _: usize = c.hset(key("partitions"), FN, v.to_string()).unwrap();
                    }
                    "global" => {
                        let _: usize = c.zadd(key("global"), FN, 1700000001).unwrap();
                    }
                    "account_pointer" => {
                        let _: usize = c.zadd(key("accounts"), ACCOUNT, 1700000001).unwrap();
                    }
                    "scavenger" => {
                        let _: usize = c
                            .zadd(
                                key("partition_scavenger"),
                                owner.item_id(),
                                owner.state().exp + 1,
                            )
                            .unwrap();
                    }
                    "dequeue_backlog" => {
                        let _: usize = c
                            .zadd(
                                vector["predecessor_backlog"].as_str().unwrap(),
                                owner.item_id(),
                                1,
                            )
                            .unwrap();
                    }
                    "shadow_metadata" => {
                        let _: usize = c.hset("{queue}:shadows", FN, "{}").unwrap();
                    }
                    "normalize" => {
                        let _: usize = c
                            .zadd(
                                vector["normalize"].as_str().unwrap(),
                                format!("fn:{FN}:start"),
                                1,
                            )
                            .unwrap();
                    }
                    _ => unreachable!(),
                }
                let before = dumps(&mut c);
                let mut inspector = OperationInspector::connect(&store.config).await.unwrap();
                assert!(
                    matches!(
                        inspector.inspect_operation(request.stored()).await.unwrap(),
                        OperationInspection::Uncertain
                    ),
                    "{dependency}"
                );
                assert_eq!(before, dumps(&mut c), "inspection: {dependency}");
                assert_eq!(
                    client.apply(&request, &mut store.policy()).await,
                    QueueOutcome::InvariantHalt,
                    "{dependency}"
                );
                assert_eq!(before, dumps(&mut c), "unexpected effects: {dependency}");
                assert!(store.policy().0.exists());
            });
        }
    }
}

#[test]
fn old_receipts_require_real_hash_generation_and_new_lineage_corruption_fails_all_inspectors() {
    for change in [
        "missing_hash",
        "null_hash",
        "missing_generation",
        "null_generation",
        "lineage_version",
        "lineage_extra",
        "lineage_origin",
        "lineage_current_null",
    ] {
        let store = Store::with_config("hash-max-listpack-value 262144\n");
        rt().block_on(async {
            let schedule = seed(&store).await;
            let mut client = QueueClient::connect(&store.config).await.unwrap();
            let (initial, outcome, owner) = claim(&store, &mut client).await;
            let original = match &outcome {
                QueueOutcome::Applied(r) => r,
                _ => unreachable!(),
            };
            // Some remains a JSON string/integer at the original field position;
            // no new fields or null placeholders leak into old-kind bytes.
            let old = serde_json::to_string(original).unwrap();
            let expected = format!(
                r#"{{"state":{},"item_sha1":"{}","generation":{},"started_at_ms":{}}}"#,
                serde_json::to_string(&original.state).unwrap(),
                original.item_sha1.as_ref().unwrap(),
                original.generation.unwrap(),
                original.started_at_ms
            );
            assert_eq!(old, expected);
            let target = if change.starts_with("lineage") {
                let start = client.prepare_mark_started(&owner).await.unwrap();
                assert!(matches!(
                    client.apply(&start, &mut store.policy()).await,
                    QueueOutcome::Applied(_)
                ));
                let request = client
                    .prepare_continue(&owner, facts("first", b"true"))
                    .await
                    .unwrap();
                assert!(matches!(
                    client.apply(&request, &mut store.policy()).await,
                    QueueOutcome::Applied(_)
                ));
                request
            } else {
                initial
            };
            let mut c = store.connection();
            let field = format!("op:{}", target.id());
            let raw: String = c.hget(key("native"), &field).unwrap();
            let mut receipt: Value = serde_json::from_str(&raw).unwrap();
            match change {
                "missing_hash" => {
                    receipt["result"]
                        .as_object_mut()
                        .unwrap()
                        .remove("item_sha1");
                }
                "null_hash" => receipt["result"]["item_sha1"] = Value::Null,
                "missing_generation" => {
                    receipt["result"]
                        .as_object_mut()
                        .unwrap()
                        .remove("generation");
                }
                "null_generation" => receipt["result"]["generation"] = Value::Null,
                "lineage_version" => receipt["result"]["lineage"]["v"] = json!(2),
                "lineage_extra" => receipt["result"]["lineage"]["unexpected"] = json!(true),
                "lineage_origin" => {
                    receipt["result"]["lineage"]["current"]["provenance"] =
                        json!(uuid::Uuid::new_v4().to_string())
                }
                "lineage_current_null" => receipt["result"]["lineage"]["current"] = Value::Null,
                _ => unreachable!(),
            }
            let _: usize = c.hset(key("native"), field, receipt.to_string()).unwrap();
            let before = dumps(&mut c);
            let mut inspector = OperationInspector::connect(&store.config).await.unwrap();
            assert!(
                matches!(
                    inspector.inspect_operation(target.stored()).await.unwrap(),
                    OperationInspection::Uncertain
                ),
                "{change}"
            );
            let mut a =
                native_step_state::schedule_inspect::ScheduleInspector::connect(&store.config)
                    .await
                    .unwrap();
            assert!(
                matches!(
                    a.inspect_prepared(&schedule, None).await.unwrap(),
                    native_step_state::schedule_inspect::Inspection::Uncertain { .. }
                ),
                "{change}"
            );
            assert_eq!(before, dumps(&mut c));
        });
    }
}

#[test]
fn socket_delayed_continue_cannot_commit_after_its_short_immutable_deadline() {
    for error in [false, true] {
        let store = Store::with_config("hash-max-listpack-value 262144\n");
        rt().block_on(async {
            seed(&store).await;
            let mut client = QueueClient::connect(&store.config).await.unwrap();
            let (_, owner) = started(&store, &mut client).await;
            let request = prepare_variant(&mut client, error, &owner, facts("first", b"true"))
                .await
                .unwrap();
            let request = shortened(&request, client.server_time_ms().await.unwrap() + 100);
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
            let proof = match inspector.inspect_operation(request.stored()).await.unwrap() {
                OperationInspection::UnchangedExpired(p) => p,
                other => panic!("{other:?}"),
            };
            assert!(proof.observed_at_ms() < owner.state().exp);
            assert_eq!(before, dumps(&mut store.connection()));
            release.send(()).unwrap();
            assert!(String::from_utf8_lossy(&relay.observed()).contains("DEADLINE"));
            assert_eq!(before, dumps(&mut store.connection()));
            assert!(client.prepare_retirement(&request, proof).await.is_err());
        });
    }
}

#[test]
fn continue_catalog_refuses_terminal_owner_facts_without_effects() {
    let store = Store::with_config("hash-max-listpack-value 262144\n");
    rt().block_on(async {
        seed(&store).await;
        let mut client = QueueClient::connect(&store.config).await.unwrap();
        let (_, owner) = started(&store, &mut client).await;
        let prepared = client
            .prepare_continue(&owner, facts("first", b"true"))
            .await
            .unwrap();
        let mut e = prepared.stored().envelope().clone();
        let mut mutation: Value = serde_json::from_str(&e.semantic.mutation).unwrap();
        mutation["expected"]["phase"] = json!("finalizing");
        e.semantic.expected_owner = Some(mutation["expected"].to_string());
        e.semantic.mutation = mutation.to_string();
        let stored = StoredOperation::new(e).unwrap();
        let before = dumps(&mut store.connection());
        assert!(matches!(
            PreparedQueueOperation::from_bytes(stored.as_bytes(), stored.sha256()),
            Err(OperationError::InvalidCatalog)
        ));
        assert_eq!(before, dumps(&mut store.connection()));
    });
}
