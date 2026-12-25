//! The executor over Go's run state and queue on a real Valkey, driven by the
//! queue consumer and answered with decoded SDK responses.
use inngest_service::executor::{Executor, Handled, Reply, Run};
use native_step_state::queue_consumer::{ConsumerOptions, Retry, consume};
use native_step_state::queue_item::{Item, KIND_EDGE, KIND_EDGE_ERROR, KIND_SLEEP, hash_id};
use native_step_state::queue_store::{QueueKeys, QueueStore};
use native_step_state::run_state::{CreateState, Identifier, RunStateKeys, RunStateStore};
use redis::aio::MultiplexedConnection;
use sdk_transport::sdk_http::SdkHttpResponse;
use sdk_transport::sdk_response::{self, GeneratorOpcode, SdkDisposition};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::oneshot;
use ulid::Ulid;

#[path = "../../native-step-state/tests/common/mod.rs"]
mod common;
use common::{Valkey, valkey};

const FUNCTION: &str = "11222222-2222-4222-8222-222222222222";
const ACCOUNT: &str = "33333333-3333-4333-8333-333333333333";

type Exec = Executor<MultiplexedConnection>;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

fn executor(valkey: &Valkey) -> Exec {
    Executor {
        state: RunStateStore::new(valkey.connection.clone(), RunStateKeys::default()),
        queue: QueueStore::new(valkey.connection.clone(), QueueKeys::default()),
    }
}

/// Creates a run and returns its start item, as Go's `schedule` enqueues it.
async fn start(executor: &Exec) -> Item {
    let identifier = Identifier {
        run_id: Ulid::new().to_string(),
        function_id: FUNCTION.into(),
        function_version: 1,
        account_id: ACCOUNT.into(),
        event_ids: vec![Ulid::new().to_string()],
        ..Identifier::default()
    };
    executor
        .state
        .create(CreateState {
            identifier: identifier.clone(),
            events: vec![br#"{"name":"test/run"}"#.to_vec()],
            ..CreateState::default()
        })
        .await
        .unwrap();
    Item {
        job_id: Some(format!("start-{}", identifier.run_id)),
        kind: "start".into(),
        identifier,
        payload: Some(
            serde_json::value::to_raw_value(
                &json!({"edge": {"incoming": "$trigger", "outgoing": "$trigger"}}),
            )
            .unwrap(),
        ),
        ..Item::default()
    }
}

/// The opcodes of a `206` response body, through the SDK transport's decoder.
fn ops(body: Value) -> Vec<GeneratorOpcode> {
    let response = SdkHttpResponse {
        status: 206,
        body: serde_json::to_vec(&body).unwrap(),
        sdk_version: None,
        request_version: 2,
        is_sdk: true,
        no_retry: false,
        retry_after: None,
        retry_at_ms: None,
        content_type: None,
    };
    match sdk_response::decode(response).unwrap().disposition {
        SdkDisposition::StepRun(op)
        | SdkDisposition::StepError(op)
        | SdkDisposition::StepFailed(op)
        | SdkDisposition::Sleep(op) => vec![op],
        SdkDisposition::Parallel(ops) => ops,
        other => panic!("unexpected disposition: {other:?}"),
    }
}

fn reply(ops: &[GeneratorOpcode]) -> Reply<'_> {
    Reply {
        ops,
        request_version: 2,
        no_retry: false,
        retry_at_ms: None,
    }
}

async fn prepare(executor: &Exec, item: Item) -> Run {
    executor.prepare(item, "step", 4).await.unwrap().unwrap()
}

/// The queued item with this unhashed job ID.
async fn queued(executor: &Exec, job_id: &str) -> Item {
    executor.queue.load(&hash_id(job_id)).await.unwrap().data
}

async fn queue_size(valkey: &Valkey) -> usize {
    redis::cmd("HLEN")
        .arg("{queue}:queue:item")
        .query_async(&mut valkey.connection.clone())
        .await
        .unwrap()
}

async fn stored(executor: &Exec, run: &str, step: &str) -> Option<String> {
    let steps = executor.state.load_steps(FUNCTION, run).await.unwrap();
    steps
        .get(step)
        .map(|value| String::from_utf8(value.clone()).unwrap())
}

fn edge(item: &Item) -> Value {
    serde_json::from_str::<Value>(item.payload.as_ref().unwrap().get()).unwrap()["edge"].take()
}

/// A function of one step, one sleep and two parallel steps, run to the end by
/// the queue consumer.
#[tokio::test]
async fn consumer_runs_a_function_through_steps_sleep_and_parallel() {
    let valkey = valkey().await;
    let executor = Arc::new(executor(&valkey));
    let item = start(&executor).await;
    let run_id = item.identifier.run_id.clone();
    executor
        .queue
        .enqueue(item, now_ms(), now_ms(), None)
        .await
        .unwrap();

    // (what the request asked for, the stack, force_step_plan) per request.
    let calls = Arc::new(Mutex::new(Vec::<(String, Vec<String>, bool)>::new()));
    let (done, finished) = oneshot::channel::<()>();
    let done = Arc::new(Mutex::new(Some(done)));
    let run = {
        let (executor, calls, done) = (executor.clone(), calls.clone(), done.clone());
        move |_, item: Item| {
            let (executor, calls, done) = (executor.clone(), calls.clone(), done.clone());
            async move {
                let Some(run) = executor.prepare(item, "step", 4).await? else {
                    return Ok(());
                };
                let step = run.edge.generator_step.clone();
                let stack = run.metadata.stack.clone();
                calls.lock().unwrap().push((
                    step.clone(),
                    stack.clone(),
                    run.metadata.force_step_plan,
                ));
                let body = if !step.is_empty() {
                    json!([{"op": "StepRun", "id": step, "data": step}])
                } else if !stack.contains(&"first".into()) {
                    json!([{"op": "StepRun", "id": "first", "data": "<1>"}])
                } else if !stack.contains(&"nap".into()) {
                    json!([{"op": "Sleep", "id": "nap", "name": "1s"}])
                } else if !stack.contains(&"a".into()) {
                    json!([
                        {"op": "StepPlanned", "id": "a", "name": "a"},
                        {"op": "StepPlanned", "id": "b", "name": "b"},
                    ])
                } else {
                    if let Some(done) = done.lock().unwrap().take() {
                        done.send(()).unwrap();
                    }
                    return Ok(());
                };
                let handled = executor.handle_response(&run, reply(&ops(body))).await?;
                assert_eq!(handled, Handled::Continued);
                Ok(())
            }
        }
    };
    let options = ConsumerOptions {
        poll_tick: Duration::from_millis(10),
        sequential: false,
        scavenger: false,
        ..ConsumerOptions::default()
    };
    tokio::time::timeout(
        Duration::from_secs(30),
        consume(executor.queue.clone(), options, run, async {
            finished.await.unwrap();
        }),
    )
    .await
    .expect("run did not finish")
    .unwrap();

    let calls = calls.lock().unwrap().clone();
    let asked: Vec<&str> = calls.iter().map(|call| call.0.as_str()).collect();
    // Trigger, after "first", after the sleep, the two planned steps in either
    // order, and one coalesced discovery.
    assert_eq!(calls.len(), 6, "{calls:?}");
    assert_eq!(&asked[..3], ["", "", ""]);
    assert!(asked[3..5].contains(&"a") && asked[3..5].contains(&"b"));
    assert_eq!(asked[5], "");
    assert_eq!(calls[2].1, ["first", "nap"]);
    assert_eq!(calls[5].1.len(), 4);
    // Parallel steps force planning; the discovery after them resets it.
    assert!(calls[3].2 && calls[4].2);
    assert!(!calls[5].2);
    assert_eq!(
        stored(&executor, &run_id, "first").await.unwrap(),
        r#"{"data":"\u003c1\u003e"}"#
    );
    assert_eq!(stored(&executor, &run_id, "nap").await.unwrap(), "null");
}

#[tokio::test]
async fn follow_up_items_have_gos_job_ids_and_fields() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let mut item = start(&executor).await;
    item.priority_factor = Some(7);
    let run = prepare(&executor, item).await;
    let id = &run.metadata.identifier;
    let prefix = format!("{FUNCTION}:{}", id.run_id);
    assert_eq!(run.edge.incoming, "step");
    assert_eq!(run.edge.outgoing, "$trigger");
    assert_eq!(run.stack_index, 0);
    assert_eq!(run.metadata.request_version, -1);
    assert_eq!(run.item.max_attempts, Some(4));

    let step = ops(json!([{"op": "StepRun", "id": "one", "data": 1}]));
    executor.handle_response(&run, reply(&step)).await.unwrap();
    // A redelivered response saves nothing new and enqueues nothing new.
    executor.handle_response(&run, reply(&step)).await.unwrap();
    assert_eq!(queue_size(&valkey).await, 1);
    let next = queued(&executor, &format!("{prefix}-one")).await;
    assert_eq!(next.kind, KIND_EDGE);
    assert_eq!(edge(&next), json!({"incoming": "step", "outgoing": "one"}));
    assert_eq!(next.max_attempts, Some(4));
    assert_eq!(next.attempt, 0);
    assert_eq!(next.priority_factor, Some(7));
    assert_eq!(next.identifier.run_id, id.run_id);
    assert!(!next.group_id.is_empty());
    let metadata = executor.state.load_metadata(&id.run_id).await.unwrap();
    assert_eq!(metadata.request_version, 2);

    let sleep = ops(json!([{"op": "Sleep", "id": "nap", "name": "1h"}]));
    let before = now_ms();
    executor.handle_response(&run, reply(&sleep)).await.unwrap();
    let id_hash = hash_id(&format!("{prefix}-nap"));
    let asleep = executor.queue.load(&id_hash).await.unwrap();
    assert_eq!(asleep.data.kind, KIND_SLEEP);
    assert!(asleep.at_ms >= before + 3_600_000 - 7_000);
    assert_eq!(edge(&asleep.data)["outgoing"], "nap");

    let failed = ops(json!([
        {"op": "StepFailed", "id": "bad", "error": {"name": "Error", "message": "no"}}
    ]));
    executor
        .handle_response(&run, reply(&failed))
        .await
        .unwrap();
    let catch = queued(&executor, &format!("{prefix}-bad-failure")).await;
    assert_eq!(catch.kind, KIND_EDGE_ERROR);
    assert_eq!(
        stored(&executor, &id.run_id, "bad").await.unwrap(),
        r#"{"error":{"name":"Error","message":"no"}}"#
    );

    let planned = ops(json!([
        {"op": "StepPlanned", "id": "x", "name": "x", "displayName": "X"},
        {"op": "StepPlanned", "id": "y", "name": "y"},
    ]));
    let run = prepare_again(&executor, &run).await;
    executor
        .handle_response(&run, reply(&planned))
        .await
        .unwrap();
    let plan = queued(&executor, &format!("{prefix}-x-plan")).await;
    assert_eq!(
        edge(&plan),
        json!({"incoming": "step", "outgoing": "$trigger", "gen": "x", "gen_name": "X"})
    );
    let key = plan.parallel_coalesce_key.clone().unwrap();
    let pending = executor
        .state
        .load_pending(FUNCTION, &id.run_id)
        .await
        .unwrap();
    assert_eq!(pending.len(), 2);

    // Both planned steps report; only the last one discovers, under the key.
    for step in ["x", "y"] {
        let item = queued(&executor, &format!("{prefix}-{step}-plan")).await;
        let run = prepare(&executor, item).await;
        let ran = ops(json!([{"op": "StepRun", "id": step, "data": null}]));
        let before = queue_size(&valkey).await;
        executor.handle_response(&run, reply(&ran)).await.unwrap();
        assert_eq!(queue_size(&valkey).await - before, usize::from(step == "y"));
    }
    let discovery = queued(&executor, &format!("{}-{key}-discover", id.run_id)).await;
    assert_eq!(edge(&discovery)["outgoing"], "y");
}

/// The same request again, from the run's current metadata.
async fn prepare_again(executor: &Exec, run: &Run) -> Run {
    let mut item = run.item.clone();
    item.attempt = 1;
    let mut again = prepare(executor, item).await;
    again.edge = run.edge.clone();
    again
}

#[tokio::test]
async fn step_errors_retry_until_the_last_attempt() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let item = start(&executor).await;
    let mut run = prepare(&executor, item).await;
    let run_id = run.metadata.identifier.run_id.clone();
    let error = ops(json!([
        {"op": "StepError", "id": "s", "error": {"name": "Error", "message": "boom"}}
    ]));

    let retried = executor
        .handle_response(&run, reply(&error))
        .await
        .unwrap_err();
    assert_eq!(
        (retried.retry, retried.retry_at_ms),
        (Retry::Attempts, None)
    );
    let retried = executor
        .handle_response(
            &run,
            Reply {
                retry_at_ms: Some(42),
                ..reply(&error)
            },
        )
        .await
        .unwrap_err();
    assert_eq!(retried.retry_at_ms, Some(42));
    let refused = executor
        .handle_response(
            &run,
            Reply {
                no_retry: true,
                ..reply(&error)
            },
        )
        .await
        .unwrap_err();
    assert_eq!(refused.retry, Retry::Never);
    assert_eq!(stored(&executor, &run_id, "s").await, None);
    assert_eq!(queue_size(&valkey).await, 0);

    run.item.attempt = 3;
    executor.handle_response(&run, reply(&error)).await.unwrap();
    assert_eq!(
        stored(&executor, &run_id, "s").await.unwrap(),
        r#"{"error":{"name":"Error","message":"boom"}}"#
    );
    queued(&executor, &format!("{FUNCTION}:{run_id}-s-failure")).await;
}

#[tokio::test]
async fn a_sleep_ending_beside_pending_steps_sends_no_request() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let item = start(&executor).await;
    let run = prepare(&executor, item).await;
    let batch = ops(json!([
        {"op": "Sleep", "id": "nap", "name": "1s"},
        {"op": "StepPlanned", "id": "x", "name": "x"},
    ]));
    executor.handle_response(&run, reply(&batch)).await.unwrap();
    let prefix = format!("{FUNCTION}:{}", run.metadata.identifier.run_id);
    let sleep = queued(&executor, &format!("{prefix}-nap")).await;
    assert!(
        executor
            .prepare(sleep.clone(), "step", 4)
            .await
            .unwrap()
            .is_none()
    );
    // Its retry finds the sleep already saved and still asks nothing.
    assert!(executor.prepare(sleep, "step", 4).await.unwrap().is_none());
}

#[tokio::test]
async fn limits_and_unsupported_opcodes_change_nothing() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let item = start(&executor).await;
    let mut run = prepare(&executor, item).await;
    let step = ops(json!([{"op": "StepRun", "id": "one", "data": 1}]));

    let wait = ops(json!([
        {"op": "Sleep", "id": "nap", "name": "1s"},
        {"op": "WaitForSignal", "id": "w", "opts": {"signal": "s", "timeout": "1h"}},
    ]));
    let error = executor
        .handle_response(&run, reply(&wait))
        .await
        .unwrap_err();
    assert_eq!(error.message, "unsupported opcode: WaitForSignal");
    assert_eq!(queue_size(&valkey).await, 0);

    run.metadata.state_size = 32 * 1024 * 1024;
    let handled = executor.handle_response(&run, reply(&step)).await.unwrap();
    assert!(matches!(
        handled,
        Handled::Failed {
            name: "InngestErrStateOverflowed",
            ..
        }
    ));
    assert_eq!(queue_size(&valkey).await, 0);
}

/// Go `shouldFailEarly`: `ErrTimeoutTooLong` fails the run without a retry.
#[tokio::test]
async fn a_sleep_past_one_year_fails_the_run() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let item = start(&executor).await;
    let run = prepare(&executor, item).await;
    let sleep = ops(json!([{"op": "Sleep", "id": "nap", "name": "367d"}]));
    let handled = executor.handle_response(&run, reply(&sleep)).await.unwrap();
    assert_eq!(
        handled,
        Handled::Failed {
            name: "InngestErrTimeoutTooLong",
            message: "The sleep \"367d\" ends more than one year in the future; \
                      sleeps may last at most one year."
                .into(),
        }
    );
    assert_eq!(queue_size(&valkey).await, 0);
}
