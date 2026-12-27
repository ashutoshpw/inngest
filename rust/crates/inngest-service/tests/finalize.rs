//! Finalization: Go's lifecycle event bytes, and the run's state and jobs on a
//! real Valkey with injected command failures.
use inngest_service::executor::Executor;
use inngest_service::finalize::{Finalization, LifecycleEvent, Output, Response, lifecycle_events};
use native_step_state::pause_store::{PauseKeys, PauseStore};
use native_step_state::queue_consumer::{Retry, RunError};
use native_step_state::queue_item::{Item, KIND_EDGE, KIND_SLEEP, hash_id};
use native_step_state::queue_store::{QueueKeys, QueueStore};
use native_step_state::run_state::{
    CreateState, Identifier, RunMetadata, RunStateKeys, RunStateStore,
};
use redis::aio::{ConnectionLike, MultiplexedConnection};
use redis::{Arg, Cmd, Pipeline, RedisFuture, Value as Reply};
use serde::Deserialize;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::oneshot;
use ulid::Ulid;

#[path = "../../native-step-state/tests/common/mod.rs"]
mod common;
use common::{Valkey, valkey};

const FUNCTION: &str = "11222222-2222-4222-8222-222222222222";
const ACCOUNT: &str = "33333333-3333-4333-8333-333333333333";
const EVENT: &str = r#"{"name":"test/run","data":{}}"#;

/// Fails the next `left` commands with this name.
#[derive(Default)]
struct Fault {
    command: &'static str,
    left: usize,
}

#[derive(Clone)]
struct Faulty {
    inner: MultiplexedConnection,
    fault: Arc<Mutex<Fault>>,
}

impl ConnectionLike for Faulty {
    fn req_packed_command<'a>(&'a mut self, cmd: &'a Cmd) -> RedisFuture<'a, Reply> {
        let name = match cmd.args_iter().next() {
            Some(Arg::Simple(name)) => name.to_ascii_uppercase(),
            _ => Vec::new(),
        };
        let mut fault = self.fault.lock().unwrap();
        if fault.left > 0 && name == fault.command.as_bytes() {
            fault.left -= 1;
            return Box::pin(async { Err(std::io::Error::other("injected failure").into()) });
        }
        drop(fault);
        self.inner.req_packed_command(cmd)
    }
    fn req_packed_commands<'a>(
        &'a mut self,
        cmd: &'a Pipeline,
        offset: usize,
        count: usize,
    ) -> RedisFuture<'a, Vec<Reply>> {
        self.inner.req_packed_commands(cmd, offset, count)
    }
    fn get_db(&self) -> i64 {
        self.inner.get_db()
    }
}

type Exec = Executor<Faulty>;

fn executor(valkey: &Valkey) -> (Exec, Arc<Mutex<Fault>>) {
    let fault = Arc::new(Mutex::new(Fault::default()));
    let connection = Faulty {
        inner: valkey.connection.clone(),
        fault: fault.clone(),
    };
    let executor = Executor {
        state: RunStateStore::new(connection.clone(), RunStateKeys::default()),
        queue: QueueStore::new(connection.clone(), QueueKeys::default()),
        pauses: PauseStore::new(connection, PauseKeys::default()),
    };
    (executor, fault)
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

/// A stored run with a queued step, a sleep and the job being worked on.
async fn run(executor: &Exec) -> RunMetadata {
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
            events: vec![EVENT.into()],
            ..CreateState::default()
        })
        .await
        .unwrap();
    for (job, kind) in [
        ("step", KIND_EDGE),
        ("sleep", KIND_SLEEP),
        ("current", KIND_EDGE),
    ] {
        let item = Item {
            job_id: Some(format!("{}-{job}", identifier.run_id)),
            kind: kind.into(),
            identifier: identifier.clone(),
            ..Item::default()
        };
        executor
            .queue
            .enqueue(item, now_ms(), now_ms(), None)
            .await
            .unwrap();
    }
    executor
        .state
        .load_metadata(&identifier.run_id)
        .await
        .unwrap()
}

fn current_job(metadata: &RunMetadata) -> String {
    hash_id(&format!("{}-current", metadata.identifier.run_id))
}

fn completed<'a>(metadata: &'a RunMetadata, current: &'a str) -> Finalization<'a> {
    Finalization {
        metadata,
        response: Response::RunComplete(None),
        function_slug: "app-fn",
        events: &[],
        cancel: false,
        current_job: Some(current),
    }
}

async fn queued_jobs(executor: &Exec, metadata: &RunMetadata) -> Vec<String> {
    let identifier = &metadata.identifier;
    let items = executor
        .queue
        .run_jobs(&identifier.run_id, &identifier.env_id)
        .await
        .unwrap();
    items.into_iter().map(|item| item.id).collect()
}

/// Publishes into `sent`.
fn record(
    sent: &Arc<Mutex<Vec<LifecycleEvent>>>,
) -> impl FnOnce(Vec<LifecycleEvent>) -> std::future::Ready<Result<(), RunError>> + use<> {
    let sent = sent.clone();
    move |events| {
        sent.lock().unwrap().extend(events);
        std::future::ready(Ok(()))
    }
}

fn names(sent: &Arc<Mutex<Vec<LifecycleEvent>>>) -> Vec<&'static str> {
    sent.lock()
        .unwrap()
        .iter()
        .map(|event| event.name)
        .collect()
}

#[tokio::test]
async fn finalize_deletes_state_and_other_jobs_and_publishes_once() {
    let valkey = valkey().await;
    let (executor, _) = executor(&valkey);
    let metadata = run(&executor).await;
    let current = current_job(&metadata);
    let sent = Arc::default();

    executor
        .finalize(completed(&metadata, &current), record(&sent))
        .await
        .unwrap();

    let run_id = &metadata.identifier.run_id;
    assert!(!executor.state.exists(run_id).await.unwrap());
    assert_eq!(
        queued_jobs(&executor, &metadata).await,
        vec![current.clone()]
    );
    // The events came from the state before it was deleted.
    assert_eq!(names(&sent), ["inngest/function.finished"]);
    assert!(
        sent.lock().unwrap()[0]
            .json
            .contains(r#""name":"test/run""#)
    );

    // A concurrent or repeated finalization publishes nothing.
    let events = [EVENT.to_owned()];
    let again = Finalization {
        events: &events,
        ..completed(&metadata, &current)
    };
    executor.finalize(again, record(&sent)).await.unwrap();
    assert_eq!(names(&sent).len(), 1);
}

#[tokio::test]
async fn failed_publish_releases_the_claim_for_a_retry() {
    let valkey = valkey().await;
    let (executor, _) = executor(&valkey);
    let metadata = run(&executor).await;
    let current = current_job(&metadata);
    let events = [EVENT.to_owned()];
    let failed = Finalization {
        response: Response::Driver {
            error: Some("invalid status code: 500".into()),
            output: Some(Output::Text("boom".into())),
        },
        events: &events,
        ..completed(&metadata, &current)
    };
    let sent = Arc::default();

    let error = executor
        .finalize(failed.clone(), |_| async {
            Err(RunError::new(Retry::Attempts, "publish failed"))
        })
        .await
        .unwrap_err();
    assert_eq!(error.message, "publish failed");

    executor
        .finalize(failed.clone(), record(&sent))
        .await
        .unwrap();
    executor.finalize(failed, record(&sent)).await.unwrap();
    assert_eq!(
        names(&sent),
        ["inngest/function.finished", "inngest/function.failed"]
    );
}

#[tokio::test]
async fn cancel_still_publishes_when_the_state_delete_fails() {
    let valkey = valkey().await;
    let (executor, fault) = executor(&valkey);
    let metadata = run(&executor).await;
    let current = current_job(&metadata);
    let sent = Arc::default();
    *fault.lock().unwrap() = Fault {
        command: "DEL",
        left: 1,
    };
    let cancelled = Finalization {
        response: Response::empty(),
        cancel: true,
        current_job: None,
        ..completed(&metadata, &current)
    };

    executor.finalize(cancelled, record(&sent)).await.unwrap();

    assert_eq!(
        names(&sent),
        ["inngest/function.finished", "inngest/function.cancelled"]
    );
    assert!(queued_jobs(&executor, &metadata).await.is_empty());
    assert!(
        executor
            .state
            .exists(&metadata.identifier.run_id)
            .await
            .unwrap()
    );
}

/// Go finalizes on `context.WithoutCancel`: a caller dropped mid-publish (the
/// consumer aborts a job whose lease it lost) must not lose the events.
#[tokio::test]
async fn dropping_the_caller_does_not_cancel_the_publish_or_the_claim_release() {
    for fail in [false, true] {
        let valkey = valkey().await;
        let (executor, _) = executor(&valkey);
        let metadata = run(&executor).await;
        let current = current_job(&metadata);
        let events = [EVENT.to_owned()];
        let (started, publishing) = oneshot::channel();
        let (resume, resumed) = oneshot::channel::<()>();
        let (done, published) = oneshot::channel();

        let caller = tokio::spawn({
            let executor = executor.clone();
            let metadata = metadata.clone();
            let current = current.clone();
            let events = events.clone();
            async move {
                let finalization = Finalization {
                    events: &events,
                    ..completed(&metadata, &current)
                };
                executor
                    .finalize(finalization, move |_| async move {
                        started.send(()).unwrap();
                        resumed.await.unwrap();
                        done.send(()).unwrap();
                        match fail {
                            true => Err(RunError::new(Retry::Attempts, "publish failed")),
                            false => Ok(()),
                        }
                    })
                    .await
            }
        });
        publishing.await.unwrap();
        caller.abort();
        assert!(caller.await.unwrap_err().is_cancelled());

        resume.send(()).expect("the publish was cancelled");
        published.await.unwrap();

        // A failed publish still releases the claim for another attempt.
        let sent = Arc::default();
        let deadline = now_ms() + 5_000;
        loop {
            let again = Finalization {
                events: &events,
                ..completed(&metadata, &current)
            };
            executor.finalize(again, record(&sent)).await.unwrap();
            if !fail || !names(&sent).is_empty() {
                break;
            }
            assert!(now_ms() < deadline, "the claim was not released");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(names(&sent).len(), usize::from(fail));
    }
}

#[tokio::test]
async fn permanently_failed_run_retries_loads_and_keeps_the_job_when_they_fail() {
    let valkey = valkey().await;
    let (executor, fault) = executor(&valkey);
    let metadata = run(&executor).await;
    let identifier = &metadata.identifier;
    let current = current_job(&metadata);
    let sent = Arc::default();

    // Every attempt fails: nothing changes and the job must stay queued.
    *fault.lock().unwrap() = Fault {
        command: "HGETALL",
        left: 5,
    };
    let error = executor
        .finalize_permanently_failed(identifier, "app-fn", Some(&current), record(&sent))
        .await
        .unwrap_err();
    assert_eq!(error.retry, Retry::Always);
    assert!(names(&sent).is_empty());
    assert_eq!(queued_jobs(&executor, &metadata).await.len(), 3);

    // A transient failure is retried.
    *fault.lock().unwrap() = Fault {
        command: "HGETALL",
        left: 2,
    };
    executor
        .finalize_permanently_failed(identifier, "app-fn", Some(&current), record(&sent))
        .await
        .unwrap();
    assert_eq!(
        names(&sent),
        ["inngest/function.finished", "inngest/function.failed"]
    );
    assert!(
        sent.lock().unwrap()[0]
            .json
            .contains(r#""error":"InngestErrInternal""#)
    );
    assert!(!executor.state.exists(&identifier.run_id).await.unwrap());

    // The state is gone: there is nothing left to do.
    executor
        .finalize_permanently_failed(identifier, "app-fn", None, record(&sent))
        .await
        .unwrap();
    assert_eq!(names(&sent).len(), 2);
}

/// Recorded from Go 1.26's `finalizeEvents` (a `go test -overlay` oracle kept
/// outside the tree), with fresh event IDs replaced.
#[test]
fn lifecycle_events_are_gos_bytes() {
    #[derive(Deserialize)]
    struct Case {
        name: String,
        events: Vec<String>,
        cancel: bool,
        err: Option<String>,
        kind: String,
        output: String,
        want: Vec<String>,
    }
    const RUN: &str = "01JTESTRVN0000000000000000";
    let metadata = RunMetadata {
        identifier: Identifier {
            run_id: RUN.into(),
            ..Identifier::default()
        },
        status: 0,
        state_size: 0,
        event_size: 0,
        step_count: 0,
        metadata_size: 0,
        version: 0,
        request_version: 0,
        context: None,
        force_step_plan: false,
        span_id: String::new(),
        started_at_ms: 0,
        scheduled_at_ms: 0,
        has_ai: false,
        stack: Vec::new(),
    };
    let cases: Vec<Case> =
        serde_json::from_str(include_str!("fixtures/finalize-go-v1.json")).unwrap();
    assert_eq!(cases.len(), 14);
    for case in cases {
        let raw = || serde_json::value::RawValue::from_string(case.output.clone()).unwrap();
        let output = match case.kind.as_str() {
            "raw" => Some(Output::Raw(raw())),
            "map" => Some(Output::Map(serde_json::from_str(&case.output).unwrap())),
            "text" => Some(Output::Text(case.output.clone())),
            _ => None,
        };
        let response = if case.kind == "complete" {
            Response::RunComplete((!case.output.is_empty()).then(raw))
        } else {
            Response::Driver {
                error: case.err.clone(),
                output,
            }
        };
        let finalization = Finalization {
            metadata: &metadata,
            response,
            function_slug: "app-fn",
            events: &case.events,
            cancel: case.cancel,
            current_job: None,
        };
        let got: Vec<String> = lifecycle_events(&finalization, &case.events, 1_800_000_000_000)
            .unwrap()
            .into_iter()
            .map(|event| match event.id.as_str() {
                RUN => event.json,
                fresh => event.json.replace(fresh, "01JGENERATED00000000000000"),
            })
            .collect();
        assert_eq!(got, case.want, "{}", case.name);
    }
}
