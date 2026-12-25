//! Run finalization over Go's run state and queue, ported from
//! `pkg/execution/executor/finalize.go` (`Finalize`, `finalizeEvents`,
//! `finalizeRemoveJobs`, `FinalizePermanentlyFailedRun`) and
//! `functionFinishedData`, `correlationID` in `executor.go`. Completed, failed
//! and cancelled runs all end here.
//!
//! As Go: state is deleted before the events are published. A failed publish
//! releases the finalization claim and returns the error, so another attempt
//! that still holds the events can publish them.
//!
//! Not ported here: run spans (R052), manual semaphore release (R030), deferred
//! runs (R045), the fast resume of an invoking parent (R037; the published
//! event resumes it), metrics, and `apiresult` responses (R047).

use crate::executor::Executor;
use native_step_state::go_json::{go_json, go_raw};
use native_step_state::queue_consumer::{Retry, RunError};
use native_step_state::queue_store::QueueError;
use native_step_state::run_state::{Identifier, RunMetadata, RunStateError};
use redis::aio::ConnectionLike;
use serde::Deserialize;
use serde_json::{Map, Value, value::RawValue};
use std::{
    collections::BTreeMap,
    future::Future,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

const FINISHED: &str = "inngest/function.finished";
const FAILED: &str = "inngest/function.failed";
const CANCELLED: &str = "inngest/function.cancelled";
/// Go `state.DefaultErrorMessage` and `DefaultErrorName`.
const DEFAULT_ERROR_MESSAGE: &str = "Function execution error";
const DEFAULT_ERROR_NAME: &str = "Error";
/// Go `processErrorString`'s bound.
const MAX_ERROR_FIELD: usize = 32 * 1024;
/// Go `finalizeRemoveJobs`.
const MAX_SWEEPS: usize = 3;
const SWEEP_PAUSE: Duration = Duration::from_millis(50);
/// Go `util.NewRetryConf`.
const LOAD_ATTEMPTS: u32 = 5;
const LOAD_BACKOFF: Duration = Duration::from_millis(100);

/// Go `DriverResponse.Output` as the SDK drivers set it.
#[derive(Debug, Clone)]
pub enum Output {
    /// `json.RawMessage`: published byte for byte, compacted.
    Raw(Box<RawValue>),
    /// A decoded object: published with Go's key order and number forms.
    Map(Map<String, Value>),
    Text(String),
}

/// Go `FinalizeResponse`: how the run ended.
#[derive(Debug, Clone)]
pub enum Response {
    /// A `DriverResponse`; the run failed when `error` (Go `Err`) is non-empty.
    Driver {
        error: Option<String>,
        output: Option<Output>,
    },
    /// The data of a `RunComplete` opcode, never wrapped.
    RunComplete(Option<Box<RawValue>>),
}

impl Response {
    /// Go's fail-early response (`Handled::Failed`): the standard error,
    /// serialized under `error`, as a string output.
    pub fn failed_early(name: &str, message: &str) -> Self {
        let text = |text: &str| go_json(&Value::String(text.into())).unwrap_or_default();
        Self::Driver {
            error: Some(name.into()),
            output: Some(Output::Text(format!(
                "{{\"error\":{{\"error\":{},\"name\":{},\"message\":{}}}}}",
                text(&format!("{name}: {message}")),
                text(name),
                text(message)
            ))),
        }
    }

    /// An empty driver response, as Go's `Cancel` passes.
    pub fn empty() -> Self {
        Self::Driver {
            error: None,
            output: None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    Completed,
    Failed,
    Cancelled,
}
impl Status {
    /// Go `enums.StepStatus.String`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "Completed",
            Self::Failed => "Failed",
            Self::Cancelled => "Cancelled",
        }
    }
}

/// Go `FinalizeOpts`.
#[derive(Debug, Clone)]
pub struct Finalization<'a> {
    pub metadata: &'a RunMetadata,
    pub response: Response,
    pub function_slug: &'a str,
    /// The triggering events; loaded from the run's state when empty.
    pub events: &'a [String],
    pub cancel: bool,
    /// The stored ID of the queue item being worked on, which is not dequeued.
    pub current_job: Option<&'a str>,
}
impl Finalization<'_> {
    /// Go `FinalizeOpts.Status`.
    pub fn status(&self) -> Status {
        match &self.response {
            _ if self.cancel => Status::Cancelled,
            Response::Driver { error: Some(e), .. } if !e.is_empty() => Status::Failed,
            _ => Status::Completed,
        }
    }
}

/// One `inngest/function.*` event to publish.
#[derive(Debug, Clone)]
pub struct LifecycleEvent {
    pub id: String,
    pub name: &'static str,
    /// The event as Go marshals it.
    pub json: String,
}

/// A triggering event, decoded as Go's `event.Event`.
#[derive(Deserialize)]
struct Trigger {
    #[serde(default)]
    id: String,
    #[serde(default)]
    name: String,
    #[serde(default)]
    data: Option<Map<String, Value>>,
    #[serde(default)]
    ts: i64,
    #[serde(default)]
    v: String,
    #[serde(default)]
    meta: Meta,
    #[serde(default)]
    user: Option<Map<String, Value>>,
}
#[derive(Default, Deserialize)]
struct Meta {
    #[serde(default)]
    sessions: Option<BTreeMap<String, String>>,
    #[serde(default)]
    propagated_sessions: Option<BTreeMap<String, String>>,
}

fn invalid(error: impl std::fmt::Display) -> RunError {
    RunError::new(Retry::Attempts, format!("error finalizing run: {error}"))
}

fn encode(value: &Value) -> Result<String, RunError> {
    go_json(value).map_err(|_| invalid("unencodable JSON"))
}

fn text(value: &str) -> Result<String, RunError> {
    encode(&Value::String(value.into()))
}

fn raw(value: &RawValue) -> Result<String, RunError> {
    go_raw(value.get()).map_err(|_| invalid("unencodable JSON"))
}

/// An object in the order given.
fn object<'a>(fields: impl IntoIterator<Item = (&'a str, String)>) -> String {
    let fields: Vec<String> = fields
        .into_iter()
        .map(|(key, value)| format!("\"{key}\":{value}"))
        .collect();
    format!("{{{}}}", fields.join(","))
}

fn map(value: &Option<Map<String, Value>>) -> Result<String, RunError> {
    match value {
        Some(map) => encode(&Value::Object(map.clone())),
        None => Ok("{}".into()),
    }
}

fn sessions(value: &BTreeMap<String, String>) -> Result<String, RunError> {
    encode(&serde_json::to_value(value).map_err(invalid)?)
}

impl Trigger {
    /// Go `correlationID`.
    fn correlation_id(&self) -> Option<&str> {
        self.data
            .as_ref()?
            .get("_inngest")?
            .get("correlation_id")?
            .as_str()
    }

    fn has_sessions(&self) -> bool {
        self.meta.sessions.as_ref().is_some_and(|s| !s.is_empty())
    }

    fn has_meta(&self) -> bool {
        self.has_sessions()
            || (self.meta.propagated_sessions.as_ref()).is_some_and(|s| !s.is_empty())
    }

    /// Go `Event.Map`, the finished data's `event`.
    fn as_map(&self) -> Result<String, RunError> {
        let mut fields = BTreeMap::from([
            ("data", map(&self.data)?),
            ("id", text(&self.id)?),
            ("name", text(&self.name)?),
            ("ts", self.ts.to_string()),
            ("user", map(&self.user)?),
        ]);
        if !self.v.is_empty() {
            fields.insert("v", text(&self.v)?);
        }
        if let Some(found) = self.meta.sessions.as_ref().filter(|s| !s.is_empty()) {
            fields.insert("meta", object([("sessions", sessions(found)?)]));
        }
        Ok(object(fields))
    }

    /// An entry of the finished data's `events`: `fatih/structs` over the
    /// struct, so `omitempty` drops only zero values, not empty maps.
    fn as_struct(&self) -> Result<String, RunError> {
        let data = match &self.data {
            Some(data) => encode(&Value::Object(data.clone()))?,
            None => "null".into(),
        };
        let mut fields = BTreeMap::from([("data", data), ("name", text(&self.name)?)]);
        if !self.id.is_empty() {
            fields.insert("id", text(&self.id)?);
        }
        if self.ts != 0 {
            fields.insert("ts", self.ts.to_string());
        }
        if !self.v.is_empty() {
            fields.insert("v", text(&self.v)?);
        }
        if self.user.is_some() {
            fields.insert("user", map(&self.user)?);
        }
        if self.has_meta() {
            let mut meta = BTreeMap::new();
            if let Some(found) = &self.meta.sessions {
                meta.insert("sessions", sessions(found)?);
            }
            if let Some(found) = &self.meta.propagated_sessions {
                meta.insert("propagated_sessions", sessions(found)?);
            }
            fields.insert("meta", object(meta));
        }
        Ok(object(fields))
    }

    /// Go's `Meta` field on the published event.
    fn published_meta(&self) -> Result<Option<String>, RunError> {
        if !self.has_meta() {
            return Ok(None);
        }
        let mut fields = Vec::new();
        for (name, value) in [
            ("sessions", &self.meta.sessions),
            ("propagated_sessions", &self.meta.propagated_sessions),
        ] {
            if let Some(found) = value.as_ref().filter(|s| !s.is_empty()) {
                fields.push((name, sessions(found)?));
            }
        }
        Ok(Some(object(fields)))
    }
}

/// Go `processErrorString`.
fn error_object(value: &str) -> Option<Map<String, Value>> {
    if value.len() > MAX_ERROR_FIELD {
        return None;
    }
    let unquoted = serde_json::from_str::<String>(value).ok();
    let found: Option<Map<String, Value>> =
        serde_json::from_str(unquoted.as_deref().unwrap_or(value)).ok()?;
    Some(found.unwrap_or_default())
}

/// Go `DriverResponse.StandardError`, encoded with its keys sorted as the
/// `fatih/structs` map is.
fn standard_error(error: &str, output: Option<&Output>) -> Result<String, RunError> {
    let message = |text: &str| {
        let value = Value::String(text.into());
        Map::from_iter([("message".to_owned(), value)])
    };
    let mut fields = match output {
        Some(Output::Raw(raw)) => serde_json::from_str(raw.get()).unwrap_or_default(),
        Some(Output::Map(map)) => map.clone(),
        Some(Output::Text(text)) if !text.is_empty() => message(text),
        _ => Map::new(),
    };
    // Go `processErrorFields`.
    for field in ["error", "body"] {
        let inner = match fields.get(field) {
            Some(Value::Object(inner)) => Some(inner.clone()),
            Some(Value::String(inner)) => error_object(inner),
            _ => None,
        };
        if let Some(inner) = inner {
            fields = inner;
            break;
        }
    }
    let found = |key: &str| {
        fields
            .get(key)
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
    };
    // `Err` replaces the defaults that the output did not override.
    let or_error = |key: &str| {
        let value = found(key).unwrap_or(DEFAULT_ERROR_MESSAGE);
        if value == DEFAULT_ERROR_MESSAGE {
            error
        } else {
            value
        }
    };
    let mut standard = BTreeMap::from([
        ("error", text(or_error("error"))?),
        ("message", text(or_error("message"))?),
        ("name", text(found("name").unwrap_or(DEFAULT_ERROR_NAME))?),
    ]);
    if let Some(stack) = found("stack") {
        standard.insert("stack", text(stack)?);
    }
    if let Some(cause) = fields.get("cause") {
        standard.insert("cause", encode(cause)?);
    }
    Ok(object(standard))
}

/// Go `functionFinishedData.setResponse`: the `error` and `result` fields.
fn outcome(response: &Response) -> Result<(Option<String>, Option<String>), RunError> {
    Ok(match response {
        Response::RunComplete(data) => (
            None,
            Some(match data {
                Some(data) => raw(data)?,
                None => "null".into(),
            }),
        ),
        Response::Driver { error, output } => {
            let failed = match error {
                Some(error) => Some(standard_error(error, output.as_ref())?),
                None => None,
            };
            let result = match output {
                Some(Output::Raw(data)) => Some(raw(data)?),
                Some(Output::Map(map)) => Some(encode(&Value::Object(map.clone()))?),
                Some(Output::Text(value)) => Some(text(value)?),
                None => None,
            };
            (failed, result)
        }
    })
}

/// Go `finalizeEvents`: `function.finished` for the first event of a batch and
/// for every event with an invoke correlation ID, each followed by
/// `function.failed` or `function.cancelled`.
pub fn lifecycle_events(
    finalization: &Finalization<'_>,
    events: &[String],
    now_ms: i64,
) -> Result<Vec<LifecycleEvent>, RunError> {
    let run_id = &finalization.metadata.identifier.run_id;
    let status = finalization.status();
    let triggers = events
        .iter()
        .map(|event| serde_json::from_str::<Trigger>(event).map_err(invalid))
        .collect::<Result<Vec<_>, _>>()?;
    let all: Vec<String> = triggers
        .iter()
        .map(Trigger::as_struct)
        .collect::<Result<_, _>>()?;
    let all = format!("[{}]", all.join(","));
    let (error, result) = outcome(&finalization.response)?;

    let mut published = Vec::new();
    for (index, trigger) in triggers.iter().enumerate() {
        // Lifecycle events never report on lifecycle events.
        if trigger.name == FAILED || trigger.name == FINISHED {
            continue;
        }
        let correlation = trigger.correlation_id();
        if correlation.is_none() && index > 0 {
            continue;
        }
        let mut data = BTreeMap::from([
            ("_inngest", object([("status", text(status.as_str())?)])),
            ("event", trigger.as_map()?),
            ("events", all.clone()),
            ("function_id", text(finalization.function_slug)?),
            ("run_id", text(run_id)?),
        ]);
        if let Some(correlation) = correlation {
            data.insert("correlation_id", text(correlation)?);
        }
        if let Some(error) = &error {
            data.insert("error", error.clone());
        }
        if let Some(result) = &result {
            data.insert("result", result.clone());
        }
        let data = object(data);
        let meta = trigger.published_meta()?;
        let event = |id: String, name: &'static str| -> Result<LifecycleEvent, RunError> {
            let mut fields = vec![
                ("id", text(&id)?),
                ("name", text(name)?),
                ("data", data.clone()),
                ("ts", now_ms.to_string()),
            ];
            fields.extend(meta.clone().map(|meta| ("meta", meta)));
            let json = object(fields);
            Ok(LifecycleEvent { id, name, json })
        };
        let fresh = crate::intake::random_ulid(now_ms).map_err(|_| invalid("no event ID"))?;
        published.push(event(crate::intake::ulid_string(&fresh), FINISHED)?);
        // The run ID as event ID deduplicates parallel finalizations.
        match status {
            Status::Cancelled => published.push(event(run_id.clone(), CANCELLED)?),
            Status::Failed => published.push(event(run_id.clone(), FAILED)?),
            Status::Completed => {}
        }
    }
    Ok(published)
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_millis() as i64)
}

/// Go `util.WithRetry` for a state load; a missing run is not retried.
async fn retried<T, F, Fut>(load: F) -> Result<T, RunStateError>
where
    F: Fn() -> Fut,
    Fut: Future<Output = Result<T, RunStateError>>,
{
    let mut backoff = LOAD_BACKOFF;
    let mut attempt = 1;
    loop {
        match load().await {
            Err(error) if attempt < LOAD_ATTEMPTS && !gone(&error) => {
                eprintln!("error loading run state, retrying: {error}");
                tokio::time::sleep(backoff).await;
                backoff *= 2;
                attempt += 1;
            }
            result => return result,
        }
    }
}

/// Go `isRunStateGone`.
fn gone(error: &RunStateError) -> bool {
    matches!(
        error,
        RunStateError::RunNotFound | RunStateError::EventNotFound
    )
}

impl<C> Executor<C>
where
    C: ConnectionLike + Clone + Send + Sync + 'static,
{
    /// Go `Finalize`: deletes the run's state and queued jobs, then publishes
    /// its lifecycle events once. An `Err` is a failed publish.
    ///
    /// Go runs it on `context.WithoutCancel`: it is spawned, so a dropped
    /// caller (a job whose lease was lost) cannot stop it between the state
    /// delete and the publish.
    pub async fn finalize<P, Fut>(
        &self,
        finalization: Finalization<'_>,
        publish: P,
    ) -> Result<(), RunError>
    where
        P: FnOnce(Vec<LifecycleEvent>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), RunError>> + Send + 'static,
    {
        let executor = self.clone();
        let metadata = finalization.metadata.clone();
        let response = finalization.response;
        let function_slug = finalization.function_slug.to_owned();
        let events = finalization.events.to_vec();
        let cancel = finalization.cancel;
        let current_job = finalization.current_job.map(str::to_owned);
        let task = tokio::spawn(async move {
            let finalization = Finalization {
                metadata: &metadata,
                response,
                function_slug: &function_slug,
                events: &events,
                cancel,
                current_job: current_job.as_deref(),
            };
            executor.run_finalization(finalization, publish).await
        });
        match task.await {
            Ok(result) => result,
            Err(error) => match error.try_into_panic() {
                Ok(panic) => std::panic::resume_unwind(panic),
                Err(error) => Err(invalid(error)),
            },
        }
    }

    async fn run_finalization<P, Fut>(
        &self,
        finalization: Finalization<'_>,
        publish: P,
    ) -> Result<(), RunError>
    where
        P: FnOnce(Vec<LifecycleEvent>) -> Fut,
        Fut: Future<Output = Result<(), RunError>>,
    {
        let identifier = &finalization.metadata.identifier;
        let run_id = &identifier.run_id;
        // Read before the state is deleted.
        let loaded;
        let events = if finalization.events.is_empty() {
            loaded = self
                .state
                .load_events(&identifier.function_id, run_id)
                .await
                .unwrap_or_else(|error| {
                    eprintln!("error loading run events to finalize {run_id}: {error}");
                    Vec::new()
                });
            &loaded
        } else {
            finalization.events
        };
        if !identifier.semaphores.is_empty() {
            eprintln!("run {run_id} holds semaphores, which are not released (R030)");
        }

        // `None`: another finalization publishes the events.
        let claim = match self.state.claim_finalization(identifier).await {
            Ok(token) => token.map(Some),
            Err(error) => {
                eprintln!("error claiming finalization of {run_id}, not deduplicating: {error}");
                Some(None)
            }
        };
        if let Err(error) = self.state.delete(identifier).await {
            eprintln!("error deleting state of {run_id} in finalize: {error}");
        }
        self.remove_run_jobs(identifier, finalization.current_job)
            .await;

        let Some(token) = claim else {
            return Ok(());
        };
        let published = match lifecycle_events(&finalization, events, now_ms()) {
            Ok(events) => publish(events).await,
            Err(error) => Err(error),
        };
        let Err(mut error) = published else {
            return Ok(());
        };
        if let Some(token) = token
            && let Err(release) = self.state.release_finalization(identifier, &token).await
        {
            error.message = format!(
                "{}; error releasing finalization claim: {release}",
                error.message
            );
        }
        Err(error)
    }

    /// Go `finalizeRemoveJobs`: a finished run needs none of its other jobs.
    /// Swept again while items are found, as a concurrent executor may still be
    /// enqueueing one. Failures are only logged.
    async fn remove_run_jobs(&self, identifier: &Identifier, current_job: Option<&str>) {
        let run_id = &identifier.run_id;
        for sweep in 1..=MAX_SWEEPS {
            let items = match self.queue.run_jobs(run_id, &identifier.env_id).await {
                Ok(items) => items,
                Err(error) => {
                    eprintln!("error fetching run jobs of {run_id}: {error}");
                    return;
                }
            };
            let mut removed = 0;
            for item in items {
                if current_job == Some(item.id.as_str()) {
                    continue;
                }
                match self.queue.dequeue(&item).await {
                    Ok(()) => removed += 1,
                    Err(QueueError::ItemNotFound) => {}
                    Err(error) => eprintln!("error dequeueing run job of {run_id}: {error}"),
                }
            }
            if removed == 0 {
                return;
            }
            if sweep < MAX_SWEEPS {
                tokio::time::sleep(SWEEP_PAUSE).await;
            }
        }
    }

    /// Go `FinalizePermanentlyFailedRun`: the queue is about to drop a job of a
    /// run nothing else will drive. An `Err` means the state could not be read
    /// and the job must stay queued. The caller skips runs the executor already
    /// finalized.
    pub async fn finalize_permanently_failed<P, Fut>(
        &self,
        identifier: &Identifier,
        function_slug: &str,
        current_job: Option<&str>,
        publish: P,
    ) -> Result<(), RunError>
    where
        P: FnOnce(Vec<LifecycleEvent>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), RunError>> + Send + 'static,
    {
        let run_id = &identifier.run_id;
        let load_failed = |error: RunStateError| {
            RunError::new(
                Retry::Always,
                format!("error loading permanently failed run {run_id}: {error}"),
            )
        };
        let metadata = match retried(|| self.state.load_metadata(run_id)).await {
            Ok(metadata) => metadata,
            Err(error) if gone(&error) => return Ok(()),
            Err(error) => return Err(load_failed(error)),
        };
        let function = &metadata.identifier.function_id;
        let events = match retried(|| self.state.load_events(function, run_id)).await {
            Ok(events) => events,
            Err(error) if gone(&error) => {
                eprintln!("finalizing permanently failed run {run_id} without events: {error}");
                Vec::new()
            }
            Err(error) => return Err(load_failed(error)),
        };
        let name = "InngestErrInternal";
        let finalization = Finalization {
            metadata: &metadata,
            response: Response::failed_early(
                name,
                "The function run failed due to an internal error and could not continue.",
            ),
            function_slug,
            events: &events,
            cancel: false,
            current_job,
        };
        // State is deleted by now, so retrying the job cannot help.
        if let Err(error) = self.finalize(finalization, publish).await {
            eprintln!("error finalizing permanently failed run {run_id}: {error:?}");
        }
        Ok(())
    }
}
