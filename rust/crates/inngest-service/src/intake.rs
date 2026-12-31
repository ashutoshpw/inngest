use base64::{
    Engine, alphabet,
    engine::general_purpose::{GeneralPurpose, GeneralPurposeConfig},
};
#[cfg(test)]
use native_step_state::schedule::{ScheduleBatch, ScheduleBatchEvent, VersionedScheduleSource};
use native_step_state::{
    RunIdentity,
    schedule::{
        RerunProvenanceV1, ScheduleEvent, ScheduleFunction, ScheduleSource, ScheduleSourceRerunV3,
        ScheduleSourceV1,
    },
};
use serde::Serialize;
use serde_json::{Map, Number, Value, json};
use sqlx::{Connection, Row, SqliteConnection, SqlitePool};
use std::{
    borrow::Cow,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use axum::body::Bytes;

use crate::event_run_store::{
    EventBatchRow, EventRow, EventRunSchedulingRepository, FunctionEventReservation,
    ScheduledRunRow, SqliteEventRunRepository,
};
use crate::{eventstream, inbound};

/// Go bounds each event but not the request; the body is buffered here, so it
/// is bounded too.
pub const MAX_EVENT_BODY_BYTES: usize = 64 * 1024 * 1024;
pub const EVENT_ID_SEED_HEADER: &str = "x-inngest-event-id-seed";
const ACCOUNT_ID: &str = "00000000-0000-4000-a000-000000000000";
pub(crate) const WORKSPACE_ID: &str = "00000000-0000-4000-b000-000000000000";
const FUNCTION_EVENT_IDEMPOTENCY_MS: i64 = 24 * 60 * 60 * 1_000;
const ULID_MAX_TIMESTAMP: u64 = (1_u64 << 48) - 1;
const MAX_SCHEDULE_TICK_WAITS: usize = 5;
const ULID_ALPHABET: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
const GO_BASE64: GeneralPurpose = GeneralPurpose::new(
    &alphabet::STANDARD,
    GeneralPurposeConfig::new().with_decode_allow_trailing_bits(true),
);

#[derive(Debug)]
pub struct IntakeError {
    pub status: u16,
    pub message: Cow<'static, str>,
}

/// Go `apiutil.EventAPIResponse`.
#[derive(Serialize)]
pub struct EventResponse {
    /// One entry per event, in order; empty for each event that failed.
    pub ids: Vec<String>,
    pub status: u16,
    /// The first failure.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl EventResponse {
    /// A request refused as a whole.
    pub fn refused(status: u16, message: &str) -> Self {
        Self {
            ids: vec![String::new()],
            status,
            error: Some(message.to_owned()),
        }
    }

    fn fail(&mut self, status: u16, message: impl Into<String>) {
        if self.error.is_none() {
            self.status = status;
            self.error = Some(message.into());
        }
    }
}

pub(crate) struct EventInput {
    pub(crate) external_id: String,
    pub(crate) name: String,
    pub(crate) data: Value,
    pub(crate) user: Value,
    pub(crate) version: Option<String>,
    pub(crate) timestamp_ms: i64,
    /// True when Go's inbound normalization supplied the event timestamp from
    /// the receive clock because the request omitted it (or sent zero).
    pub(crate) timestamp_was_defaulted: bool,
    pub(crate) sessions: inbound::Sessions,
}

trait ScheduleClock: Sync {
    fn now_ms(&self) -> Result<i64, IntakeError>;

    async fn wait_one_millisecond(&self);
}

struct SystemScheduleClock;

impl ScheduleClock for SystemScheduleClock {
    fn now_ms(&self) -> Result<i64, IntakeError> {
        now_millis().ok_or_else(|| error(500, "could not read system clock"))
    }

    async fn wait_one_millisecond(&self) {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

async fn schedule_clock_after_event(
    clock: &impl ScheduleClock,
    event_timestamp_ms: i64,
    timestamp_was_defaulted: bool,
) -> Result<i64, IntakeError> {
    let mut schedule_now_ms = clock.now_ms()?;
    if !timestamp_was_defaulted || schedule_now_ms != event_timestamp_ms {
        return Ok(schedule_now_ms);
    }
    for _ in 0..MAX_SCHEDULE_TICK_WAITS {
        clock.wait_one_millisecond().await;
        schedule_now_ms = clock.now_ms()?;
        if schedule_now_ms > event_timestamp_ms {
            break;
        }
    }
    Ok(schedule_now_ms)
}

pub(crate) struct FunctionSchedule {
    pub(crate) app_id: String,
    pub(crate) function_id: String,
    pub(crate) function_version: i64,
    pub(crate) name: String,
    pub(crate) slug: String,
    pub(crate) step_id: String,
    pub(crate) step_name: String,
    pub(crate) step_uri: String,
    pub(crate) retries: i64,
    /// Canonical registered concurrency config, retained to snapshot the
    /// accepted event's direct queue buckets at schedule time.
    pub(crate) concurrency: Option<Value>,
    /// Canonical registered start throttle config.
    pub(crate) throttle: Option<Value>,
    /// Go inngest.Function.Cancel entries (`cancelOn`).
    pub(crate) cancel: Vec<Value>,
    /// Go inngest.Function.RateLimit (also the `idempotency` option).
    pub(crate) rate_limit: Option<crate::flow::RateLimit>,
    /// Go Function.RunPriorityFactor of the run's trigger event, in seconds.
    pub(crate) priority: Option<String>,
    /// Go inngest.Function.Timeouts, canonical `{start?, finish?}`.
    pub(crate) timeouts: Option<Value>,
    /// Go inngest.Function.Singleton.
    pub(crate) singleton: Option<crate::singleton::Singleton>,
    /// Go inngest.Function.Debounce.
    pub(crate) debounce: Option<crate::debounce::Debounce>,
    /// Go inngest.Function.EventBatch.
    pub(crate) batch: Option<crate::batch::Batch>,
}

impl FunctionSchedule {
    pub(crate) fn priority_factor(&self, event: &Value) -> i64 {
        crate::flow::run_priority_factor(self.priority.as_deref(), event)
    }
}

/// Go `API.ReceiveEvent` after its key checks: every event is handled, even
/// when an earlier one fails. A body or event that cannot be decoded ends the
/// request.
pub async fn receive(
    db: &SqlitePool,
    seed_header: Option<&str>,
    content_type: &str,
    body: &Bytes,
) -> EventResponse {
    receive_with_clock_mode(
        db,
        seed_header,
        content_type,
        body,
        &SystemScheduleClock,
        false,
    )
    .await
}

pub(crate) async fn receive_direct(
    db: &SqlitePool,
    seed_header: Option<&str>,
    content_type: &str,
    body: &Bytes,
) -> EventResponse {
    receive_with_clock_mode(
        db,
        seed_header,
        content_type,
        body,
        &SystemScheduleClock,
        true,
    )
    .await
}

async fn receive_with_clock_mode<C: ScheduleClock>(
    db: &SqlitePool,
    seed_header: Option<&str>,
    content_type: &str,
    body: &Bytes,
    clock: &C,
    allow_connect: bool,
) -> EventResponse {
    let parsed = eventstream::parse(body, content_type, eventstream::MAX_EVENT_SIZE).await;
    let mut response = EventResponse {
        ids: Vec::with_capacity(parsed.items.len().max(1)),
        status: 200,
        error: None,
    };
    let mut decoded_all = true;
    for (position, item) in parsed.items.iter().enumerate() {
        response.ids.push(String::new());
        let event = match inbound::decode(item) {
            Ok(event) => event,
            Err(message) => {
                response.fail(400, message);
                decoded_all = false;
                break;
            }
        };
        // Go numbers a request's events from 1 when seeding their IDs.
        let index = u32::try_from(position + 1).unwrap_or(u32::MAX);
        let accepted = match inbound::normalize(event) {
            Ok(event) => accept(db, seed_header, index, event, clock, allow_connect).await,
            Err(failed) => Err(failed),
        };
        match accepted {
            Ok(id) => response.ids[position] = id,
            Err(failed) => response.fail(failed.status, failed.message),
        }
    }
    if decoded_all && let Some(message) = parsed.error {
        response.fail(400, message);
    }
    if response.ids.is_empty() {
        response.ids.push(String::new());
    }
    response
}

/// Stores one event and schedules its runs, returning its internal ID.
async fn accept(
    db: &SqlitePool,
    seed_header: Option<&str>,
    index: u32,
    mut event: EventInput,
    clock: &impl ScheduleClock,
    allow_connect: bool,
) -> Result<String, IntakeError> {
    let now_ms = now_millis().ok_or_else(|| error(500, "could not read system clock"))?;
    let timestamp_was_defaulted = event.timestamp_was_defaulted;
    let internal_id = match seeded_ulid(seed_header, index) {
        Some(id) => id,
        None => random_ulid(now_ms)?,
    };
    let internal_id_text = ulid_string(&internal_id);
    if event.timestamp_ms == 0 {
        event.timestamp_ms = now_ms;
    }
    // Go receives the event first, then its asynchronous executor creates run
    // IDs from a separate clock read. If both observations land in the same
    // millisecond for a defaulted timestamp, wait outside the SQL transaction
    // for the real next tick. Do this once per event, before fan-out.
    let schedule_now_ms =
        schedule_clock_after_event(clock, event.timestamp_ms, timestamp_was_defaulted).await?;

    // Go's NewBaseTrackedEvent fills an omitted external event ID with the
    // internal ULID before storing or publishing the tracked event.
    if event.external_id.is_empty() {
        event.external_id = internal_id_text.clone();
    }
    let mut connection = db
        .acquire()
        .await
        .map_err(|_| error(500, "event database is unavailable"))?;
    let mut transaction = connection
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|_| error(500, "could not begin event transaction"))?;
    let idempotency_now_ms =
        now_millis().ok_or_else(|| error(500, "could not read system clock"))?;
    // External Valkey keys expire only after their expiry millisecond, so both
    // pruning and conflict replacement use a strict comparison.
    prune_expired_function_event_keys(&mut transaction, idempotency_now_ms).await?;

    let (schedules, unschedulable) = matching_functions(
        &mut transaction,
        &event.name,
        &event_map(&event),
        allow_connect,
    )
    .await?;
    let waiting = record_event(&mut transaction, &internal_id, &event, now_ms).await?;
    // With nothing else to take it, acknowledging the event would lose it.
    if let Some(failed) = unschedulable
        && schedules.is_empty()
        && waiting.consumed == 0
    {
        return Err(failed);
    }
    if waiting.too_large {
        // Acknowledging it would leave the waiting run to time out.
        return Err(error(
            501,
            "event is too large to resume a run that is waiting for it",
        ));
    }
    schedule_published(
        &mut transaction,
        schedules,
        &internal_id,
        &event,
        now_ms,
        schedule_now_ms,
        idempotency_now_ms,
    )
    .await?;

    transaction
        .commit()
        .await
        .map_err(|_| error(500, "could not commit event transaction"))?;
    Ok(internal_id_text)
}

/// Go `API.Invoke`: stores the invocation event and schedules the requested
/// function by ID or slug. Like Go's publisher boundary, an unknown or
/// unrepresentable target still returns the event ID; the request means the
/// invocation was accepted, not that the target has completed.
pub(crate) async fn invoke(
    db: &SqlitePool,
    seed_header: Option<&str>,
    function_id: &str,
    body: &[u8],
    allow_connect: bool,
    debug_session_id: Option<&str>,
    debug_run_id: Option<&str>,
) -> Result<String, IntakeError> {
    let now_ms = now_millis().ok_or_else(|| error(500, "could not read system clock"))?;
    let event = inbound::invocation(body, function_id, now_ms, debug_session_id, debug_run_id)?;
    let schedule_now_ms = schedule_clock_after_event(
        &SystemScheduleClock,
        event.timestamp_ms,
        event.timestamp_was_defaulted,
    )
    .await?;
    let internal_id = match seeded_ulid(seed_header, 0) {
        Some(id) => id,
        None => random_ulid(now_ms)?,
    };
    let internal_id_text = ulid_string(&internal_id);
    let mut connection = db
        .acquire()
        .await
        .map_err(|_| error(500, "event database is unavailable"))?;
    let mut transaction = connection
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|_| error(500, "could not begin invoke transaction"))?;
    let idempotency_now_ms =
        now_millis().ok_or_else(|| error(500, "could not read system clock"))?;
    prune_expired_function_event_keys(&mut transaction, idempotency_now_ms).await?;
    record_event(&mut transaction, &internal_id, &event, now_ms).await?;

    match invoked_function(&mut transaction, function_id, allow_connect).await? {
        Err(message) => {
            eprintln!("inngest-service: invocation {function_id}: {message}");
            // Go's runner publishes a function.finished error when its
            // invocation event cannot resolve a function. With no source run,
            // the empty correlation ID cannot resume a step, but other
            // functions may still subscribe to the lifecycle event.
            let failure_internal_id = random_ulid(now_ms)?;
            let failure_external_id = ulid_string(&random_ulid(now_ms)?);
            let failed = EventInput {
                external_id: failure_external_id,
                name: crate::pause::FUNCTION_FINISHED.to_owned(),
                data: json!({
                    "function_id": "",
                    "run_id": "",
                    "correlation_id": "",
                    "error": {"name": "Error", "message": message},
                }),
                user: Value::Object(Map::new()),
                version: None,
                timestamp_ms: now_ms,
                timestamp_was_defaulted: false,
                sessions: Default::default(),
            };
            record_event(&mut transaction, &failure_internal_id, &failed, now_ms).await?;
            trigger_published(
                &mut transaction,
                &failure_internal_id,
                &failed,
                now_ms,
                now_ms,
            )
            .await?;
        }
        Ok(schedule) => {
            let target = schedule.function_id.clone();
            sqlx::query("SAVEPOINT invoke_schedule")
                .execute(&mut *transaction)
                .await
                .map_err(|_| error(500, "could not begin invoke schedule"))?;
            match schedule_runs(
                &mut transaction,
                vec![schedule],
                &internal_id,
                &event,
                ScheduleRunTiming {
                    now_ms,
                    schedule_now_ms,
                    idempotency_now_ms,
                    origin: RunOrigin::Invoke,
                },
            )
            .await
            {
                Ok(_) => {}
                Err(failed) if failed.status == 501 => {
                    eprintln!(
                        "inngest-service: invocation {function_id}: target {target} skipped: {}",
                        failed.message
                    );
                    sqlx::query("ROLLBACK TO invoke_schedule")
                        .execute(&mut *transaction)
                        .await
                        .map_err(|_| error(500, "could not undo invoke schedule"))?;
                }
                Err(failed) => return Err(failed),
            }
        }
    }
    trigger_published(
        &mut transaction,
        &internal_id,
        &event,
        now_ms,
        schedule_now_ms,
    )
    .await?;
    transaction
        .commit()
        .await
        .map_err(|_| error(500, "could not commit invoke transaction"))?;
    Ok(internal_id_text)
}

/// Go `runner.functions` for an event the server publishes itself: runs every
/// function with a matching trigger. A function outside the schedule profile is
/// skipped without failing the caller's transaction.
async fn trigger_published(
    transaction: &mut SqliteConnection,
    internal_id: &[u8; 16],
    event: &EventInput,
    now_ms: i64,
    schedule_now_ms: i64,
) -> Result<(), IntakeError> {
    trigger_published_except(
        transaction,
        internal_id,
        event,
        now_ms,
        schedule_now_ms,
        None,
    )
    .await
}

/// Matches every subscriber except the explicit target of a step.invoke, which
/// was already initialized through the same scheduler (including batching).
async fn trigger_published_except(
    transaction: &mut SqliteConnection,
    internal_id: &[u8; 16],
    event: &EventInput,
    now_ms: i64,
    schedule_now_ms: i64,
    excluded_function_id: Option<&str>,
) -> Result<(), IntakeError> {
    let (schedules, _) =
        matching_functions(transaction, &event.name, &event_map(event), false).await?;
    for schedule in schedules {
        if excluded_function_id == Some(schedule.function_id.as_str()) {
            continue;
        }
        let function_id = schedule.function_id.clone();
        sqlx::query("SAVEPOINT published_trigger")
            .execute(&mut *transaction)
            .await
            .map_err(|_| error(500, "could not begin a triggered schedule"))?;
        let scheduled = schedule_published(
            &mut *transaction,
            vec![schedule],
            internal_id,
            event,
            now_ms,
            schedule_now_ms,
            now_ms,
        )
        .await;
        match scheduled {
            Ok(_) => {}
            Err(failed) if failed.status == 501 => {
                eprintln!(
                    "inngest-service: event {}: function {function_id} skipped: {}",
                    event.name, failed.message
                );
                sqlx::query("ROLLBACK TO published_trigger")
                    .execute(&mut *transaction)
                    .await
                    .map_err(|_| error(500, "could not undo a triggered schedule"))?;
            }
            Err(failed) => return Err(failed),
        }
        sqlx::query("RELEASE published_trigger")
            .execute(&mut *transaction)
            .await
            .map_err(|_| error(500, "could not end a triggered schedule"))?;
    }
    Ok(())
}

/// Stores an accepted event and consumes the pauses it satisfies (Go:
/// executor.HandlePauses), in the caller's transaction.
async fn record_event(
    transaction: &mut SqliteConnection,
    internal_id: &[u8; 16],
    event: &EventInput,
    now_ms: i64,
) -> Result<crate::pause::Matches, IntakeError> {
    let data_json = native_step_state::go_json::go_json(&event.data)
        .map_err(|_| error(500, "could not encode normalized event data"))?;
    let user_json = native_step_state::go_json::go_json(&event.user)
        .map_err(|_| error(500, "could not encode normalized event user"))?;
    let meta_json = session_meta(&event.sessions)
        .map(|meta| serde_json::to_string(&meta))
        .transpose()
        .map_err(|_| error(500, "could not encode normalized event metadata"))?;
    let event_rowid = SqliteEventRunRepository
        .insert_event(
            transaction,
            &EventRow {
                internal_id: *internal_id,
                received_at_ms: now_ms,
                event_id: event.external_id.clone(),
                event_name: event.name.clone(),
                event_data: data_json,
                event_user: user_json,
                event_v: event.version.clone(),
                event_ts_ms: event.timestamp_ms,
            },
        )
        .await
        .map_err(|_| error(500, "could not persist event"))?;
    crate::event_delivery::enqueue_if_direct_owner_in(
        transaction,
        event_rowid,
        internal_id,
        ACCOUNT_ID,
        WORKSPACE_ID,
        now_ms,
        meta_json.as_deref(),
    )
    .await
    .map_err(|_| error(500, "could not record direct event delivery"))?;
    // Go: executor.HandlePauses. Resume step.waitForEvent pauses this event
    // satisfies, in the transaction that accepts it.
    let matched = crate::pause::match_incoming(
        &mut *transaction,
        &event_map(event),
        &ulid_string(internal_id),
        now_ms,
        now_ms,
    )
    .await
    .map_err(|_| error(500, "could not match event against waiting runs"))?;

    Ok(matched)
}

/// Go `Event.Map()`: the `event` / `async` value of pause expressions.
fn event_map(event: &EventInput) -> Value {
    let mut map = Map::new();
    map.insert("name".into(), Value::String(event.name.clone()));
    map.insert("data".into(), event.data.clone());
    map.insert("user".into(), event.user.clone());
    map.insert("id".into(), Value::String(event.external_id.clone()));
    map.insert("ts".into(), Value::Number(event.timestamp_ms.into()));
    if let Some(version) = &event.version {
        map.insert("v".into(), Value::String(version.clone()));
    }
    if let Some(meta) = session_meta(&event.sessions) {
        map.insert("meta".into(), meta);
    }
    Value::Object(map)
}

/// What a scheduled run was started by.
#[derive(Clone, Copy)]
enum RunOrigin<'a> {
    /// A published event: eligible for event batching (Go runner.handleEvent).
    Event,
    /// The event of a step.invoke.
    Invoke,
    /// A cron tick of this expression.
    Cron(&'a str),
    /// A debounce that fired (Go PreventDebounce and PreventRateLimit).
    Debounced,
    /// A batch that started (Go RetrieveAndScheduleBatch: PreventRateLimit and
    /// a `<function>-<batch ID>` idempotency key instead of the event ID's).
    Batch(&'a BatchRun),
    /// An EventBatch containing at least one terminal-generated deferred
    /// event. Its exact per-member provenance is retained in Internal V4.
    InternalBatch(&'a InternalBatchRun),
    /// An inactive version-aware EventBatch. Its exact mixed V1/V2 member
    /// provenance is retained in versioned Internal V4.
    #[cfg(test)]
    VersionedBatch(
        &'a crate::batch::Started<native_step_state::terminal::InternalBatchMemberVersioned>,
    ),
    /// An explicit rerun of an existing function run.
    Rerun(&'a RerunRun),
}

struct RerunRun {
    provenance: RerunProvenanceV1,
    run_id: [u8; 16],
    from_step: Option<native_step_state::schedule::RerunFromStepV1>,
    debug_session_id: Option<String>,
    debug_run_id: Option<String>,
}

#[derive(Clone, Copy)]
struct ScheduleRunTiming<'a> {
    now_ms: i64,
    schedule_now_ms: i64,
    idempotency_now_ms: i64,
    origin: RunOrigin<'a>,
}

#[derive(Default)]
struct ScheduleOutcome {
    rate_limited: bool,
    scheduled: Vec<ScheduledRun>,
}

pub(crate) struct ScheduledRun {
    pub(crate) run_id: String,
    pub(crate) event_internal_id: [u8; 16],
    pub(crate) source_payload: String,
}

impl RunOrigin<'_> {
    /// Go PreventRateLimit: the user explicitly asked to rerun this event.
    fn skips_rate_limit(&self) -> bool {
        match self {
            Self::Debounced | Self::Batch(_) | Self::InternalBatch(_) | Self::Rerun(_) => true,
            #[cfg(test)]
            Self::VersionedBatch(_) => true,
            _ => false,
        }
    }

    #[cfg(test)]
    fn is_versioned_batch(&self) -> bool {
        matches!(self, Self::VersionedBatch(_))
    }

    /// Go PreventDebounce: only a previously-fired debounce and a started
    /// batch bypass the current debounce configuration.
    fn skips_debounce(&self) -> bool {
        match self {
            Self::Debounced | Self::Batch(_) | Self::InternalBatch(_) => true,
            #[cfg(test)]
            Self::VersionedBatch(_) => true,
            _ => false,
        }
    }

    fn skips_event_dedupe(&self) -> bool {
        match self {
            Self::Batch(_) | Self::InternalBatch(_) | Self::Rerun(_) => true,
            #[cfg(test)]
            Self::VersionedBatch(_) => true,
            _ => false,
        }
    }
}

/// The events of a batch that started: the first is the run's trigger event
/// and `rest` are the others, in append order.
pub(crate) struct BatchRun {
    pub(crate) id: String,
    pub(crate) rest: Vec<native_step_state::schedule::ScheduleBatchEvent>,
}

struct InternalBatchRun {
    batch: BatchRun,
    members: Vec<native_step_state::terminal::InternalBatchMemberV1>,
}

/// The function facts of `schedule`'s runs.
fn schedule_function(
    schedule: &FunctionSchedule,
    priority_factor: Option<i64>,
) -> Result<ScheduleFunction, IntakeError> {
    Ok(ScheduleFunction {
        version: u32::try_from(schedule.function_version)
            .map_err(|_| error(501, "function version is outside the M2 profile"))?,
        name: schedule.name.clone(),
        slug: schedule.slug.clone(),
        step_id: schedule.step_id.clone(),
        step_name: schedule.step_name.clone(),
        step_uri: schedule.step_uri.clone(),
        retries: u32::try_from(schedule.retries)
            .map_err(|_| error(501, "retry count is outside the M2 profile"))?,
        priority_factor,
    })
}

/// The schedule source of one run of `schedule`. Its validator is the run
/// engine's admission boundary (size limits included), so an event is refused
/// here, before its transaction commits, or not at all.
fn schedule_payload(
    schedule: &FunctionSchedule,
    internal_id: &[u8; 16],
    run_id: [u8; 16],
    event: &EventInput,
    received_at_ms: i64,
    schedule_now_ms: i64,
    origin: RunOrigin<'_>,
) -> Result<String, IntakeError> {
    #[cfg(test)]
    if let RunOrigin::VersionedBatch(started) = origin {
        let versioned =
            versioned_internal_batch_source(schedule, started.clone(), run_id, received_at_ms)?
                .ok_or_else(|| error(501, "versioned batch has no events"))?;
        return String::from_utf8(versioned.to_bytes().map_err(|_| {
            error(
                501,
                "event or registered function is outside the direct schedule profile",
            )
        })?)
        .map_err(|_| error(500, "could not encode schedule source"));
    }
    // Go executor.schedule: the factor is computed once from the trigger event.
    let event_map = event_map(event);
    let priority_factor = Some(schedule.priority_factor(&event_map)).filter(|factor| *factor != 0);
    let constraints = crate::flow::schedule_constraints(
        &schedule.function_id,
        ACCOUNT_ID,
        WORKSPACE_ID,
        schedule.concurrency.as_ref(),
        schedule.throttle.as_ref(),
        &event_map,
    )
    .map_err(|_| {
        error(
            501,
            "registered flow constraints are outside the direct profile",
        )
    })?;
    let source = ScheduleSourceV1 {
        v: 1,
        identity: RunIdentity {
            run_id: ulid_string(&run_id),
            function_id: schedule.function_id.clone(),
            account_id: ACCOUNT_ID.to_owned(),
            env_id: WORKSPACE_ID.to_owned(),
            app_id: schedule.app_id.clone(),
        },
        internal_event_id: ulid_string(internal_id),
        function: schedule_function(schedule, priority_factor)?,
        event: ScheduleEvent {
            id: event.external_id.clone(),
            name: event.name.clone(),
            data: event.data.clone(),
            ts: event.timestamp_ms,
            v: event.version.clone(),
            user: event.user.clone(),
            meta: session_meta(&event.sessions),
        },
        constraints,
        received_at_ms,
        scheduled_at_ms: match origin {
            RunOrigin::Batch(run) => run
                .rest
                .iter()
                .map(|extra| extra.event.ts)
                .fold(event.timestamp_ms, i64::max)
                .max(schedule_now_ms),
            RunOrigin::InternalBatch(run) => run
                .batch
                .rest
                .iter()
                .map(|extra| extra.event.ts)
                .fold(event.timestamp_ms, i64::max)
                .max(schedule_now_ms),
            _ => event.timestamp_ms.max(schedule_now_ms),
        },
        batch: match origin {
            RunOrigin::Batch(run) => Some(native_step_state::schedule::ScheduleBatch {
                id: run.id.clone(),
                events: run.rest.clone(),
            }),
            RunOrigin::InternalBatch(run) => Some(native_step_state::schedule::ScheduleBatch {
                id: run.batch.id.clone(),
                events: run.batch.rest.clone(),
            }),
            _ => None,
        },
    };
    let source = match origin {
        RunOrigin::Rerun(rerun) => ScheduleSource::RerunV3(Box::new(ScheduleSourceRerunV3 {
            v: 3,
            schedule: source,
            rerun: rerun.provenance.clone(),
            from_step: rerun.from_step.clone(),
            debug_session_id: rerun.debug_session_id.clone(),
            debug_run_id: rerun.debug_run_id.clone(),
        })),
        RunOrigin::InternalBatch(run) => {
            ScheduleSource::InternalBatchV4(native_step_state::terminal::InternalScheduleBatchV4 {
                v: 4,
                schedule: source,
                members: run.members.clone(),
            })
        }
        _ => ScheduleSource::PublicV1(source),
    };
    String::from_utf8(source.to_bytes().map_err(|_| {
        error(
            501,
            "event or registered function is outside the M2 schedule profile",
        )
    })?)
    .map_err(|_| error(500, "could not encode schedule source"))
}

/// Build the V1 schedule facts for the inactive versioned batch source adapter.
#[cfg(test)]
fn versioned_schedule_source_v1(
    schedule: &FunctionSchedule,
    internal_id: &[u8; 16],
    run_id: [u8; 16],
    event: &EventInput,
    received_at_ms: i64,
    schedule_now_ms: i64,
    batch: Option<ScheduleBatch>,
) -> Result<ScheduleSourceV1, IntakeError> {
    // Go executor.schedule: the factor is computed once from the trigger event.
    let mapped_event = event_map(event);
    let priority_factor =
        Some(schedule.priority_factor(&mapped_event)).filter(|factor| *factor != 0);
    let constraints = crate::flow::schedule_constraints(
        &schedule.function_id,
        ACCOUNT_ID,
        WORKSPACE_ID,
        schedule.concurrency.as_ref(),
        schedule.throttle.as_ref(),
        &mapped_event,
    )
    .map_err(|_| {
        error(
            501,
            "registered flow constraints are outside the direct profile",
        )
    })?;
    let scheduled_at_ms = batch
        .as_ref()
        .map(|batch| {
            batch
                .events
                .iter()
                .map(|extra| extra.event.ts)
                .fold(event.timestamp_ms, i64::max)
        })
        .unwrap_or(event.timestamp_ms)
        .max(schedule_now_ms);
    Ok(ScheduleSourceV1 {
        v: 1,
        identity: RunIdentity {
            run_id: ulid_string(&run_id),
            function_id: schedule.function_id.clone(),
            account_id: ACCOUNT_ID.to_owned(),
            env_id: WORKSPACE_ID.to_owned(),
            app_id: schedule.app_id.clone(),
        },
        internal_event_id: ulid_string(internal_id),
        function: schedule_function(schedule, priority_factor)?,
        event: ScheduleEvent {
            id: event.external_id.clone(),
            name: event.name.clone(),
            data: event.data.clone(),
            ts: event.timestamp_ms,
            v: event.version.clone(),
            user: event.user.clone(),
            meta: session_meta(&event.sessions),
        },
        constraints,
        received_at_ms,
        scheduled_at_ms,
        batch,
    })
}

/// Source-only sibling of `schedule_internal_batch` for the opt-in versioned
/// batch codec. It consumes the exact append-order `Started` snapshot and has
/// no SQL writes, rematching, or dispatch authority.
#[cfg(test)]
pub(crate) fn versioned_internal_batch_source(
    schedule: &FunctionSchedule,
    started: crate::batch::Started<native_step_state::terminal::InternalBatchMemberVersioned>,
    run_id: [u8; 16],
    now_ms: i64,
) -> Result<Option<VersionedScheduleSource>, IntakeError> {
    let crate::batch::Started { id, items } = started;
    if items.is_empty() {
        return Ok(None);
    }
    if items.len() > native_step_state::schedule::MAX_BATCH_EVENTS {
        return Err(error(501, "batch exceeds the direct schedule profile"));
    }

    let mut items = items.into_iter();
    let first = items.next().expect("nonempty batch checked above");
    let first_event = event_from_map(&first.event, now_ms);
    let mut members = Vec::with_capacity(1 + items.len());
    members.push(first.internal_member.unwrap_or(
        native_step_state::terminal::InternalBatchMemberVersioned {
            event_json: None,
            provenance: None,
        },
    ));
    let mut rest = Vec::with_capacity(items.len());
    for item in items {
        let event = event_from_map(&item.event, now_ms);
        rest.push(ScheduleBatchEvent {
            internal_event_id: ulid_string(&item.internal_id),
            event: ScheduleEvent {
                id: event.external_id,
                name: event.name,
                data: event.data,
                ts: event.timestamp_ms,
                v: event.version,
                user: event.user,
                meta: session_meta(&event.sessions),
            },
        });
        members.push(item.internal_member.unwrap_or(
            native_step_state::terminal::InternalBatchMemberVersioned {
                event_json: None,
                provenance: None,
            },
        ));
    }
    let has_internal_member = members.iter().any(|member| member.provenance.is_some());
    if members
        .iter()
        .any(|member| member.event_json.is_some() != member.provenance.is_some())
    {
        return Err(error(501, "batch member provenance is incomplete"));
    }
    let source = versioned_schedule_source_v1(
        schedule,
        &first.internal_id,
        run_id,
        &first_event,
        now_ms,
        now_ms,
        Some(ScheduleBatch { id, events: rest }),
    )?;
    let bytes = if has_internal_member {
        native_step_state::terminal::InternalScheduleBatchVersionedV4 {
            v: 4,
            schedule: source,
            members,
        }
        .to_bytes()
        .map_err(|_| {
            error(
                501,
                "event or registered function is outside the direct schedule profile",
            )
        })?
    } else {
        // Keep public-only batches on their established V1 wire format.
        source.to_bytes().map_err(|_| {
            error(
                501,
                "event or registered function is outside the direct schedule profile",
            )
        })?
    };
    VersionedScheduleSource::from_bytes(&bytes)
        .map(Some)
        .map_err(|_| {
            error(
                501,
                "event or registered function is outside the direct schedule profile",
            )
        })
}

/// Creates a run, its status and its schedule outbox row for each function,
/// skipping a function that already ran for this event ID (Go: the
/// function-scoped 24-hour event idempotency key).
async fn schedule_runs(
    transaction: &mut SqliteConnection,
    schedules: Vec<FunctionSchedule>,
    internal_id: &[u8; 16],
    event: &EventInput,
    timing: ScheduleRunTiming<'_>,
) -> Result<ScheduleOutcome, IntakeError> {
    let ScheduleRunTiming {
        now_ms,
        schedule_now_ms,
        idempotency_now_ms,
        origin,
    } = timing;
    // An outbox becomes eligible at receipt time. The immutable source keeps
    // future scheduling separately, so state can exist before its queue is due.
    let function_event_id = event.external_id.as_str();
    let mut rate_limited = false;
    let mut scheduled = Vec::new();
    for schedule in schedules {
        // Go createCancellationPauses fails the schedule on a `cancel` timeout
        // it cannot parse, so that function's run never starts.
        if schedule.cancel.iter().any(|cancel| {
            cancel
                .get("timeout")
                .and_then(Value::as_str)
                .is_some_and(|timeout| {
                    sdk_transport::wait_for_event::parse_timeout_ms(timeout, now_ms).is_none()
                })
        }) {
            eprintln!(
                "inngest-service: function {} not started: unparseable cancel timeout",
                schedule.function_id
            );
            continue;
        }
        let run_id = match origin {
            RunOrigin::Rerun(rerun) => rerun.run_id,
            _ => random_ulid(schedule_now_ms)?,
        };
        let run_id_text = ulid_string(&run_id);
        // Admit before any flow control holds the event: a debounce is deleted
        // when it fires, so it must not hold an event no run can start with.
        let payload = schedule_payload(
            &schedule,
            internal_id,
            run_id,
            event,
            now_ms,
            schedule_now_ms,
            origin,
        )?;
        #[cfg(test)]
        let (prepared_payload, prepared_sha256) = if origin.is_versioned_batch() {
            let source = VersionedScheduleSource::from_bytes(payload.as_bytes())
                .map_err(|_| error(500, "could not validate versioned batch source"))?;
            let prepared = native_step_state::schedule::prepare_source_versioned(&source, now_ms)
                .map_err(|_| error(501, "could not prepare versioned batch source"))?;
            (
                Some(
                    String::from_utf8(prepared.as_bytes().to_vec())
                        .map_err(|_| error(500, "could not encode versioned batch witness"))?,
                ),
                Some(prepared.digest().to_owned()),
            )
        } else {
            (None, None)
        };
        #[cfg(not(test))]
        let (prepared_payload, prepared_sha256) = (None, None);
        // Go executor.schedule: a debounced function's event only creates or
        // updates its debounce (after the rate limit, which judges every
        // event). The run is scheduled when the debounce fires (`debounced`:
        // Go PreventDebounce and PreventRateLimit).
        if !origin.skips_debounce()
            && let Some(debounce) = &schedule.debounce
        {
            if !origin.skips_rate_limit()
                && let Some(rate_limit) = &schedule.rate_limit
                && !crate::flow::rate_limit_admits(
                    &mut *transaction,
                    &schedule.function_id,
                    rate_limit,
                    &event_map(event),
                    now_ms,
                )
                .await
                .map_err(|_| error(500, "could not check the function rate limit"))?
            {
                rate_limited = true;
                continue;
            }
            crate::debounce::debounce(
                &mut *transaction,
                &schedule.function_id,
                debounce,
                &event_map(event),
                internal_id,
                now_ms,
            )
            .await
            .map_err(|_| error(500, "could not debounce the event"))?;
            continue;
        }
        // BEGIN IMMEDIATE serializes this insert with other intake processes;
        // the unique key then mirrors Go's function-scoped 24-hour idempotency.
        // A batch's events were not judged by the event-ID key; the batch is
        // the unit (its ID is the run's idempotency key).
        let claimed = if origin.skips_event_dedupe() {
            true
        } else {
            SqliteEventRunRepository
                .reserve_function_event(
                    transaction,
                    &FunctionEventReservation {
                        account_id: ACCOUNT_ID.to_owned(),
                        workspace_id: WORKSPACE_ID.to_owned(),
                        function_id: schedule.function_id.clone(),
                        event_id: function_event_id.to_owned(),
                        run_id,
                        created_at_ms: idempotency_now_ms,
                        expires_at_ms: idempotency_now_ms
                            .saturating_add(FUNCTION_EVENT_IDEMPOTENCY_MS),
                    },
                )
                .await
                .map_err(|_| error(500, "could not reserve function event idempotency key"))?
        };
        if !claimed {
            continue;
        }
        // Go executor.schedule: a rate-limited event starts no run. The
        // dedupe row is released so a later send of the event is judged anew.
        if !origin.skips_rate_limit()
            && let Some(rate_limit) = &schedule.rate_limit
            && !crate::flow::rate_limit_admits(
                &mut *transaction,
                &schedule.function_id,
                rate_limit,
                &event_map(event),
                now_ms,
            )
            .await
            .map_err(|_| error(500, "could not check the function rate limit"))?
        {
            if !origin.skips_event_dedupe() {
                release_function_event_key(
                    &mut *transaction,
                    &schedule.function_id,
                    function_event_id,
                )
                .await?;
            }
            rate_limited = true;
            continue;
        }
        // Go executor.schedule: the singleton lock. `skip` drops the event
        // while another run holds it (the dedupe row is released as for a rate
        // limit), `cancel` cancels the holder and takes the lock.
        if let Some(singleton) = &schedule.singleton
            && crate::singleton::admit(
                &mut *transaction,
                &schedule.function_id,
                ACCOUNT_ID,
                singleton,
                &event_map(event),
                &run_id_text,
                now_ms,
            )
            .await
            .map_err(|_| error(500, "could not check the function singleton"))?
                == crate::singleton::Admission::Skip
        {
            if !origin.skips_event_dedupe() {
                release_function_event_key(
                    &mut *transaction,
                    &schedule.function_id,
                    function_event_id,
                )
                .await?;
            }
            continue;
        }
        let batch_id = match origin {
            RunOrigin::Batch(batch) => Some(
                ulid::Ulid::from_string(&batch.id)
                    .expect("batch IDs are generated as ULIDs")
                    .to_bytes(),
            ),
            RunOrigin::InternalBatch(batch) => Some(
                ulid::Ulid::from_string(&batch.batch.id)
                    .expect("batch IDs are generated as ULIDs")
                    .to_bytes(),
            ),
            #[cfg(test)]
            RunOrigin::VersionedBatch(batch) => Some(
                ulid::Ulid::from_string(&batch.id)
                    .expect("batch IDs are generated as ULIDs")
                    .to_bytes(),
            ),
            _ => None,
        };
        let original_run_id = match origin {
            RunOrigin::Rerun(rerun) => Some(
                ulid::Ulid::from_string(&rerun.provenance.original_run_id)
                    .expect("rerun source validates original run ULID")
                    .to_bytes(),
            ),
            _ => None,
        };
        let batch_row = match origin {
            RunOrigin::Batch(batch) => {
                let batch_ulid =
                    ulid::Ulid::from_string(&batch.id).expect("batch IDs are generated as ULIDs");
                let event_ids = std::iter::once(ulid_string(internal_id))
                    .chain(
                        batch
                            .rest
                            .iter()
                            .map(|event| event.internal_event_id.clone()),
                    )
                    .collect::<Vec<_>>()
                    .join(",");
                Some(EventBatchRow {
                    id: batch_ulid.to_string(),
                    account_id: ACCOUNT_ID.to_owned(),
                    workspace_id: WORKSPACE_ID.to_owned(),
                    app_id: schedule.app_id.clone(),
                    function_id: schedule.function_id.clone(),
                    run_id: run_id_text.clone(),
                    started_at_ms: batch_ulid.timestamp_ms() as i64,
                    executed_at_ms: ulid::Ulid::from_bytes(run_id).timestamp_ms() as i64,
                    event_ids: event_ids.into_bytes(),
                })
            }
            RunOrigin::InternalBatch(batch) => {
                let batch_ulid = ulid::Ulid::from_string(&batch.batch.id)
                    .expect("batch IDs are generated as ULIDs");
                let event_ids = std::iter::once(ulid_string(internal_id))
                    .chain(
                        batch
                            .batch
                            .rest
                            .iter()
                            .map(|extra| extra.internal_event_id.clone()),
                    )
                    .collect::<Vec<_>>()
                    .join(",");
                Some(EventBatchRow {
                    id: batch_ulid.to_string(),
                    account_id: ACCOUNT_ID.to_owned(),
                    workspace_id: WORKSPACE_ID.to_owned(),
                    app_id: schedule.app_id.clone(),
                    function_id: schedule.function_id.clone(),
                    run_id: run_id_text.clone(),
                    started_at_ms: batch_ulid.timestamp_ms() as i64,
                    executed_at_ms: ulid::Ulid::from_bytes(run_id).timestamp_ms() as i64,
                    event_ids: event_ids.into_bytes(),
                })
            }
            #[cfg(test)]
            RunOrigin::VersionedBatch(batch) => {
                let batch_ulid =
                    ulid::Ulid::from_string(&batch.id).expect("batch IDs are generated as ULIDs");
                let event_ids = std::iter::once(ulid_string(internal_id))
                    .chain(
                        batch
                            .items
                            .iter()
                            .skip(1)
                            .map(|item| ulid_string(&item.internal_id)),
                    )
                    .collect::<Vec<_>>()
                    .join(",");
                Some(EventBatchRow {
                    id: batch_ulid.to_string(),
                    account_id: ACCOUNT_ID.to_owned(),
                    workspace_id: WORKSPACE_ID.to_owned(),
                    app_id: schedule.app_id.clone(),
                    function_id: schedule.function_id.clone(),
                    run_id: run_id_text.clone(),
                    started_at_ms: batch_ulid.timestamp_ms() as i64,
                    executed_at_ms: ulid::Ulid::from_bytes(run_id).timestamp_ms() as i64,
                    event_ids: event_ids.into_bytes(),
                })
            }
            _ => None,
        };
        let retained_payload = payload.clone();
        SqliteEventRunRepository
            .persist_scheduled_run(
                transaction,
                &ScheduledRunRow {
                    account_id: ACCOUNT_ID.to_owned(),
                    workspace_id: WORKSPACE_ID.to_owned(),
                    app_id: schedule.app_id.clone(),
                    function_id: schedule.function_id.clone(),
                    function_version: schedule.function_version,
                    run_id,
                    event_internal_id: *internal_id,
                    batch_id,
                    original_run_id,
                    cron: match origin {
                        RunOrigin::Cron(expression) => Some(expression.to_owned()),
                        _ => None,
                    },
                    available_at_ms: now_ms,
                    source_payload: payload,
                    prepared_payload,
                    prepared_sha256,
                    batch: batch_row,
                },
            )
            .await
            .map_err(|_| error(500, "could not persist scheduled run and source"))?;
        scheduled.push(ScheduledRun {
            run_id: run_id_text.clone(),
            event_internal_id: *internal_id,
            source_payload: retained_payload,
        });
        // Go Schedule -> createCancellationPauses, before the run starts.
        crate::pause::create_cancellations(
            &mut *transaction,
            &crate::pause::NewCancellations {
                run_id: &run_id_text,
                function_id: &schedule.function_id,
                account_id: ACCOUNT_ID,
                cancel: &schedule.cancel,
                trigger_event: &event_map(event),
            },
            now_ms,
        )
        .await
        .map_err(|_| error(500, "could not persist cancellation pauses"))?;
        // Go Schedule: the start timeout's eager cancellation job.
        crate::timeouts::create(
            &mut *transaction,
            &run_id_text,
            &schedule.function_id,
            ACCOUNT_ID,
            schedule.timeouts.as_ref(),
            now_ms,
        )
        .await
        .map_err(|_| error(500, "could not persist function timeouts"))?;
    }

    Ok(ScheduleOutcome {
        rate_limited,
        scheduled,
    })
}

/// Releases the function-scoped event ID key of an event that started no run,
/// so a later send of the event is judged anew.
async fn release_function_event_key(
    transaction: &mut SqliteConnection,
    function_id: &str,
    event_id: &str,
) -> Result<(), IntakeError> {
    SqliteEventRunRepository
        .release_function_event(transaction, ACCOUNT_ID, WORKSPACE_ID, function_id, event_id)
        .await
        .map_err(|_| error(500, "could not release function event idempotency key"))?;
    Ok(())
}

/// Go `handleCron`: publish the `inngest/scheduled.timer` event of one tick
/// and schedule a run of the function it fires for. The event ID is the tick's
/// RFC 3339 time (Go's idempotency key), so the function-scoped event-ID
/// dedupe key admits each tick of a function once. The run starts at `fireAt`.
pub(crate) async fn schedule_cron(
    transaction: &mut SqliteConnection,
    schedule: FunctionSchedule,
    tick: &crate::cron::Tick<'_>,
    now_ms: i64,
) -> Result<(), IntakeError> {
    prune_expired_function_event_keys(transaction, now_ms).await?;
    let internal_id = random_ulid(now_ms)?;
    let event = EventInput {
        external_id: crate::cron::rfc3339(tick.scheduled_ms),
        name: crate::cron::EVENT_NAME.to_owned(),
        data: serde_json::json!({
            "cron": tick.expression,
            "scheduledAt": crate::cron::rfc3339(tick.scheduled_ms),
            "fireAt": crate::cron::rfc3339(tick.fire_at_ms),
        }),
        user: Value::Object(Map::new()),
        version: None,
        timestamp_ms: tick.fire_at_ms,
        timestamp_was_defaulted: false,
        sessions: Default::default(),
    };
    record_event(transaction, &internal_id, &event, now_ms).await?;
    schedule_runs(
        transaction,
        vec![schedule],
        &internal_id,
        &event,
        ScheduleRunTiming {
            now_ms,
            schedule_now_ms: now_ms,
            idempotency_now_ms: now_ms,
            origin: RunOrigin::Cron(tick.expression),
        },
    )
    .await?;
    // Go publishes the timer event, so triggers on it run too.
    trigger_published(transaction, &internal_id, &event, now_ms, now_ms).await
}

/// The `EventInput` of a stored `Event.Map()`.
pub(crate) fn event_from_map(event: &Value, now_ms: i64) -> EventInput {
    EventInput {
        external_id: event
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned(),
        name: event
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned(),
        data: event.get("data").cloned().unwrap_or(Value::Null),
        user: event.get("user").cloned().unwrap_or(Value::Null),
        version: event.get("v").and_then(Value::as_str).map(str::to_owned),
        timestamp_ms: event.get("ts").and_then(Value::as_i64).unwrap_or(now_ms),
        timestamp_was_defaulted: false,
        sessions: event
            .pointer("/meta/sessions")
            .and_then(|sessions| serde_json::from_value(sessions.clone()).ok())
            .unwrap_or_default(),
    }
}

/// Go `Event.Meta` as expressions and the SDK see it: absent without sessions.
fn session_meta(sessions: &inbound::Sessions) -> Option<Value> {
    (!sessions.is_empty()).then(|| json!({"sessions": sessions}))
}

/// Go `handleDebounce` -> `Schedule` with `PreventDebounce` and
/// `PreventRateLimit`: schedules the run of a debounce that fired, with its
/// last event. The event was recorded when it arrived.
pub(crate) async fn schedule_debounced(
    transaction: &mut SqliteConnection,
    schedule: FunctionSchedule,
    internal_id: &[u8; 16],
    event: &Value,
    now_ms: i64,
) -> Result<(), IntakeError> {
    prune_expired_function_event_keys(transaction, now_ms).await?;
    let event = event_from_map(event, now_ms);
    schedule_runs(
        transaction,
        vec![schedule],
        internal_id,
        &event,
        ScheduleRunTiming {
            now_ms,
            schedule_now_ms: now_ms,
            idempotency_now_ms: now_ms,
            origin: RunOrigin::Debounced,
        },
    )
    .await
    .map(|_| ())
}

/// Schedules one direct rerun after its caller has authenticated the retained
/// parent source, event and owner inside the same immediate transaction.
/// Function registration is resolved now, matching Go's rerun lookup; run and
/// outbox persistence remain atomic with that validation transaction.
pub(crate) struct RerunScheduleOptions {
    pub(crate) provenance: RerunProvenanceV1,
    pub(crate) from_step: Option<native_step_state::schedule::RerunFromStepV1>,
    pub(crate) debug_session_id: Option<String>,
    pub(crate) debug_run_id: Option<String>,
    pub(crate) now_ms: i64,
}

pub(crate) async fn schedule_rerun(
    transaction: &mut SqliteConnection,
    function_id: &str,
    internal_id: &[u8; 16],
    event: &EventInput,
    options: RerunScheduleOptions,
) -> Result<String, IntakeError> {
    let RerunScheduleOptions {
        provenance,
        from_step,
        debug_session_id,
        debug_run_id,
        now_ms,
    } = options;
    let schedule = match current_schedule(&mut *transaction, function_id)
        .await
        .map_err(|_| error(500, "could not read the active function registration"))?
    {
        None => return Err(error(404, "function is not actively registered")),
        Some(Ok(schedule)) => schedule,
        Some(Err(failed)) => return Err(failed),
    };
    let run_id = random_ulid(now_ms)?;
    let run_id_text = ulid_string(&run_id);
    let rerun = RerunRun {
        provenance,
        run_id,
        from_step,
        debug_session_id,
        debug_run_id,
    };
    schedule_runs(
        transaction,
        vec![schedule],
        internal_id,
        event,
        ScheduleRunTiming {
            now_ms,
            schedule_now_ms: now_ms,
            idempotency_now_ms: now_ms,
            origin: RunOrigin::Rerun(&rerun),
        },
    )
    .await?;
    Ok(run_id_text)
}

/// Go `runner.handleEvent`: appends the event to the batch of each batching
/// function it matches and schedules the batches that start; the other
/// functions run the event as usual.
async fn schedule_published(
    transaction: &mut SqliteConnection,
    schedules: Vec<FunctionSchedule>,
    internal_id: &[u8; 16],
    event: &EventInput,
    now_ms: i64,
    schedule_now_ms: i64,
    idempotency_now_ms: i64,
) -> Result<ScheduleOutcome, IntakeError> {
    let mut direct = Vec::with_capacity(schedules.len());
    let mut started = Vec::new();
    let map = event_map(event);
    for schedule in schedules {
        let Some(batch) = &schedule.batch else {
            direct.push(schedule);
            continue;
        };
        // A held event is scheduled after its request was answered, so it is
        // admitted on its own first.
        schedule_payload(
            &schedule,
            internal_id,
            random_ulid(now_ms)?,
            event,
            now_ms,
            schedule_now_ms,
            RunOrigin::Event,
        )?;
        match crate::batch::append(
            &mut *transaction,
            &schedule.function_id,
            batch,
            &map,
            internal_id,
            now_ms,
        )
        .await
        .map_err(|_| error(500, "could not append the event to its batch"))?
        {
            crate::batch::Appended::Unbatched => direct.push(schedule),
            crate::batch::Appended::Held => {}
            crate::batch::Appended::Started(batch) => started.push((schedule, batch)),
        }
    }
    let outcome = schedule_runs(
        &mut *transaction,
        direct,
        internal_id,
        event,
        ScheduleRunTiming {
            now_ms,
            schedule_now_ms,
            idempotency_now_ms,
            origin: RunOrigin::Event,
        },
    )
    .await?;
    for (schedule, batch) in started {
        schedule_batch(&mut *transaction, schedule, batch, now_ms, schedule_now_ms).await?;
    }
    Ok(outcome)
}

/// Go `RetrieveAndScheduleBatch`: one run of the function with the events of a
/// batch that started; the first event is the run's trigger event.
async fn schedule_batch(
    transaction: &mut SqliteConnection,
    schedule: FunctionSchedule,
    started: crate::batch::Started,
    now_ms: i64,
    schedule_now_ms: i64,
) -> Result<Option<ScheduledRun>, IntakeError> {
    let mut items = started.items.into_iter();
    let Some(first) = items.next() else {
        return Ok(None);
    };
    let rest = items
        .map(|item| {
            let event = event_from_map(&item.event, now_ms);
            native_step_state::schedule::ScheduleBatchEvent {
                internal_event_id: ulid_string(&item.internal_id),
                event: ScheduleEvent {
                    id: event.external_id,
                    name: event.name,
                    data: event.data,
                    ts: event.timestamp_ms,
                    v: event.version,
                    user: event.user,
                    meta: session_meta(&event.sessions),
                },
            }
        })
        .collect();
    let run = BatchRun {
        id: started.id,
        rest,
    };
    let event = event_from_map(&first.event, now_ms);
    let outcome = schedule_runs(
        transaction,
        vec![schedule],
        &first.internal_id,
        &event,
        ScheduleRunTiming {
            now_ms,
            schedule_now_ms,
            idempotency_now_ms: now_ms,
            origin: RunOrigin::Batch(&run),
        },
    )
    .await?;
    Ok(outcome.scheduled.into_iter().next())
}

/// Schedules a started batch that contains terminal-generated deferred
/// events. The ordered member envelope preserves provenance for every event,
/// including public events sharing the same registered EventBatch.
pub(crate) async fn schedule_internal_batch(
    transaction: &mut SqliteConnection,
    schedule: FunctionSchedule,
    started: crate::batch::Started,
    now_ms: i64,
) -> Result<Option<ScheduledRun>, IntakeError> {
    let mut items = started.items.into_iter();
    let Some(first) = items.next() else {
        return Ok(None);
    };
    let mut members = vec![first.internal_member.clone().unwrap_or(
        native_step_state::terminal::InternalBatchMemberV1 {
            event_json: None,
            provenance: None,
        },
    )];
    let mut rest = Vec::new();
    for item in items {
        let event = event_from_map(&item.event, now_ms);
        rest.push(native_step_state::schedule::ScheduleBatchEvent {
            internal_event_id: ulid_string(&item.internal_id),
            event: ScheduleEvent {
                id: event.external_id,
                name: event.name,
                data: event.data,
                ts: event.timestamp_ms,
                v: event.version,
                user: event.user,
                meta: session_meta(&event.sessions),
            },
        });
        members.push(item.internal_member.unwrap_or(
            native_step_state::terminal::InternalBatchMemberV1 {
                event_json: None,
                provenance: None,
            },
        ));
    }
    if members.len() != rest.len() + 1 || members.iter().all(|member| member.provenance.is_none()) {
        return Err(error(
            501,
            "deferred batch is outside the direct schedule profile",
        ));
    }
    let event = event_from_map(&first.event, now_ms);
    let batch = BatchRun {
        id: started.id,
        rest,
    };
    let internal_batch = InternalBatchRun { batch, members };
    let outcome = schedule_runs(
        transaction,
        vec![schedule],
        &first.internal_id,
        &event,
        ScheduleRunTiming {
            now_ms,
            schedule_now_ms: now_ms,
            idempotency_now_ms: now_ms,
            origin: RunOrigin::InternalBatch(&internal_batch),
        },
    )
    .await?;
    if outcome.scheduled.len() > 1 {
        return Err(error(500, "deferred batch scheduled more than one child"));
    }
    Ok(outcome.scheduled.into_iter().next())
}

/// A batch whose timeout passed (`batch::fire_due`): runs the function as it
/// is registered now. False when there is nothing to run.
pub(crate) async fn schedule_started_batch(
    transaction: &mut SqliteConnection,
    function_id: &str,
    started: crate::batch::Started,
    now_ms: i64,
) -> Result<bool, String> {
    schedule_started_batch_with_receipt(transaction, function_id, started, now_ms)
        .await
        .map(|scheduled| scheduled.is_some())
}

/// Schedules a batch that was taken while appending a generated event and
/// returns the exact accepted run/source when scheduling succeeds. Public-only
/// batches use the normal `RunOrigin::Batch` path; batches containing deferred
/// members use the V4 source path.
pub(crate) async fn schedule_started_batch_with_receipt(
    transaction: &mut SqliteConnection,
    function_id: &str,
    started: crate::batch::Started,
    now_ms: i64,
) -> Result<Option<ScheduledRun>, String> {
    let label = format!("batch {} of {function_id}", started.id);
    let sql = |error: sqlx::Error| format!("{label}: {error}");
    let schedule = match current_schedule(&mut *transaction, function_id)
        .await
        .map_err(sql)?
    {
        None => return Ok(None),
        Some(Ok(schedule)) => schedule,
        Some(Err(failed)) => {
            eprintln!("inngest-service: {label} skipped: {}", failed.message);
            return Ok(None);
        }
    };
    if started.items.iter().any(|item| {
        item.internal_member
            .as_ref()
            .is_some_and(|member| member.provenance.is_some())
    }) {
        return schedule_internal_batch(transaction, schedule, started, now_ms)
            .await
            .map_err(|failed| format!("{label}: {}", failed.message));
    }
    schedule_public_batch_with_receipt(transaction, schedule, started, now_ms, label).await
}

/// Schedules a public-only batch using a registration already selected in the
/// caller's transaction. Terminal matching uses this after appending against
/// that same registration and only when the taken batch has no internal members.
pub(crate) async fn schedule_started_batch_with_resolved_schedule(
    transaction: &mut SqliteConnection,
    schedule: FunctionSchedule,
    started: crate::batch::Started,
    now_ms: i64,
) -> Result<Option<ScheduledRun>, String> {
    let label = format!("batch {} of {}", started.id, schedule.function_id);
    if started.items.iter().any(|item| {
        item.internal_member
            .as_ref()
            .is_some_and(|member| member.provenance.is_some())
    }) {
        return Err(format!(
            "{label}: resolved public scheduler received an internal batch"
        ));
    }
    schedule_public_batch_with_receipt(transaction, schedule, started, now_ms, label).await
}

async fn schedule_public_batch_with_receipt(
    transaction: &mut SqliteConnection,
    schedule: FunctionSchedule,
    started: crate::batch::Started,
    now_ms: i64,
    label: String,
) -> Result<Option<ScheduledRun>, String> {
    let sql = |error: sqlx::Error| format!("{label}: {error}");
    sqlx::query("SAVEPOINT batch_fire")
        .execute(&mut *transaction)
        .await
        .map_err(sql)?;
    match schedule_batch(&mut *transaction, schedule, started, now_ms, now_ms).await {
        Ok(scheduled) => Ok(scheduled),
        // Outside the M2 schedule profile: nothing to run.
        Err(failed) if failed.status == 501 => {
            eprintln!("inngest-service: {label} skipped: {}", failed.message);
            sqlx::query("ROLLBACK TO batch_fire")
                .execute(&mut *transaction)
                .await
                .map_err(sql)?;
            Ok(None)
        }
        Err(failed) => Err(format!("{label}: {}", failed.message)),
    }
}

/// Inactive version-aware sibling for a due batch. It resolves the currently
/// registered function inside the caller's transaction and does not rematch
/// the batch's events. Public-only batches retain the established V1 path.
#[cfg(test)]
pub(crate) async fn schedule_started_batch_with_receipt_versioned(
    transaction: &mut SqliteConnection,
    function_id: &str,
    started: crate::batch::Started<native_step_state::terminal::InternalBatchMemberVersioned>,
    now_ms: i64,
) -> Result<Option<ScheduledRun>, String> {
    let label = format!("versioned batch {} of {function_id}", started.id);
    let sql = |error: sqlx::Error| format!("{label}: {error}");
    let schedule = match current_schedule(&mut *transaction, function_id)
        .await
        .map_err(sql)?
    {
        None => return Ok(None),
        Some(Ok(schedule)) => schedule,
        Some(Err(failed)) => {
            eprintln!("inngest-service: {label} skipped: {}", failed.message);
            return Ok(None);
        }
    };
    // The test-only source builder retains public-only batches as V1 while
    // still writing the prepared witness required by compact V32 replay.
    let Some(first) = started.items.first() else {
        return Ok(None);
    };
    let event = event_from_map(&first.event, now_ms);
    let outcome = schedule_runs(
        transaction,
        vec![schedule],
        &first.internal_id,
        &event,
        ScheduleRunTiming {
            now_ms,
            schedule_now_ms: now_ms,
            idempotency_now_ms: now_ms,
            origin: RunOrigin::VersionedBatch(&started),
        },
    )
    .await
    .map_err(|failed| format!("{label}: {}", failed.message))?;
    if outcome.scheduled.len() > 1 {
        return Err(format!(
            "{label}: versioned batch scheduled more than one run"
        ));
    }
    Ok(outcome.scheduled.into_iter().next())
}

/// The registered function `function_id` as it is now, for work that fires
/// later (debounce, batch). None when it is gone, archived or a Connect
/// function; the inner error is a registration the M2 profile cannot schedule.
pub(crate) async fn current_schedule(
    connection: &mut SqliteConnection,
    function_id: &str,
) -> Result<Option<Result<FunctionSchedule, IntakeError>>, sqlx::Error> {
    let row = sqlx::query(
        "SELECT functions.app_id, functions.config, apps.method
         FROM functions JOIN apps ON apps.id = functions.app_id
         WHERE functions.id = ? AND functions.archived_at IS NULL AND apps.archived_at IS NULL",
    )
    .bind(function_id)
    .fetch_optional(&mut *connection)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    if row.try_get::<String, _>("method")? == "connect" {
        eprintln!(
            "inngest-service: function {function_id}: Connect functions are outside the M2 execution profile"
        );
        return Ok(None);
    }
    let config: Value = serde_json::from_str(&row.try_get::<String, _>("config")?)
        .map_err(|error| sqlx::Error::Decode(Box::new(error)))?;
    let Some(config) = config.as_object() else {
        return Ok(None);
    };
    Ok(Some(select_function_schedule(
        function_id.to_owned(),
        row.try_get("app_id")?,
        config,
    )))
}

/// What step.invoke publishes (Go handleGeneratorInvokeFunction ->
/// event.NewInvocationEvent).
pub(crate) struct InvokeRequest<'a> {
    /// The invoke pause: event `inngest/function.finished`, opcode
    /// InvokeFunction.
    pub pause: crate::pause::NewPause<'a>,
    pub correlation_id: &'a str,
    /// opts.function_id: the target function's ID or slug.
    pub target: &'a str,
    pub payload: &'a sdk_transport::invoke::InvokePayload,
    /// The `_inngest` metadata (Go event.InngestMetadata).
    pub metadata: Value,
}

/// Go handleGeneratorInvokeFunction (pause write, then handleInvokeEvent)
/// and the runner's handling of the published `inngest/function.invoked`
/// event (FindInvokedFunction + initialize), in one transaction. Writes the
/// pause, stores the invocation event and schedules a run of the target
/// function, chosen by function ID or slug rather than by trigger. Returns the
/// pause expiry. Publishes once per pause: when the opcode is handled again
/// (Go relies on the pause/timeout job already existing) nothing new is
/// published.
///
/// When the target cannot be found or scheduled, Go's runner calls
/// InvokeFailHandler, which emits `inngest/function.finished` with the error
/// and the correlation ID; that event resumes the invoking step with the error
/// here as well.
pub(crate) async fn publish_invoke(
    db: &SqlitePool,
    request: &InvokeRequest<'_>,
) -> Result<i64, IntakeError> {
    let now_ms = now_millis().ok_or_else(|| error(500, "could not read system clock"))?;
    let timestamp_was_defaulted = request.payload.ts.is_none();
    let event_timestamp_ms = request.payload.ts.unwrap_or(now_ms);
    let schedule_now_ms = schedule_clock_after_event(
        &SystemScheduleClock,
        event_timestamp_ms,
        timestamp_was_defaulted,
    )
    .await?;
    let mut connection = db
        .acquire()
        .await
        .map_err(|_| error(500, "event database is unavailable"))?;
    let mut transaction = connection
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|_| error(500, "could not begin invoke transaction"))?;
    let (inserted, expires_at_ms) = crate::pause::insert(&mut transaction, &request.pause)
        .await
        .map_err(|_| error(500, "could not persist invoke pause"))?;
    if !inserted {
        transaction
            .rollback()
            .await
            .map_err(|_| error(500, "could not end invoke transaction"))?;
        return Ok(expires_at_ms);
    }
    prune_expired_function_event_keys(&mut transaction, now_ms).await?;

    let internal_id = random_ulid(now_ms)?;
    let payload = request.payload;
    let mut data = payload.data.clone();
    data.insert("_inngest".into(), request.metadata.clone());
    let mut data = Value::Object(data);
    let mut user = Value::Object(payload.user.clone().unwrap_or_default());
    normalize_go_numbers(&mut data);
    normalize_go_numbers(&mut user);
    let event = EventInput {
        external_id: payload
            .id
            .clone()
            .unwrap_or_else(|| ulid_string(&internal_id)),
        name: native_step_state::schedule::INVOKE_EVENT_NAME.to_owned(),
        data,
        user,
        version: payload.v.clone(),
        timestamp_ms: event_timestamp_ms,
        timestamp_was_defaulted,
        sessions: Default::default(),
    };
    record_event(&mut transaction, &internal_id, &event, now_ms).await?;

    let failure = match invoked_function(&mut transaction, request.target, true).await? {
        Err(message) => Some(message),
        Ok(schedule) => {
            // A run the M2 schedule profile cannot represent fails the
            // invoke like an unknown function instead of aborting the caller.
            sqlx::query("SAVEPOINT invoke_schedule")
                .execute(&mut *transaction)
                .await
                .map_err(|_| error(500, "could not begin invoke schedule"))?;
            match schedule_runs(
                &mut transaction,
                vec![schedule],
                &internal_id,
                &event,
                ScheduleRunTiming {
                    now_ms,
                    schedule_now_ms,
                    idempotency_now_ms: now_ms,
                    origin: RunOrigin::Invoke,
                },
            )
            .await
            {
                Ok(_) => None,
                Err(failed) if failed.status == 501 => {
                    sqlx::query("ROLLBACK TO invoke_schedule")
                        .execute(&mut *transaction)
                        .await
                        .map_err(|_| error(500, "could not undo invoke schedule"))?;
                    Some(format!(
                        "could not invoke function with ID: {}: {}",
                        request.target, failed.message
                    ))
                }
                Err(failed) => return Err(failed),
            }
        }
    };
    if let Some(message) = failure {
        eprintln!(
            "inngest-service: run {} step {}: {message}",
            request.pause.run_id, request.pause.step_id
        );
        // Go util.CreateInvokeFailedEvent.
        let failed_id = random_ulid(now_ms)?;
        let failed = EventInput {
            external_id: ulid_string(&failed_id),
            name: crate::pause::FUNCTION_FINISHED.to_owned(),
            data: serde_json::json!({
                "function_id": "",
                "run_id": "",
                "correlation_id": request.correlation_id,
                "error": {"name": "Error", "message": message},
            }),
            user: Value::Object(Map::new()),
            version: None,
            timestamp_ms: now_ms,
            timestamp_was_defaulted: false,
            sessions: Default::default(),
        };
        record_event(&mut transaction, &failed_id, &failed, now_ms).await?;
        trigger_published(&mut transaction, &failed_id, &failed, now_ms, now_ms).await?;
    }
    // Go runner.functions also matches the invocation event against triggers,
    // beside the invoked function (which its event ID keeps from running twice).
    trigger_published(
        &mut transaction,
        &internal_id,
        &event,
        now_ms,
        schedule_now_ms,
    )
    .await?;
    transaction
        .commit()
        .await
        .map_err(|_| error(500, "could not commit invoke transaction"))?;
    Ok(expires_at_ms)
}

/// Direct-executor publisher. The source pause lives in Valkey, so this
/// adapter records the invocation receipt, target schedule, and schedules for
/// other event subscribers here. It deliberately does not call `record_event`,
/// which would match SQLite pauses owned by the live intake path.
pub(crate) async fn publish_direct_step_invoke(
    db: &SqlitePool,
    publication: &crate::executor::invoke_direct::InvokePublication,
) -> Result<crate::executor::invoke_direct::InvokePublishOutcome, IntakeError> {
    use crate::executor::invoke_direct::InvokePublishOutcome;

    let expected_key = uuid::Uuid::new_v5(
        &uuid::Uuid::NAMESPACE_OID,
        format!("{}{}", publication.run_id, publication.step_id).as_bytes(),
    )
    .to_string();
    let expected_correlation = format!("{}.{}", publication.run_id, publication.step_id);
    if publication.dedupe_key != expected_key || publication.correlation_id != expected_correlation
    {
        return Err(error(
            409,
            "direct invoke dedupe key does not match its immutable run and step",
        ));
    }
    let invocation_timestamp_ms = publication.payload.ts.unwrap_or(publication.receipt_at_ms);
    let internal_id = direct_invoke_internal_id(publication, invocation_timestamp_ms)?;
    let internal_id_text = ulid_string(&internal_id);
    let mut event_data = publication.payload.data.clone();
    event_data.insert(
        "_inngest".into(),
        json!({
            "source_app_id": publication.source_app_id,
            "source_fn_id": publication.function_id,
            "source_fn_v": publication.source_function_version,
            "fn_id": publication.target_function_id,
            "correlation_id": publication.correlation_id,
            "expire": publication.expires_at_ms,
            "gid": publication.group_id,
            "name": publication.display_name,
        }),
    );
    let mut data = Value::Object(event_data);
    let mut user = Value::Object(publication.payload.user.clone().unwrap_or_default());
    normalize_go_numbers(&mut data);
    normalize_go_numbers(&mut user);
    let event = EventInput {
        external_id: publication
            .payload
            .id
            .clone()
            .unwrap_or_else(|| internal_id_text.clone()),
        name: native_step_state::schedule::INVOKE_EVENT_NAME.to_owned(),
        data,
        user,
        version: publication.payload.v.clone(),
        timestamp_ms: invocation_timestamp_ms,
        timestamp_was_defaulted: publication.payload.ts.is_none(),
        sessions: Default::default(),
    };
    let schedule_now_ms = schedule_clock_after_event(
        &SystemScheduleClock,
        event.timestamp_ms,
        event.timestamp_was_defaulted,
    )
    .await?;
    let expected_received_at = sqlite_timestamp(publication.receipt_at_ms);
    let data_json = serde_json::to_string(&event.data)
        .map_err(|_| error(500, "could not encode invoke event data"))?;
    let user_json = serde_json::to_string(&event.user)
        .map_err(|_| error(500, "could not encode invoke event user"))?;
    let event_timestamp = sqlite_timestamp(event.timestamp_ms);

    let mut connection = db
        .acquire()
        .await
        .map_err(|_| error(500, "invoke event database is unavailable"))?;
    let mut transaction = connection
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|_| error(500, "could not begin direct invoke transaction"))?;

    let parent = retained_parent_schedule_source(&mut transaction, &publication.run_id)
        .await?
        .ok_or_else(|| error(409, "direct invoke parent run source is unavailable"))?;
    if parent.account_id != publication.account_id
        || parent.workspace_id != publication.workspace_id
        || parent.source.identity().function_id != publication.function_id
        || parent.source.identity().app_id != publication.source_app_id
        || i64::from(parent.source.function().version) != publication.source_function_version
    {
        return Err(error(
            409,
            "direct invoke parent run source does not match immutable input",
        ));
    }

    // `events.internal_id` is not unique. Hold SQLite's write reservation
    // before looking up the durable receipt so concurrent retries cannot both
    // observe absence and schedule two children.
    let receipts = sqlx::query(
        "SELECT internal_id, received_at, event_id, event_name,
                event_data, event_user, event_v, event_ts
         FROM events
         WHERE event_name = ?
           AND CASE WHEN json_valid(event_data)
                    THEN json_extract(event_data, '$._inngest.correlation_id') END = ?
         ORDER BY rowid LIMIT 2",
    )
    .bind(native_step_state::schedule::INVOKE_EVENT_NAME)
    .bind(&publication.correlation_id)
    .fetch_all(&mut *transaction)
    .await
    .map_err(|_| error(500, "could not look up direct invoke receipt"))?;
    if let Some(receipt) = receipts.first() {
        if receipts.len() != 1 {
            return Err(error(409, "direct invoke receipt key is not unique"));
        }
        let matches = receipt.try_get::<Vec<u8>, _>("internal_id").ok().as_deref()
            == Some(internal_id.as_slice())
            && receipt.try_get::<String, _>("received_at").ok().as_deref()
                == Some(expected_received_at.as_str())
            && receipt.try_get::<String, _>("event_id").ok().as_deref()
                == Some(event.external_id.as_str())
            && receipt.try_get::<String, _>("event_name").ok().as_deref()
                == Some(event.name.as_str())
            && receipt.try_get::<String, _>("event_data").ok().as_deref()
                == Some(data_json.as_str())
            && receipt.try_get::<String, _>("event_user").ok().as_deref()
                == Some(user_json.as_str())
            && receipt
                .try_get::<Option<String>, _>("event_v")
                .ok()
                .flatten()
                == event.version
            && receipt.try_get::<String, _>("event_ts").ok().as_deref()
                == Some(event_timestamp.as_str());
        if !matches {
            return Err(error(
                409,
                "direct invoke receipt key was reused with different immutable input",
            ));
        }
        let invoked_run_id = direct_invoke_child_run_id(
            &mut transaction,
            &internal_id,
            None,
            &publication.target_function_id,
        )
        .await?;
        record_direct_invoke_trace(
            &mut transaction,
            publication,
            &event,
            invoked_run_id.as_deref(),
        )
        .await?;
        transaction
            .commit()
            .await
            .map_err(|_| error(500, "could not finish direct invoke receipt lookup"))?;
        return Ok(InvokePublishOutcome::AlreadyPublished);
    }

    // The parent cancellation and this publication serialize on the same
    // `BEGIN IMMEDIATE` transaction. Existing receipts above remain replayable;
    // only a new child publication is blocked by a consumed, tenant-matching
    // cancellation.
    let consumed_cancel: bool = sqlx::query_scalar(
        "SELECT EXISTS(
            SELECT 1 FROM native_pauses p
            WHERE p.run_id = ? AND p.function_id = ? AND p.account_id = ?
              AND p.cancel = 1 AND p.state = 'consumed'
        )",
    )
    .bind(&publication.run_id)
    .bind(&publication.function_id)
    .bind(&publication.account_id)
    .fetch_one(&mut *transaction)
    .await
    .map_err(|_| error(500, "could not validate direct invoke parent cancellation"))?;
    if consumed_cancel {
        return Err(error(
            409,
            "direct invoke parent run has a consumed cancellation",
        ));
    }

    insert_direct_event(
        &mut transaction,
        &internal_id,
        &event,
        &publication.account_id,
        &publication.workspace_id,
        publication.receipt_at_ms,
    )
    .await?;

    let mut invoked_target_id = None;
    let failure = match invoked_function(&mut transaction, &publication.target_function_id, true)
        .await?
    {
        Err(message) => Some(message),
        Ok(schedule) => {
            invoked_target_id = Some(schedule.function_id.clone());
            sqlx::query("SAVEPOINT direct_invoke_schedule")
                .execute(&mut *transaction)
                .await
                .map_err(|_| error(500, "could not begin direct invoke child schedule"))?;
            match schedule_published(
                &mut transaction,
                vec![schedule],
                &internal_id,
                &event,
                publication.receipt_at_ms,
                schedule_now_ms,
                publication.receipt_at_ms,
            )
            .await
            {
                Ok(outcome) if outcome.rate_limited => {
                    Some("invoked function is rate limited".to_owned())
                }
                Ok(_) => None,
                Err(failed) if failed.status == 501 => {
                    sqlx::query("ROLLBACK TO direct_invoke_schedule")
                        .execute(&mut *transaction)
                        .await
                        .map_err(|_| error(500, "could not undo direct invoke child schedule"))?;
                    sqlx::query("RELEASE direct_invoke_schedule")
                        .execute(&mut *transaction)
                        .await
                        .map_err(|_| error(500, "could not release direct invoke savepoint"))?;
                    Some(format!(
                        "could not invoke function with ID: {}: {}",
                        publication.target_function_id, failed.message
                    ))
                }
                Err(failed) => return Err(failed),
            }
        }
    };
    if let Some(message) = failure {
        let finished_at_ms =
            now_millis().ok_or_else(|| error(500, "could not read system clock"))?;
        let failure_id = direct_invoke_failure_internal_id(publication, finished_at_ms)?;
        let failure_id_text = ulid_string(&failure_id);
        let finished = EventInput {
            external_id: failure_id_text,
            name: crate::pause::FUNCTION_FINISHED.to_owned(),
            data: json!({
                "function_id": publication.target_function_id,
                "run_id": "",
                "correlation_id": publication.correlation_id,
                "error": {"name": "Error", "message": message},
            }),
            user: Value::Object(Map::new()),
            version: None,
            timestamp_ms: finished_at_ms,
            timestamp_was_defaulted: false,
            sessions: Default::default(),
        };
        insert_direct_event(
            &mut transaction,
            &failure_id,
            &finished,
            &publication.account_id,
            &publication.workspace_id,
            finished_at_ms,
        )
        .await?;
        trigger_published(
            &mut transaction,
            &failure_id,
            &finished,
            finished_at_ms,
            finished_at_ms,
        )
        .await?;
    }
    trigger_published_except(
        &mut transaction,
        &internal_id,
        &event,
        publication.receipt_at_ms,
        schedule_now_ms,
        invoked_target_id.as_deref(),
    )
    .await?;
    let invoked_run_id = direct_invoke_child_run_id(
        &mut transaction,
        &internal_id,
        invoked_target_id.as_deref(),
        &publication.target_function_id,
    )
    .await?;
    record_direct_invoke_trace(
        &mut transaction,
        publication,
        &event,
        invoked_run_id.as_deref(),
    )
    .await?;
    transaction
        .commit()
        .await
        .map_err(|_| error(500, "could not commit direct invoke publication"))?;
    Ok(InvokePublishOutcome::Published)
}

async fn direct_invoke_child_run_id(
    connection: &mut SqliteConnection,
    event_internal_id: &[u8; 16],
    resolved_target_id: Option<&str>,
    requested_target_id: &str,
) -> Result<Option<String>, IntakeError> {
    let rows = sqlx::query(
        "SELECT fr.run_id
         FROM function_runs fr
         JOIN functions f ON f.id = fr.function_id
         WHERE fr.event_id = ? AND (f.id = ? OR f.slug = ?)
         ORDER BY fr.run_id LIMIT 2",
    )
    .bind(event_internal_id.as_slice())
    .bind(resolved_target_id.unwrap_or(requested_target_id))
    .bind(requested_target_id)
    .fetch_all(&mut *connection)
    .await
    .map_err(|_| error(500, "could not read direct invoke child run"))?;
    if rows.len() > 1 {
        return Err(error(409, "direct invoke child run is not unique"));
    }
    let Some(row) = rows.first() else {
        return Ok(None);
    };
    let bytes: Vec<u8> = row
        .try_get("run_id")
        .map_err(|_| error(500, "direct invoke child run ID is invalid"))?;
    let bytes: [u8; 16] = bytes
        .try_into()
        .map_err(|_| error(500, "direct invoke child run ID is invalid"))?;
    Ok(Some(ulid_string(&bytes)))
}

async fn record_direct_invoke_trace(
    connection: &mut SqliteConnection,
    publication: &crate::executor::invoke_direct::InvokePublication,
    event: &EventInput,
    invoked_run_id: Option<&str>,
) -> Result<(), IntakeError> {
    let identity = crate::run_trace::RunIdentity {
        run_id: publication.run_id.clone(),
        account_id: publication.account_id.clone(),
        workspace_id: publication.workspace_id.clone(),
        app_id: publication.source_app_id.clone(),
        function_id: publication.function_id.clone(),
    };
    crate::run_trace::record_invoke_waiting_in(
        connection,
        &identity,
        &publication.step_id,
        &publication.display_name,
        &publication.correlation_id,
        &publication.target_function_id,
        publication.function_attempt,
        publication.expires_at_ms,
        &event.external_id,
        invoked_run_id,
        publication.receipt_at_ms,
    )
    .await
    .map_err(|_| error(500, "could not persist direct invoke trace"))
}

struct RetainedParentScheduleSource {
    account_id: String,
    workspace_id: String,
    source: ScheduleSource,
}

/// Reads the canonical source row that owns a direct invocation's parent run.
/// It binds the retry key to its tenant without adding noncanonical tenant
/// columns to the ordinary `events` row.
async fn retained_parent_schedule_source(
    connection: &mut SqliteConnection,
    run_id: &str,
) -> Result<Option<RetainedParentScheduleSource>, IntakeError> {
    let Some(run_bytes) = crate::run_status::ulid_bytes(run_id) else {
        return Ok(None);
    };
    let rows = sqlx::query(
        "SELECT o.id, o.account_id, o.workspace_id, o.payload, n.function_id
         FROM native_run_owners ro
         JOIN native_outbox o ON o.id = ro.outbox_id
         JOIN native_run_status n ON n.run_id = ?
         WHERE ro.run_id = ? AND ro.owner = 'direct'
           AND o.kind = 'schedule_run'
           AND o.dedupe_key = 'schedule:' || ro.run_id
           AND n.status IN ('queued', 'running')
           AND n.blocked_reason IS NULL
         ORDER BY o.id LIMIT 2",
    )
    .bind(run_bytes.as_slice())
    .bind(run_id)
    .fetch_all(&mut *connection)
    .await
    .map_err(|_| error(500, "could not read direct invoke parent source"))?;
    if rows.len() > 1 {
        return Err(error(500, "direct invoke parent source is not unique"));
    }
    let Some(row) = rows.first() else {
        return Ok(None);
    };
    let account_id = row
        .try_get::<String, _>("account_id")
        .map_err(|_| error(500, "invalid direct invoke parent account"))?;
    let workspace_id = row
        .try_get::<String, _>("workspace_id")
        .map_err(|_| error(500, "invalid direct invoke parent workspace"))?;
    let status_function_id = row
        .try_get::<String, _>("function_id")
        .map_err(|_| error(500, "invalid direct invoke parent status function"))?;
    let payload = row
        .try_get::<String, _>("payload")
        .map_err(|_| error(500, "invalid direct invoke parent payload"))?;
    let source = ScheduleSource::from_bytes(payload.as_bytes())
        .map_err(|_| error(500, "invalid direct invoke parent source"))?;
    let canonical = source
        .to_bytes()
        .map_err(|_| error(500, "invalid direct invoke parent source"))?;
    if canonical.as_slice() != payload.as_bytes()
        || source.identity().run_id != run_id
        || source.identity().account_id != account_id
        || source.identity().env_id != workspace_id
        || source.identity().function_id != status_function_id
    {
        return Err(error(500, "direct invoke parent source binding is invalid"));
    }
    Ok(Some(RetainedParentScheduleSource {
        account_id,
        workspace_id,
        source,
    }))
}

async fn insert_direct_event(
    transaction: &mut SqliteConnection,
    internal_id: &[u8; 16],
    event: &EventInput,
    account_id: &str,
    workspace_id: &str,
    received_at_ms: i64,
) -> Result<(), IntakeError> {
    let data_json = serde_json::to_string(&event.data)
        .map_err(|_| error(500, "could not encode direct event data"))?;
    let user_json = serde_json::to_string(&event.user)
        .map_err(|_| error(500, "could not encode direct event user"))?;
    let meta_json = session_meta(&event.sessions)
        .map(|meta| serde_json::to_string(&meta))
        .transpose()
        .map_err(|_| error(500, "could not encode direct event metadata"))?;
    // Tenant identity is bound by the source/outbox. Keep the event row shape
    // used by record_event and terminal generated events so source validation
    // can authenticate its canonical event contents.
    let event_rowid = sqlx::query(
        "INSERT INTO events
         (internal_id, received_at, event_id, event_name, event_data, event_user, event_v, event_ts)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(internal_id.as_slice())
    .bind(sqlite_timestamp(received_at_ms))
    .bind(&event.external_id)
    .bind(&event.name)
    .bind(data_json)
    .bind(user_json)
    .bind(&event.version)
    .bind(sqlite_timestamp(event.timestamp_ms))
    .execute(&mut *transaction)
    .await
    .map_err(|_| error(500, "could not persist direct invoke event"))?;
    crate::event_delivery::enqueue_if_direct_owner_in(
        transaction,
        event_rowid.last_insert_rowid(),
        internal_id,
        account_id,
        workspace_id,
        received_at_ms,
        meta_json.as_deref(),
    )
    .await
    .map_err(|_| error(500, "could not record direct invoke event delivery"))?;
    Ok(())
}

fn direct_invoke_internal_id(
    publication: &crate::executor::invoke_direct::InvokePublication,
    timestamp_ms: i64,
) -> Result<[u8; 16], IntakeError> {
    deterministic_invoke_event_id(&publication.dedupe_key, timestamp_ms)
}

fn direct_invoke_failure_internal_id(
    publication: &crate::executor::invoke_direct::InvokePublication,
    timestamp_ms: i64,
) -> Result<[u8; 16], IntakeError> {
    let key = format!("{}:function-finished", publication.dedupe_key);
    deterministic_invoke_event_id(&key, timestamp_ms)
}

fn deterministic_invoke_event_id(key: &str, timestamp_ms: i64) -> Result<[u8; 16], IntakeError> {
    let timestamp = u64::try_from(timestamp_ms)
        .ok()
        .filter(|timestamp| *timestamp <= ULID_MAX_TIMESTAMP)
        .ok_or_else(|| error(500, "event timestamp is outside the ULID range"))?;
    let entropy = uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_OID, key.as_bytes());
    let mut id = [0_u8; 16];
    id[0] = (timestamp >> 40) as u8;
    id[1] = (timestamp >> 32) as u8;
    id[2] = (timestamp >> 24) as u8;
    id[3] = (timestamp >> 16) as u8;
    id[4] = (timestamp >> 8) as u8;
    id[5] = timestamp as u8;
    id[6..].copy_from_slice(&entropy.as_bytes()[6..]);
    Ok(id)
}

/// Reads a persisted finish event by its exact invocation correlation ID.
/// Event time (`ts`) and receipt time are decoded independently.
pub(crate) async fn find_invoke_completion(
    db: &SqlitePool,
    account_id: &str,
    workspace_id: &str,
    correlation_id: &str,
) -> Result<Option<crate::executor::invoke_direct::InvokeCompletion>, IntakeError> {
    let Some((parent_run_id, step_id)) = correlation_id.split_once('.') else {
        return Ok(None);
    };
    if parent_run_id.is_empty() || step_id.is_empty() {
        return Ok(None);
    }
    let mut connection = db
        .acquire()
        .await
        .map_err(|_| error(500, "invoke completion database is unavailable"))?;
    let mut transaction = connection
        .begin()
        .await
        .map_err(|_| error(500, "could not begin invoke completion lookup"))?;
    let Some(parent) = retained_parent_schedule_source(&mut transaction, parent_run_id).await?
    else {
        return Ok(None);
    };
    if parent.account_id != account_id || parent.workspace_id != workspace_id {
        return Ok(None);
    }
    let row = sqlx::query(
        "SELECT internal_id, event_id, event_name, event_data, event_user, event_v,
                event_ts, received_at
         FROM events
         WHERE event_name = ?
           AND CASE WHEN json_valid(event_data)
                    THEN json_extract(event_data, '$.correlation_id') END = ?
         ORDER BY rowid DESC LIMIT 1",
    )
    .bind(crate::pause::FUNCTION_FINISHED)
    .bind(correlation_id)
    .fetch_optional(&mut *transaction)
    .await
    .map_err(|_| error(500, "could not read persisted invoke completion"))?;
    let Some(row) = row else {
        return Ok(None);
    };
    let internal: Vec<u8> = row
        .try_get("internal_id")
        .map_err(|_| error(500, "invalid completion internal ID"))?;
    let internal: [u8; 16] = internal
        .try_into()
        .map_err(|_| error(500, "invalid completion internal ID"))?;
    let event_id: String = row
        .try_get("event_id")
        .map_err(|_| error(500, "invalid completion event ID"))?;
    let event_name: String = row
        .try_get("event_name")
        .map_err(|_| error(500, "invalid completion event name"))?;
    let event_data: Value = serde_json::from_str(
        &row.try_get::<String, _>("event_data")
            .map_err(|_| error(500, "invalid completion event data"))?,
    )
    .map_err(|_| error(500, "invalid completion event data"))?;
    let event_user: Value = serde_json::from_str(
        &row.try_get::<String, _>("event_user")
            .map_err(|_| error(500, "invalid completion event user"))?,
    )
    .map_err(|_| error(500, "invalid completion event user"))?;
    let event_timestamp = parse_sqlite_timestamp_millis(
        &row.try_get::<String, _>("event_ts")
            .map_err(|_| error(500, "invalid completion event timestamp"))?,
    )
    .ok_or_else(|| error(500, "invalid completion event timestamp"))?;
    let received_at_ms = parse_sqlite_timestamp_millis(
        &row.try_get::<String, _>("received_at")
            .map_err(|_| error(500, "invalid completion receipt timestamp"))?,
    )
    .ok_or_else(|| error(500, "invalid completion receipt timestamp"))?;
    let version: Option<String> = row
        .try_get("event_v")
        .map_err(|_| error(500, "invalid completion event version"))?;
    let mut event = Map::new();
    event.insert("id".into(), Value::String(event_id));
    event.insert("name".into(), Value::String(event_name));
    event.insert("data".into(), event_data);
    event.insert("user".into(), event_user);
    event.insert("ts".into(), event_timestamp.into());
    if let Some(version) = version {
        event.insert("v".into(), Value::String(version));
    }
    transaction
        .commit()
        .await
        .map_err(|_| error(500, "could not finish invoke completion lookup"))?;
    Ok(Some(crate::executor::invoke_direct::InvokeCompletion {
        event: Value::Object(event),
        internal_id: ulid_string(&internal),
        received_at_ms,
    }))
}

fn parse_sqlite_timestamp_millis(timestamp: &str) -> Option<i64> {
    if let Ok(timestamp) = chrono::DateTime::parse_from_rfc3339(timestamp) {
        return Some(timestamp.timestamp_millis());
    }
    chrono::NaiveDateTime::parse_from_str(timestamp, "%Y-%m-%d %H:%M:%S%.f")
        .ok()
        .map(|timestamp| timestamp.and_utc().timestamp_millis())
}

/// Go runner.FindInvokedFunction: the active function whose ID or slug is the
/// invoke's function ID, whatever its triggers. The error is the message Go
/// sends to the invoking run.
async fn invoked_function(
    transaction: &mut SqliteConnection,
    function_id: &str,
    allow_connect: bool,
) -> Result<Result<FunctionSchedule, String>, IntakeError> {
    let row = sqlx::query(
        "SELECT functions.id, functions.app_id, functions.config, apps.method
         FROM functions JOIN apps ON apps.id = functions.app_id
         WHERE functions.archived_at IS NULL AND apps.archived_at IS NULL
           AND (functions.id = ? OR functions.slug = ?)
         ORDER BY functions.id = ? DESC LIMIT 1",
    )
    .bind(function_id)
    .bind(function_id)
    .bind(function_id)
    .fetch_optional(&mut *transaction)
    .await
    .map_err(|_| error(500, "could not read registered functions"))?;
    let Some(row) = row.filter(|_| !function_id.is_empty()) else {
        return Ok(Err(format!(
            "could not find function with ID: {function_id}"
        )));
    };
    let invalid = |_| error(500, "invalid registered function");
    let method: String = row.try_get("method").map_err(invalid)?;
    if method == "connect" && !allow_connect {
        return Ok(Err(format!(
            "could not invoke function with ID: {function_id}: Connect functions are outside the M2 execution profile"
        )));
    }
    let config: Value = serde_json::from_str(&row.try_get::<String, _>("config").map_err(invalid)?)
        .map_err(|_| error(500, "invalid registered function configuration"))?;
    let config = config
        .as_object()
        .ok_or_else(|| error(500, "invalid registered function configuration"))?;
    Ok(select_function_schedule_with_connect(
        row.try_get("id").map_err(invalid)?,
        row.try_get("app_id").map_err(invalid)?,
        config,
        allow_connect && method == "connect",
    )
    .map_err(|failed| {
        format!(
            "could not invoke function with ID: {function_id}: {}",
            failed.message
        )
    }))
}

pub(crate) async fn prune_expired_function_event_keys(
    transaction: &mut sqlx::SqliteConnection,
    now_ms: i64,
) -> Result<(), IntakeError> {
    SqliteEventRunRepository
        .prune_expired_function_events(transaction, now_ms)
        .await
        .map_err(|_| error(500, "could not prune expired function event keys"))?;
    Ok(())
}

/// The functions an event starts, and why the first matching one that cannot
/// be scheduled cannot: that one is skipped so the others still run.
async fn matching_functions(
    transaction: &mut SqliteConnection,
    event_name: &str,
    event: &Value,
    allow_connect: bool,
) -> Result<(Vec<FunctionSchedule>, Option<IntakeError>), IntakeError> {
    let rows = sqlx::query(
        "SELECT functions.id, functions.app_id, functions.config, apps.method
         FROM functions JOIN apps ON apps.id = functions.app_id
         WHERE functions.archived_at IS NULL AND apps.archived_at IS NULL",
    )
    .fetch_all(&mut *transaction)
    .await
    .map_err(|_| error(500, "could not read registered functions"))?;
    let mut schedules = Vec::new();
    let mut unschedulable = None;
    for row in rows {
        let id: String = row
            .try_get("id")
            .map_err(|_| error(500, "invalid registered function"))?;
        let config_text: String = row
            .try_get("config")
            .map_err(|_| error(500, "invalid registered function"))?;
        let app_method: String = row
            .try_get("method")
            .map_err(|_| error(500, "invalid registered app method"))?;
        let app_id: String = row
            .try_get("app_id")
            .map_err(|_| error(500, "invalid registered app identity"))?;
        match match_function(
            &id,
            app_id,
            &app_method,
            &config_text,
            event_name,
            event,
            allow_connect,
        ) {
            Ok(schedule) => schedules.extend(schedule),
            Err(failed) => {
                eprintln!(
                    "inngest-service: event {event_name}: function {id} skipped: {}",
                    failed.message
                );
                unschedulable.get_or_insert(failed);
            }
        }
    }
    Ok((schedules, unschedulable))
}

/// One registered function's schedule, if the event triggers it.
fn match_function(
    id: &str,
    app_id: String,
    app_method: &str,
    config_text: &str,
    event_name: &str,
    event: &Value,
    allow_connect: bool,
) -> Result<Option<FunctionSchedule>, IntakeError> {
    let patterns = matching_patterns(event_name);
    let config: Value = serde_json::from_str(config_text)
        .map_err(|_| error(500, "invalid registered function configuration"))?;
    let function = config
        .as_object()
        .ok_or_else(|| error(500, "invalid registered function configuration"))?;
    let Some(triggers) = function.get("triggers").and_then(Value::as_array) else {
        return Ok(None);
    };
    let mut matched = false;
    for trigger in triggers {
        let trigger = trigger.as_object().ok_or_else(|| {
            error(
                501,
                "registered trigger configuration is outside the M2 profile",
            )
        })?;
        let Some(name) = trigger.get("event").and_then(Value::as_str) else {
            // Cron triggers and empty trigger arrays cannot match public
            // event intake. Unknown trigger shapes fail closed.
            if trigger.contains_key("cron") {
                continue;
            }
            return Err(error(
                501,
                "registered trigger configuration is outside the M2 profile",
            ));
        };
        // Go EventTrigger.MatchesAnyPattern: the name or a wildcard of it.
        if !patterns.iter().any(|pattern| pattern == name) {
            continue;
        }
        if trigger
            .keys()
            .any(|key| key != "event" && key != "expression")
        {
            return Err(error(
                501,
                "registered trigger configuration is outside the M2 profile",
            ));
        }
        matched |= trigger_expression_passes(trigger.get("expression"), event, id);
    }
    if !matched {
        return Ok(None);
    }
    if app_method == "connect" && !allow_connect {
        return Err(error(
            501,
            "Connect functions are outside the M2 execution profile",
        ));
    }
    let schedule = select_function_schedule_with_connect(
        id.to_owned(),
        app_id,
        function,
        allow_connect && app_method == "connect",
    )?;
    // Checked here, per function: the schedule source would fail the whole
    // event.
    let direct_schedule = schedule_function(&schedule, None)?;
    let admissible = if allow_connect {
        direct_schedule.is_admissible_direct()
    } else {
        direct_schedule.is_admissible()
    };
    if !admissible {
        return Err(error(
            501,
            "registered function is outside the M2 schedule profile",
        ));
    }
    Ok(Some(schedule))
}

pub(crate) fn select_function_schedule(
    id: String,
    app_id: String,
    function: &Map<String, Value>,
) -> Result<FunctionSchedule, IntakeError> {
    select_function_schedule_with_connect(id, app_id, function, false)
}

fn select_function_schedule_with_connect(
    id: String,
    app_id: String,
    function: &Map<String, Value>,
    allow_connect: bool,
) -> Result<FunctionSchedule, IntakeError> {
    const SUPPORTED_FUNCTION_FIELDS: [&str; 15] = [
        "id",
        "fv",
        "name",
        "slug",
        "triggers",
        "cancel",
        "concurrency",
        "rateLimit",
        "throttle",
        "priority",
        "timeouts",
        "singleton",
        "debounce",
        "batchEvents",
        // Go: an SDK and UI concern, unused by the executor.
        "checkpoint",
    ];
    if function
        .keys()
        .any(|field| field != "steps" && !SUPPORTED_FUNCTION_FIELDS.contains(&field.as_str()))
    {
        return Err(error(
            501,
            "registered function options are outside the M2 profile",
        ));
    }
    let function_version = function
        .get("fv")
        .and_then(Value::as_i64)
        .ok_or_else(|| error(500, "registered function has no valid version"))?;
    let function_name = function
        .get("name")
        .and_then(Value::as_str)
        .ok_or_else(|| error(500, "registered function has no valid name"))?;
    let slug = function
        .get("slug")
        .and_then(Value::as_str)
        .ok_or_else(|| error(500, "registered function has no valid slug"))?;
    let steps = function
        .get("steps")
        .and_then(Value::as_array)
        .filter(|steps| steps.len() == 1)
        .ok_or_else(|| error(501, "registered function is outside the M2 step profile"))?;
    let step = steps[0]
        .as_object()
        .ok_or_else(|| error(500, "invalid registered SDK step"))?;
    let step_id = step
        .get("id")
        .and_then(Value::as_str)
        .ok_or_else(|| error(500, "registered SDK step has no valid id"))?;
    let step_name = step
        .get("name")
        .and_then(Value::as_str)
        .ok_or_else(|| error(500, "registered SDK step has no valid name"))?;
    let step_uri = step
        .get("uri")
        .and_then(Value::as_str)
        .ok_or_else(|| error(500, "registered SDK step has no valid URI"))?;
    let parsed_uri = url::Url::parse(step_uri)
        .map_err(|_| error(501, "SDK step URI is outside the M2 HTTP profile"))?;
    let http_uri =
        matches!(parsed_uri.scheme(), "http" | "https") && parsed_uri.host_str().is_some();
    let connect_uri = allow_connect
        && parsed_uri.scheme() == "ws"
        && parsed_uri
            .host_str()
            .is_some_and(|host| host.eq_ignore_ascii_case("connect"))
        && parsed_uri.port().is_none()
        && parsed_uri.username().is_empty()
        && parsed_uri.password().is_none()
        && matches!(parsed_uri.path(), "" | "/");
    if if allow_connect {
        !connect_uri
    } else {
        !http_uri
    } {
        return Err(error(501, "SDK step URI is outside the M2 HTTP profile"));
    }
    if step
        .keys()
        .any(|field| !["id", "name", "uri", "retries"].contains(&field.as_str()))
    {
        return Err(error(
            501,
            "registered SDK step options are outside the M2 profile",
        ));
    }
    let retries = step.get("retries").and_then(Value::as_i64).unwrap_or(4);
    // Go `Step.RetryCount`: a negative count allows no retry.
    let retries = retries.clamp(0, 20);
    let cancel = match function.get("cancel") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(cancel)) => cancel.clone(),
        Some(_) => return Err(error(500, "invalid registered cancellation configuration")),
    };
    let rate_limit = match function.get("rateLimit") {
        None | Some(Value::Null) => None,
        Some(config) => Some(
            crate::flow::RateLimit::from_config(config)
                .ok_or_else(|| error(500, "invalid registered rate limit configuration"))?,
        ),
    };
    let priority = function
        .get("priority")
        .and_then(|priority| priority.get("run"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let timeouts = function
        .get("timeouts")
        .filter(|value| !value.is_null())
        .cloned();
    let singleton = match function.get("singleton") {
        None | Some(Value::Null) => None,
        Some(config) => Some(
            crate::singleton::Singleton::from_config(config)
                .ok_or_else(|| error(500, "invalid registered singleton configuration"))?,
        ),
    };
    let debounce = match function.get("debounce") {
        None | Some(Value::Null) => None,
        Some(config) => Some(
            crate::debounce::Debounce::from_config(config)
                .ok_or_else(|| error(500, "invalid registered debounce configuration"))?,
        ),
    };
    let batch = match function.get("batchEvents") {
        None | Some(Value::Null) => None,
        Some(config) => Some(
            crate::batch::Batch::from_config(config)
                .ok_or_else(|| error(500, "invalid registered batch configuration"))?,
        ),
    };
    Ok(FunctionSchedule {
        batch,
        debounce,
        singleton,
        timeouts,
        priority,
        rate_limit,
        cancel,
        app_id,
        function_id: id,
        function_version,
        concurrency: function
            .get("concurrency")
            .filter(|value| !value.is_null())
            .cloned(),
        throttle: function
            .get("throttle")
            .filter(|value| !value.is_null())
            .cloned(),
        name: function_name.to_owned(),
        slug: slug.to_owned(),
        step_id: step_id.to_owned(),
        step_name: step_name.to_owned(),
        step_uri: step_uri.to_owned(),
        retries,
    })
}

/// Go runner.handleEvent: a trigger with an expression schedules the function
/// only when it evaluates to true over `{"event": event}`; an evaluation error
/// skips the trigger.
pub(crate) fn trigger_expression_passes(
    expression: Option<&Value>,
    event: &Value,
    function_id: &str,
) -> bool {
    let Some(expression) = expression.and_then(Value::as_str) else {
        return true;
    };
    match crate::expression::Expression::parse(expression)
        .and_then(|parsed| parsed.matches(event, &Value::Null))
    {
        Ok(result) => result,
        Err(failure) => {
            eprintln!("inngest-service: function {function_id}: trigger expression: {failure}");
            false
        }
    }
}

/// Go `event_trigger_patterns.GenerateMatchingPatterns`: every trigger event
/// name that matches the event, its own name first. A wildcard follows a `/` or
/// a `.` and stands for everything after it.
pub(crate) fn matching_patterns(event_name: &str) -> Vec<String> {
    let mut patterns = vec![event_name.to_owned()];
    let slash_parts: Vec<&str> = event_name.split('/').collect();
    for count in 1..slash_parts.len() {
        patterns.push(format!("{}/*", slash_parts[..count].join("/")));
    }
    let dot_parts: Vec<&str> = event_name.split('.').collect();
    for count in 1..dot_parts.len() {
        patterns.push(format!("{}.*", dot_parts[..count].join(".")));
    }
    patterns
}

/// Go `event.SeededIDFromString` and `SeededID.ToULID`: `index` varies the
/// entropy so one seed header names every event of a request.
fn seeded_ulid(header: Option<&str>, index: u32) -> Option<[u8; 16]> {
    let header = header?;
    let (millis, encoded_entropy) = header.split_once(',')?;
    if encoded_entropy.contains(',') {
        return None;
    }
    let millis = millis.parse::<u64>().ok()?;
    if millis == 0 || millis > ULID_MAX_TIMESTAMP {
        return None;
    }
    // Go's base64.StdEncoding decoder ignores CR and LF, including when they
    // occur inside an otherwise valid header value.
    let encoded_entropy = encoded_entropy.replace(['\r', '\n'], "");
    let mut entropy = GO_BASE64.decode(encoded_entropy).ok()?;
    if entropy.len() != 10 {
        return None;
    }
    let tail = u32::from_be_bytes(entropy[6..10].try_into().ok()?);
    entropy[6..10].copy_from_slice(&tail.wrapping_add(index).to_be_bytes());
    let mut id = [0_u8; 16];
    id[0] = (millis >> 40) as u8;
    id[1] = (millis >> 32) as u8;
    id[2] = (millis >> 24) as u8;
    id[3] = (millis >> 16) as u8;
    id[4] = (millis >> 8) as u8;
    id[5] = millis as u8;
    id[6..].copy_from_slice(&entropy);
    Some(id)
}

pub(crate) fn normalize_go_numbers(value: &mut Value) {
    match value {
        Value::Number(number) => {
            if let Some(normalized) = number.as_f64().and_then(Number::from_f64) {
                *number = normalized;
            }
        }
        Value::Array(values) => {
            for value in values {
                normalize_go_numbers(value);
            }
        }
        Value::Object(fields) => {
            for value in fields.values_mut() {
                normalize_go_numbers(value);
            }
        }
        Value::Null | Value::Bool(_) | Value::String(_) => {}
    }
}

pub(crate) fn random_ulid(now_ms: i64) -> Result<[u8; 16], IntakeError> {
    let timestamp = u64::try_from(now_ms)
        .ok()
        .filter(|timestamp| *timestamp <= ULID_MAX_TIMESTAMP)
        .ok_or_else(|| error(500, "system clock is outside the ULID range"))?;
    let mut id = [0_u8; 16];
    id[0] = (timestamp >> 40) as u8;
    id[1] = (timestamp >> 32) as u8;
    id[2] = (timestamp >> 24) as u8;
    id[3] = (timestamp >> 16) as u8;
    id[4] = (timestamp >> 8) as u8;
    id[5] = timestamp as u8;
    getrandom::fill(&mut id[6..]).map_err(|_| error(500, "could not generate event identifier"))?;
    Ok(id)
}

pub(super) fn ulid_string(id: &[u8; 16]) -> String {
    let mut output = String::with_capacity(26);
    for group in 0..26 {
        let mut value = 0_u8;
        for offset in 0..5 {
            let stream_bit = group * 5 + offset;
            value <<= 1;
            if stream_bit >= 2 {
                let source_bit = stream_bit - 2;
                if source_bit < 128 {
                    let byte = id[source_bit / 8];
                    value |= (byte >> (7 - (source_bit % 8))) & 1;
                }
            }
        }
        output.push(ULID_ALPHABET[value as usize] as char);
    }
    output
}

pub(crate) fn sqlite_timestamp(millis: i64) -> String {
    let seconds = millis.div_euclid(1_000);
    let mut days = seconds.div_euclid(86_400);
    let day_seconds = seconds.rem_euclid(86_400);
    let mut year = 1970_i64;
    loop {
        let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
        let year_days = if leap { 366 } else { 365 };
        if days < year_days {
            break;
        }
        days -= year_days;
        year += 1;
    }
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let month_days = [
        31_i64,
        if leap { 29 } else { 28 },
        31,
        30,
        31,
        30,
        31,
        31,
        30,
        31,
        30,
        31,
    ];
    let mut month = 1_i64;
    for count in month_days {
        if days < count {
            break;
        }
        days -= count;
        month += 1;
    }
    let hour = day_seconds / 3_600;
    let minute = (day_seconds % 3_600) / 60;
    let second = day_seconds % 60;
    let submillis = millis.rem_euclid(1_000);
    format!(
        "{year:04}-{month:02}-{:02} {hour:02}:{minute:02}:{second:02}.{submillis:03}",
        days + 1
    )
}

pub(crate) fn now_millis() -> Option<i64> {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()?
            .as_millis(),
    )
    .ok()
}

pub(crate) fn error(status: u16, message: impl Into<Cow<'static, str>>) -> IntakeError {
    IntakeError {
        status,
        message: message.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::{
        BatchRun, EventInput, FunctionSchedule, IntakeError, RunIdentity, RunOrigin, ScheduleClock,
        ScheduleEvent, ScheduleFunction, ScheduleSource, ScheduleSourceV1, error, event_from_map,
        match_function, matching_patterns, normalize_go_numbers, publish_direct_step_invoke,
        schedule_clock_after_event, schedule_payload, seeded_ulid, sqlite_timestamp, ulid_string,
        versioned_internal_batch_source,
    };
    use crate::executor::invoke_direct::{InvokePublication, InvokePublishOutcome};
    use native_step_state::terminal::{
        InternalBatchMemberVersioned, TerminalProvenanceV1, TerminalProvenanceV2,
        TerminalProvenanceWire, TerminalStatus,
    };
    use serde_json::{Value, json};
    use sqlx::SqlitePool;
    use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
    use std::{
        collections::VecDeque,
        path::PathBuf,
        sync::{
            Mutex,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    struct FakeScheduleClock {
        readings: Mutex<VecDeque<i64>>,
        waits: AtomicUsize,
    }

    #[test]
    fn retained_event_large_integer_uses_go_float64_rounding() {
        let source: Value = serde_json::from_str(r#"{"large":9007199254740993}"#).unwrap();
        let stored_json = native_step_state::go_json::go_json(&source).unwrap();
        assert_eq!(stored_json, r#"{"large":9007199254740992}"#);

        // Go decodes event numbers into float64 before comparing the retained
        // event row with its schedule source. Rust must make the same semantic
        // comparison after the persisted JSON has rounded the integer.
        let mut stored: Value = serde_json::from_str(&stored_json).unwrap();
        let mut expected = source;
        normalize_go_numbers(&mut stored);
        normalize_go_numbers(&mut expected);
        assert_eq!(stored, expected);
    }

    impl FakeScheduleClock {
        fn new(readings: impl IntoIterator<Item = i64>) -> Self {
            Self {
                readings: Mutex::new(readings.into_iter().collect()),
                waits: AtomicUsize::new(0),
            }
        }
    }

    impl ScheduleClock for FakeScheduleClock {
        fn now_ms(&self) -> Result<i64, IntakeError> {
            self.readings
                .lock()
                .unwrap()
                .pop_front()
                .ok_or_else(|| error(500, "fake clock exhausted"))
        }

        async fn wait_one_millisecond(&self) {
            self.waits.fetch_add(1, Ordering::SeqCst);
        }
    }

    struct BatchFixtureItem {
        event: Value,
        internal_id: [u8; 16],
        member: Option<InternalBatchMemberVersioned>,
    }

    fn fixture_ulid(timestamp_ms: u64, entropy: u128) -> ([u8; 16], String) {
        let id = ulid::Ulid::from_parts(timestamp_ms, entropy);
        (id.to_bytes(), id.to_string())
    }

    fn function_schedule(max_size: i64) -> FunctionSchedule {
        FunctionSchedule {
            app_id: "00000000-0000-4000-a000-000000000001".into(),
            function_id: "00000000-0000-4000-a000-000000000002".into(),
            function_version: 3,
            name: "batch test".into(),
            slug: "batch-test".into(),
            step_id: "step".into(),
            step_name: "Step".into(),
            step_uri: "https://example.test/run".into(),
            retries: 0,
            concurrency: None,
            throttle: None,
            cancel: Vec::new(),
            rate_limit: None,
            priority: None,
            timeouts: None,
            singleton: None,
            debounce: None,
            batch: Some(
                crate::batch::Batch::from_config(&json!({
                    "maxSize": max_size,
                    "timeout": "10s"
                }))
                .unwrap(),
            ),
        }
    }

    fn public_batch_item(
        external_id: String,
        internal_id: [u8; 16],
        timestamp_ms: i64,
        payload_bytes: usize,
    ) -> BatchFixtureItem {
        BatchFixtureItem {
            event: json!({
                "id": external_id,
                "name": "batch/public",
                "data": {"payload": "p".repeat(payload_bytes)},
                "user": {},
                "ts": timestamp_ms,
            }),
            internal_id,
            member: None,
        }
    }

    fn deferred_batch_item(
        version: u32,
        generated_index: u16,
        entropy: u128,
        timestamp_ms: i64,
        payload_bytes: usize,
    ) -> BatchFixtureItem {
        let (internal_id, internal_event_id) = fixture_ulid(timestamp_ms as u64, entropy + 1);
        let (_, external_event_id) = fixture_ulid(timestamp_ms as u64, entropy + 2);
        let (_, parent_run_id) = fixture_ulid(timestamp_ms as u64 - 10_000, 90_000 + entropy);
        let function_id = "00000000-0000-4000-a000-000000000002";
        let app_id = "00000000-0000-4000-a000-000000000001";
        let data = json!({
            "_inngest": {
                "fn_slug": "parent-function",
                "parent_app_id": app_id,
                "parent_defer_span": {
                    "tp": "00-11111111111111111111111111111111-2222222222222222-00",
                    "dstp": "00-11111111111111111111111111111111-3333333333333333-00",
                    "dsid": "2222222222222222",
                },
                "parent_fn_id": function_id,
                "parent_fn_slug": "parent-function",
                "parent_run_id": parent_run_id,
            },
            "payload": "d".repeat(payload_bytes),
        });
        let event_json = format!(
            "{{\"id\":{},\"name\":{},\"data\":{},\"ts\":{}}}",
            serde_json::to_string(&external_event_id).unwrap(),
            serde_json::to_string("inngest/deferred.schedule").unwrap(),
            serde_json::to_string(&data).unwrap(),
            timestamp_ms,
        );
        let provenance = match version {
            1 => TerminalProvenanceWire::V1(TerminalProvenanceV1 {
                v: 1,
                parent_run_id,
                parent_outbox_id: 7,
                parent_source_sha256: "a".repeat(64),
                parent_schedule_sha256: "b".repeat(64),
                terminal_sha256: "c".repeat(64),
                status: TerminalStatus::Completed,
                generated_index: u8::try_from(generated_index).unwrap(),
                event_rowid: 11,
                external_event_id: external_event_id.clone(),
                internal_event_id: internal_event_id.clone(),
            }),
            2 => TerminalProvenanceWire::V2(TerminalProvenanceV2 {
                v: 2,
                parent_run_id,
                parent_outbox_id: 7,
                parent_source_sha256: "a".repeat(64),
                parent_schedule_sha256: "b".repeat(64),
                terminal_sha256: "c".repeat(64),
                status: TerminalStatus::Completed,
                generated_index,
                event_rowid: 11,
                external_event_id: external_event_id.clone(),
                internal_event_id: internal_event_id.clone(),
            }),
            _ => panic!("unsupported test provenance version {version}"),
        };
        BatchFixtureItem {
            event: json!({
                "id": external_event_id,
                "name": "inngest/deferred.schedule",
                "data": data,
                "user": {},
                "ts": timestamp_ms,
            }),
            internal_id,
            member: Some(InternalBatchMemberVersioned {
                event_json: Some(event_json),
                provenance: Some(provenance),
            }),
        }
    }

    async fn append_versioned_fixture(
        pool: &SqlitePool,
        schedule: &FunctionSchedule,
        now_ms: i64,
        item: &BatchFixtureItem,
    ) -> crate::batch::AppendedWithMember<InternalBatchMemberVersioned> {
        let mut connection = pool.acquire().await.unwrap();
        crate::batch::append_with_member_versioned(
            &mut connection,
            &schedule.function_id,
            schedule.batch.as_ref().unwrap(),
            &item.event,
            &item.internal_id,
            now_ms,
            item.member.as_ref(),
        )
        .await
        .unwrap()
    }

    fn schedule_event_from_map(event: &Value, now_ms: i64) -> ScheduleEvent {
        let event = event_from_map(event, now_ms);
        ScheduleEvent {
            id: event.external_id,
            name: event.name,
            data: event.data,
            ts: event.timestamp_ms,
            v: event.version,
            user: event.user,
            meta: super::session_meta(&event.sessions),
        }
    }

    #[tokio::test]
    async fn versioned_started_batch_builds_ordered_mixed_v4_source_and_witness() {
        const NOW: i64 = 1_700_000_000_700;
        for order_index in 0..3 {
            let (_directory, pool) = migrated_pool().await;
            let schedule = function_schedule(3);
            let run_id = fixture_ulid(NOW as u64, 500).0;
            let v1 = deferred_batch_item(1, 17, 100, NOW - 600, 0);
            let v2 = deferred_batch_item(2, 256, 200, NOW - 500, 0);
            let (public_internal_id, public_external_id) = fixture_ulid(NOW as u64 - 400, 302);
            let public = public_batch_item(public_external_id, public_internal_id, NOW - 400, 0);
            let ordered = match order_index {
                0 => vec![v1, v2, public],
                1 => vec![public, v2, v1],
                2 => vec![v2, public, v1],
                _ => unreachable!(),
            };

            let mut started = None;
            for (index, item) in ordered.iter().enumerate() {
                let result = append_versioned_fixture(&pool, &schedule, NOW - 200, item).await;
                if index + 1 == ordered.len() {
                    let crate::batch::AppendedWithMember::Started {
                        started: value,
                        incoming_item_started,
                        held_batch_id,
                    } = result
                    else {
                        panic!("the final append should take the full versioned batch");
                    };
                    assert!(incoming_item_started);
                    assert_eq!(held_batch_id, None);
                    started = Some(value);
                } else {
                    assert!(matches!(
                        result,
                        crate::batch::AppendedWithMember::Held { .. }
                    ));
                }
            }
            let started = started.unwrap();
            let started_batch_id = started.id.clone();
            assert_eq!(started.items.len(), 3);
            let source = versioned_internal_batch_source(&schedule, started, run_id, NOW)
                .unwrap()
                .expect("a started batch yields a source");
            let source_bytes = source.to_bytes().unwrap();
            let decoded =
                native_step_state::schedule::VersionedScheduleSource::from_bytes(&source_bytes)
                    .unwrap();
            assert_eq!(decoded.to_bytes().unwrap(), source_bytes);

            let payload: Value = serde_json::from_slice(&source_bytes).unwrap();
            assert_eq!(payload["v"], 4);
            assert_eq!(
                payload["schedule"]["identity"]["runId"],
                ulid_string(&run_id)
            );
            assert_eq!(
                payload["schedule"]["identity"]["functionId"],
                schedule.function_id
            );
            assert_eq!(
                payload["schedule"]["identity"]["accountId"],
                super::ACCOUNT_ID
            );
            assert_eq!(
                payload["schedule"]["identity"]["envId"],
                super::WORKSPACE_ID
            );
            assert_eq!(payload["schedule"]["identity"]["appId"], schedule.app_id);
            assert_eq!(
                payload["schedule"]["internal_event_id"],
                ulid_string(&ordered[0].internal_id)
            );
            assert_eq!(payload["schedule"]["event"]["id"], ordered[0].event["id"]);
            assert_eq!(payload["schedule"]["batch"]["id"], started_batch_id);
            assert_eq!(
                payload["schedule"]["batch"]["events"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|event| event["event"]["id"].as_str().unwrap())
                    .collect::<Vec<_>>(),
                ordered[1..]
                    .iter()
                    .map(|item| item.event["id"].as_str().unwrap())
                    .collect::<Vec<_>>()
            );
            assert_eq!(
                payload["schedule"]["batch"]["events"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|event| event["internal_event_id"].as_str().unwrap())
                    .collect::<Vec<_>>(),
                ordered[1..]
                    .iter()
                    .map(|item| ulid_string(&item.internal_id))
                    .collect::<Vec<_>>()
            );
            let expected_members = ordered
                .iter()
                .map(|item| {
                    item.member
                        .as_ref()
                        .map(serde_json::to_value)
                        .transpose()
                        .unwrap()
                        .unwrap_or_else(|| json!({}))
                })
                .collect::<Vec<_>>();
            assert_eq!(payload["members"], json!(expected_members));
            assert_eq!(source.identity().run_id, ulid_string(&run_id));
            assert_eq!(source.identity().account_id, super::ACCOUNT_ID);
            assert_eq!(source.identity().env_id, super::WORKSPACE_ID);

            for (index, item) in ordered.iter().enumerate() {
                if let Some(member) = &item.member {
                    let provenance = member.provenance.as_ref().unwrap();
                    let provenance_value = &payload["members"][index]["provenance"];
                    assert_eq!(provenance_value["v"], provenance.version());
                    match provenance {
                        TerminalProvenanceWire::V1(value) => {
                            assert_eq!(provenance_value["generated_index"], value.generated_index);
                        }
                        TerminalProvenanceWire::V2(value) => {
                            assert_eq!(value.generated_index, 256);
                            assert_eq!(provenance_value["generated_index"], 256);
                        }
                    }
                }
            }

            let prepared =
                native_step_state::schedule::prepare_source_versioned(&source, NOW + 1).unwrap();
            let prepared_bytes = prepared.as_bytes().to_vec();
            let prepared_digest = prepared.digest().to_owned();
            let loaded = native_step_state::schedule::PreparedScheduleV1::from_bytes_versioned(
                &prepared_bytes,
                &prepared_digest,
            )
            .unwrap();
            assert_eq!(loaded.as_bytes(), prepared_bytes);
            assert_eq!(loaded.digest(), prepared_digest);
            assert_eq!(loaded.source_digest(), source.source_digest().unwrap());
            assert_eq!(loaded.identity().run_id, source.identity().run_id);
            assert_eq!(loaded.identity().account_id, source.identity().account_id);
            assert_eq!(loaded.identity().env_id, source.identity().env_id);
            pool.close().await;
        }
    }

    #[tokio::test]
    async fn public_only_versioned_started_batch_keeps_the_legacy_public_v1_bytes() {
        const NOW: i64 = 1_700_000_000_700;
        let (_directory, pool) = migrated_pool().await;
        let schedule = function_schedule(3);
        let run_id = fixture_ulid(NOW as u64, 700).0;
        let mut items = Vec::new();
        for index in 0..3 {
            let (internal_id, external_id) =
                fixture_ulid(NOW as u64 - 300 + index, 800 + u128::from(index));
            items.push(public_batch_item(
                external_id,
                internal_id,
                NOW - 300 + index as i64,
                0,
            ));
        }
        let mut started = None;
        for item in &items {
            match append_versioned_fixture(&pool, &schedule, NOW - 100, item).await {
                crate::batch::AppendedWithMember::Held { .. } if started.is_none() => {}
                crate::batch::AppendedWithMember::Started {
                    started: value,
                    incoming_item_started,
                    held_batch_id,
                } => {
                    assert!(incoming_item_started);
                    assert_eq!(held_batch_id, None);
                    started = Some(value);
                }
                other => panic!("unexpected append result: {}", append_result_name(&other)),
            }
        }
        let started = started.expect("the third append should take the full batch");
        let legacy_batch = BatchRun {
            id: started.id.clone(),
            rest: started.items[1..]
                .iter()
                .map(|item| native_step_state::schedule::ScheduleBatchEvent {
                    internal_event_id: ulid_string(&item.internal_id),
                    event: schedule_event_from_map(&item.event, NOW),
                })
                .collect(),
        };
        let primary = &started.items[0];
        let primary_event = event_from_map(&primary.event, NOW);
        let legacy_bytes = schedule_payload(
            &schedule,
            &primary.internal_id,
            run_id,
            &primary_event,
            NOW,
            NOW,
            RunOrigin::Batch(&legacy_batch),
        )
        .unwrap();
        let source = versioned_internal_batch_source(&schedule, started, run_id, NOW)
            .unwrap()
            .unwrap();
        let source_bytes = source.to_bytes().unwrap();
        assert_eq!(source_bytes, legacy_bytes.as_bytes());
        let payload: Value = serde_json::from_slice(&source_bytes).unwrap();
        assert_eq!(payload["v"], 1);
        assert!(payload.get("members").is_none());
        let prepared =
            native_step_state::schedule::prepare_source_versioned(&source, NOW + 1).unwrap();
        let loaded = native_step_state::schedule::PreparedScheduleV1::from_bytes_versioned(
            prepared.as_bytes(),
            prepared.digest(),
        )
        .unwrap();
        assert_eq!(loaded.as_bytes(), prepared.as_bytes());
        assert_eq!(loaded.source_digest(), source.source_digest().unwrap());
        pool.close().await;
    }

    #[tokio::test]
    async fn versioned_overflow_source_uses_the_old_started_batch_and_leaves_incoming_held() {
        const NOW: i64 = 1_700_000_000_700;
        let (_directory, pool) = migrated_pool().await;
        let schedule = function_schedule(50);
        let run_id = fixture_ulid(NOW as u64, 900).0;
        let old = deferred_batch_item(2, 256, 1_000, NOW - 100, 24_000);
        let (incoming_internal_id, incoming_external_id) = fixture_ulid(NOW as u64 - 50, 1_100);
        let incoming =
            public_batch_item(incoming_external_id, incoming_internal_id, NOW - 50, 75_000);
        let crate::batch::AppendedWithMember::Held {
            batch_id: old_batch_id,
        } = append_versioned_fixture(&pool, &schedule, NOW - 100, &old).await
        else {
            panic!("the first item should remain in the open batch");
        };
        let crate::batch::AppendedWithMember::Started {
            started,
            incoming_item_started,
            held_batch_id,
        } = append_versioned_fixture(&pool, &schedule, NOW - 50, &incoming).await
        else {
            panic!("the incoming item should overflow and take the prior batch");
        };
        assert_eq!(started.id, old_batch_id);
        assert!(!incoming_item_started);
        let held_batch_id = held_batch_id.expect("overflow must leave the incoming item held");
        assert_ne!(held_batch_id, old_batch_id);
        assert_eq!(started.items.len(), 1);

        let source = versioned_internal_batch_source(&schedule, started, run_id, NOW)
            .unwrap()
            .unwrap();
        let payload: Value = serde_json::from_slice(&source.to_bytes().unwrap()).unwrap();
        assert_eq!(payload["v"], 4);
        assert_eq!(payload["schedule"]["batch"]["id"], old_batch_id);
        assert_eq!(payload["schedule"]["event"]["id"], old.event["id"]);
        assert_eq!(payload["schedule"]["batch"]["events"], json!([]));
        assert_eq!(payload["members"].as_array().unwrap().len(), 1);
        assert_eq!(payload["members"][0]["provenance"]["generated_index"], 256);
        assert_ne!(payload["schedule"]["event"]["id"], incoming.event["id"]);

        let open_rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT batch_id, event_id FROM native_batch_items ORDER BY batch_id, seq",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            open_rows,
            [(held_batch_id, incoming.event["id"].as_str().unwrap().into())]
        );
        pool.close().await;
    }

    fn append_result_name(
        result: &crate::batch::AppendedWithMember<InternalBatchMemberVersioned>,
    ) -> &'static str {
        match result {
            crate::batch::AppendedWithMember::Unbatched => "Unbatched",
            crate::batch::AppendedWithMember::Held { .. } => "Held",
            crate::batch::AppendedWithMember::Started { .. } => "Started",
        }
    }

    #[test]
    fn versioned_internal_batch_source_rejects_empty_and_over_limit_started_batches() {
        let schedule = function_schedule(3);
        let run_id = fixture_ulid(1_700_000_000_000, 1_200).0;
        let empty = crate::batch::Started {
            id: "unused".into(),
            items: Vec::new(),
        };
        assert!(
            versioned_internal_batch_source(&schedule, empty, run_id, 1_700_000_000_000)
                .unwrap()
                .is_none()
        );

        let too_many = crate::batch::Started {
            id: "unused".into(),
            items: (0..=native_step_state::schedule::MAX_BATCH_EVENTS)
                .map(|_| crate::batch::Item {
                    internal_id: [0; 16],
                    event: Value::Null,
                    internal_member: None,
                })
                .collect(),
        };
        let Err(error) =
            versioned_internal_batch_source(&schedule, too_many, run_id, 1_700_000_000_000)
        else {
            panic!("the source builder must enforce its batch bound before mapping members");
        };
        assert_eq!(error.status, 501);
    }

    #[tokio::test]
    async fn defaulted_event_timestamp_uses_a_later_real_schedule_tick() {
        let clock = FakeScheduleClock::new([1_000, 1_001]);

        let schedule_at = schedule_clock_after_event(&clock, 1_000, true)
            .await
            .unwrap();
        let run_id = super::random_ulid(schedule_at).unwrap();

        assert_eq!(schedule_at, 1_001);
        assert_eq!(ulid::Ulid::from_bytes(run_id).timestamp_ms(), 1_001);
        assert_eq!(clock.waits.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn defaulted_event_timestamp_does_not_wait_after_clock_advances() {
        let clock = FakeScheduleClock::new([1_001]);

        let schedule_at = schedule_clock_after_event(&clock, 1_000, true)
            .await
            .unwrap();

        assert_eq!(schedule_at, 1_001);
        assert_eq!(clock.waits.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn future_defaulted_timestamp_does_not_block_on_wall_clock() {
        let clock = FakeScheduleClock::new([999]);

        let schedule_at = schedule_clock_after_event(&clock, 1_000, true)
            .await
            .unwrap();

        assert_eq!(schedule_at, 999);
        assert_eq!(clock.waits.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn tied_schedule_clock_waits_only_a_bounded_number_of_ticks() {
        let clock = FakeScheduleClock::new([1_000, 1_000, 1_000, 1_000, 1_000, 1_000]);

        let schedule_at = schedule_clock_after_event(&clock, 1_000, true)
            .await
            .unwrap();

        assert_eq!(schedule_at, 1_000);
        assert_eq!(clock.waits.load(Ordering::SeqCst), 5);
    }

    #[tokio::test]
    async fn explicit_event_timestamp_is_preserved_without_waiting() {
        let clock = FakeScheduleClock::new([1_000]);

        let schedule_at = schedule_clock_after_event(&clock, 1_000, false)
            .await
            .unwrap();

        assert_eq!(schedule_at, 1_000);
        assert_eq!(clock.waits.load(Ordering::SeqCst), 0);
    }

    async fn migrated_pool() -> (tempfile::TempDir, SqlitePool) {
        let directory = tempfile::tempdir().unwrap();
        let path: PathBuf = directory.path().join("invoke.sqlite");
        let pool = SqlitePoolOptions::new()
            .max_connections(4)
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(path)
                    .create_if_missing(true)
                    .busy_timeout(Duration::from_secs(5)),
            )
            .await
            .unwrap();
        crate::migrations::migrate(&pool).await.unwrap();
        (directory, pool)
    }

    fn publication() -> InvokePublication {
        InvokePublication {
            dedupe_key: uuid::Uuid::new_v5(
                &uuid::Uuid::NAMESPACE_OID,
                b"01JQDAE4RQF8MBCR55T5AK4KXSinvoke-child",
            )
            .to_string(),
            run_id: "01JQDAE4RQF8MBCR55T5AK4KXS".into(),
            step_id: "invoke-child".into(),
            function_attempt: 0,
            function_id: "10000000-0000-4000-8000-000000000001".into(),
            account_id: "10000000-0000-4000-8000-000000000002".into(),
            workspace_id: "10000000-0000-4000-8000-000000000003".into(),
            source_app_id: "10000000-0000-4000-8000-000000000004".into(),
            source_function_version: 3,
            target_function_id: "child".into(),
            correlation_id: "01JQDAE4RQF8MBCR55T5AK4KXS.invoke-child".into(),
            expires_at_ms: 1_800_000_030_000,
            group_id: "direct-invoke-group".into(),
            display_name: "child call".into(),
            payload: sdk_transport::invoke::InvokePayload {
                id: None,
                data: json!({"value": 9}).as_object().unwrap().clone(),
                user: None,
                ts: None,
                v: Some("2".into()),
            },
            receipt_at_ms: 1_800_000_000_123,
        }
    }

    #[test]
    fn go_valid_empty_step_id_is_preserved_and_other_step_requirements_remain() {
        let config = json!({
            "fv": 1,
            "name": "streaming function",
            "slug": "streaming-function",
            "triggers": [{"event": "my-event"}],
            "steps": [{
                "id": "",
                "name": "Step 1",
                "uri": "http://localhost:3000/api/inngest?fnId=another-fn",
                "retries": 0
            }]
        });
        let function_id = "10000000-0000-4000-8000-000000000001";
        let app_id = "10000000-0000-4000-8000-000000000004";
        let schedule = match_function(
            function_id,
            app_id.into(),
            "serve",
            &config.to_string(),
            "my-event",
            &json!({}),
            false,
        )
        .unwrap()
        .expect("Go-valid function should match");
        assert_eq!(schedule.step_id, "");

        let now_ms = 1_800_000_000_000;
        let run_id = seeded_ulid(Some("1743130137367,eii2YKXRVTJPuA=="), 0).unwrap();
        let internal_id = seeded_ulid(Some("1743130137367,eii2YKXRVTJPuA=="), 1).unwrap();
        let event = EventInput {
            external_id: "event-streaming".into(),
            name: "my-event".into(),
            data: json!({"foo": "bar"}),
            user: json!({}),
            version: None,
            timestamp_ms: now_ms,
            timestamp_was_defaulted: false,
            sessions: Default::default(),
        };
        let payload = schedule_payload(
            &schedule,
            &internal_id,
            run_id,
            &event,
            now_ms,
            now_ms,
            RunOrigin::Event,
        )
        .unwrap();
        let persisted = ScheduleSourceV1::from_bytes(payload.as_bytes()).unwrap();
        assert_eq!(persisted.function.step_id, "");

        let mut too_long = config.clone();
        too_long["steps"][0]["id"] = "x".repeat(1025).into();
        let rejected = match_function(
            function_id,
            app_id.into(),
            "serve",
            &too_long.to_string(),
            "my-event",
            &json!({}),
            false,
        )
        .err()
        .expect("overlong step IDs should fail registration");
        assert_eq!(rejected.status, 501);

        let mut missing_name = config;
        missing_name["steps"][0]["name"] = "".into();
        let rejected = match_function(
            function_id,
            app_id.into(),
            "serve",
            &missing_name.to_string(),
            "my-event",
            &json!({}),
            false,
        )
        .err()
        .expect("an empty step name should fail registration");
        assert_eq!(rejected.status, 501);
    }

    #[test]
    fn schedule_constraints_are_snapshotted_from_function_and_accepted_event() {
        let function_id = "10000000-0000-4000-8000-000000000001";
        let app_id = "10000000-0000-4000-8000-000000000004";
        let config = json!({
            "fv": 1,
            "name": "flow function",
            "slug": "flow-function",
            "triggers": [{"event": "flow/test"}],
            "concurrency": {
                "fn": [{"limit": 2, "scope": "fn"}],
                "step": [{
                    "limit": 3,
                    "scope": "env",
                    "key": "event.data.team",
                    "hash": crate::flow::xxhash36("event.data.team")
                }]
            },
            "throttle": {
                "limit": 5,
                "burst": 1,
                "period": "10s",
                "key": "event.data.customer"
            },
            "steps": [{
                "id": "step",
                "name": "Step 1",
                "uri": "http://localhost:3000/api/inngest?fnId=another-fn",
                "retries": 0
            }]
        });
        let schedule = match_function(
            function_id,
            app_id.into(),
            "serve",
            &config.to_string(),
            "flow/test",
            &json!({}),
            false,
        )
        .unwrap()
        .unwrap();
        let now_ms = 1_800_000_000_000;
        let run_id = seeded_ulid(Some("1743130137367,eii2YKXRVTJPuA=="), 0).unwrap();
        let internal_id = seeded_ulid(Some("1743130137367,eii2YKXRVTJPuA=="), 1).unwrap();
        let event = EventInput {
            external_id: "flow-external".into(),
            name: "flow/test".into(),
            data: json!({"team": "core", "customer": "customer-7"}),
            user: json!({}),
            version: None,
            timestamp_ms: now_ms,
            timestamp_was_defaulted: false,
            sessions: Default::default(),
        };
        let payload = schedule_payload(
            &schedule,
            &internal_id,
            run_id,
            &event,
            now_ms,
            now_ms,
            RunOrigin::Event,
        )
        .unwrap();
        let persisted = ScheduleSourceV1::from_bytes(payload.as_bytes()).unwrap();
        let constraints = persisted.constraints.as_ref().unwrap();
        assert_eq!(
            constraints.buckets[0].key,
            format!(
                "e:{}:{}",
                super::WORKSPACE_ID,
                crate::flow::xxhash36("core")
            )
        );
        assert_eq!(constraints.buckets[0].limit, 3);
        let throttle = constraints.throttle.as_ref().unwrap();
        assert_eq!(
            throttle.key,
            format!(
                "{}-{}",
                crate::flow::xxhash36(function_id),
                crate::flow::xxhash36("customer-7")
            )
        );
        assert_eq!(throttle.period, 10);

        let exact_source_bytes = persisted.to_bytes().unwrap();
        let reloaded = ScheduleSourceV1::from_bytes(&exact_source_bytes).unwrap();
        assert_eq!(reloaded.to_bytes().unwrap(), exact_source_bytes);
        // A later registration update cannot alter the outbox source or the
        // constraints used when a prepared schedule is replayed.
        let mut changed_registration = schedule;
        changed_registration.concurrency = None;
        changed_registration.throttle = None;
        let changed_payload = schedule_payload(
            &changed_registration,
            &internal_id,
            run_id,
            &event,
            now_ms,
            now_ms,
            RunOrigin::Event,
        )
        .unwrap();
        assert!(
            ScheduleSourceV1::from_bytes(changed_payload.as_bytes())
                .unwrap()
                .constraints
                .is_none()
        );
        assert_eq!(
            ScheduleSourceV1::from_bytes(payload.as_bytes())
                .unwrap()
                .constraints,
            reloaded.constraints
        );
    }

    #[test]
    fn connect_functions_are_admitted_only_by_direct_intake() {
        let config = json!({
            "fv": 1,
            "name": "connect function",
            "slug": "connect-function",
            "triggers": [{"event": "connect/test"}],
            "steps": [{
                "id": "step",
                "name": "Connect step",
                "uri": "ws://connect?fnId=connect-function&app_name=test-app",
                "retries": 1
            }]
        });
        let function_id = "10000000-0000-4000-8000-000000000001";
        let app_id = "10000000-0000-4000-8000-000000000004";
        let event = json!({});

        let legacy = match match_function(
            function_id,
            app_id.into(),
            "connect",
            &config.to_string(),
            "connect/test",
            &event,
            false,
        ) {
            Err(failed) => failed,
            Ok(_) => panic!("legacy intake must reject Connect functions"),
        };
        assert_eq!(legacy.status, 501);

        let direct = match match_function(
            function_id,
            app_id.into(),
            "connect",
            &config.to_string(),
            "connect/test",
            &event,
            true,
        ) {
            Ok(Some(schedule)) => schedule,
            Ok(None) => panic!("a direct Connect function did not match"),
            Err(_) => panic!("a direct Connect function should schedule"),
        };
        assert_eq!(
            direct.step_uri,
            "ws://connect?fnId=connect-function&app_name=test-app"
        );

        let mut invalid_uri = config;
        invalid_uri["steps"][0]["uri"] = "ws://localhost:3000/serve".into();
        let rejected = match match_function(
            function_id,
            app_id.into(),
            "connect",
            &invalid_uri.to_string(),
            "connect/test",
            &event,
            true,
        ) {
            Err(failed) => failed,
            Ok(_) => panic!("a Connect URI outside the supported shape must fail"),
        };
        assert_eq!(rejected.status, 501);
    }

    async fn seed_invoked_function(
        pool: &SqlitePool,
        rate_limit: Option<serde_json::Value>,
        batch: Option<serde_json::Value>,
        triggers: Vec<serde_json::Value>,
    ) {
        sqlx::query(
            "INSERT INTO apps
             (id, name, sdk_language, sdk_version, status, checksum, url, method)
             VALUES (?, 'child-app', 'ts', '1.0.0', 'ready', 'checksum', 'http://localhost', 'serve')",
        )
        .bind("10000000-0000-4000-8000-000000000004")
        .execute(pool)
        .await
        .unwrap();
        let mut config = json!({
            "fv": 1,
            "name": "child",
            "slug": "child",
            "steps": [{
                "id": "step",
                "name": "step",
                "uri": "http://localhost:3000/serve",
                "retries": 1
            }]
        });
        if let Some(rate_limit) = rate_limit {
            config
                .as_object_mut()
                .unwrap()
                .insert("rateLimit".into(), rate_limit);
        }
        if let Some(batch) = batch {
            config
                .as_object_mut()
                .unwrap()
                .insert("batchEvents".into(), batch);
        }
        if !triggers.is_empty() {
            config
                .as_object_mut()
                .unwrap()
                .insert("triggers".into(), serde_json::Value::Array(triggers));
        }
        sqlx::query(
            "INSERT INTO functions (id, app_id, name, slug, config)
             VALUES (?, ?, 'child', 'child', ?)",
        )
        .bind("10000000-0000-4000-8000-000000000005")
        .bind("10000000-0000-4000-8000-000000000004")
        .bind(config.to_string())
        .execute(pool)
        .await
        .unwrap();
    }

    async fn seed_parent_source(pool: &SqlitePool, publication: &InvokePublication) {
        let source = ScheduleSource::PublicV1(ScheduleSourceV1 {
            v: 1,
            identity: RunIdentity {
                run_id: publication.run_id.clone(),
                function_id: publication.function_id.clone(),
                account_id: publication.account_id.clone(),
                env_id: publication.workspace_id.clone(),
                app_id: publication.source_app_id.clone(),
            },
            internal_event_id: publication.run_id.clone(),
            function: ScheduleFunction {
                version: publication.source_function_version as u32,
                name: "source function".into(),
                slug: "source-function".into(),
                step_id: "step".into(),
                step_name: "step".into(),
                step_uri: "http://localhost:3000/serve".into(),
                retries: 1,
                priority_factor: None,
            },
            event: ScheduleEvent {
                id: format!("parent-event-{}", publication.run_id),
                name: "svc/parent".into(),
                data: json!({}),
                ts: publication.receipt_at_ms,
                v: None,
                user: json!({}),
                meta: None,
            },
            constraints: None,
            received_at_ms: publication.receipt_at_ms,
            scheduled_at_ms: publication.receipt_at_ms,
            batch: None,
        });
        let payload = String::from_utf8(source.to_bytes().unwrap_or_else(|error| {
            panic!(
                "parent source for {} must serialize: {error:?}",
                publication.run_id
            )
        }))
        .unwrap();
        let outbox = sqlx::query(
            "INSERT INTO native_outbox (account_id, workspace_id, dedupe_key, kind, payload)
             VALUES (?, ?, ?, 'schedule_run', ?)",
        )
        .bind(&publication.account_id)
        .bind(&publication.workspace_id)
        .bind(format!("schedule:{}", publication.run_id))
        .bind(payload)
        .execute(pool)
        .await
        .unwrap();
        let claimed = sqlx::query(
            "UPDATE native_run_owners SET owner = 'direct'
             WHERE run_id = ? AND outbox_id = ? AND owner = 'legacy'",
        )
        .bind(&publication.run_id)
        .bind(outbox.last_insert_rowid())
        .execute(pool)
        .await
        .unwrap();
        assert_eq!(claimed.rows_affected(), 1);
        let run_bytes = crate::run_status::ulid_bytes(&publication.run_id)
            .expect("invoke parent run ID is a ULID");
        sqlx::query(
            "INSERT INTO native_run_status (run_id, function_id, event_internal_id, status)
             VALUES (?, ?, ?, 'running')",
        )
        .bind(run_bytes.as_slice())
        .bind(&publication.function_id)
        .bind(run_bytes.as_slice())
        .execute(pool)
        .await
        .unwrap();
    }

    async fn seed_consumed_parent_cancel(
        pool: &SqlitePool,
        publication: &InvokePublication,
        account_id: &str,
        step_id: &str,
    ) {
        sqlx::query(
            "INSERT INTO native_pauses
             (run_id, step_id, function_id, account_id, event_name, trigger_event,
              created_at_ms, expires_at_ms, state, cancel)
             VALUES (?, ?, ?, ?, NULL, '{}', ?, ?, 'consumed', 1)",
        )
        .bind(&publication.run_id)
        .bind(step_id)
        .bind(&publication.function_id)
        .bind(account_id)
        .bind(publication.receipt_at_ms)
        .bind(publication.receipt_at_ms)
        .execute(pool)
        .await
        .unwrap();
    }

    /// Go `pkg/event_trigger_patterns/patterns_test.go`.
    #[test]
    fn matching_patterns_are_the_name_and_its_wildcards() {
        for (name, want) in [
            (
                "app/user.created",
                &["app/user.created", "app/*", "app/user.*"][..],
            ),
            ("api/v1/users", &["api/v1/users", "api/*", "api/v1/*"][..]),
            ("user.updated", &["user.updated", "user.*"][..]),
            ("simple", &["simple"][..]),
        ] {
            assert_eq!(matching_patterns(name), want);
        }
    }

    #[test]
    fn seeded_ulid_matches_go_entropy_increment_and_binary_string() {
        let bytes = seeded_ulid(Some("1743130137367,eii2YKXRVTJPuA=="), 1).unwrap();
        assert_eq!(ulid_string(&bytes), "01JQDAE4RQF8MBCR55T5AK4KXS");
    }

    /// Go `pkg/event/id_test.go`.
    #[test]
    fn seeded_ulids_of_one_request_are_unique() {
        let ids: std::collections::HashSet<_> = (0..5_000)
            .map(|index| seeded_ulid(Some("1743130137367,eii2YKXRVTJPuA=="), index).unwrap())
            .collect();
        assert_eq!(ids.len(), 5_000);
    }

    #[test]
    fn invalid_seed_falls_back_to_a_new_internal_id() {
        for seed in [
            "",
            "0,eii2YKXRVTJPuA==",
            "-1,eii2YKXRVTJPuA==",
            "1743130137367,not-base64",
            "1743130137367,AAAAAAAAAAAA",
            "1743130137367,AAAAAAAAAAAAAAA=",
        ] {
            assert!(seeded_ulid(Some(seed), 0).is_none(), "{seed}");
        }
    }

    #[test]
    fn seeded_ulid_ignores_base64_line_breaks_like_go() {
        let plain = seeded_ulid(Some("1743130137367,eii2YKXRVTJPuA=="), 1).unwrap();
        let wrapped = seeded_ulid(Some("1743130137367,eii2\nYKXRVT\rJPuA=="), 1).unwrap();
        assert_eq!(wrapped, plain);
    }

    #[test]
    fn seeded_ulid_accepts_go_noncanonical_trailing_base64_bits() {
        let canonical = seeded_ulid(Some("1743130137367,eii2YKXRVTJPuA=="), 1).unwrap();
        let noncanonical = seeded_ulid(Some("1743130137367,eii2YKXRVTJPuB=="), 1).unwrap();
        assert_eq!(noncanonical, canonical);
    }

    #[test]
    fn sqlite_timestamp_is_go_parseable_iso_utc_with_milliseconds() {
        assert_eq!(
            sqlite_timestamp(1_700_000_000_123),
            "2023-11-14 22:13:20.123"
        );
    }

    #[tokio::test]
    async fn direct_invoke_receipt_and_child_outbox_commit_once_and_validate_retries() {
        let (_directory, pool) = migrated_pool().await;
        seed_invoked_function(&pool, None, None, vec![]).await;
        let mut request = publication();
        request.function_attempt = 1;
        seed_parent_source(&pool, &request).await;

        let (first, second) = tokio::join!(
            publish_direct_step_invoke(&pool, &request),
            publish_direct_step_invoke(&pool, &request),
        );
        let mut outcomes = [first.unwrap(), second.unwrap()];
        outcomes.sort_by_key(|outcome| match outcome {
            InvokePublishOutcome::Published => 0,
            InvokePublishOutcome::AlreadyPublished => 1,
        });
        assert_eq!(
            outcomes,
            [
                InvokePublishOutcome::Published,
                InvokePublishOutcome::AlreadyPublished
            ]
        );
        assert_eq!(
            publish_direct_step_invoke(&pool, &request).await.unwrap(),
            InvokePublishOutcome::AlreadyPublished
        );
        let mut changed = request.clone();
        changed
            .payload
            .data
            .insert("value".into(), serde_json::json!(10));
        let conflict = publish_direct_step_invoke(&pool, &changed)
            .await
            .unwrap_err();
        assert_eq!(conflict.status, 409);
        let mut changed_timestamp = request.clone();
        changed_timestamp.payload.ts = Some(request.receipt_at_ms + 1);
        let conflict = publish_direct_step_invoke(&pool, &changed_timestamp)
            .await
            .unwrap_err();
        assert_eq!(conflict.status, 409);
        let mut changed_tenant = request.clone();
        changed_tenant.workspace_id = "10000000-0000-4000-8000-000000000099".into();
        let conflict = publish_direct_step_invoke(&pool, &changed_tenant)
            .await
            .unwrap_err();
        assert_eq!(conflict.status, 409);

        let invoked_events: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM events WHERE event_name = ?")
                .bind(native_step_state::schedule::INVOKE_EVENT_NAME)
                .fetch_one(&pool)
                .await
                .unwrap();
        let scheduled_runs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM function_runs")
            .fetch_one(&pool)
            .await
            .unwrap();
        let scheduled_outbox: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM native_outbox
             WHERE kind = 'schedule_run'
               AND json_extract(payload, '$.identity.functionId') = ?",
        )
        .bind("10000000-0000-4000-8000-000000000005")
        .fetch_one(&pool)
        .await
        .unwrap();
        let source_pauses: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM native_pauses WHERE run_id = ?")
                .bind(&request.run_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(invoked_events, 1);
        assert_eq!(scheduled_runs, 1);
        assert_eq!(scheduled_outbox, 1);
        assert_eq!(source_pauses, 0);
        let invoke_attempt: i64 = sqlx::query_scalar(
            "SELECT json_extract(attributes, '$.\"step.attempt\"')
             FROM spans WHERE run_id = ? AND json_extract(attributes, '$.\"step.id\"') = ?",
        )
        .bind(&request.run_id)
        .bind(&request.step_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(invoke_attempt, 1);
        let receipt: String =
            sqlx::query_scalar("SELECT received_at FROM events WHERE event_name = ?")
                .bind(native_step_state::schedule::INVOKE_EVENT_NAME)
                .fetch_one(&pool)
                .await
                .unwrap();
        let event_ts: String =
            sqlx::query_scalar("SELECT event_ts FROM events WHERE event_name = ?")
                .bind(native_step_state::schedule::INVOKE_EVENT_NAME)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(receipt, sqlite_timestamp(request.receipt_at_ms));
        assert_eq!(event_ts, sqlite_timestamp(request.receipt_at_ms));
        let tenant_columns: (Option<String>, Option<String>) =
            sqlx::query_as("SELECT account_id, workspace_id FROM events WHERE event_name = ?")
                .bind(native_step_state::schedule::INVOKE_EVENT_NAME)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(tenant_columns, (None, None));
        let internal_id: Vec<u8> =
            sqlx::query_scalar("SELECT internal_id FROM events WHERE event_name = ?")
                .bind(native_step_state::schedule::INVOKE_EVENT_NAME)
                .fetch_one(&pool)
                .await
                .unwrap();
        let internal_timestamp = ((internal_id[0] as u64) << 40)
            | ((internal_id[1] as u64) << 32)
            | ((internal_id[2] as u64) << 24)
            | ((internal_id[3] as u64) << 16)
            | ((internal_id[4] as u64) << 8)
            | internal_id[5] as u64;
        assert_eq!(internal_timestamp as i64, request.receipt_at_ms);
        let parent_id = crate::run_status::ulid_bytes(&request.run_id).unwrap();
        let parent_timestamp = ((parent_id[0] as u64) << 40)
            | ((parent_id[1] as u64) << 32)
            | ((parent_id[2] as u64) << 24)
            | ((parent_id[3] as u64) << 16)
            | ((parent_id[4] as u64) << 8)
            | parent_id[5] as u64;
        assert!(internal_timestamp > parent_timestamp);
    }

    #[tokio::test]
    async fn direct_invoke_rejects_new_child_after_consumed_parent_cancel() {
        let (_directory, pool) = migrated_pool().await;
        seed_invoked_function(&pool, None, None, vec![]).await;
        let request = publication();
        seed_parent_source(&pool, &request).await;
        seed_consumed_parent_cancel(&pool, &request, &request.account_id, "timeout:finish").await;

        let failure = publish_direct_step_invoke(&pool, &request)
            .await
            .unwrap_err();
        assert_eq!(failure.status, 409);
        assert!(failure.message.contains("consumed cancellation"));

        let invoked_events: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM events WHERE event_name = ?")
                .bind(native_step_state::schedule::INVOKE_EVENT_NAME)
                .fetch_one(&pool)
                .await
                .unwrap();
        let child_runs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM function_runs")
            .fetch_one(&pool)
            .await
            .unwrap();
        let child_outbox: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM native_outbox
             WHERE kind = 'schedule_run'
               AND json_extract(payload, '$.identity.functionId') = ?",
        )
        .bind("10000000-0000-4000-8000-000000000005")
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!((invoked_events, child_runs, child_outbox), (0, 0, 0));
    }

    #[tokio::test]
    async fn direct_invoke_cancel_guard_is_tenant_bound_and_preserves_receipt_replay() {
        let (_directory, pool) = migrated_pool().await;
        seed_invoked_function(&pool, None, None, vec![]).await;
        let request = publication();
        seed_parent_source(&pool, &request).await;

        seed_consumed_parent_cancel(
            &pool,
            &request,
            "10000000-0000-4000-8000-000000000099",
            "timeout:finish:other-tenant",
        )
        .await;
        assert_eq!(
            publish_direct_step_invoke(&pool, &request).await.unwrap(),
            InvokePublishOutcome::Published
        );

        seed_consumed_parent_cancel(&pool, &request, &request.account_id, "timeout:finish").await;
        assert_eq!(
            publish_direct_step_invoke(&pool, &request).await.unwrap(),
            InvokePublishOutcome::AlreadyPublished
        );

        let invoked_events: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM events WHERE event_name = ?")
                .bind(native_step_state::schedule::INVOKE_EVENT_NAME)
                .fetch_one(&pool)
                .await
                .unwrap();
        let child_outbox: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM native_outbox
             WHERE kind = 'schedule_run'
               AND json_extract(payload, '$.identity.functionId') = ?",
        )
        .bind("10000000-0000-4000-8000-000000000005")
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!((invoked_events, child_outbox), (1, 1));
    }

    #[tokio::test]
    async fn direct_invoke_rate_limit_persists_correlated_failure() {
        let (_directory, pool) = migrated_pool().await;
        seed_invoked_function(
            &pool,
            Some(json!({"limit": 1, "period": "1h"})),
            None,
            vec![],
        )
        .await;
        let first = publication();
        seed_parent_source(&pool, &first).await;
        assert_eq!(
            publish_direct_step_invoke(&pool, &first).await.unwrap(),
            InvokePublishOutcome::Published
        );

        let mut second = publication();
        second.step_id = "invoke-child-again".into();
        second.correlation_id = format!("{}.{}", second.run_id, second.step_id);
        second.dedupe_key = uuid::Uuid::new_v5(
            &uuid::Uuid::NAMESPACE_OID,
            format!("{}{}", second.run_id, second.step_id).as_bytes(),
        )
        .to_string();
        second.receipt_at_ms += 1;
        assert_eq!(
            publish_direct_step_invoke(&pool, &second).await.unwrap(),
            InvokePublishOutcome::Published
        );

        let completion = super::find_invoke_completion(
            &pool,
            &second.account_id,
            &second.workspace_id,
            &second.correlation_id,
        )
        .await
        .unwrap()
        .expect("rate-limited invocation must persist a finish event");
        assert_eq!(
            completion
                .event
                .pointer("/data/error/message")
                .and_then(serde_json::Value::as_str),
            Some("invoked function is rate limited")
        );
        let finish_tenant_columns: (Option<String>, Option<String>) = sqlx::query_as(
            "SELECT account_id, workspace_id FROM events
             WHERE event_name = 'inngest/function.finished'
               AND json_extract(event_data, '$.correlation_id') = ?",
        )
        .bind(&second.correlation_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(finish_tenant_columns, (None, None));
        assert!(
            super::find_invoke_completion(
                &pool,
                "10000000-0000-4000-8000-000000000099",
                &second.workspace_id,
                &second.correlation_id,
            )
            .await
            .unwrap()
            .is_none()
        );
        let child_runs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM function_runs")
            .fetch_one(&pool)
            .await
            .unwrap();
        let invoked_events: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM events WHERE event_name = ?")
                .bind(native_step_state::schedule::INVOKE_EVENT_NAME)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(child_runs, 1);
        assert_eq!(invoked_events, 2);
    }

    #[tokio::test]
    async fn direct_invoke_uses_target_batch_once_and_triggers_other_functions() {
        let (_directory, pool) = migrated_pool().await;
        seed_invoked_function(
            &pool,
            None,
            Some(json!({"maxSize": 2, "timeout": "30s"})),
            vec![json!({"event": native_step_state::schedule::INVOKE_EVENT_NAME})],
        )
        .await;
        let request = publication();
        seed_parent_source(&pool, &request).await;
        assert_eq!(
            publish_direct_step_invoke(&pool, &request).await.unwrap(),
            InvokePublishOutcome::Published
        );

        let batches: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM native_batches")
            .fetch_one(&pool)
            .await
            .unwrap();
        let batch_items: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM native_batch_items")
            .fetch_one(&pool)
            .await
            .unwrap();
        let child_runs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM function_runs")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(batches, 1);
        assert_eq!(
            batch_items, 1,
            "the generic trigger path must not append twice"
        );
        assert_eq!(child_runs, 0, "the target is waiting for its batch");

        seed_trigger_subscriber(&pool).await;
        let mut next = publication();
        next.run_id = "01JQDAE4RQF8MBCR55T5AK4KXT".into();
        next.step_id = "invoke-child-subscriber".into();
        next.correlation_id = format!("{}.{}", next.run_id, next.step_id);
        next.dedupe_key = uuid::Uuid::new_v5(
            &uuid::Uuid::NAMESPACE_OID,
            format!("{}{}", next.run_id, next.step_id).as_bytes(),
        )
        .to_string();
        next.payload.data.insert("value".into(), json!(10));
        next.receipt_at_ms += 1;
        seed_parent_source(&pool, &next).await;
        assert_eq!(
            publish_direct_step_invoke(&pool, &next).await.unwrap(),
            InvokePublishOutcome::Published
        );
        let observer_runs: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM function_runs WHERE function_id = '10000000-0000-4000-8000-000000000006'")
                .fetch_one(&pool)
                .await
                .unwrap();
        let observer_events: Vec<(String, String)> = sqlx::query_as(
            "SELECT events.event_name, events.event_data
             FROM function_runs JOIN events ON events.internal_id = function_runs.event_id
             WHERE function_runs.function_id = '10000000-0000-4000-8000-000000000006'
             ORDER BY events.rowid",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            observer_runs, 1,
            "other invoked-event subscribers must run once: {observer_events:?}"
        );
        let target_runs: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM function_runs WHERE function_id = '10000000-0000-4000-8000-000000000005'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let target_batches: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM native_batches WHERE function_id = '10000000-0000-4000-8000-000000000005'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            target_runs, 1,
            "the full batch should schedule one target run"
        );
        assert_eq!(
            target_batches, 0,
            "generic matching must not append the invoke twice"
        );
        let mut missing = publication();
        missing.run_id = "01JQDAE4RQF8MBCR55T5AK4KXW".into();
        missing.step_id = "invoke-missing-child".into();
        missing.target_function_id = "missing-child".into();
        missing.correlation_id = format!("{}.{}", missing.run_id, missing.step_id);
        missing.dedupe_key = uuid::Uuid::new_v5(
            &uuid::Uuid::NAMESPACE_OID,
            format!("{}{}", missing.run_id, missing.step_id).as_bytes(),
        )
        .to_string();
        missing.receipt_at_ms += 2;
        seed_parent_source(&pool, &missing).await;
        assert_eq!(
            publish_direct_step_invoke(&pool, &missing).await.unwrap(),
            InvokePublishOutcome::Published
        );
        let completion = super::find_invoke_completion(
            &pool,
            &missing.account_id,
            &missing.workspace_id,
            &missing.correlation_id,
        )
        .await
        .unwrap()
        .expect("missing target must persist a finish event");
        assert!(completion.event.pointer("/data/error").is_some());
        let observer_runs: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM function_runs WHERE function_id = '10000000-0000-4000-8000-000000000006'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(
            observer_runs, 3,
            "invoked-event and failed-finish subscribers must both run"
        );
    }

    async fn seed_trigger_subscriber(pool: &SqlitePool) {
        let config = json!({
            "fv": 1,
            "name": "observer",
            "slug": "observer",
            "triggers": [
                {"event": native_step_state::schedule::INVOKE_EVENT_NAME},
                {"event": crate::pause::FUNCTION_FINISHED}
            ],
            "steps": [{
                "id": "step",
                "name": "step",
                "uri": "http://localhost:3000/observe",
                "retries": 1
            }]
        });
        sqlx::query(
            "INSERT INTO functions (id, app_id, name, slug, config)
             VALUES ('10000000-0000-4000-8000-000000000006', ?, 'observer', 'observer', ?)",
        )
        .bind("10000000-0000-4000-8000-000000000004")
        .bind(config.to_string())
        .execute(pool)
        .await
        .unwrap();
    }
}
