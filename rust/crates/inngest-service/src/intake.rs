use base64::{
    Engine, alphabet,
    engine::general_purpose::{GeneralPurpose, GeneralPurposeConfig},
};
use native_step_state::{
    RunIdentity,
    schedule::{ScheduleEvent, ScheduleFunction, ScheduleSourceV1},
};
use serde::Serialize;
use serde::de::{self, DeserializeSeed, IgnoredAny, MapAccess, Visitor};
use serde_json::{Map, Number, Value};
use sqlx::{Connection, Row, Sqlite, SqliteConnection, SqlitePool};
use std::{
    collections::HashSet,
    fmt,
    time::{SystemTime, UNIX_EPOCH},
};

pub const MAX_EVENT_BODY_BYTES: usize = 64 * 1024;
pub const EVENT_ID_SEED_HEADER: &str = "x-inngest-event-id-seed";
const ACCOUNT_ID: &str = "00000000-0000-4000-a000-000000000000";
pub(crate) const WORKSPACE_ID: &str = "00000000-0000-4000-b000-000000000000";
const FUNCTION_EVENT_IDEMPOTENCY_MS: i64 = 24 * 60 * 60 * 1_000;
const ULID_MAX_TIMESTAMP: u64 = (1_u64 << 48) - 1;
const ULID_ALPHABET: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
const GO_BASE64: GeneralPurpose = GeneralPurpose::new(
    &alphabet::STANDARD,
    GeneralPurposeConfig::new().with_decode_allow_trailing_bits(true),
);

#[derive(Debug)]
pub struct IntakeError {
    pub status: u16,
    pub message: &'static str,
}

#[derive(Serialize)]
struct EventResponse {
    ids: [String; 1],
    status: u16,
}

#[derive(Serialize)]
struct EventErrorResponse {
    ids: [&'static str; 1],
    status: u16,
    error: &'static str,
}

struct EventInput {
    external_id: String,
    name: String,
    data: Value,
    user: Value,
    version: Option<String>,
    timestamp_ms: i64,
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

pub async fn accept(
    db: &SqlitePool,
    event_keys: &[String],
    event_key: &str,
    seed_header: Option<&str>,
    body: &[u8],
) -> Result<Value, IntakeError> {
    if event_keys.is_empty() {
        return Err(error(
            503,
            "event keys are required to process events securely",
        ));
    }
    if event_key.is_empty() || !event_keys.iter().any(|configured| configured == event_key) {
        return Err(error(401, "event key not found"));
    }
    if body.len() > MAX_EVENT_BODY_BYTES {
        return Err(error(413, "event body exceeds the M2 size limit"));
    }

    let now_ms = now_millis().ok_or_else(|| error(500, "could not read system clock"))?;
    let mut event = parse_event(body)?;
    let seeded_id = seeded_ulid(seed_header);
    let internal_id = match seeded_id {
        Some(id) => id,
        None => random_ulid(now_ms)?,
    };
    let internal_id_text = ulid_string(&internal_id);
    event.timestamp_ms = if event.timestamp_ms == 0 {
        now_ms
    } else {
        event.timestamp_ms
    };

    // Go's NewBaseTrackedEvent fills an omitted external event ID with the
    // internal ULID before storing or publishing the tracked event.
    if event.external_id.is_empty() {
        event.external_id = internal_id_text.clone();
    }
    let response = EventResponse {
        ids: [internal_id_text.clone()],
        status: 200,
    };
    let response_value = serde_json::to_value(&response)
        .map_err(|_| error(500, "could not encode event response"))?;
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

    let schedules = matching_functions(&mut transaction, &event.name, &event_map(&event)).await?;
    record_event(&mut transaction, &internal_id, &event, now_ms).await?;
    schedule_published(
        &mut transaction,
        schedules,
        &internal_id,
        &event,
        now_ms,
        idempotency_now_ms,
    )
    .await?;

    transaction
        .commit()
        .await
        .map_err(|_| error(500, "could not commit event transaction"))?;
    Ok(response_value)
}

/// Stores an accepted event and consumes the pauses it satisfies (Go:
/// executor.HandlePauses), in the caller's transaction.
async fn record_event(
    transaction: &mut SqliteConnection,
    internal_id: &[u8; 16],
    event: &EventInput,
    now_ms: i64,
) -> Result<(), IntakeError> {
    let data_json = serde_json::to_string(&event.data)
        .map_err(|_| error(500, "could not encode normalized event data"))?;
    let user_json = serde_json::to_string(&event.user)
        .map_err(|_| error(500, "could not encode normalized event user"))?;
    let event_timestamp = sqlite_timestamp(event.timestamp_ms);
    sqlx::query(
        "INSERT INTO events (internal_id, event_id, event_name, event_data, event_user, event_v, event_ts)
         VALUES (?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(internal_id.as_slice())
    .bind(&event.external_id)
    .bind(&event.name)
    .bind(&data_json)
    .bind(&user_json)
    .bind(&event.version)
    .bind(event_timestamp)
    .execute(&mut *transaction)
    .await
    .map_err(|_| error(500, "could not persist event"))?;

    // Go: executor.HandlePauses. Resume step.waitForEvent pauses this event
    // satisfies, in the transaction that accepts it.
    crate::pause::match_event(
        &mut *transaction,
        &event_map(event),
        &ulid_string(internal_id),
        now_ms,
    )
    .await
    .map_err(|_| error(500, "could not match event against waiting runs"))?;

    Ok(())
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
}

impl RunOrigin<'_> {
    /// Go PreventRateLimit (and PreventDebounce): the run was already admitted.
    fn skips_flow_control(&self) -> bool {
        matches!(self, Self::Debounced | Self::Batch(_))
    }
}

/// The events of a batch that started: the first is the run's trigger event
/// and `rest` are the others, in append order.
pub(crate) struct BatchRun {
    pub(crate) id: String,
    pub(crate) rest: Vec<native_step_state::schedule::ScheduleBatchEvent>,
}

/// Creates a run, its status and its schedule outbox row for each function,
/// skipping a function that already ran for this event ID (Go: the
/// function-scoped 24-hour event idempotency key).
async fn schedule_runs(
    transaction: &mut SqliteConnection,
    schedules: Vec<FunctionSchedule>,
    internal_id: &[u8; 16],
    event: &EventInput,
    now_ms: i64,
    idempotency_now_ms: i64,
    origin: RunOrigin<'_>,
) -> Result<(), IntakeError> {
    let internal_id_text = ulid_string(internal_id);
    // An outbox becomes eligible at receipt time. The immutable source keeps
    // future scheduling separately, so state can exist before its queue is due.
    let available_at = sqlite_timestamp(now_ms);
    let function_event_id = event.external_id.as_str();
    for schedule in schedules {
        let run_id = random_ulid(now_ms)?;
        let run_id_text = ulid_string(&run_id);
        // Go executor.schedule: a debounced function's event only creates or
        // updates its debounce (after the rate limit, which judges every
        // event). The run is scheduled when the debounce fires (`debounced`:
        // Go PreventDebounce and PreventRateLimit).
        if !origin.skips_flow_control()
            && let Some(debounce) = &schedule.debounce
        {
            if let Some(rate_limit) = &schedule.rate_limit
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
        let claimed = if matches!(origin, RunOrigin::Batch(_)) {
            1
        } else {
            sqlx::query(
                "INSERT INTO native_function_event_dedupe
             (account_id, workspace_id, function_id, event_id, run_id, created_at_ms, expires_at_ms)
             VALUES (?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT (account_id, workspace_id, function_id, event_id) DO UPDATE SET
               run_id = excluded.run_id,
               created_at_ms = excluded.created_at_ms,
               expires_at_ms = excluded.expires_at_ms
             WHERE native_function_event_dedupe.expires_at_ms < excluded.created_at_ms",
            )
            .bind(ACCOUNT_ID)
            .bind(WORKSPACE_ID)
            .bind(&schedule.function_id)
            .bind(function_event_id)
            .bind(run_id.as_slice())
            .bind(idempotency_now_ms)
            .bind(idempotency_now_ms.saturating_add(FUNCTION_EVENT_IDEMPOTENCY_MS))
            .execute(&mut *transaction)
            .await
            .map_err(|_| error(500, "could not reserve function event idempotency key"))?
            .rows_affected()
        };
        if claimed == 0 {
            continue;
        }
        // Go executor.schedule: a rate-limited event starts no run. The
        // dedupe row is released so a later send of the event is judged anew.
        if !origin.skips_flow_control()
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
            release_function_event_key(&mut *transaction, &schedule.function_id, function_event_id)
                .await?;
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
            release_function_event_key(&mut *transaction, &schedule.function_id, function_event_id)
                .await?;
            continue;
        }
        // Go executor.schedule: the factor is computed once from the trigger event.
        let priority_factor =
            Some(schedule.priority_factor(&event_map(event))).filter(|factor| *factor != 0);
        let source = ScheduleSourceV1 {
            v: 1,
            identity: RunIdentity {
                run_id: run_id_text.clone(),
                function_id: schedule.function_id.clone(),
                account_id: ACCOUNT_ID.to_owned(),
                env_id: WORKSPACE_ID.to_owned(),
                app_id: schedule.app_id,
            },
            internal_event_id: internal_id_text.clone(),
            function: ScheduleFunction {
                version: u32::try_from(schedule.function_version)
                    .map_err(|_| error(501, "function version is outside the M2 profile"))?,
                name: schedule.name,
                slug: schedule.slug,
                step_id: schedule.step_id,
                step_name: schedule.step_name,
                step_uri: schedule.step_uri,
                retries: u32::try_from(schedule.retries)
                    .map_err(|_| error(501, "retry count is outside the M2 profile"))?,
                priority_factor,
            },
            event: ScheduleEvent {
                id: event.external_id.clone(),
                name: event.name.clone(),
                data: event.data.clone(),
                ts: event.timestamp_ms,
                v: event.version.clone(),
                user: event.user.clone(),
            },
            received_at_ms: now_ms,
            scheduled_at_ms: match origin {
                RunOrigin::Batch(run) => run
                    .rest
                    .iter()
                    .map(|extra| extra.event.ts)
                    .fold(event.timestamp_ms, i64::max)
                    .max(now_ms),
                _ => event.timestamp_ms.max(now_ms),
            },
            batch: match origin {
                RunOrigin::Batch(run) => Some(native_step_state::schedule::ScheduleBatch {
                    id: run.id.clone(),
                    events: run.rest.clone(),
                }),
                _ => None,
            },
        };
        // This shared source validator pins the runtime's admission boundary.
        // Returning before commit also rolls back the event and dedupe writes.
        let payload = String::from_utf8(source.to_bytes().map_err(|_| {
            error(
                501,
                "event or registered function is outside the M2 schedule profile",
            )
        })?)
        .map_err(|_| error(500, "could not encode schedule source"))?;
        sqlx::query(
            "INSERT INTO function_runs
             (run_id, function_id, function_version, trigger_type, event_id, workspace_id, cron)
             VALUES (?, ?, ?, 'event', ?, ?, ?)",
        )
        .bind(run_id.as_slice())
        .bind(&schedule.function_id)
        .bind(schedule.function_version)
        .bind(internal_id.as_slice())
        .bind(WORKSPACE_ID)
        .bind(match origin {
            RunOrigin::Cron(expression) => Some(expression),
            _ => None,
        })
        .execute(&mut *transaction)
        .await
        .map_err(|_| error(500, "could not persist scheduled run"))?;
        sqlx::query(
            "INSERT INTO native_run_status (run_id, function_id, event_internal_id, status)
             VALUES (?, ?, ?, 'queued')",
        )
        .bind(run_id.as_slice())
        .bind(&schedule.function_id)
        .bind(internal_id.as_slice())
        .execute(&mut *transaction)
        .await
        .map_err(|_| error(500, "could not persist run status"))?;
        sqlx::query(
            "INSERT INTO native_outbox (account_id, workspace_id, dedupe_key, kind, payload, available_at)
             VALUES (?, ?, ?, 'schedule_run', ?, ?)",
        )
        .bind(ACCOUNT_ID)
        .bind(WORKSPACE_ID)
        .bind(format!("schedule:{run_id_text}"))
        .bind(payload)
        .bind(&available_at)
        .execute(&mut *transaction)
        .await
        .map_err(|_| error(500, "could not persist schedule source"))?;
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

    Ok(())
}

/// Releases the function-scoped event ID key of an event that started no run,
/// so a later send of the event is judged anew.
async fn release_function_event_key(
    transaction: &mut SqliteConnection,
    function_id: &str,
    event_id: &str,
) -> Result<(), IntakeError> {
    sqlx::query(
        "DELETE FROM native_function_event_dedupe
         WHERE account_id = ? AND workspace_id = ? AND function_id = ? AND event_id = ?",
    )
    .bind(ACCOUNT_ID)
    .bind(WORKSPACE_ID)
    .bind(function_id)
    .bind(event_id)
    .execute(transaction)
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
    };
    record_event(transaction, &internal_id, &event, now_ms).await?;
    schedule_runs(
        transaction,
        vec![schedule],
        &internal_id,
        &event,
        now_ms,
        now_ms,
        RunOrigin::Cron(tick.expression),
    )
    .await
}

/// The `EventInput` of a stored `Event.Map()`.
fn event_from_map(event: &Value, now_ms: i64) -> EventInput {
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
    }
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
        now_ms,
        now_ms,
        RunOrigin::Debounced,
    )
    .await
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
    idempotency_now_ms: i64,
) -> Result<(), IntakeError> {
    let mut direct = Vec::with_capacity(schedules.len());
    let mut started = Vec::new();
    let map = event_map(event);
    for schedule in schedules {
        let Some(batch) = &schedule.batch else {
            direct.push(schedule);
            continue;
        };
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
    schedule_runs(
        &mut *transaction,
        direct,
        internal_id,
        event,
        now_ms,
        idempotency_now_ms,
        RunOrigin::Event,
    )
    .await?;
    for (schedule, batch) in started {
        schedule_batch(&mut *transaction, schedule, batch, now_ms).await?;
    }
    Ok(())
}

/// Go `RetrieveAndScheduleBatch`: one run of the function with the events of a
/// batch that started; the first event is the run's trigger event.
async fn schedule_batch(
    transaction: &mut SqliteConnection,
    schedule: FunctionSchedule,
    started: crate::batch::Started,
    now_ms: i64,
) -> Result<(), IntakeError> {
    let mut items = started.items.into_iter();
    let Some(first) = items.next() else {
        return Ok(());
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
                },
            }
        })
        .collect();
    let run = BatchRun {
        id: started.id,
        rest,
    };
    let event = event_from_map(&first.event, now_ms);
    schedule_runs(
        transaction,
        vec![schedule],
        &first.internal_id,
        &event,
        now_ms,
        now_ms,
        RunOrigin::Batch(&run),
    )
    .await
}

/// A batch whose timeout passed (`batch::fire_due`): runs the function as it
/// is registered now. False when there is nothing to run.
pub(crate) async fn schedule_started_batch(
    transaction: &mut SqliteConnection,
    function_id: &str,
    started: crate::batch::Started,
    now_ms: i64,
) -> Result<bool, String> {
    let label = format!("batch {} of {function_id}", started.id);
    let sql = |error: sqlx::Error| format!("{label}: {error}");
    let schedule = match current_schedule(&mut *transaction, function_id)
        .await
        .map_err(sql)?
    {
        None => return Ok(false),
        Some(Ok(schedule)) => schedule,
        Some(Err(failed)) => {
            eprintln!("inngest-service: {label} skipped: {}", failed.message);
            return Ok(false);
        }
    };
    sqlx::query("SAVEPOINT batch_fire")
        .execute(&mut *transaction)
        .await
        .map_err(sql)?;
    match schedule_batch(&mut *transaction, schedule, started, now_ms).await {
        Ok(()) => Ok(true),
        // Outside the M2 schedule profile: nothing to run.
        Err(failed) if failed.status == 501 => {
            eprintln!("inngest-service: {label} skipped: {}", failed.message);
            sqlx::query("ROLLBACK TO batch_fire")
                .execute(&mut *transaction)
                .await
                .map_err(sql)?;
            Ok(false)
        }
        Err(failed) => Err(format!("{label}: {}", failed.message)),
    }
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
        timestamp_ms: payload.ts.unwrap_or(now_ms),
    };
    record_event(&mut transaction, &internal_id, &event, now_ms).await?;

    let failure = match invoked_function(&mut transaction, request.target).await? {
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
                now_ms,
                now_ms,
                RunOrigin::Invoke,
            )
            .await
            {
                Ok(()) => None,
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
        };
        record_event(&mut transaction, &failed_id, &failed, now_ms).await?;
    }
    transaction
        .commit()
        .await
        .map_err(|_| error(500, "could not commit invoke transaction"))?;
    Ok(expires_at_ms)
}

/// Go runner.FindInvokedFunction: the active function whose ID or slug is the
/// invoke's function ID, whatever its triggers. The error is the message Go
/// sends to the invoking run.
async fn invoked_function(
    transaction: &mut SqliteConnection,
    function_id: &str,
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
    if method == "connect" {
        return Ok(Err(format!(
            "could not invoke function with ID: {function_id}: Connect functions are outside the M2 execution profile"
        )));
    }
    let config: Value = serde_json::from_str(&row.try_get::<String, _>("config").map_err(invalid)?)
        .map_err(|_| error(500, "invalid registered function configuration"))?;
    let config = config
        .as_object()
        .ok_or_else(|| error(500, "invalid registered function configuration"))?;
    Ok(select_function_schedule(
        row.try_get("id").map_err(invalid)?,
        row.try_get("app_id").map_err(invalid)?,
        config,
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
    sqlx::query(
        "DELETE FROM native_function_event_dedupe
         WHERE rowid IN (
             SELECT rowid FROM native_function_event_dedupe
             WHERE expires_at_ms < ? ORDER BY expires_at_ms LIMIT 256
         )",
    )
    .bind(now_ms)
    .execute(&mut *transaction)
    .await
    .map_err(|_| error(500, "could not prune expired function event keys"))?;
    Ok(())
}

async fn matching_functions(
    transaction: &mut sqlx::Transaction<'_, Sqlite>,
    event_name: &str,
    event: &Value,
) -> Result<Vec<FunctionSchedule>, IntakeError> {
    let wildcard_matches = wildcard_patterns(event_name);
    let rows = sqlx::query(
        "SELECT functions.id, functions.app_id, functions.config, apps.method
         FROM functions JOIN apps ON apps.id = functions.app_id
         WHERE functions.archived_at IS NULL AND apps.archived_at IS NULL",
    )
    .fetch_all(&mut **transaction)
    .await
    .map_err(|_| error(500, "could not read registered functions"))?;
    let mut schedules = Vec::new();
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
        let config: Value = serde_json::from_str(&config_text)
            .map_err(|_| error(500, "invalid registered function configuration"))?;
        let function = config
            .as_object()
            .ok_or_else(|| error(500, "invalid registered function configuration"))?;
        let Some(triggers) = function.get("triggers").and_then(Value::as_array) else {
            continue;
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
            if name != event_name && wildcard_matches.iter().any(|pattern| pattern == name) {
                return Err(error(
                    501,
                    "wildcard event triggers are outside the M2 profile",
                ));
            }
            if name == event_name
                && trigger
                    .keys()
                    .any(|key| key != "event" && key != "expression")
            {
                return Err(error(
                    501,
                    "registered trigger configuration is outside the M2 profile",
                ));
            }
            matched |= name == event_name
                && trigger_expression_passes(trigger.get("expression"), event, &id);
        }
        if !matched {
            continue;
        }
        if app_method == "connect" {
            return Err(error(
                501,
                "Connect functions are outside the M2 execution profile",
            ));
        }

        schedules.push(select_function_schedule(
            id,
            row.try_get("app_id")
                .map_err(|_| error(500, "invalid registered app identity"))?,
            function,
        )?);
    }
    Ok(schedules)
}

pub(crate) fn select_function_schedule(
    id: String,
    app_id: String,
    function: &Map<String, Value>,
) -> Result<FunctionSchedule, IntakeError> {
    const SUPPORTED_FUNCTION_FIELDS: [&str; 14] = [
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
    if !matches!(parsed_uri.scheme(), "http" | "https") || parsed_uri.host_str().is_none() {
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
    if !(0..=10).contains(&retries) {
        return Err(error(
            501,
            "registered retry count is outside the M2 profile",
        ));
    }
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

pub(crate) fn wildcard_patterns(event_name: &str) -> Vec<String> {
    let mut patterns = Vec::new();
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

fn parse_event(body: &[u8]) -> Result<EventInput, IntakeError> {
    reject_duplicate_event_keys(body)?;
    let raw: Value = serde_json::from_slice(body).map_err(|_| error(400, "invalid event JSON"))?;
    let object = raw
        .as_object()
        .ok_or_else(|| error(400, "event must be a JSON object"))?;
    let name = event_field(object, "name")?
        .and_then(Value::as_str)
        .ok_or_else(|| error(400, "event name is required"))?;
    if name.is_empty() || name.contains('\0') {
        return Err(error(406, "event name is invalid"));
    }
    if name
        .chars()
        .take("inngest/".len())
        // Go unicode.ToLower maps U+0130 to ASCII i (CaseRanges delta -199).
        // It is the only non-ASCII source for this prefix's characters; unlike
        // strings.ToLower, JSON field folding must not admit dotted-I aliases.
        .map(|character| match character {
            'İ' => 'i',
            other => other.to_ascii_lowercase(),
        })
        .eq("inngest/".chars())
    {
        return Err(error(400, "event name is reserved for internal use"));
    }
    let mut data = event_field(object, "data")?
        .and_then(Value::as_object)
        .cloned()
        .ok_or_else(|| error(400, "event data must be a JSON object"))?;
    data.remove("_inngest");
    let mut data = Value::Object(data);
    let mut user = match event_field(object, "user")? {
        None | Some(Value::Null) => Value::Object(Map::new()),
        Some(Value::Object(user)) => Value::Object(user.clone()),
        Some(_) => return Err(error(400, "event user must be a JSON object")),
    };
    // Go decodes Event.Data and Event.User into map[string]any, so every JSON
    // number becomes float64 before the event is stored.
    normalize_go_numbers(&mut data);
    normalize_go_numbers(&mut user);
    let version = match event_field(object, "v")? {
        None | Some(Value::Null) => None,
        Some(Value::String(version)) if !version.is_empty() => Some(version.clone()),
        Some(Value::String(_)) => None,
        Some(_) => return Err(error(400, "event version must be a string")),
    };
    let timestamp_ms = match event_field(object, "ts")? {
        None | Some(Value::Null) => 0,
        Some(value) => value
            .as_i64()
            .ok_or_else(|| error(400, "event timestamp must be an integer"))?,
    };
    if timestamp_ms != 0 && !(315_532_800_000..=4_102_444_800_000).contains(&timestamp_ms) {
        return Err(error(406, "event timestamp is outside the supported range"));
    }
    reject_sessions_metadata(object)?;
    let external_id = match event_field(object, "id")? {
        None | Some(Value::Null) => String::new(),
        Some(Value::String(id)) => id.clone(),
        Some(_) => return Err(error(400, "event id must be a string")),
    };

    Ok(EventInput {
        external_id,
        name: name.to_owned(),
        data,
        user,
        version,
        timestamp_ms,
    })
}

fn reject_duplicate_event_keys(body: &[u8]) -> Result<(), IntakeError> {
    // accept checks the 64 KiB body cap before this preflight. Scan only the
    // event and direct meta objects before Value discards duplicate keys. Go
    // decodes repeated schema fields in order (including merges and sticky
    // type errors), which this bounded M2 profile deliberately does not admit.
    struct ObjectGuard<'a> {
        event: bool,
        duplicate: &'a mut bool,
    }

    impl<'de> DeserializeSeed<'de> for ObjectGuard<'_> {
        type Value = ();

        fn deserialize<D: de::Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
            deserializer.deserialize_any(self)
        }
    }

    impl<'de> Visitor<'de> for ObjectGuard<'_> {
        type Value = ();

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("an event or metadata object")
        }

        fn visit_unit<E: de::Error>(self) -> Result<(), E> {
            Ok(())
        }

        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
            let mut keys = HashSet::new();
            while let Some(key) = map.next_key::<String>()? {
                if !keys.insert(key.clone()) {
                    *self.duplicate = true;
                    return Err(de::Error::custom("duplicate event object key"));
                }
                if self.event && go_field_matches(&key, "meta") {
                    map.next_value_seed(ObjectGuard {
                        event: false,
                        duplicate: self.duplicate,
                    })?;
                } else {
                    // Arbitrary user maps retain Go map[string]any's ordinary
                    // duplicate-key behavior; do not impose a recursive ban.
                    map.next_value::<IgnoredAny>()?;
                }
            }
            Ok(())
        }
    }

    let mut duplicate = false;
    let mut deserializer = serde_json::Deserializer::from_slice(body);
    let result = ObjectGuard {
        event: true,
        duplicate: &mut duplicate,
    }
    .deserialize(&mut deserializer)
    .and_then(|()| deserializer.end());
    result.map_err(|_| {
        if duplicate {
            error(
                400,
                "duplicate event object keys are outside the M2 profile",
            )
        } else {
            error(400, "invalid event JSON")
        }
    })
}

// All event field tags are ASCII. For an ASCII target, Go's encoding/json
// foldName (unicode.SimpleFold) adds only long-s and Kelvin sign to ASCII
// case folding; Unicode lowercasing would admit other, unrelated spellings.
fn go_field_matches(field: &str, ascii_tag: &str) -> bool {
    field
        .chars()
        .map(|character| match character {
            'ſ' => 'S',
            'K' => 'K',
            other => other.to_ascii_uppercase(),
        })
        .eq(ascii_tag
            .chars()
            .map(|character| character.to_ascii_uppercase()))
}

fn event_field<'a>(
    object: &'a Map<String, Value>,
    tag: &str,
) -> Result<Option<&'a Value>, IntakeError> {
    let mut matches = object
        .iter()
        .filter(|(field, _)| go_field_matches(field, tag));
    let value = matches.next().map(|(_, value)| value);
    // Preflight already rejected exact duplicates. Value still loses order
    // between distinct aliases; reject rather than changing Go's result.
    if matches.next().is_some() {
        return Err(error(400, "ambiguous event field aliases"));
    }
    Ok(value)
}

fn seeded_ulid(header: Option<&str>) -> Option<[u8; 16]> {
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
    entropy[6..10].copy_from_slice(&tail.wrapping_add(1).to_be_bytes());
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

fn normalize_go_numbers(value: &mut Value) {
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

fn reject_sessions_metadata(event: &Map<String, Value>) -> Result<(), IntakeError> {
    for (key, value) in event {
        if !go_field_matches(key, "meta") || value.is_null() {
            continue;
        }
        let metadata = value
            .as_object()
            .ok_or_else(|| error(400, "event metadata must be an object"))?;
        for (field, sessions) in metadata {
            if !["sessions", "propagated_sessions"]
                .iter()
                .any(|candidate| go_field_matches(field, candidate))
                || sessions.is_null()
            {
                continue;
            }
            if sessions.as_object().is_none_or(|map| !map.is_empty()) {
                return Err(error(406, "event sessions are outside the M2 profile"));
            }
        }
    }
    Ok(())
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

fn error(status: u16, message: &'static str) -> IntakeError {
    IntakeError { status, message }
}

pub fn error_response(error: &IntakeError) -> Value {
    serde_json::to_value(EventErrorResponse {
        ids: [""],
        status: error.status,
        error: error.message,
    })
    .expect("event error response is serializable")
}

#[cfg(test)]
mod tests {
    use super::{parse_event, seeded_ulid, sqlite_timestamp, ulid_string};

    #[test]
    fn seeded_ulid_matches_go_entropy_increment_and_binary_string() {
        let bytes = seeded_ulid(Some("1743130137367,eii2YKXRVTJPuA==")).unwrap();
        assert_eq!(ulid_string(&bytes), "01JQDAE4RQF8MBCR55T5AK4KXS");
    }

    #[test]
    fn invalid_seed_falls_back_to_a_new_internal_id() {
        assert!(seeded_ulid(Some("0,eii2YKXRVTJPuA==")).is_none());
        assert!(seeded_ulid(Some("1743130137367,not-base64")).is_none());
    }

    #[test]
    fn seeded_ulid_ignores_base64_line_breaks_like_go() {
        let plain = seeded_ulid(Some("1743130137367,eii2YKXRVTJPuA==")).unwrap();
        let wrapped = seeded_ulid(Some("1743130137367,eii2\nYKXRVT\rJPuA==")).unwrap();
        assert_eq!(wrapped, plain);
    }

    #[test]
    fn seeded_ulid_accepts_go_noncanonical_trailing_base64_bits() {
        let canonical = seeded_ulid(Some("1743130137367,eii2YKXRVTJPuA==")).unwrap();
        let noncanonical = seeded_ulid(Some("1743130137367,eii2YKXRVTJPuB==")).unwrap();
        assert_eq!(noncanonical, canonical);
    }

    #[test]
    fn reserved_internal_event_prefix_is_case_insensitive() {
        let error = parse_event(br#"{"name":"InNgEsT/internal","data":{}}"#)
            .err()
            .unwrap();
        assert_eq!(error.status, 400);
    }

    #[test]
    fn event_normalization_ignores_reserved_data_and_applies_go_defaults() {
        let first =
            parse_event(br#"{"name":"x","data":{"_inngest":{"internal":true},"b":2,"a":1}}"#)
                .unwrap();
        let retry =
            parse_event(br#"{"data":{"a":1,"b":2},"name":"x","ts":0,"user":null}"#).unwrap();
        assert_eq!(first.data, retry.data);
        assert_eq!(first.user, retry.user);
        assert_eq!(first.timestamp_ms, 0);
        assert_eq!(retry.timestamp_ms, 0);
    }

    #[test]
    fn event_numbers_use_go_float64_semantics() {
        let integer = parse_event(br#"{"name":"x","data":{"n":1}}"#).unwrap();
        let decimal = parse_event(br#"{"name":"x","data":{"n":1.0}}"#).unwrap();
        assert_eq!(integer.data, decimal.data);

        let rounded = parse_event(br#"{"name":"x","data":{"n":9007199254740992}}"#).unwrap();
        let unrepresentable =
            parse_event(br#"{"name":"x","data":{"n":9007199254740993}}"#).unwrap();
        assert_eq!(rounded.data, unrepresentable.data);

        let rounded_decimal =
            parse_event(br#"{"name":"x","data":{"n":9007199254740993.0}}"#).unwrap();
        assert_eq!(unrepresentable.data, rounded_decimal.data);
    }

    #[test]
    fn rejects_go_case_insensitive_session_metadata_aliases() {
        for body in [
            br#"{"name":"x","data":{},"meta":{"Sessions":{"tenant":"s"}}}"#.as_slice(),
            br#"{"name":"x","data":{},"Meta":{"PROPAGATED_SESSIONS":{"tenant":"s"}}}"#.as_slice(),
            br#"{"name":"x","data":{},"meta":{"sessions":{},"Sessions":{"tenant":"s"}}}"#
                .as_slice(),
        ] {
            let error = parse_event(body).err().unwrap();
            assert_eq!(error.status, 406);
        }
    }

    #[test]
    fn sqlite_timestamp_is_go_parseable_iso_utc_with_milliseconds() {
        assert_eq!(
            sqlite_timestamp(1_700_000_000_123),
            "2023-11-14 22:13:20.123"
        );
    }
}
