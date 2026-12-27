//! Cron triggers. Go: `inngest.CronTrigger` (registration validation),
//! `pkg/execution/cron` (schedule parsing and the self-rescheduling loop) and
//! `executor.handleCron` (one `inngest/scheduled.timer` event and one run per
//! tick).
//!
//! Go keeps one "cron" queue item per (function, version, expression) whose
//! job ID is deterministic; handling it schedules the run and enqueues the
//! next item. Here the equivalent is one row of `native_cron_schedules` whose
//! `next_at_ms` is the next tick. A tick is fired inside the same SQLite
//! transaction that advances the row (compare-and-set on the row, then the
//! function-scoped event-ID dedupe key `intake::schedule_runs` already uses),
//! so several workers or a restart cannot fire a tick twice, and a crash
//! cannot skip one.
//!
//! The expression dialect is `robfig/cron/v3`'s standard parser without
//! descriptors (what `CronTrigger.Validate` accepts). Its field grammar is
//! ported below because it differs from the `cron` crate's (five fields, day of
//! week 0-6 with Sunday = 0, `N/step`, day-of-month and day-of-week OR-ed when
//! both are restricted); the `cron` crate then computes the next instant for a
//! normalized expression.
use crate::intake;
use chrono::{DateTime, Datelike, Local, TimeZone, Utc};
use chrono_tz::Tz;
use serde_json::{Map, Value};
use sqlx::{Connection, Row, SqliteConnection, SqlitePool};
use std::{collections::HashSet, str::FromStr};

/// Go `consts.FnCronName`.
pub(crate) const EVENT_NAME: &str = native_step_state::schedule::CRON_EVENT_NAME;
/// Go `inngest.MaxCronLength`.
const MAX_CRON_LENGTH: usize = 255;
/// Go `inngest.MinCronJitter` / `MaxCronJitter`.
const MIN_JITTER_NS: i128 = 1_000_000_000;
const MAX_JITTER_NS: i128 = 5 * 60 * 1_000_000_000;
/// Ticks fired by one `fire_due` pass; a long outage catches up over several
/// passes instead of one unbounded transaction run.
const MAX_FIRES_PER_PASS: usize = 1_000;

/// robfig `starBit`: set when the field was `*` or `?`.
const STAR_BIT: u64 = 1 << 63;

/// The location a schedule is evaluated in (robfig `SpecSchedule.Location`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Zone {
    /// The process's local zone (robfig `time.Local`), the default.
    Local,
    Utc,
    Named(Tz),
}

/// A parsed 5-field expression (robfig `SpecSchedule` without seconds).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Spec {
    minute: u64,
    hour: u64,
    dom: u64,
    month: u64,
    dow: u64,
    zone: Zone,
}

struct Bounds {
    min: u64,
    max: u64,
    names: &'static [(&'static str, u64)],
}

const MINUTES: Bounds = Bounds {
    min: 0,
    max: 59,
    names: &[],
};
const HOURS: Bounds = Bounds {
    min: 0,
    max: 23,
    names: &[],
};
const DOM: Bounds = Bounds {
    min: 1,
    max: 31,
    names: &[],
};
const MONTHS: Bounds = Bounds {
    min: 1,
    max: 12,
    names: &[
        ("jan", 1),
        ("feb", 2),
        ("mar", 3),
        ("apr", 4),
        ("may", 5),
        ("jun", 6),
        ("jul", 7),
        ("aug", 8),
        ("sep", 9),
        ("oct", 10),
        ("nov", 11),
        ("dec", 12),
    ],
};
const DOW: Bounds = Bounds {
    min: 0,
    max: 6,
    names: &[
        ("sun", 0),
        ("mon", 1),
        ("tue", 2),
        ("wed", 3),
        ("thu", 4),
        ("fri", 5),
        ("sat", 6),
    ],
};

/// robfig `Parser.Parse` with `Minute | Hour | Dom | Month | Dow` (the parser
/// `CronTrigger.Validate` uses): an optional `TZ=`/`CRON_TZ=` prefix, no
/// descriptors, exactly five fields.
pub(crate) fn parse(spec: &str) -> Result<Spec, String> {
    if spec.is_empty() {
        return Err("empty spec string".to_owned());
    }
    let mut spec = spec;
    let mut zone = Zone::Local;
    if spec.starts_with("TZ=") || spec.starts_with("CRON_TZ=") {
        // Go slices spec[eq+1:i] and would panic without a space; reject.
        let end = spec
            .find(' ')
            .ok_or_else(|| "missing fields after the time zone".to_owned())?;
        let start = spec.find('=').expect("prefix contains '='") + 1;
        let name = &spec[start..end];
        zone = match name {
            "" | "UTC" => Zone::Utc,
            "Local" => Zone::Local,
            name => Zone::Named(
                Tz::from_str(name).map_err(|_| format!("provided bad location {name}"))?,
            ),
        };
        spec = spec[end..].trim();
    }
    if spec.starts_with('@') {
        return Err(format!("parser does not accept descriptors: {spec}"));
    }
    let fields: Vec<&str> = spec.split_whitespace().collect();
    if fields.len() != 5 {
        return Err(format!(
            "expected exactly 5 fields, found {}: {fields:?}",
            fields.len()
        ));
    }
    Ok(Spec {
        minute: get_field(fields[0], &MINUTES)?,
        hour: get_field(fields[1], &HOURS)?,
        dom: get_field(fields[2], &DOM)?,
        month: get_field(fields[3], &MONTHS)?,
        dow: get_field(fields[4], &DOW)?,
        zone,
    })
}

/// robfig `getField`: a comma-separated list of ranges (empty ones skipped).
fn get_field(field: &str, bounds: &Bounds) -> Result<u64, String> {
    let mut bits = 0;
    for expr in field.split(',').filter(|expr| !expr.is_empty()) {
        bits |= get_range(expr, bounds)?;
    }
    Ok(bits)
}

/// robfig `getRange`: `*`, `?`, `N`, `N-M`, each with an optional `/step`;
/// `N/step` means `N-max/step`.
fn get_range(expr: &str, bounds: &Bounds) -> Result<u64, String> {
    let range_and_step: Vec<&str> = expr.split('/').collect();
    let low_and_high: Vec<&str> = range_and_step[0].split('-').collect();
    let single_digit = low_and_high.len() == 1;
    let (start, mut end, mut extra);
    if low_and_high[0] == "*" || low_and_high[0] == "?" {
        start = bounds.min;
        end = bounds.max;
        extra = STAR_BIT;
    } else {
        extra = 0;
        start = parse_int_or_name(low_and_high[0], bounds)?;
        end = match low_and_high.len() {
            1 => start,
            2 => parse_int_or_name(low_and_high[1], bounds)?,
            _ => return Err(format!("too many hyphens: {expr}")),
        };
    }
    let step = match range_and_step.len() {
        1 => 1,
        2 => {
            let step = parse_int(range_and_step[1])?;
            if single_digit {
                end = bounds.max;
            }
            if step > 1 {
                extra = 0;
            }
            step
        }
        _ => return Err(format!("too many slashes: {expr}")),
    };
    if start < bounds.min {
        return Err(format!(
            "beginning of range ({start}) below minimum ({}): {expr}",
            bounds.min
        ));
    }
    if end > bounds.max {
        return Err(format!(
            "end of range ({end}) above maximum ({}): {expr}",
            bounds.max
        ));
    }
    if start > end {
        return Err(format!(
            "beginning of range ({start}) beyond end of range ({end}): {expr}"
        ));
    }
    if step == 0 {
        return Err(format!("step of range should be a positive number: {expr}"));
    }
    let mut bits = 0_u64;
    let mut value = start;
    while value <= end {
        bits |= 1 << value;
        value += step;
    }
    Ok(bits | extra)
}

fn parse_int_or_name(expr: &str, bounds: &Bounds) -> Result<u64, String> {
    let lower = expr.to_lowercase();
    if let Some((_, value)) = bounds.names.iter().find(|(name, _)| *name == lower) {
        return Ok(*value);
    }
    parse_int(expr)
}

/// robfig `mustParseInt` (`strconv.Atoi`, then no negatives).
fn parse_int(expr: &str) -> Result<u64, String> {
    let number: i64 = expr
        .parse()
        .map_err(|_| format!("failed to parse int from {expr}"))?;
    u64::try_from(number).map_err(|_| format!("negative number ({number}) not allowed: {expr}"))
}

fn list(bits: u64, min: u64, max: u64, shift: u64) -> Option<String> {
    let values: Vec<String> = (min..=max)
        .filter(|value| bits & (1 << value) != 0)
        .map(|value| (value + shift).to_string())
        .collect();
    (!values.is_empty()).then(|| values.join(","))
}

impl Spec {
    /// The `cron` crate schedules that together equal this expression. The
    /// crate numbers days of week 1-7 from Sunday and ANDs day-of-month with
    /// day-of-week; robfig ORs them when neither field is `*`.
    fn schedules(&self) -> Option<Vec<cron::Schedule>> {
        let minute = list(self.minute, MINUTES.min, MINUTES.max, 0)?;
        let hour = list(self.hour, HOURS.min, HOURS.max, 0)?;
        let month = list(self.month, MONTHS.min, MONTHS.max, 0)?;
        let dom = list(self.dom, DOM.min, DOM.max, 0)?;
        let dow = list(self.dow, DOW.min, DOW.max, 1)?;
        let all_dom = list(u64::MAX, DOM.min, DOM.max, 0)?;
        let all_dow = list(u64::MAX, DOW.min, DOW.max, 1)?;
        let days: Vec<(&str, &str)> = if self.dom & STAR_BIT != 0 || self.dow & STAR_BIT != 0 {
            vec![(&dom, &dow)]
        } else {
            vec![(&dom, &all_dow), (&all_dom, &dow)]
        };
        days.into_iter()
            .map(|(dom, dow)| {
                cron::Schedule::from_str(&format!("0 {minute} {hour} {dom} {month} {dow}")).ok()
            })
            .collect()
    }

    /// robfig `SpecSchedule.Next`: the first tick strictly after `from_ms`, in
    /// Unix milliseconds. `None` when no tick falls within five years.
    pub(crate) fn next(&self, from_ms: i64) -> Option<i64> {
        let schedules = self.schedules()?;
        match self.zone {
            Zone::Local => next_in(Local, &schedules, from_ms),
            Zone::Utc => next_in(Utc, &schedules, from_ms),
            Zone::Named(tz) => next_in(tz, &schedules, from_ms),
        }
    }
}

fn next_in<Z: TimeZone>(zone: Z, schedules: &[cron::Schedule], from_ms: i64) -> Option<i64> {
    let from = zone.timestamp_millis_opt(from_ms).single()?;
    let next = schedules
        .iter()
        .filter_map(|schedule| schedule.after(&from).next())
        .map(|next| next.timestamp_millis())
        .min()?;
    // robfig gives up once the year passes the start year + 5.
    let limit = from.year() + 5;
    let found = zone.timestamp_millis_opt(next).single()?;
    (found.year() <= limit).then_some(next)
}

/// Go `cron.Next(expr, from)`; `None` is robfig's zero time.
pub(crate) fn next(expression: &str, from_ms: i64) -> Result<Option<i64>, String> {
    Ok(parse(expression)?.next(from_ms))
}

/// A cron trigger of a registered function (Go `inngest.CronTrigger`).
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct CronTrigger {
    pub expression: String,
    /// Go `CronTrigger.JitterDuration`, nanoseconds.
    pub jitter_ns: i64,
}

/// Go `CronTrigger.Validate` plus the registration length check: the cron
/// expression and optional jitter of one `{cron, jitter?}` trigger.
pub(crate) fn validate_trigger(trigger: &Map<String, Value>) -> Result<CronTrigger, &'static str> {
    if trigger.keys().any(|key| key != "cron" && key != "jitter") {
        return Err("a cron trigger accepts only cron and jitter");
    }
    let expression = trigger
        .get("cron")
        .and_then(Value::as_str)
        .ok_or("cron trigger expression must be a string")?;
    if expression.len() > MAX_CRON_LENGTH {
        return Err("cron is too long. maximum length is 255 characters");
    }
    parse(expression).map_err(|_| "cron trigger is not a valid cron schedule")?;
    let jitter_ns = match trigger.get("jitter") {
        None | Some(Value::Null) => 0,
        Some(Value::String(jitter)) if jitter.trim().is_empty() => 0,
        Some(Value::String(jitter)) => {
            let nanos = sdk_transport::sleep::parse_duration_ns(jitter)
                .ok_or("cron jitter is not a valid duration")?;
            if nanos < 0 {
                return Err("cron jitter must be greater than or equal to zero");
            }
            if nanos > 0 && nanos < MIN_JITTER_NS {
                return Err("cron jitter must be at least 1s");
            }
            if nanos > MAX_JITTER_NS {
                return Err("cron jitter must be less than or equal to 5m0s");
            }
            i64::try_from(nanos).map_err(|_| "cron jitter is not a valid duration")?
        }
        Some(_) => return Err("cron jitter must be a string"),
    };
    Ok(CronTrigger {
        expression: expression.to_owned(),
        jitter_ns,
    })
}

/// Go `Function.ScheduleTriggers` over a stored function config.
fn config_triggers(config: &Map<String, Value>) -> Vec<CronTrigger> {
    config
        .get("triggers")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_object)
        .filter(|trigger| trigger.contains_key("cron"))
        // Registration validated these; an unparseable one is never scheduled.
        .filter_map(|trigger| validate_trigger(trigger).ok())
        .collect()
}

/// Go `cron.DeterministicJitter(seed, MinCronJitter, max)`: a stable offset in
/// [1s, max) from the seed's xxhash.
fn deterministic_jitter_ns(seed: &str, max_ns: i64) -> i64 {
    const MIN: u64 = 1_000_000_000;
    let max = max_ns as u64;
    if max <= MIN {
        return MIN as i64;
    }
    (MIN + xxhash_rust::xxh64::xxh64(seed.as_bytes(), 0) % (max - MIN)) as i64
}

/// Go `manager.CronProcessJobID` hashed with `queue.HashID`: the jitter seed.
/// Go formats the tick with `time.Time.String()`; this matches it when the Go
/// process runs in UTC.
fn job_id(scheduled_ms: i64, expression: &str, function_id: &str, version: i64) -> String {
    let scheduled = DateTime::from_timestamp_millis(scheduled_ms).unwrap_or_default();
    let tick = if scheduled_ms % 1_000 == 0 {
        scheduled.format("%Y-%m-%d %H:%M:%S +0000 UTC")
    } else {
        scheduled.format("%Y-%m-%d %H:%M:%S%.3f +0000 UTC")
    };
    crate::flow::xxhash36(&format!(
        "{{{tick}}}:{{{expression}}}:{{{function_id}}}:{{{version}}}:cron:schedule"
    ))
}

/// Go `time.RFC3339` in UTC, as used for the cron event ID and data.
pub(crate) fn rfc3339(ms: i64) -> String {
    DateTime::from_timestamp_millis(ms)
        .unwrap_or_default()
        .format("%Y-%m-%dT%H:%M:%SZ")
        .to_string()
}

/// What one tick publishes: Go `handleCron`'s event and `Schedule` request.
pub(crate) struct Tick<'a> {
    pub expression: &'a str,
    pub scheduled_ms: i64,
    /// `scheduledAt` plus the user-visible jitter.
    pub fire_at_ms: i64,
}

struct Active {
    id: String,
    app_id: String,
    connect: bool,
    config: Map<String, Value>,
}

async fn active_functions(connection: &mut SqliteConnection) -> Result<Vec<Active>, sqlx::Error> {
    let rows = sqlx::query(
        "SELECT functions.id, functions.app_id, functions.config, apps.method
         FROM functions JOIN apps ON apps.id = functions.app_id
         WHERE functions.archived_at IS NULL AND apps.archived_at IS NULL",
    )
    .fetch_all(&mut *connection)
    .await?;
    let mut functions = Vec::with_capacity(rows.len());
    for row in rows {
        let config: Value = serde_json::from_str(&row.try_get::<String, _>("config")?)
            .map_err(|error| sqlx::Error::Decode(Box::new(error)))?;
        let Value::Object(config) = config else {
            continue;
        };
        functions.push(Active {
            id: row.try_get("id")?,
            app_id: row.try_get("app_id")?,
            connect: row.try_get::<String, _>("method")? == "connect",
            config,
        });
    }
    Ok(functions)
}

/// Go `CronSyncer.Sync` at registration and `InitializeCrons` / the periodic
/// health check: make `native_cron_schedules` hold exactly one row per cron
/// trigger of every active function. A missing row starts at the first tick
/// after `now_ms`; a function version change restarts from `now_ms` (Go: the
/// old version's item breaks its cycle when it fires and the new version is
/// synced); rows of archived functions or removed triggers are dropped.
pub(crate) async fn sync(
    connection: &mut SqliteConnection,
    now_ms: i64,
) -> Result<(), sqlx::Error> {
    let functions = active_functions(connection).await?;
    let mut desired = HashSet::new();
    for function in &functions {
        let version = function
            .config
            .get("fv")
            .and_then(Value::as_i64)
            .unwrap_or(0);
        for trigger in config_triggers(&function.config) {
            desired.insert((function.id.clone(), trigger.expression.clone()));
            let current: Option<i64> = sqlx::query_scalar(
                "SELECT function_version FROM native_cron_schedules
                 WHERE function_id = ? AND expression = ?",
            )
            .bind(&function.id)
            .bind(&trigger.expression)
            .fetch_optional(&mut *connection)
            .await?;
            if current == Some(version) {
                continue;
            }
            let Ok(Some(next_at)) = next(&trigger.expression, now_ms) else {
                // robfig found no tick within five years: nothing to schedule.
                sqlx::query(
                    "DELETE FROM native_cron_schedules WHERE function_id = ? AND expression = ?",
                )
                .bind(&function.id)
                .bind(&trigger.expression)
                .execute(&mut *connection)
                .await?;
                continue;
            };
            sqlx::query(
                "INSERT INTO native_cron_schedules (function_id, expression, function_version, next_at_ms)
                 VALUES (?, ?, ?, ?)
                 ON CONFLICT (function_id, expression) DO UPDATE SET
                   function_version = excluded.function_version,
                   next_at_ms = excluded.next_at_ms",
            )
            .bind(&function.id)
            .bind(&trigger.expression)
            .bind(version)
            .bind(next_at)
            .execute(&mut *connection)
            .await?;
        }
    }
    let stored = sqlx::query("SELECT function_id, expression FROM native_cron_schedules")
        .fetch_all(&mut *connection)
        .await?;
    for row in stored {
        let key = (
            row.try_get::<String, _>("function_id")?,
            row.try_get::<String, _>("expression")?,
        );
        if !desired.contains(&key) {
            sqlx::query(
                "DELETE FROM native_cron_schedules WHERE function_id = ? AND expression = ?",
            )
            .bind(&key.0)
            .bind(&key.1)
            .execute(&mut *connection)
            .await?;
        }
    }
    Ok(())
}

/// `sync` in its own transaction (the periodic health check).
pub(crate) async fn sync_all(db: &SqlitePool, now_ms: i64) -> Result<(), String> {
    let sql = |error: sqlx::Error| format!("could not sync cron schedules: {error}");
    let mut connection = db.acquire().await.map_err(sql)?;
    let mut transaction = connection
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(sql)?;
    sync(&mut transaction, now_ms).await.map_err(sql)?;
    transaction.commit().await.map_err(sql)
}

/// One pass of the scheduler: fire every tick due at `now_ms`. Returns how
/// many ticks were fired. Safe to run concurrently in several workers.
pub(crate) async fn fire_due(db: &SqlitePool, now_ms: i64) -> Result<usize, String> {
    let mut fired = 0;
    while fired < MAX_FIRES_PER_PASS {
        let due: Vec<(String, String)> = sqlx::query_as(
            "SELECT function_id, expression FROM native_cron_schedules
             WHERE next_at_ms <= ? ORDER BY next_at_ms LIMIT 64",
        )
        .bind(now_ms)
        .fetch_all(db)
        .await
        .map_err(|error| format!("could not read due cron schedules: {error}"))?;
        if due.is_empty() {
            break;
        }
        for (function_id, expression) in due {
            if fire_one(db, &function_id, &expression, now_ms).await? {
                fired += 1;
            }
        }
    }
    Ok(fired)
}

/// Go `handleCron` for one schedule row, in one transaction. Returns whether
/// a tick was fired (a lost race or a broken cycle fires nothing).
async fn fire_one(
    db: &SqlitePool,
    function_id: &str,
    expression: &str,
    now_ms: i64,
) -> Result<bool, String> {
    let sql = |error: sqlx::Error| format!("cron schedule {function_id}: {error}");
    let mut connection = db.acquire().await.map_err(sql)?;
    let mut transaction = connection
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(sql)?;
    let row: Option<(i64, i64)> = sqlx::query_as(
        "SELECT function_version, next_at_ms FROM native_cron_schedules
         WHERE function_id = ? AND expression = ?",
    )
    .bind(function_id)
    .bind(expression)
    .fetch_optional(&mut *transaction)
    .await
    .map_err(sql)?;
    // Another worker advanced or removed the row first.
    let Some((version, scheduled_ms)) = row.filter(|(_, at)| *at <= now_ms) else {
        transaction.rollback().await.map_err(sql)?;
        return Ok(false);
    };

    // Go: JIT checks that the function exists, is not archived, has not been
    // upgraded and still has this cron trigger; otherwise break the cycle.
    let function = active_functions(&mut transaction)
        .await
        .map_err(sql)?
        .into_iter()
        .find(|function| function.id == function_id);
    let live = function.as_ref().and_then(|function| {
        let current = function.config.get("fv").and_then(Value::as_i64)?;
        let trigger = config_triggers(&function.config)
            .into_iter()
            .find(|trigger| trigger.expression == expression)?;
        (current == version).then_some((function, trigger))
    });
    let Some((function, trigger)) = live else {
        sqlx::query("DELETE FROM native_cron_schedules WHERE function_id = ? AND expression = ?")
            .bind(function_id)
            .bind(expression)
            .execute(&mut *transaction)
            .await
            .map_err(sql)?;
        transaction.commit().await.map_err(sql)?;
        return Ok(false);
    };

    // Go: fireAt = scheduledAt + DeterministicJitter(jobID, 1s, jitter).
    let fire_at_ms = if trigger.jitter_ns > 0 {
        let seed = job_id(scheduled_ms, expression, function_id, version);
        scheduled_ms + deterministic_jitter_ns(&seed, trigger.jitter_ns) / 1_000_000
    } else {
        scheduled_ms
    };

    // Go ScheduleNext is computed from the tick just handled, so missed ticks
    // are caught up one after another.
    let upcoming = next(expression, scheduled_ms).ok().flatten();

    let mut fired = false;
    if function.connect {
        eprintln!(
            "inngest-service: cron {expression} of {function_id}: Connect functions are outside the M2 execution profile"
        );
    } else {
        sqlx::query("SAVEPOINT cron_fire")
            .execute(&mut *transaction)
            .await
            .map_err(sql)?;
        let schedule = intake::select_function_schedule(
            function.id.clone(),
            function.app_id.clone(),
            &function.config,
        )
        .map_err(|failed| failed.message.into_owned());
        let result = match schedule {
            Ok(schedule) => intake::schedule_cron(
                &mut transaction,
                schedule,
                &Tick {
                    expression,
                    scheduled_ms,
                    fire_at_ms,
                },
                now_ms,
            )
            .await
            .map_err(|failed| (failed.status, failed.message.into_owned())),
            Err(message) => Err((501, message)),
        };
        match result {
            Ok(()) => fired = true,
            // Outside the M2 schedule profile: skip the tick, keep the cycle.
            Err((501, message)) => {
                eprintln!("inngest-service: cron {expression} of {function_id} skipped: {message}");
                sqlx::query("ROLLBACK TO cron_fire")
                    .execute(&mut *transaction)
                    .await
                    .map_err(sql)?;
            }
            Err((_, message)) => {
                return Err(format!("cron {expression} of {function_id}: {message}"));
            }
        }
    }

    match upcoming {
        Some(next_at) => {
            sqlx::query(
                "UPDATE native_cron_schedules SET next_at_ms = ?
                 WHERE function_id = ? AND expression = ?",
            )
            .bind(next_at)
            .bind(function_id)
            .bind(expression)
            .execute(&mut *transaction)
            .await
            .map_err(sql)?;
        }
        // Go: "next schedule is zero": the cycle ends.
        None => {
            sqlx::query(
                "DELETE FROM native_cron_schedules WHERE function_id = ? AND expression = ?",
            )
            .bind(function_id)
            .bind(expression)
            .execute(&mut *transaction)
            .await
            .map_err(sql)?;
        }
    }
    transaction.commit().await.map_err(sql)?;
    Ok(fired)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ms(rfc3339: &str) -> i64 {
        DateTime::parse_from_rfc3339(rfc3339)
            .unwrap()
            .timestamp_millis()
    }

    fn next_after(expression: &str, from: &str) -> String {
        rfc3339(next(expression, ms(from)).unwrap().expect("a next tick"))
    }

    #[test]
    fn steps_and_lists_pick_the_next_tick_after_the_given_instant() {
        assert_eq!(
            next_after("TZ=UTC */15 * * * *", "2026-12-18T10:07:30Z"),
            "2026-12-18T10:15:00Z"
        );
        // Strictly after: a tick exactly at `from` is not returned.
        assert_eq!(
            next_after("TZ=UTC */15 * * * *", "2026-12-18T10:15:00Z"),
            "2026-12-18T10:30:00Z"
        );
        assert_eq!(
            next_after("TZ=UTC 0,30 9-10 * * *", "2026-12-18T10:30:00Z"),
            "2026-12-19T09:00:00Z"
        );
        // N/step means N-max/step (robfig): minutes 5, 20, 35, 50.
        assert_eq!(
            next_after("TZ=UTC 5/15 * * * *", "2026-12-18T10:36:00Z"),
            "2026-12-18T10:50:00Z"
        );
    }

    #[test]
    fn day_of_week_is_numbered_from_sunday_zero_like_robfig() {
        // 2026-12-18 is a Friday.
        assert_eq!(
            next_after("TZ=UTC 0 9 * * 1", "2026-12-18T00:00:00Z"),
            "2026-12-21T09:00:00Z"
        );
        assert_eq!(
            next_after("TZ=UTC 0 9 * * 0", "2026-12-18T00:00:00Z"),
            "2026-12-20T09:00:00Z"
        );
        assert_eq!(
            next_after("TZ=UTC 0 9 * * 6", "2026-12-18T00:00:00Z"),
            "2026-12-19T09:00:00Z"
        );
        assert_eq!(
            next_after("TZ=UTC 0 9 * * MON-WED", "2026-12-18T00:00:00Z"),
            "2026-12-21T09:00:00Z"
        );
        assert_eq!(
            next_after("TZ=UTC 0 9 1 jan *", "2026-12-18T00:00:00Z"),
            "2027-01-01T09:00:00Z"
        );
        // robfig's day of week stops at 6.
        assert!(parse("* * * * 7").is_err());
    }

    #[test]
    fn restricted_day_of_month_and_day_of_week_are_ored() {
        // Friday the 18th is both; from the 14th the 18th (Friday) comes first.
        assert_eq!(
            next_after("TZ=UTC 0 0 20 * 5", "2026-12-14T00:00:00Z"),
            "2026-12-18T00:00:00Z"
        );
        // From the 19th the 20th (day of month) comes before next Friday.
        assert_eq!(
            next_after("TZ=UTC 0 0 20 * 5", "2026-12-19T00:00:00Z"),
            "2026-12-20T00:00:00Z"
        );
        // A `*` day field makes it an AND: Mondays that are the 21st.
        assert_eq!(
            next_after("TZ=UTC 0 0 21 * *", "2026-12-19T00:00:00Z"),
            "2026-12-21T00:00:00Z"
        );
    }

    #[test]
    fn time_zone_prefix_moves_the_tick() {
        // 09:00 in New York is 14:00 UTC in December.
        assert_eq!(
            next_after("TZ=America/New_York 0 9 * * *", "2026-12-18T12:00:00Z"),
            "2026-12-18T14:00:00Z"
        );
        assert_eq!(
            next_after("CRON_TZ=Asia/Kolkata 30 9 * * *", "2026-12-18T12:00:00Z"),
            "2026-12-19T04:00:00Z"
        );
        // Summer time: 09:00 in New York is 13:00 UTC in July.
        assert_eq!(
            next_after("TZ=America/New_York 0 9 * * *", "2026-07-01T00:00:00Z"),
            "2026-07-01T13:00:00Z"
        );
    }

    #[test]
    fn an_impossible_date_has_no_tick_within_five_years() {
        assert_eq!(
            next("TZ=UTC 0 0 31 2 *", ms("2026-12-18T00:00:00Z")),
            Ok(None)
        );
    }

    #[test]
    fn rejects_what_the_go_validator_rejects() {
        for bad in [
            "",
            "* * * *",
            "* * * * * *",
            "60 * * * *",
            "* 24 * * *",
            "* * 0 * *",
            "* * * 13 *",
            "5-1 * * * *",
            "*/0 * * * *",
            "a * * * *",
            "-1 * * * *",
            "1-2-3 * * * *",
            "1/2/3 * * * *",
            "@hourly",
            "@every 1h",
            "TZ=Nowhere/Land * * * * *",
            "TZ=UTC",
        ] {
            assert!(parse(bad).is_err(), "{bad:?} must be rejected");
        }
        for good in [
            "* * * * *",
            "0 0 1 1 *",
            "?/5 * * * ?",
            "TZ= * * * * *",
            "CRON_TZ=Local * * * * *",
        ] {
            assert!(parse(good).is_ok(), "{good:?} must be accepted");
        }
    }

    #[test]
    fn trigger_validation_follows_go() {
        let check = |value: Value| validate_trigger(value.as_object().unwrap());
        assert_eq!(
            check(serde_json::json!({"cron": "* * * * *", "jitter": "30s"})),
            Ok(CronTrigger {
                expression: "* * * * *".into(),
                jitter_ns: 30_000_000_000
            })
        );
        assert!(check(serde_json::json!({"cron": "* * * * *", "jitter": "500ms"})).is_err());
        assert!(check(serde_json::json!({"cron": "* * * * *", "jitter": "6m"})).is_err());
        assert!(check(serde_json::json!({"cron": "* * * * *", "jitter": "x"})).is_err());
        assert!(check(serde_json::json!({"cron": "* * * * *", "other": 1})).is_err());
        assert!(check(serde_json::json!({"cron": "x".repeat(256)})).is_err());
        assert!(check(serde_json::json!({"cron": "bad"})).is_err());
    }

    #[test]
    fn jitter_is_stable_for_a_seed_and_within_range() {
        let first = deterministic_jitter_ns("seed", 60_000_000_000);
        assert_eq!(first, deterministic_jitter_ns("seed", 60_000_000_000));
        assert!((1_000_000_000..60_000_000_000).contains(&first));
        assert_eq!(
            deterministic_jitter_ns("seed", 1_000_000_000),
            1_000_000_000
        );
    }

    use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};

    const FUNCTION: &str = "6f1d2a8e-2c3b-5a4d-9e7f-0a1b2c3d4e5f";
    const NOW: &str = "2026-12-18T10:00:30Z";

    async fn pool(dir: &tempfile::TempDir) -> SqlitePool {
        let pool = SqlitePoolOptions::new()
            .max_connections(4)
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(dir.path().join("cron.sqlite"))
                    .create_if_missing(true)
                    .busy_timeout(std::time::Duration::from_secs(5)),
            )
            .await
            .unwrap();
        crate::migrations::migrate(&pool).await.unwrap();
        pool
    }

    /// An app and one function with the given triggers, as registration stores them.
    async fn register(pool: &SqlitePool, version: i64, triggers: Value) {
        sqlx::query(
            "INSERT OR IGNORE INTO apps (id, name, sdk_language, sdk_version, framework, metadata, status, checksum, url, method)
             VALUES ('1b2c3d4e-5f60-5a7b-8c9d-0e1f2a3b4c5d', 'app', 'js', 'v3', '', '{}', '', 'x', 'http://127.0.0.1:1/api/inngest', 'serve')",
        )
        .execute(pool)
        .await
        .unwrap();
        let config = serde_json::json!({
            "id": FUNCTION, "fv": version, "name": "Cron fn", "slug": "cron-fn",
            "triggers": triggers,
            "steps": [{"id": "step", "name": "step", "uri": "http://127.0.0.1:1/api/inngest?fnId=cron-fn"}],
        });
        sqlx::query(
            "INSERT INTO functions (id, app_id, name, slug, config, archived_at)
             VALUES (?, '1b2c3d4e-5f60-5a7b-8c9d-0e1f2a3b4c5d', 'Cron fn', 'cron-fn', ?, NULL)
             ON CONFLICT(id) DO UPDATE SET config = excluded.config, archived_at = NULL",
        )
        .bind(FUNCTION)
        .bind(config.to_string())
        .execute(pool)
        .await
        .unwrap();
    }

    async fn cursor(pool: &SqlitePool) -> Vec<(String, i64, i64)> {
        sqlx::query_as(
            "SELECT expression, function_version, next_at_ms FROM native_cron_schedules ORDER BY expression",
        )
        .fetch_all(pool)
        .await
        .unwrap()
    }

    async fn counts(pool: &SqlitePool) -> (i64, i64, i64) {
        sqlx::query_as(
            "SELECT (SELECT COUNT(*) FROM events WHERE event_name = 'inngest/scheduled.timer'),
                    (SELECT COUNT(*) FROM function_runs), (SELECT COUNT(*) FROM native_outbox)",
        )
        .fetch_one(pool)
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn sync_starts_each_trigger_at_its_first_tick_and_follows_function_changes() {
        let dir = tempfile::tempdir().unwrap();
        let pool = pool(&dir).await;
        register(
            &pool,
            1,
            serde_json::json!([{"cron": "TZ=UTC * * * * *"}, {"event": "a/b"}, {"cron": "TZ=UTC 0 * * * *"}]),
        )
        .await;
        sync_all(&pool, ms(NOW)).await.unwrap();
        assert_eq!(
            cursor(&pool).await,
            vec![
                ("TZ=UTC * * * * *".to_owned(), 1, ms("2026-12-18T10:01:00Z")),
                ("TZ=UTC 0 * * * *".to_owned(), 1, ms("2026-12-18T11:00:00Z")),
            ]
        );

        // A new function version restarts from now; a removed trigger is dropped.
        register(&pool, 2, serde_json::json!([{"cron": "TZ=UTC * * * * *"}])).await;
        sync_all(&pool, ms("2026-12-18T10:05:10Z")).await.unwrap();
        assert_eq!(
            cursor(&pool).await,
            vec![("TZ=UTC * * * * *".to_owned(), 2, ms("2026-12-18T10:06:00Z"))]
        );

        // An archived function loses its schedule.
        sqlx::query("UPDATE functions SET archived_at = CURRENT_TIMESTAMP")
            .execute(&pool)
            .await
            .unwrap();
        sync_all(&pool, ms(NOW)).await.unwrap();
        assert!(cursor(&pool).await.is_empty());
    }

    #[tokio::test]
    async fn a_due_tick_publishes_the_timer_event_once_and_schedules_the_next() {
        let dir = tempfile::tempdir().unwrap();
        let pool = pool(&dir).await;
        register(&pool, 1, serde_json::json!([{"cron": "TZ=UTC * * * * *"}])).await;
        sync_all(&pool, ms(NOW)).await.unwrap();

        // The clock is controlled by the caller: before the tick nothing fires.
        assert_eq!(
            fire_due(&pool, ms("2026-12-18T10:00:59Z")).await.unwrap(),
            0
        );
        assert_eq!(counts(&pool).await, (0, 0, 0));

        // 10:01:00 fires once, however many workers or passes see it.
        let now = ms("2026-12-18T10:01:00Z") + 120;
        let passes = futures_util_join(&pool, now).await;
        assert_eq!(passes.iter().sum::<usize>(), 1, "{passes:?}");
        assert_eq!(counts(&pool).await, (1, 1, 1));
        assert_eq!(cursor(&pool).await[0].2, ms("2026-12-18T10:02:00Z"));

        // The direct service uses the same schedule owner claim for timer
        // admissions. It promotes this untouched legacy-default outbox row
        // before any native run-state or queue write.
        let direct_claim = crate::schedule_store::claim_next_direct(&pool, now)
            .await
            .unwrap()
            .unwrap();
        let direct_source = native_step_state::schedule::ScheduleSource::from_bytes(
            direct_claim.source_payload.as_bytes(),
        )
        .unwrap();
        assert_eq!(direct_source.event().unwrap().name, EVENT_NAME);
        let direct_owner: String =
            sqlx::query_scalar("SELECT owner FROM native_run_owners WHERE outbox_id = ?")
                .bind(direct_claim.id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(direct_owner, "direct");

        let (id, data, ts, cron): (String, String, String, Option<String>) = sqlx::query_as(
            "SELECT e.event_id, e.event_data, e.event_ts, r.cron
             FROM events e JOIN function_runs r ON r.event_id = e.internal_id",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(id, "2026-12-18T10:01:00Z");
        assert_eq!(
            serde_json::from_str::<Value>(&data).unwrap(),
            serde_json::json!({
                "cron": "TZ=UTC * * * * *",
                "scheduledAt": "2026-12-18T10:01:00Z",
                "fireAt": "2026-12-18T10:01:00Z",
            })
        );
        assert_eq!(ts, "2026-12-18 10:01:00.000");
        assert_eq!(cron.as_deref(), Some("TZ=UTC * * * * *"));

        // A restart (new pass, same state) does not fire the tick again, and
        // the next minute fires exactly one more.
        assert_eq!(fire_due(&pool, now).await.unwrap(), 0);
        assert_eq!(
            fire_due(&pool, ms("2026-12-18T10:02:01Z")).await.unwrap(),
            1
        );
        assert_eq!(counts(&pool).await, (2, 2, 2));
    }

    /// Go publishes the timer event, so a wildcard trigger on it runs as well;
    /// the cron function itself runs once.
    #[tokio::test]
    async fn the_timer_event_starts_the_functions_whose_triggers_match_it() {
        let dir = tempfile::tempdir().unwrap();
        let pool = pool(&dir).await;
        register(
            &pool,
            1,
            serde_json::json!([{"cron": "TZ=UTC * * * * *"}, {"event": "inngest/*"}]),
        )
        .await;
        sqlx::query(
            "INSERT INTO functions (id, app_id, name, slug, config)
             SELECT '22222222-2222-4222-a222-222222222222', app_id, 'Listener', 'listener',
                    json_set(config, '$.slug', 'listener', '$.name', 'Listener',
                             '$.triggers', json('[{\"event\":\"inngest/*\"}]'))
             FROM functions",
        )
        .execute(&pool)
        .await
        .unwrap();
        sync_all(&pool, ms(NOW)).await.unwrap();
        assert_eq!(
            fire_due(&pool, ms("2026-12-18T10:01:00Z") + 1)
                .await
                .unwrap(),
            1
        );
        assert_eq!(counts(&pool).await, (1, 2, 2));
    }

    #[tokio::test]
    async fn a_long_outage_catches_up_one_tick_at_a_time_in_order() {
        let dir = tempfile::tempdir().unwrap();
        let pool = pool(&dir).await;
        register(
            &pool,
            1,
            serde_json::json!([{"cron": "TZ=UTC */10 * * * *"}]),
        )
        .await;
        sync_all(&pool, ms(NOW)).await.unwrap();
        // 10:10, 10:20, 10:30, 10:40 are all due when the service comes back.
        assert_eq!(
            fire_due(&pool, ms("2026-12-18T10:40:05Z")).await.unwrap(),
            4
        );
        let ids: Vec<String> =
            sqlx::query_scalar("SELECT event_id FROM events ORDER BY internal_id")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(ids.len(), 4);
        let mut sorted = ids.clone();
        sorted.sort();
        assert_eq!(
            sorted,
            ["10:10", "10:20", "10:30", "10:40"].map(|time| format!("2026-12-18T{time}:00Z"))
        );
        assert_eq!(cursor(&pool).await[0].2, ms("2026-12-18T10:50:00Z"));
    }

    #[tokio::test]
    async fn jitter_delays_the_event_and_the_run_but_not_the_cycle() {
        let dir = tempfile::tempdir().unwrap();
        let pool = pool(&dir).await;
        register(
            &pool,
            1,
            serde_json::json!([{"cron": "TZ=UTC * * * * *", "jitter": "20s"}]),
        )
        .await;
        sync_all(&pool, ms(NOW)).await.unwrap();
        fire_due(&pool, ms("2026-12-18T10:01:00Z")).await.unwrap();
        let data: String = sqlx::query_scalar("SELECT event_data FROM events")
            .fetch_one(&pool)
            .await
            .unwrap();
        let data: Value = serde_json::from_str(&data).unwrap();
        assert_eq!(data["scheduledAt"], "2026-12-18T10:01:00Z");
        let fire_at = ms(data["fireAt"].as_str().unwrap());
        let delay = fire_at - ms("2026-12-18T10:01:00Z");
        assert!((1_000..20_000).contains(&delay), "{data}");
        // The run is queued for fireAt.
        let source: String = sqlx::query_scalar("SELECT payload FROM native_outbox")
            .fetch_one(&pool)
            .await
            .unwrap();
        let source: Value = serde_json::from_str(&source).unwrap();
        // The event's fireAt text has second precision; its timestamp and the
        // run's start keep the millisecond.
        let exact = source["event"]["ts"].as_i64().unwrap();
        assert_eq!(exact / 1_000, fire_at / 1_000);
        assert_eq!(source["scheduled_at_ms"], exact);
        assert_eq!(cursor(&pool).await[0].2, ms("2026-12-18T10:02:00Z"));
    }

    #[tokio::test]
    async fn the_cycle_breaks_when_the_function_or_trigger_goes_away() {
        let dir = tempfile::tempdir().unwrap();
        let pool = pool(&dir).await;
        register(&pool, 1, serde_json::json!([{"cron": "TZ=UTC * * * * *"}])).await;
        sync_all(&pool, ms(NOW)).await.unwrap();
        // The function is upgraded without a sync: the old version's tick breaks.
        register(&pool, 2, serde_json::json!([{"cron": "TZ=UTC * * * * *"}])).await;
        assert_eq!(
            fire_due(&pool, ms("2026-12-18T10:01:00Z")).await.unwrap(),
            0
        );
        assert!(cursor(&pool).await.is_empty());
        assert_eq!(counts(&pool).await, (0, 0, 0));
        // The health check re-syncs it.
        sync_all(&pool, ms("2026-12-18T10:01:30Z")).await.unwrap();
        assert_eq!(cursor(&pool).await[0].2, ms("2026-12-18T10:02:00Z"));
    }

    /// Several workers firing the same due tick concurrently.
    async fn futures_util_join(pool: &SqlitePool, now: i64) -> Vec<usize> {
        let tasks: Vec<_> = (0..4)
            .map(|_| {
                let pool = pool.clone();
                tokio::spawn(async move { fire_due(&pool, now).await.unwrap() })
            })
            .collect();
        let mut fired = Vec::new();
        for task in tasks {
            fired.push(task.await.unwrap());
        }
        fired
    }
}
