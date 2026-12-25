//! Function debounce. Go: `inngest.Debounce` (`key`, `period`, `timeout`),
//! `pkg/execution/debounce` (`Debounce`, `newDebounce`, `updateDebounce`,
//! `debounceKey`), the Lua scripts `newDebounce.lua` / `updateDebounce.lua`,
//! the KindDebounce queue item and `executor.handleDebounce`, which schedules
//! the run.
//!
//! An event for a debounced function starts no run. It creates a debounce for
//! its key (the function ID, or the evaluated `key`), or, while the key's
//! pointer is live, replaces the debounced event and pushes the end of the
//! period out again (but never past the debounce's `timeout`, counted from its
//! first event). The function runs once, with the last event, `period + 50ms +
//! 1s` after the last event; that is when Go's timeout job is due (the second
//! keeps the job from racing the pointer's expiry).
use crate::expression::{Expression, validate};
use serde_json::{Map, Value, json};
use sqlx::{Connection, Row, SqliteConnection, SqlitePool};

/// Go `consts.MinDebouncePeriod` / `MaxDebouncePeriod`.
const MIN_PERIOD_NS: i128 = 1_000_000_000;
const MAX_PERIOD_NS: i128 = 7 * 24 * 60 * 60 * 1_000_000_000;
/// Go debounce.go `buffer` plus the extra second of `newDebounce`.
const JOB_DELAY_MS: i64 = 50 + 1_000;
/// Rows fired per pass.
const MAX_FIRES_PER_PASS: usize = 64;

/// Registration: Go `inngest.Debounce` and `Function.Validate`: `period` is a
/// duration between 1s and 7d, `key` an optional expression (an empty one is
/// none) and `timeout` an optional duration (Go never validates it: one that
/// does not parse is no timeout). Returns the canonical `{key?, period,
/// timeout?}`.
pub(crate) fn parse(value: Option<&Value>) -> Result<Option<Value>, Vec<&'static str>> {
    let fields = match value {
        None | Some(Value::Null) => return Ok(None),
        Some(Value::Object(fields)) => fields,
        Some(_) => return Err(vec!["debounce must be an object"]),
    };
    // Go reports every failing check.
    let mut errors = Vec::new();
    let mut canonical = Map::new();
    match fields.get("key") {
        None | Some(Value::Null) => {}
        Some(Value::String(key)) if key.is_empty() => {}
        Some(Value::String(key)) => {
            if validate(key, None).is_err() {
                errors.push("Debounce expression is invalid");
            }
            canonical.insert("key".to_owned(), json!(key));
        }
        Some(_) => errors.push("debounce key must be a string"),
    }
    let period = match fields.get("period") {
        None | Some(Value::Null) => "",
        Some(Value::String(period)) => period,
        Some(_) => {
            errors.push("debounce period must be a string");
            ""
        }
    };
    let parsed = sdk_transport::sleep::parse_duration_ns(period);
    if parsed.is_none() {
        errors.push("The debounce period is invalid");
    }
    // Go compares a period it could not parse (zero) with the bounds too.
    let nanoseconds = parsed.unwrap_or(0);
    if nanoseconds < MIN_PERIOD_NS {
        errors.push("The debounce period is less than the min of: 1s");
    }
    if nanoseconds > MAX_PERIOD_NS {
        errors.push("The debounce period is greater than the max of: 168h0m0s");
    }
    canonical.insert("period".to_owned(), json!(period));
    match fields.get("timeout") {
        None | Some(Value::Null) => {}
        Some(Value::String(timeout)) => {
            canonical.insert("timeout".to_owned(), json!(timeout));
        }
        Some(_) => errors.push("debounce timeout must be a string"),
    }
    if errors.is_empty() {
        Ok(Some(Value::Object(canonical)))
    } else {
        Err(errors)
    }
}

/// A registered function's debounce.
#[derive(Clone)]
pub(crate) struct Debounce {
    key: Option<Expression>,
    period_ms: i64,
    timeout_ms: Option<i64>,
}

impl Debounce {
    pub(crate) fn from_config(value: &Value) -> Option<Self> {
        let milliseconds = |text: &str| {
            sdk_transport::sleep::parse_duration_ns(text)
                .map(|ns| i64::try_from(ns / 1_000_000).unwrap_or(i64::MAX))
        };
        Some(Self {
            key: match value.get("key").and_then(Value::as_str) {
                None => None,
                Some(key) => Some(Expression::parse(key).ok()?),
            },
            period_ms: milliseconds(value.get("period")?.as_str()?)?,
            // Go `TimeoutDuration`: an unparseable timeout is none.
            timeout_ms: value
                .get("timeout")
                .and_then(Value::as_str)
                .and_then(milliseconds),
        })
    }

    /// Go `debouncer.debounceKey`: the function ID, or the key expression's
    /// value as text; an expression that cannot be evaluated is `<invalid>`.
    fn key(&self, function_id: &str, event: &Value) -> String {
        let Some(expression) = &self.key else {
            return function_id.to_owned();
        };
        match expression.value(event) {
            Ok(value) => crate::expression::display_value(&value),
            Err(_) => "<invalid>".to_owned(),
        }
    }
}

/// Go `Debounce` / `newDebounce` / `updateDebounce` for one event of
/// `function_id`, in the caller's transaction. `internal_id` is the event's
/// internal ID and `event` its `Event.Map()`.
pub(crate) async fn debounce(
    connection: &mut SqliteConnection,
    function_id: &str,
    debounce: &Debounce,
    event: &Value,
    internal_id: &[u8; 16],
    now_ms: i64,
) -> Result<(), sqlx::Error> {
    let key = debounce.key(function_id, event);
    let event_ts = event.get("ts").and_then(Value::as_i64).unwrap_or(0);
    let pointer: Option<String> = sqlx::query_scalar(
        "SELECT debounce_id FROM native_debounce_pointers
         WHERE function_id = ? AND debounce_key = ? AND expires_at_ms > ?",
    )
    .bind(function_id)
    .bind(&key)
    .bind(now_ms)
    .fetch_optional(&mut *connection)
    .await?;
    let existing = match pointer {
        Some(id) => sqlx::query(
            "SELECT event_ts, timeout_at_ms FROM native_debounces WHERE debounce_id = ?",
        )
        .bind(&id)
        .fetch_optional(&mut *connection)
        .await?
        .map(|row| {
            (
                id,
                row.get::<i64, _>("event_ts"),
                row.get::<Option<i64>, _>("timeout_at_ms"),
            )
        }),
        None => None,
    };
    let mut ttl_ms = debounce.period_ms;
    let Some((debounce_id, stored_ts, timeout_at)) = existing else {
        // Go newDebounce: the debounce's lifetime starts with its first event.
        let timeout_at = debounce
            .timeout_ms
            .map(|timeout| now_ms.saturating_add(timeout));
        if let Some(timeout_at) = timeout_at {
            let until_timeout = timeout_at - now_ms;
            if ttl_ms > until_timeout {
                // Rounded to the nearest second, as Go.
                ttl_ms = (until_timeout + 500).div_euclid(1_000) * 1_000;
            }
            if ttl_ms <= 0 {
                ttl_ms = 1_000;
            }
        }
        let debounce_id = new_id(now_ms, internal_id);
        sqlx::query(
            "INSERT INTO native_debounces
             (debounce_id, function_id, event_internal_id, event, event_ts, timeout_at_ms, fire_at_ms)
             VALUES (?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&debounce_id)
        .bind(function_id)
        .bind(internal_id.as_slice())
        .bind(event.to_string())
        .bind(event_ts)
        .bind(timeout_at)
        .bind(now_ms + ttl_ms + JOB_DELAY_MS)
        .execute(&mut *connection)
        .await?;
        set_pointer(connection, function_id, &key, &debounce_id, now_ms + ttl_ms).await?;
        return Ok(());
    };
    // Go updateDebounce.lua: an event older than the debounced one has no effect.
    if stored_ts > event_ts {
        return Ok(());
    }
    if let Some(timeout_at) = timeout_at
        && now_ms + ttl_ms > timeout_at
    {
        // The debounce never outlives its timeout: whole seconds, at least one.
        ttl_ms = ((timeout_at - now_ms) / 1_000 * 1_000).max(1_000);
    }
    sqlx::query(
        "UPDATE native_debounces
         SET event_internal_id = ?, event = ?, event_ts = ?, fire_at_ms = ?
         WHERE debounce_id = ?",
    )
    .bind(internal_id.as_slice())
    .bind(event.to_string())
    .bind(event_ts)
    .bind(now_ms + ttl_ms + JOB_DELAY_MS)
    .bind(&debounce_id)
    .execute(&mut *connection)
    .await?;
    set_pointer(connection, function_id, &key, &debounce_id, now_ms + ttl_ms).await
}

async fn set_pointer(
    connection: &mut SqliteConnection,
    function_id: &str,
    key: &str,
    debounce_id: &str,
    expires_at_ms: i64,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO native_debounce_pointers (function_id, debounce_key, debounce_id, expires_at_ms)
         VALUES (?, ?, ?, ?)
         ON CONFLICT(function_id, debounce_key) DO UPDATE SET
           debounce_id = excluded.debounce_id, expires_at_ms = excluded.expires_at_ms",
    )
    .bind(function_id)
    .bind(key)
    .bind(debounce_id)
    .bind(expires_at_ms)
    .execute(connection)
    .await?;
    Ok(())
}

/// A debounce ID: its creation time and the first event's internal ID, which
/// is unique (Go uses a ULID).
fn new_id(now_ms: i64, internal_id: &[u8; 16]) -> String {
    let event: String = internal_id
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("{now_ms:013}-{event}")
}

/// Go the KindDebounce queue items: runs the function of every debounce whose
/// timeout job is due at `now_ms`. Returns how many ran.
pub(crate) async fn fire_due(db: &SqlitePool, now_ms: i64) -> Result<usize, String> {
    let due: Vec<String> = sqlx::query_scalar(
        "SELECT debounce_id FROM native_debounces WHERE fire_at_ms <= ?
         ORDER BY fire_at_ms LIMIT ?",
    )
    .bind(now_ms)
    .bind(MAX_FIRES_PER_PASS as i64)
    .fetch_all(db)
    .await
    .map_err(|error| format!("could not read due debounces: {error}"))?;
    let mut fired = 0;
    for debounce_id in due {
        if fire_one(db, &debounce_id, now_ms).await? {
            fired += 1;
        }
    }
    Ok(fired)
}

/// Go `handleDebounce` for one debounce, in one transaction: the debounce is
/// consumed and the function scheduled with its last event, bypassing the
/// debounce and the rate limit (`PreventDebounce`, `PreventRateLimit`).
async fn fire_one(db: &SqlitePool, debounce_id: &str, now_ms: i64) -> Result<bool, String> {
    let sql = |error: sqlx::Error| format!("debounce {debounce_id}: {error}");
    let mut connection = db.acquire().await.map_err(sql)?;
    let mut transaction = connection
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(sql)?;
    let row = sqlx::query(
        "SELECT function_id, event_internal_id, event FROM native_debounces
         WHERE debounce_id = ? AND fire_at_ms <= ?",
    )
    .bind(debounce_id)
    .bind(now_ms)
    .fetch_optional(&mut *transaction)
    .await
    .map_err(sql)?;
    // Another worker fired it first, or an event pushed it out.
    let Some(row) = row else {
        transaction.rollback().await.map_err(sql)?;
        return Ok(false);
    };
    let function_id: String = row.get("function_id");
    let internal_id: Vec<u8> = row.get("event_internal_id");
    let event: String = row.get("event");
    sqlx::query("DELETE FROM native_debounces WHERE debounce_id = ?")
        .bind(debounce_id)
        .execute(&mut *transaction)
        .await
        .map_err(sql)?;
    // Go StartExecution: the pointer no longer names the debounce that ran.
    sqlx::query("DELETE FROM native_debounce_pointers WHERE debounce_id = ?")
        .bind(debounce_id)
        .execute(&mut *transaction)
        .await
        .map_err(sql)?;

    // Go handleDebounce looks the function up as it is now; a function that is
    // gone or archived has nothing to run.
    let function = sqlx::query(
        "SELECT functions.app_id, functions.config, apps.method
         FROM functions JOIN apps ON apps.id = functions.app_id
         WHERE functions.id = ? AND functions.archived_at IS NULL AND apps.archived_at IS NULL",
    )
    .bind(&function_id)
    .fetch_optional(&mut *transaction)
    .await
    .map_err(sql)?;
    let mut fired = false;
    if let Some(function) = function {
        let config: Value = serde_json::from_str(&function.get::<String, _>("config"))
            .map_err(|error| format!("debounce {debounce_id}: function config: {error}"))?;
        let event: Value = serde_json::from_str(&event)
            .map_err(|error| format!("debounce {debounce_id}: event: {error}"))?;
        let internal_id: [u8; 16] = internal_id
            .try_into()
            .map_err(|_| format!("debounce {debounce_id}: invalid event ID"))?;
        if function.get::<String, _>("method") == "connect" {
            eprintln!(
                "inngest-service: debounce {debounce_id}: Connect functions are outside the M2 execution profile"
            );
        } else if let Some(config) = config.as_object() {
            sqlx::query("SAVEPOINT debounce_fire")
                .execute(&mut *transaction)
                .await
                .map_err(sql)?;
            let result = match crate::intake::select_function_schedule(
                function_id.clone(),
                function.get::<String, _>("app_id"),
                config,
            ) {
                Ok(schedule) => {
                    crate::intake::schedule_debounced(
                        &mut transaction,
                        schedule,
                        &internal_id,
                        &event,
                        now_ms,
                    )
                    .await
                }
                Err(failed) => Err(failed),
            };
            match result {
                Ok(()) => fired = true,
                // Outside the M2 schedule profile: nothing to run.
                Err(failed) if failed.status == 501 => {
                    eprintln!(
                        "inngest-service: debounce {debounce_id} of {function_id} skipped: {}",
                        failed.message
                    );
                    sqlx::query("ROLLBACK TO debounce_fire")
                        .execute(&mut *transaction)
                        .await
                        .map_err(sql)?;
                }
                Err(failed) => {
                    return Err(format!(
                        "debounce {debounce_id} of {function_id}: {}",
                        failed.message
                    ));
                }
            }
        }
    }
    transaction.commit().await.map_err(sql)?;
    Ok(fired)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::sqlite::SqlitePoolOptions;

    #[test]
    fn registration_follows_go_function_validate() {
        assert_eq!(parse(None), Ok(None));
        assert_eq!(
            parse(Some(
                &json!({"key": "event.data.user", "period": "5s", "timeout": "1m"})
            )),
            Ok(Some(
                json!({"key": "event.data.user", "period": "5s", "timeout": "1m"})
            ))
        );
        // An empty key is none.
        assert_eq!(
            parse(Some(&json!({"key": "", "period": "1s"}))),
            Ok(Some(json!({"period": "1s"})))
        );
        let rejected = |value: Value| parse(Some(&value)).unwrap_err();
        // The period must parse and lie within 1s..=7d.
        rejected(json!({}));
        rejected(json!({"period": ""}));
        rejected(json!({"period": "soon"}));
        rejected(json!({"period": "999ms"}));
        rejected(json!({"period": "8d"}));
        rejected(json!({"period": 5}));
        rejected(json!({"period": "5s", "key": "event.data."}));
        rejected(json!({"period": "5s", "key": 1}));
        rejected(json!({"period": "5s", "timeout": 1}));
        rejected(json!("5s"));
        assert!(parse(Some(&json!({"period": "168h"}))).is_ok());
        assert!(parse(Some(&json!({"period": "1w"}))).is_ok());
        // Go never validates the timeout: one that does not parse is none.
        let config = parse(Some(&json!({"period": "5s", "timeout": "x"})))
            .unwrap()
            .unwrap();
        assert_eq!(Debounce::from_config(&config).unwrap().timeout_ms, None);
    }

    #[test]
    fn key_is_the_function_or_the_evaluated_expression() {
        let event = json!({"data": {"user": "u1", "n": 7}});
        let plain = Debounce::from_config(&json!({"period": "5s"})).unwrap();
        assert_eq!(plain.key("fn-1", &event), "fn-1");
        let keyed =
            Debounce::from_config(&json!({"period": "5s", "key": "event.data.user"})).unwrap();
        assert_eq!(keyed.key("fn-1", &event), "u1");
        let number =
            Debounce::from_config(&json!({"period": "5s", "key": "event.data.n"})).unwrap();
        assert_eq!(number.key("fn-1", &event), "7");
        // Go: a missing attribute evaluates to false, only an error is invalid.
        let absent =
            Debounce::from_config(&json!({"period": "5s", "key": "event.data.nope"})).unwrap();
        assert_eq!(absent.key("fn-1", &event), "false");
        let broken =
            Debounce::from_config(&json!({"period": "5s", "key": "int(event.data.user)"})).unwrap();
        assert_eq!(broken.key("fn-1", &event), "<invalid>");
    }

    async fn pool() -> SqlitePool {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::raw_sql(sqlx::AssertSqlSafe(include_str!(
            "../native_migrations/000015_debounces.sql"
        )))
        .execute(&pool)
        .await
        .unwrap();
        pool
    }

    fn event(ts: i64, n: i64) -> Value {
        json!({"name": "a/b", "data": {"n": n}, "user": {}, "id": format!("e{n}"), "ts": ts})
    }

    async fn send(
        pool: &SqlitePool,
        config: &Debounce,
        now: i64,
        ts: i64,
        n: i64,
    ) -> Result<(), sqlx::Error> {
        let mut connection = pool.acquire().await?;
        debounce(
            &mut connection,
            "fn",
            config,
            &event(ts, n),
            &[n as u8; 16],
            now,
        )
        .await
    }

    /// (debounced event n, fire_at_ms) of every pending debounce.
    async fn pending(pool: &SqlitePool) -> Vec<(i64, i64)> {
        let rows: Vec<(String, i64)> =
            sqlx::query_as("SELECT event, fire_at_ms FROM native_debounces ORDER BY fire_at_ms")
                .fetch_all(pool)
                .await
                .unwrap();
        rows.into_iter()
            .map(|(event, fire)| {
                let event: Value = serde_json::from_str(&event).unwrap();
                (event["data"]["n"].as_i64().unwrap(), fire)
            })
            .collect()
    }

    #[tokio::test]
    async fn each_event_replaces_the_debounced_one_and_pushes_the_job_out() {
        let pool = pool().await;
        let config = Debounce::from_config(&json!({"period": "10s"})).unwrap();
        send(&pool, &config, 100_000, 100_000, 1).await.unwrap();
        // Go: the job is due period + 50ms + 1s after the event.
        assert_eq!(pending(&pool).await, vec![(1, 111_050)]);
        send(&pool, &config, 104_000, 104_000, 2).await.unwrap();
        send(&pool, &config, 108_000, 108_000, 3).await.unwrap();
        assert_eq!(pending(&pool).await, vec![(3, 119_050)]);
    }

    #[tokio::test]
    async fn an_older_event_does_not_replace_the_debounced_one() {
        let pool = pool().await;
        let config = Debounce::from_config(&json!({"period": "10s"})).unwrap();
        send(&pool, &config, 100_000, 100_000, 1).await.unwrap();
        // Out of order (Go: its `ts` is before the stored event's): no effect.
        send(&pool, &config, 101_000, 99_000, 2).await.unwrap();
        assert_eq!(pending(&pool).await, vec![(1, 111_050)]);
    }

    #[tokio::test]
    async fn the_timeout_caps_how_long_events_can_extend_the_debounce() {
        let pool = pool().await;
        let config = Debounce::from_config(&json!({"period": "10s", "timeout": "15s"})).unwrap();
        send(&pool, &config, 100_000, 100_000, 1).await.unwrap();
        assert_eq!(pending(&pool).await, vec![(1, 111_050)]);
        // 108s + 10s would pass the 115s timeout: the period is cut to 7s.
        send(&pool, &config, 108_000, 108_000, 2).await.unwrap();
        assert_eq!(pending(&pool).await, vec![(2, 116_050)]);
        // Just before the timeout the period is at least a second.
        send(&pool, &config, 114_500, 114_500, 3).await.unwrap();
        assert_eq!(pending(&pool).await, vec![(3, 116_550)]);
        // A timeout shorter than the period shortens a new debounce's period.
        let short = Debounce::from_config(&json!({"period": "10s", "timeout": "3s"})).unwrap();
        let mut connection = pool.acquire().await.unwrap();
        debounce(
            &mut connection,
            "other",
            &short,
            &event(1, 4),
            &[4; 16],
            200_000,
        )
        .await
        .unwrap();
        drop(connection);
        assert_eq!(pending(&pool).await.last(), Some(&(4, 204_050)));
    }

    #[tokio::test]
    async fn keys_debounce_independently_and_an_expired_pointer_starts_another() {
        let pool = pool().await;
        let config =
            Debounce::from_config(&json!({"period": "10s", "key": "event.data.n"})).unwrap();
        send(&pool, &config, 100_000, 100_000, 1).await.unwrap();
        send(&pool, &config, 100_100, 100_100, 2).await.unwrap();
        assert_eq!(pending(&pool).await.len(), 2);
        // Go: the pointer expires after the period but the job runs 1.05s
        // later; an event in between starts a second debounce for the key.
        let plain = Debounce::from_config(&json!({"period": "10s"})).unwrap();
        let mut connection = pool.acquire().await.unwrap();
        for (now, n) in [(200_000, 10), (210_500, 11)] {
            debounce(
                &mut connection,
                "plain",
                &plain,
                &event(now, n),
                &[n as u8; 16],
                now,
            )
            .await
            .unwrap();
        }
        drop(connection);
        let plain_rows: Vec<(i64,)> = pending(&pool)
            .await
            .into_iter()
            .filter(|(n, _)| *n >= 10)
            .map(|(n, _)| (n,))
            .collect();
        assert_eq!(plain_rows, vec![(10,), (11,)]);
    }
}
