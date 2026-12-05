//! `step.waitForEvent` pauses. Go: handleGeneratorWaitForEvent writes a
//! state.Pause and a KindPause timeout queue item; event intake
//! (executor.HandlePauses) evaluates the pause expression against the incoming
//! event and Resume consumes the pause, saving the event as the step output
//! and enqueueing the next edge; the timeout item resumes with null.
//!
//! Differences: pauses live in SQLite (`native_pauses`) and are matched and
//! consumed in the intake transaction. There is no separate timeout item: the
//! successor edge is enqueued when the opcode is handled with the step saved as
//! `{"data":null}` (the timeout result) and its queue score held at the
//! timeout. A match rewrites the step output and makes that edge due now; the
//! timeout is the edge firing while the pause is still pending. Exactly one
//! queue item exists, and the pause state (pending, consumed, timed_out) is
//! decided by one conditional UPDATE, so an event and the timeout never both
//! resume the run.
//!
//! A wait inside a parallel batch saves no placeholder: its step is in the
//! run's pending set and its parked item is the held edge. A match saves the
//! event, clears the step from pending and, as Go's shouldEnqueueDiscovery,
//! only wakes the item when nothing else is pending. Resumption runs in the
//! worker, between queue operations.
use crate::expression::Expression;
use native_step_state::schedule::ScheduleStoreConfig;
use redis::aio::MultiplexedConnection;
use serde_json::Value;
use sqlx::{Row, SqliteConnection, SqlitePool};
use std::time::Duration;

const RESUME_SCRIPT: &str = include_str!("pause_resume.lua");
/// Valkey step values are read back with a 64 KiB bound.
const MAX_RESUME_DATA: usize = 65_000;
/// A matched event whose run state never appears (the run ended first).
const ABANDON_AFTER_MS: i64 = 60_000;
/// Redis and the service share a host clock; allow for rounding.
const CLOCK_SLACK_MS: i64 = 1_000;

pub(crate) fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

pub(crate) struct NewPause<'a> {
    pub run_id: &'a str,
    pub step_id: &'a str,
    pub function_id: &'a str,
    pub account_id: &'a str,
    pub event_name: &'a str,
    pub expression: Option<&'a str>,
    /// The run's trigger event JSON, the expression's `event` variable.
    pub trigger_event: &'a str,
    pub expires_at_ms: i64,
}

/// Writes the pause and returns its expiry. Idempotent per (run, step): when
/// the opcode is delivered again the existing pause, state and expiry win (Go
/// ignores ErrPauseAlreadyExists).
pub(crate) async fn create(pool: &SqlitePool, pause: &NewPause<'_>) -> Result<i64, sqlx::Error> {
    if let Some(expression) = pause.expression
        && let Err(error) = Expression::parse(expression)
    {
        eprintln!(
            "inngest-service: run {} step {}: {error}; this wait can only time out",
            pause.run_id, pause.step_id
        );
    }
    sqlx::query(
        "INSERT OR IGNORE INTO native_pauses
         (run_id, step_id, function_id, account_id, event_name, expression, trigger_event,
          created_at_ms, expires_at_ms, state)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending')",
    )
    .bind(pause.run_id)
    .bind(pause.step_id)
    .bind(pause.function_id)
    .bind(pause.account_id)
    .bind(pause.event_name)
    .bind(pause.expression)
    .bind(pause.trigger_event)
    .bind(now_ms())
    .bind(pause.expires_at_ms)
    .execute(pool)
    .await?;
    sqlx::query_scalar("SELECT expires_at_ms FROM native_pauses WHERE run_id = ? AND step_id = ?")
        .bind(pause.run_id)
        .bind(pause.step_id)
        .fetch_one(pool)
        .await
}

/// Go: executor.HandlePauses for one accepted event. Consumes every pending,
/// unexpired pause for the event name whose expression is true, in the
/// caller's transaction. An expression that cannot be parsed or evaluated does
/// not match (Go logs and skips it). `incoming` is the event as Go's
/// `Event.Map()`; it is also the step output saved for the SDK.
pub(crate) async fn match_event(
    connection: &mut SqliteConnection,
    incoming: &Value,
    now_ms: i64,
) -> Result<usize, sqlx::Error> {
    let Some(name) = incoming.get("name").and_then(Value::as_str) else {
        return Ok(0);
    };
    let rows = sqlx::query(
        "SELECT run_id, step_id, expression, trigger_event FROM native_pauses
         WHERE event_name = ? AND state = 'pending' AND expires_at_ms > ?
         ORDER BY created_at_ms",
    )
    .bind(name)
    .bind(now_ms)
    .fetch_all(&mut *connection)
    .await?;
    if rows.is_empty() {
        return Ok(0);
    }
    let resume_data = incoming.to_string();
    let mut consumed = 0;
    for row in rows {
        let run_id: String = row.try_get("run_id")?;
        let step_id: String = row.try_get("step_id")?;
        let expression: Option<String> = row.try_get("expression")?;
        let trigger_event: String = row.try_get("trigger_event")?;
        if let Some(expression) = expression {
            let trigger = serde_json::from_str::<Value>(&trigger_event).unwrap_or(Value::Null);
            let outcome = Expression::parse(&expression)
                .and_then(|parsed| parsed.matches(&trigger, incoming));
            match outcome {
                Ok(true) => {}
                Ok(false) => continue,
                Err(error) => {
                    eprintln!("inngest-service: run {run_id} step {step_id}: {error}");
                    continue;
                }
            }
        }
        if resume_data.len() > MAX_RESUME_DATA {
            eprintln!(
                "inngest-service: run {run_id} step {step_id}: matched event is {} bytes, over the {MAX_RESUME_DATA} byte step limit; not resuming",
                resume_data.len()
            );
            continue;
        }
        consumed += sqlx::query(
            "UPDATE native_pauses SET state = 'consumed', resume_data = ?
             WHERE run_id = ? AND step_id = ? AND state = 'pending'",
        )
        .bind(&resume_data)
        .bind(&run_id)
        .bind(&step_id)
        .execute(&mut *connection)
        .await?
        .rows_affected() as usize;
    }
    Ok(consumed)
}

struct Consumed {
    run_id: String,
    step_id: String,
    function_id: String,
    account_id: String,
    resume_data: String,
    created_at_ms: i64,
}

/// Decides timeouts and moves consumed pauses into run state in Valkey. Owned
/// by the worker, which keeps one connection.
pub(crate) struct Resumer {
    pool: SqlitePool,
    config: ScheduleStoreConfig,
    connection: Option<MultiplexedConnection>,
}

impl Resumer {
    pub(crate) fn new(pool: SqlitePool, config: ScheduleStoreConfig) -> Self {
        Self {
            pool,
            config,
            connection: None,
        }
    }

    /// Called by the worker before each claim, so a held item that is about to
    /// become due has a decided pause: still pending ones whose timeout has
    /// come are timed out (Go: ResumePauseTimeout; the step result is `null`),
    /// then consumed ones are applied while no item of theirs is leased.
    pub(crate) async fn settle_due(&mut self) -> Result<(), String> {
        let due = now_ms() + CLOCK_SLACK_MS;
        let any: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM native_pauses
             WHERE state = 'pending' AND expires_at_ms <= ?)",
        )
        .bind(due)
        .fetch_one(&self.pool)
        .await
        .map_err(|error| format!("read due pauses: {error}"))?;
        if any {
            sqlx::query(
                "UPDATE native_pauses SET state = 'timed_out', applied = 1
                 WHERE state = 'pending' AND expires_at_ms <= ?",
            )
            .bind(due)
            .execute(&self.pool)
            .await
            .map_err(|error| format!("time out pauses: {error}"))?;
        }
        self.resume_consumed().await
    }

    /// Applies matched events that are not yet in run state, waking the held
    /// edge so the run continues now rather than at the timeout. Go: Resume.
    async fn resume_consumed(&mut self) -> Result<(), String> {
        for pause in self.consumed().await? {
            self.apply(&pause).await?;
        }
        Ok(())
    }

    async fn consumed(&self) -> Result<Vec<Consumed>, String> {
        let rows = sqlx::query(
            "SELECT run_id, step_id, function_id, account_id, resume_data, created_at_ms
             FROM native_pauses
             WHERE state = 'consumed' AND applied = 0
             ORDER BY created_at_ms LIMIT 64",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(|error| format!("read consumed pauses: {error}"))?;
        rows.into_iter()
            .map(|row| {
                Ok(Consumed {
                    run_id: row.try_get("run_id")?,
                    step_id: row.try_get("step_id")?,
                    function_id: row.try_get("function_id")?,
                    account_id: row.try_get("account_id")?,
                    resume_data: row.try_get("resume_data")?,
                    created_at_ms: row.try_get("created_at_ms")?,
                })
            })
            .collect::<Result<_, sqlx::Error>>()
            .map_err(|error| format!("decode consumed pause: {error}"))
    }

    async fn apply(&mut self, pause: &Consumed) -> Result<(), String> {
        let Consumed {
            run_id,
            step_id,
            function_id,
            account_id,
            resume_data,
            created_at_ms,
        } = pause;
        let reply = self
            .run_script(run_id, step_id, function_id, account_id, resume_data)
            .await?;
        let applied = match reply.as_str() {
            "WOKEN" | "NOT_WOKEN" => 1,
            // The step is saved with the held edge; absent only until the
            // continuation lands, or for good when the run ended first.
            "NO_STEP" if now_ms() - created_at_ms > ABANDON_AFTER_MS => 2,
            "NO_STEP" | "LEASED" => return Ok(()),
            other => {
                eprintln!("inngest-service: run {run_id} step {step_id}: pause resume {other}");
                2
            }
        };
        sqlx::query(
            "UPDATE native_pauses SET applied = ? WHERE run_id = ? AND step_id = ? AND applied = 0",
        )
        .bind(applied)
        .bind(run_id)
        .bind(step_id)
        .execute(&self.pool)
        .await
        .map_err(|error| format!("mark pause applied: {error}"))?;
        if reply == "WOKEN" {
            eprintln!("inngest-service: run {run_id} step {step_id} resumed by event");
        }
        Ok(())
    }

    async fn run_script(
        &mut self,
        run: &str,
        step: &str,
        function: &str,
        account: &str,
        data: &str,
    ) -> Result<String, String> {
        if self.connection.is_none() {
            self.connection = Some(connect(&self.config).await?);
        }
        let connection = self.connection.as_mut().expect("connected above");
        let result = redis::Script::new(RESUME_SCRIPT)
            .key(format!("{{estate:{run}}}:actions:{function}:{run}"))
            .key(format!("{{estate:{run}}}:metadata:{run}"))
            .key("{queue}:queue:item")
            .key(format!("{{queue}}:queue:sorted:{function}"))
            .key(format!("{{queue}}:idx:run:{run}"))
            .key(format!("{{queue}}:queue:status:{function}:in-progress"))
            .key("{queue}:partition:sorted")
            .key(format!("{{queue}}:accounts:{account}:partition:sorted"))
            .key("{queue}:accounts:sorted")
            .key(format!("{{estate:{run}}}:pending:{function}:{run}"))
            .key(format!("{{estate:{run}}}:stack:{run}"))
            .arg(step)
            .arg(data)
            .arg(function)
            .arg(account)
            .invoke_async::<String>(connection)
            .await;
        match result {
            Ok(reply) => Ok(reply),
            Err(error) => {
                // Reconnect on the next attempt.
                self.connection = None;
                Err(format!("resume pause of run {run}: {error}"))
            }
        }
    }
}

async fn connect(config: &ScheduleStoreConfig) -> Result<MultiplexedConnection, String> {
    use redis::IntoConnectionInfo;
    let mut auth = redis::RedisConnectionInfo::default()
        .set_password(&config.password)
        .set_protocol(redis::ProtocolVersion::RESP2)
        .set_skip_set_lib_name();
    if let Some(username) = &config.username {
        auth = auth.set_username(username);
    }
    let info = (config.address.ip().to_string(), config.address.port())
        .into_connection_info()
        .map_err(|error| format!("pause valkey address: {error}"))?
        .set_redis_settings(auth);
    let client = redis::Client::open(info).map_err(|error| format!("pause valkey: {error}"))?;
    let settings = redis::AsyncConnectionConfig::new()
        .set_response_timeout(Some(Duration::from_secs(2)))
        .set_connection_timeout(Some(Duration::from_secs(2)));
    client
        .get_multiplexed_async_connection_with_config(&settings)
        .await
        .map_err(|error| format!("pause valkey connect: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    async fn pool() -> SqlitePool {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::raw_sql(include_str!("../native_migrations/000007_pauses.sql"))
            .execute(&pool)
            .await
            .unwrap();
        pool
    }

    fn pause<'a>(run: &'a str, expression: Option<&'a str>, expires: i64) -> NewPause<'a> {
        NewPause {
            run_id: run,
            step_id: "wait",
            function_id: "fn",
            account_id: "acct",
            event_name: "e2e/continue",
            expression,
            trigger_event: r#"{"name":"e2e/start","data":{"id":"u1"}}"#,
            expires_at_ms: expires,
        }
    }

    async fn state(pool: &SqlitePool, run: &str) -> (String, Option<String>) {
        sqlx::query_as("SELECT state, resume_data FROM native_pauses WHERE run_id = ?")
            .bind(run)
            .fetch_one(pool)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn event_consumes_only_matching_pending_pauses() {
        let pool = pool().await;
        let later = now_ms() + 60_000;
        create(
            &pool,
            &pause("r-match", Some("event.data.id == async.data.id"), later),
        )
        .await
        .unwrap();
        create(
            &pool,
            &pause("r-other", Some("event.data.id == async.data.id"), later),
        )
        .await
        .unwrap();
        create(&pool, &pause("r-open", None, later)).await.unwrap();
        create(
            &pool,
            &pause("r-unsupported", Some("size(async.data.id) > 0"), later),
        )
        .await
        .unwrap();
        sqlx::query("UPDATE native_pauses SET trigger_event = ? WHERE run_id = 'r-other'")
            .bind(r#"{"data":{"id":"u9"}}"#)
            .execute(&pool)
            .await
            .unwrap();
        let wrong_name = json!({"name":"e2e/other","data":{"id":"u1"}});
        let event = json!({"name":"e2e/continue","data":{"id":"u1"},"id":"x"});
        let mut connection = pool.acquire().await.unwrap();
        assert_eq!(
            match_event(&mut connection, &wrong_name, now_ms())
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            match_event(&mut connection, &event, now_ms())
                .await
                .unwrap(),
            2
        );
        // A consumed pause is not matched again.
        assert_eq!(
            match_event(&mut connection, &event, now_ms())
                .await
                .unwrap(),
            0
        );
        drop(connection);
        let (matched, data) = state(&pool, "r-match").await;
        assert_eq!(matched, "consumed");
        assert_eq!(
            serde_json::from_str::<Value>(&data.unwrap()).unwrap(),
            event
        );
        assert_eq!(state(&pool, "r-open").await.0, "consumed");
        assert_eq!(state(&pool, "r-other").await.0, "pending");
        assert_eq!(state(&pool, "r-unsupported").await.0, "pending");
    }

    #[tokio::test]
    async fn expired_or_timed_out_pauses_do_not_match() {
        let pool = pool().await;
        create(&pool, &pause("r-expired", None, now_ms() - 1))
            .await
            .unwrap();
        create(&pool, &pause("r-timed-out", None, now_ms() + 60_000))
            .await
            .unwrap();
        sqlx::query("UPDATE native_pauses SET state = 'timed_out' WHERE run_id = 'r-timed-out'")
            .execute(&pool)
            .await
            .unwrap();
        let event = json!({"name":"e2e/continue","data":{}});
        let mut connection = pool.acquire().await.unwrap();
        assert_eq!(
            match_event(&mut connection, &event, now_ms())
                .await
                .unwrap(),
            0
        );
        drop(connection);
        assert_eq!(state(&pool, "r-expired").await.0, "pending");
        assert_eq!(state(&pool, "r-timed-out").await.0, "timed_out");
    }

    #[tokio::test]
    async fn create_is_idempotent_and_keeps_the_first_expiry() {
        let pool = pool().await;
        let first = create(&pool, &pause("r", None, 1_000_000)).await.unwrap();
        let second = create(&pool, &pause("r", None, 2_000_000)).await.unwrap();
        assert_eq!((first, second), (1_000_000, 1_000_000));
    }
}
