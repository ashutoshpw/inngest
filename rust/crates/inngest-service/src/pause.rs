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
//!
//! `step.invoke` (Go handleGeneratorInvokeFunction) uses the same pauses with
//! opcode `InvokeFunction`: event `inngest/function.finished`, expression
//! `async.data.correlation_id == "<run>.<step>"`. A match resumes with the
//! finished run's `{"data": result}` or `{"error": error}` (Go
//! Pause.GetResumeData) and the timeout placeholder is the
//! InngestInvokeTimeoutError step error (Go handlePauseTimeout).
use crate::expression::Expression;
use native_step_state::schedule::ScheduleStoreConfig;
use redis::aio::MultiplexedConnection;
use serde_json::Value;
use sqlx::{Row, SqliteConnection, SqlitePool};
use std::time::Duration;

const RESUME_SCRIPT: &str = include_str!("pause_resume.lua");
/// Go event.FnFinishedName.
pub(crate) const FUNCTION_FINISHED: &str = "inngest/function.finished";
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

/// Go state.Pause.Opcode for the pauses this service writes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PauseOpcode {
    WaitForEvent,
    InvokeFunction,
}

impl PauseOpcode {
    fn as_str(self) -> &'static str {
        match self {
            Self::WaitForEvent => "WaitForEvent",
            Self::InvokeFunction => "InvokeFunction",
        }
    }

    /// The step output saved with the held edge, which a match replaces.
    fn placeholder(opcode: &str) -> &'static str {
        if opcode == Self::InvokeFunction.as_str() {
            native_step_state::continuation::INVOKE_TIMEOUT_OUTPUT
        } else {
            r#"{"data":null}"#
        }
    }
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
    pub opcode: PauseOpcode,
}

/// Writes the pause and returns its expiry. Idempotent per (run, step): when
/// the opcode is delivered again the existing pause, state and expiry win (Go
/// ignores ErrPauseAlreadyExists).
pub(crate) async fn create(pool: &SqlitePool, pause: &NewPause<'_>) -> Result<i64, sqlx::Error> {
    let mut connection = pool.acquire().await?;
    Ok(insert(&mut connection, pause).await?.1)
}

/// Inserts the pause unless (run, step) already has one; returns whether this
/// call wrote it, and the stored expiry.
pub(crate) async fn insert(
    connection: &mut SqliteConnection,
    pause: &NewPause<'_>,
) -> Result<(bool, i64), sqlx::Error> {
    if let Some(expression) = pause.expression
        && let Err(error) = Expression::parse(expression)
    {
        eprintln!(
            "inngest-service: run {} step {}: {error}; this wait can only time out",
            pause.run_id, pause.step_id
        );
    }
    let inserted = sqlx::query(
        "INSERT OR IGNORE INTO native_pauses
         (run_id, step_id, function_id, account_id, event_name, expression, trigger_event,
          created_at_ms, expires_at_ms, state, opcode)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?)",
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
    .bind(pause.opcode.as_str())
    .execute(&mut *connection)
    .await?
    .rows_affected()
        == 1;
    let expires_at_ms = sqlx::query_scalar(
        "SELECT expires_at_ms FROM native_pauses WHERE run_id = ? AND step_id = ?",
    )
    .bind(pause.run_id)
    .bind(pause.step_id)
    .fetch_one(&mut *connection)
    .await?;
    Ok((inserted, expires_at_ms))
}

/// Whether the run's pause for `step_id` is a step.invoke.
pub(crate) async fn is_invoke(
    pool: &SqlitePool,
    run_id: &str,
    step_id: &str,
) -> Result<bool, sqlx::Error> {
    let opcode: Option<String> =
        sqlx::query_scalar("SELECT opcode FROM native_pauses WHERE run_id = ? AND step_id = ?")
            .bind(run_id)
            .bind(step_id)
            .fetch_optional(pool)
            .await?;
    Ok(opcode.as_deref() == Some(PauseOpcode::InvokeFunction.as_str()))
}

/// Go state.Pause.GetResumeData: the step data a matched event resumes with.
/// A waitForEvent resumes with the event; an invoke resumed by
/// function.finished unwraps it to `{"error": error}` when the invoked run
/// failed, else `{"data": result}`. With neither field (the run returned
/// nothing) the event itself is the data, as in Go.
fn resume_data(opcode: &str, incoming: &Value) -> Value {
    if opcode == PauseOpcode::InvokeFunction.as_str()
        && incoming.get("name").and_then(Value::as_str) == Some(FUNCTION_FINISHED)
        && let Some(data) = incoming.get("data").and_then(Value::as_object)
    {
        if let Some(error) = data.get("error") {
            return serde_json::json!({ "error": error });
        }
        if let Some(result) = data.get("result") {
            return serde_json::json!({ "data": result });
        }
    }
    incoming.clone()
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
        "SELECT run_id, step_id, expression, trigger_event, opcode FROM native_pauses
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
    let mut consumed = 0;
    for row in rows {
        let run_id: String = row.try_get("run_id")?;
        let step_id: String = row.try_get("step_id")?;
        let expression: Option<String> = row.try_get("expression")?;
        let trigger_event: String = row.try_get("trigger_event")?;
        let opcode: String = row.try_get("opcode")?;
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
        let resume_data = resume_data(&opcode, incoming).to_string();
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
    opcode: String,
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
            "SELECT run_id, step_id, function_id, account_id, resume_data, created_at_ms, opcode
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
                    opcode: row.try_get("opcode")?,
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
            opcode,
        } = pause;
        let reply = self
            .run_script(
                run_id,
                step_id,
                function_id,
                account_id,
                resume_data,
                PauseOpcode::placeholder(opcode),
            )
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
        placeholder: &str,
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
            .arg(placeholder)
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
        sqlx::raw_sql(include_str!(
            "../native_migrations/000008_invoke_pauses.sql"
        ))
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
            opcode: PauseOpcode::WaitForEvent,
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
