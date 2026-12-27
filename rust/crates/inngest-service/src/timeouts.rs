//! Function timeouts. Go: `inngest.Timeouts` (`start`, `finish`),
//! `executor.runValidator.checkStartTimeout` / `checkFinishTimeout` and the
//! eager cancellation system jobs (`createEagerCancellationForTimeout`,
//! `handleEagerCancelStartTimeout` / `handleEagerCancelFinishTimeout`).
//!
//! - `start`: a run that has not begun executing within `start` of being
//!   scheduled (time since its run ID, so it includes time spent behind
//!   concurrency limits, throttling and retries) is cancelled. A run that has
//!   started is not affected.
//! - `finish`: a run still not finished `finish` after its first execution
//!   began (Go `Config.StartedAt`) is cancelled. A request that began before
//!   the deadline and completes after it still succeeds.
//!
//! Go checks both before every execution and, for runs that never reach an
//! executor (queued behind a limit, sleeping), cancels them from a delayed
//! system job. Here `native_run_timeouts` holds the facts for the worker:
//! [`expired_before_call`] is the pre-execution validation and [`cancel_due`]
//! is the eager job, run by the worker's pause settling. A timed-out run is
//! cancelled through the same path as a `cancelOn` match: a consumed cancel
//! pause that the worker turns into a Cancelled finalization.
use serde_json::Value;
use sqlx::{Connection, SqliteConnection, SqlitePool};

/// Go `Timeouts.StartDuration` / `FinishDuration`: a positive parsed duration.
pub(crate) fn duration_ms(timeouts: &Value, name: &str) -> Option<i64> {
    let text = timeouts.get(name)?.as_str()?;
    let nanoseconds = sdk_transport::sleep::parse_duration_ns(text)?;
    (nanoseconds > 0).then(|| i64::try_from(nanoseconds / 1_000_000).unwrap_or(i64::MAX))
}

/// Go `executor.schedule`: records the run's timeouts when it is scheduled
/// (the start deadline counts from the run ID's time, which is `now_ms`).
pub(crate) async fn create(
    connection: &mut SqliteConnection,
    run_id: &str,
    function_id: &str,
    account_id: &str,
    timeouts: Option<&Value>,
    now_ms: i64,
) -> Result<(), sqlx::Error> {
    let Some(timeouts) = timeouts else {
        return Ok(());
    };
    let start = duration_ms(timeouts, "start").map(|start| now_ms.saturating_add(start));
    let finish = duration_ms(timeouts, "finish");
    if start.is_none() && finish.is_none() {
        return Ok(());
    }
    sqlx::query(
        "INSERT OR IGNORE INTO native_run_timeouts
         (run_id, function_id, account_id, start_deadline_ms, finish_ms)
         VALUES (?, ?, ?, ?, ?)",
    )
    .bind(run_id)
    .bind(function_id)
    .bind(account_id)
    .bind(start)
    .bind(finish)
    .execute(connection)
    .await?;
    Ok(())
}

/// Marks the run cancelled the way a matching `cancelOn` event does: a
/// consumed cancel pause (named by `reason`) that the worker finalizes.
pub(crate) async fn request_cancellation(
    connection: &mut SqliteConnection,
    run_id: &str,
    function_id: &str,
    account_id: &str,
    reason: &str,
    now_ms: i64,
) -> Result<bool, sqlx::Error> {
    let inserted = sqlx::query(
        "INSERT OR IGNORE INTO native_pauses
         (run_id, step_id, function_id, account_id, event_name, expression, trigger_event,
          created_at_ms, expires_at_ms, state, cancel)
         VALUES (?, ?, ?, ?, NULL, NULL, '{}', ?, ?, 'consumed', 1)",
    )
    .bind(run_id)
    .bind(reason)
    .bind(function_id)
    .bind(account_id)
    .bind(now_ms)
    .bind(now_ms)
    .execute(connection)
    .await?
    .rows_affected()
        == 1;
    if inserted {
        eprintln!("inngest-service: run {run_id} cancellation requested by {reason}");
    }
    Ok(inserted)
}

/// (function, account, start deadline, finish duration, started at).
type RunTimeouts = (String, String, Option<i64>, Option<i64>, Option<i64>);

/// Result of recording the direct worker's first SDK call. The direct path
/// records the start before network I/O so the finish clock does not drift to
/// the later timeout sweep.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DirectStartTimeout {
    NoTimeout,
    Started,
    Expired,
    Inactive,
}

type DirectStartTimeoutRow = (
    Option<i64>,
    Option<String>,
    Option<i64>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
);

/// Atomically checks the retained direct owner's start deadline and records
/// the first execution timestamp. A due start timeout becomes the same
/// consumed cancellation pause used by cancelOn. The caller must finalize an
/// `Expired` result before acknowledging its native queue item.
pub(crate) async fn direct_before_first_call(
    pool: &SqlitePool,
    run_id: &str,
    function_id: &str,
    account_id: &str,
    workspace_id: &str,
    now_ms: i64,
) -> Result<DirectStartTimeout, sqlx::Error> {
    let Some(run_bytes) = crate::run_status::ulid_bytes(run_id) else {
        return Err(sqlx::Error::Protocol(
            "direct timeout run ID is invalid".into(),
        ));
    };
    let mut connection = pool.acquire().await?;
    let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await?;
    let row: Option<DirectStartTimeoutRow> = sqlx::query_as(
        "SELECT t.started_at_ms,
                ro.owner, ro.outbox_id, o.dedupe_key, o.account_id, o.workspace_id,
                n.status, n.blocked_reason, f.config
         FROM native_run_timeouts t
         LEFT JOIN native_run_owners ro ON ro.run_id = t.run_id
         LEFT JOIN native_outbox o ON o.id = ro.outbox_id
         LEFT JOIN native_run_status n ON n.run_id = ? AND n.function_id = t.function_id
         LEFT JOIN functions f ON f.id = t.function_id AND f.archived_at IS NULL
         WHERE t.run_id = ? AND t.function_id = ? AND t.account_id = ?",
    )
    .bind(run_bytes.as_slice())
    .bind(run_id)
    .bind(function_id)
    .bind(account_id)
    .fetch_optional(&mut *transaction)
    .await?;

    let Some((
        started_at,
        owner,
        outbox_id,
        dedupe,
        row_account,
        row_workspace,
        status,
        blocked_reason,
        function_config,
    )) = row
    else {
        transaction.commit().await?;
        return Ok(DirectStartTimeout::NoTimeout);
    };
    if owner.as_deref() != Some("direct")
        || outbox_id.is_none()
        || dedupe.as_deref() != Some(format!("schedule:{run_id}").as_str())
        || row_account.as_deref() != Some(account_id)
        || row_workspace.as_deref() != Some(workspace_id)
    {
        return Err(sqlx::Error::Protocol(
            "direct timeout row is not bound to retained direct source".into(),
        ));
    }
    if blocked_reason.is_some() || !matches!(status.as_deref(), Some("queued" | "running")) {
        transaction.commit().await?;
        return Ok(DirectStartTimeout::Inactive);
    }
    if started_at.is_some() {
        transaction.commit().await?;
        return Ok(DirectStartTimeout::Started);
    }
    let start_deadline = match function_config {
        Some(config) => {
            let config: Value = serde_json::from_str(&config)
                .map_err(|error| sqlx::Error::Decode(Box::new(error)))?;
            let run_started_at_ms = i64::try_from(
                ulid::Ulid::from_string(run_id)
                    .map_err(|error| sqlx::Error::Protocol(error.to_string()))?
                    .timestamp_ms(),
            )
            .unwrap_or(i64::MAX);
            duration_ms(config.get("timeouts").unwrap_or(&Value::Null), "start")
                .map(|timeout_ms| run_started_at_ms.saturating_add(timeout_ms))
        }
        None => None,
    };
    if start_deadline.is_some_and(|deadline| now_ms > deadline) {
        request_cancellation(
            &mut transaction,
            run_id,
            function_id,
            account_id,
            "timeout:start",
            now_ms,
        )
        .await?;
        transaction.commit().await?;
        return Ok(DirectStartTimeout::Expired);
    }
    let changed = sqlx::query(
        "UPDATE native_run_timeouts
         SET started_at_ms = ?
         WHERE run_id = ? AND function_id = ? AND account_id = ? AND started_at_ms IS NULL
           AND EXISTS (
               SELECT 1 FROM native_run_owners ro
               JOIN native_outbox o ON o.id = ro.outbox_id
               WHERE ro.run_id = native_run_timeouts.run_id AND ro.owner = 'direct'
                 AND o.kind = 'schedule_run' AND o.dedupe_key = ?
                 AND o.account_id = ? AND o.workspace_id = ?
           )
           AND EXISTS (
               SELECT 1 FROM native_run_status n
               WHERE n.run_id = ? AND n.function_id = native_run_timeouts.function_id
                 AND n.status IN ('queued', 'running') AND n.blocked_reason IS NULL
           )",
    )
    .bind(now_ms)
    .bind(run_id)
    .bind(function_id)
    .bind(account_id)
    .bind(format!("schedule:{run_id}"))
    .bind(account_id)
    .bind(workspace_id)
    .bind(run_bytes.as_slice())
    .execute(&mut *transaction)
    .await?
    .rows_affected();
    if changed != 1 {
        return Err(sqlx::Error::Protocol(
            "direct timeout start lost its owner or active-run fence".into(),
        ));
    }
    transaction.commit().await?;
    Ok(DirectStartTimeout::Started)
}

/// Go `runValidator.checkStartTimeout` / `checkFinishTimeout`, before an SDK
/// call. The first call of a run records its start (Go
/// `Config.StartedAt`, which also begins the finish timeout). Returns whether
/// the run is cancelled by an expired timeout; the cancellation is recorded.
pub(crate) async fn expired_before_call(
    pool: &SqlitePool,
    run_id: &str,
    now_ms: i64,
) -> Result<bool, sqlx::Error> {
    let row: Option<RunTimeouts> = sqlx::query_as(
        "SELECT function_id, account_id, start_deadline_ms, finish_ms, started_at_ms
         FROM native_run_timeouts WHERE run_id = ?
           AND NOT EXISTS (
               SELECT 1 FROM native_run_owners ro
               WHERE ro.run_id = native_run_timeouts.run_id AND ro.owner = 'direct'
           )",
    )
    .bind(run_id)
    .fetch_optional(pool)
    .await?;
    let Some((function_id, account_id, start_deadline, finish, started_at)) = row else {
        return Ok(false);
    };
    let reason = match started_at {
        None => {
            if start_deadline.is_some_and(|deadline| now_ms > deadline) {
                Some("timeout:start")
            } else {
                // Not the first writer of a parallel pair: keep the earlier start.
                sqlx::query(
                    "UPDATE native_run_timeouts SET started_at_ms = ?
                     WHERE run_id = ? AND started_at_ms IS NULL
                       AND NOT EXISTS (
                           SELECT 1 FROM native_run_owners ro
                           WHERE ro.run_id = native_run_timeouts.run_id AND ro.owner = 'direct'
                       )",
                )
                .bind(now_ms)
                .bind(run_id)
                .execute(pool)
                .await?;
                None
            }
        }
        Some(started) => finish
            .is_some_and(|finish| now_ms.saturating_sub(started) > finish)
            .then_some("timeout:finish"),
    };
    let Some(reason) = reason else {
        return Ok(false);
    };
    let mut connection = pool.acquire().await?;
    let _ = request_cancellation(
        &mut connection,
        run_id,
        &function_id,
        &account_id,
        reason,
        now_ms,
    )
    .await?;
    Ok(true)
}

/// Go `handleEagerCancelStartTimeout` / `handleEagerCancelFinishTimeout`:
/// cancels the runs whose timeout has passed even though no worker is
/// executing them (queued behind a limit, sleeping, waiting for an event).
pub(crate) async fn cancel_due(pool: &SqlitePool, now_ms: i64) -> Result<(), sqlx::Error> {
    let due: Vec<(String, String, String, bool)> = sqlx::query_as(
        "SELECT run_id, function_id, account_id, started_at_ms IS NULL FROM native_run_timeouts
         WHERE ((started_at_ms IS NULL AND start_deadline_ms < ?1)
            OR (started_at_ms IS NOT NULL AND finish_ms IS NOT NULL AND started_at_ms + finish_ms < ?1))
           AND NOT EXISTS (
               SELECT 1 FROM native_run_owners ro
               WHERE ro.run_id = native_run_timeouts.run_id AND ro.owner = 'direct'
           )
         LIMIT 64",
    )
    .bind(now_ms)
    .fetch_all(pool)
    .await?;
    if due.is_empty() {
        return Ok(());
    }
    let mut connection = pool.acquire().await?;
    for (run_id, function_id, account_id, unstarted) in due {
        let reason = if unstarted {
            "timeout:start"
        } else {
            "timeout:finish"
        };
        let _ = request_cancellation(
            &mut connection,
            &run_id,
            &function_id,
            &account_id,
            reason,
            now_ms,
        )
        .await?;
    }
    Ok(())
}

/// Drops the timeouts of a run that has ended, in its finalization
/// transaction.
pub(crate) async fn remove_run(
    connection: &mut SqliteConnection,
    run_id: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM native_run_timeouts WHERE run_id = ?")
        .bind(run_id)
        .execute(connection)
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use sqlx::sqlite::SqlitePoolOptions;

    #[test]
    fn only_a_positive_parsed_duration_is_a_timeout() {
        // Go never validates the strings; an unparseable one is no timeout.
        assert_eq!(duration_ms(&json!({"finish":"soon"}), "finish"), None);
        assert_eq!(
            duration_ms(&json!({"start":"1m30s"}), "start"),
            Some(90_000)
        );
        assert_eq!(duration_ms(&json!({"start":"0s"}), "start"), None);
    }

    async fn pool() -> SqlitePool {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        for sql in [
            "CREATE TABLE native_pauses (
                run_id TEXT NOT NULL, step_id TEXT NOT NULL, function_id TEXT NOT NULL,
                account_id TEXT NOT NULL, event_name TEXT, expression TEXT,
                trigger_event TEXT NOT NULL, created_at_ms INTEGER NOT NULL,
                expires_at_ms INTEGER NOT NULL, state TEXT NOT NULL, resume_data TEXT,
                applied INTEGER NOT NULL DEFAULT 0, opcode TEXT NOT NULL DEFAULT 'WaitForEvent',
                cancel INTEGER NOT NULL DEFAULT 0, signal_id TEXT, PRIMARY KEY (run_id, step_id))",
            "CREATE TABLE native_run_owners (run_id TEXT PRIMARY KEY NOT NULL, owner TEXT NOT NULL)",
            include_str!("../native_migrations/000013_run_timeouts.sql"),
        ] {
            sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
                .execute(&pool)
                .await
                .unwrap();
        }
        pool
    }

    async fn schedule(pool: &SqlitePool, run: &str, timeouts: Value, now: i64) {
        let mut connection = pool.acquire().await.unwrap();
        create(&mut connection, run, "fn", "acct", Some(&timeouts), now)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn start_timeout_cancels_a_run_that_has_not_started() {
        let pool = pool().await;
        schedule(&pool, "r1", json!({"start":"10s"}), 1_000).await;
        // Not due yet: nothing is cancelled and the run starts (Go: the
        // eager job finds it started and does nothing).
        assert!(!expired_before_call(&pool, "r1", 5_000).await.unwrap());
        cancel_due(&pool, 20_000).await.unwrap();
        assert!(
            !crate::pause::cancellation_requested(&pool, "r1")
                .await
                .unwrap()
        );
        // A second run never starts: the eager job cancels it.
        schedule(&pool, "r2", json!({"start":"10s"}), 1_000).await;
        cancel_due(&pool, 10_999).await.unwrap();
        assert!(
            !crate::pause::cancellation_requested(&pool, "r2")
                .await
                .unwrap()
        );
        cancel_due(&pool, 11_001).await.unwrap();
        assert!(
            crate::pause::cancellation_requested(&pool, "r2")
                .await
                .unwrap()
        );
        // A third reaches the worker too late: the pre-execution check cancels.
        schedule(&pool, "r3", json!({"start":"10s"}), 1_000).await;
        assert!(expired_before_call(&pool, "r3", 11_001).await.unwrap());
        assert!(
            crate::pause::cancellation_requested(&pool, "r3")
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn finish_timeout_counts_from_the_first_execution() {
        let pool = pool().await;
        schedule(&pool, "r1", json!({"finish":"1m"}), 1_000).await;
        // Time queued before the first execution does not count.
        assert!(!expired_before_call(&pool, "r1", 100_000).await.unwrap());
        assert!(!expired_before_call(&pool, "r1", 159_999).await.unwrap());
        cancel_due(&pool, 159_999).await.unwrap();
        assert!(
            !crate::pause::cancellation_requested(&pool, "r1")
                .await
                .unwrap()
        );
        // The eager job cancels a run that is waiting past its deadline...
        cancel_due(&pool, 160_001).await.unwrap();
        assert!(
            crate::pause::cancellation_requested(&pool, "r1")
                .await
                .unwrap()
        );
        // ... and the pre-execution check one that reaches the worker.
        schedule(&pool, "r2", json!({"finish":"1m"}), 1_000).await;
        assert!(!expired_before_call(&pool, "r2", 2_000).await.unwrap());
        assert!(expired_before_call(&pool, "r2", 62_001).await.unwrap());
        // A run without timeouts is never affected.
        assert!(!expired_before_call(&pool, "none", 62_001).await.unwrap());
    }

    #[tokio::test]
    async fn legacy_timeout_handlers_ignore_direct_owned_runs() {
        let pool = pool().await;
        schedule(&pool, "direct-run", json!({"start":"10s"}), 1_000).await;
        sqlx::query(
            "INSERT INTO native_run_owners (run_id, owner) VALUES ('direct-run', 'direct')",
        )
        .execute(&pool)
        .await
        .unwrap();

        assert!(
            !expired_before_call(&pool, "direct-run", 11_001)
                .await
                .unwrap()
        );
        cancel_due(&pool, 11_001).await.unwrap();
        let state: Option<String> = sqlx::query_scalar(
            "SELECT state FROM native_pauses WHERE run_id = 'direct-run' AND cancel = 1",
        )
        .fetch_optional(&pool)
        .await
        .unwrap();
        assert_eq!(state, None);
        let started_at: Option<i64> = sqlx::query_scalar(
            "SELECT started_at_ms FROM native_run_timeouts WHERE run_id = 'direct-run'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(started_at, None);
    }

    #[tokio::test]
    async fn start_timeout_does_not_affect_a_started_run_and_the_row_is_removed() {
        let pool = pool().await;
        schedule(&pool, "r1", json!({"start":"10s"}), 1_000).await;
        assert!(!expired_before_call(&pool, "r1", 2_000).await.unwrap());
        // Started: later calls and the eager job ignore the start deadline.
        assert!(!expired_before_call(&pool, "r1", 500_000).await.unwrap());
        cancel_due(&pool, 500_000).await.unwrap();
        assert!(
            !crate::pause::cancellation_requested(&pool, "r1")
                .await
                .unwrap()
        );
        {
            let mut connection = pool.acquire().await.unwrap();
            remove_run(&mut connection, "r1").await.unwrap();
        }
        let rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM native_run_timeouts")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(rows, 0);
    }
}
