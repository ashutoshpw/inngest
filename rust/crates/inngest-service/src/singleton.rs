//! Function singletons. Go: `inngest.Singleton` (`key`, `mode`),
//! `singleton.SingletonKey` / `HandleSingleton`, the singleton lock taken when
//! a run's first queue item is enqueued (`enqueue.lua`) and released when its
//! last item is dequeued (`dequeue.lua`), and `executor.schedule`'s handling:
//!
//! - `skip`: while a run holds the lock for the event's key, a new event
//!   starts no run.
//! - `cancel`: the run holding the lock is cancelled and the new event's run
//!   takes the lock.
//!
//! The lock is the `native_singletons` row, taken in the scheduling
//! transaction (so the lookup and the take are atomic, as the Lua script is)
//! and released when the run finalizes (`pause::remove_run`).
use crate::expression::Expression;
use serde_json::{Map, Value, json};
use sqlx::SqliteConnection;

/// Go `enums.SingletonMode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Skip,
    Cancel,
}

/// Registration: Go `inngest.Singleton`. `key` is an optional expression over
/// the event; `mode` is `skip` (the default when absent) or `cancel`. Returns
/// the canonical `{key?, mode}`. As Go, a key that is not usable is not
/// refused: the singleton is ignored for events it cannot be evaluated for.
pub(crate) fn parse(
    value: Option<&Value>,
    reject_aliases: impl Fn(&Map<String, Value>) -> Result<(), &'static str>,
) -> Result<Option<Value>, &'static str> {
    let fields = match value {
        None | Some(Value::Null) => return Ok(None),
        Some(Value::Object(fields)) => fields,
        Some(_) => return Err("singleton must be an object"),
    };
    reject_aliases(fields)?;
    let mut canonical = Map::new();
    match fields.get("key") {
        None | Some(Value::Null) => {}
        Some(Value::String(key)) => {
            // The expression language here is a subset of CEL: refuse a key
            // that would never evaluate rather than ignore the singleton.
            if !key.is_empty() {
                Expression::parse(key).map_err(|_| "singleton key expression is not supported")?;
            }
            canonical.insert("key".to_owned(), json!(key));
        }
        Some(_) => return Err("singleton key must be a string"),
    }
    let mode = match fields.get("mode") {
        None | Some(Value::Null) => "skip",
        Some(Value::String(mode)) if mode == "skip" => "skip",
        Some(Value::String(mode)) if mode == "cancel" => "cancel",
        Some(_) => return Err("singleton mode must be skip or cancel"),
    };
    canonical.insert("mode".to_owned(), json!(mode));
    Ok(Some(Value::Object(canonical)))
}

/// A registered function's singleton.
#[derive(Clone)]
pub(crate) struct Singleton {
    key: Option<String>,
    mode: Mode,
}

impl Singleton {
    pub(crate) fn from_config(value: &Value) -> Option<Self> {
        Some(Self {
            key: value.get("key").and_then(Value::as_str).map(str::to_owned),
            mode: match value.get("mode").and_then(Value::as_str)? {
                "skip" => Mode::Skip,
                "cancel" => Mode::Cancel,
                _ => return None,
            },
        })
    }

    /// Go `singleton.SingletonKey`: the function ID, or the ID and a hash of
    /// the key expression's value. `Ok(None)` is `ErrNotASingleton` (the key
    /// is `false`: the event runs normally) and `Err` is
    /// `ErrEvaluatingSingletonExpression` (the singleton is ignored).
    fn key(&self, function_id: &str, event: &Value) -> Result<Option<String>, ()> {
        let Some(key) = &self.key else {
            return Ok(Some(function_id.to_owned()));
        };
        let expression = Expression::parse(key).map_err(|_| ())?;
        let value = expression.value(event).map_err(|_| ())?;
        if value == Value::Bool(false) {
            return Ok(None);
        }
        Ok(Some(format!(
            "{function_id}-{}",
            crate::flow::xxhash36(&crate::expression::display_value(&value))
        )))
    }
}

/// What the singleton decides for an event that would start a run.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Admission {
    /// Start the run (it holds the lock when the function has a singleton key).
    Run,
    /// A run holds the lock in `skip` mode: no run starts.
    Skip,
}

/// Go `executor.schedule` singleton handling, in the scheduling transaction.
/// `run_id` is the run the event would start; on `Run` it owns the lock.
pub(crate) async fn admit(
    connection: &mut SqliteConnection,
    function_id: &str,
    account_id: &str,
    singleton: &Singleton,
    event: &Value,
    run_id: &str,
    now_ms: i64,
) -> Result<Admission, sqlx::Error> {
    let key = match singleton.key(function_id, event) {
        Ok(Some(key)) => key,
        // Not a singleton for this event, or an expression that cannot be
        // evaluated: Go warns and runs the function normally.
        Ok(None) => return Ok(Admission::Run),
        Err(()) => {
            eprintln!(
                "inngest-service: function {function_id}: error evaluating singleton expression"
            );
            return Ok(Admission::Run);
        }
    };
    let holder: Option<String> =
        sqlx::query_scalar("SELECT run_id FROM native_singletons WHERE singleton_key = ?")
            .bind(&key)
            .fetch_optional(&mut *connection)
            .await?;
    if let Some(holder) = holder {
        match singleton.mode {
            Mode::Skip => return Ok(Admission::Skip),
            // Go SingletonReleaseRunID + executor.Cancel of the holder.
            Mode::Cancel => {
                crate::timeouts::request_cancellation(
                    connection,
                    &holder,
                    function_id,
                    account_id,
                    "singleton",
                    now_ms,
                )
                .await?;
            }
        }
    }
    sqlx::query(
        "INSERT INTO native_singletons (singleton_key, run_id) VALUES (?, ?)
         ON CONFLICT(singleton_key) DO UPDATE SET run_id = excluded.run_id",
    )
    .bind(&key)
    .bind(run_id)
    .execute(connection)
    .await?;
    Ok(Admission::Run)
}

/// Go dequeue.lua: the lock goes when the run's last item does, but only if
/// the run still owns the key (a cancelling event may have handed it on).
pub(crate) async fn release(
    connection: &mut SqliteConnection,
    run_id: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM native_singletons WHERE run_id = ?")
        .bind(run_id)
        .execute(connection)
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::sqlite::SqlitePoolOptions;

    fn no_aliases(_: &Map<String, Value>) -> Result<(), &'static str> {
        Ok(())
    }

    #[test]
    fn registration_follows_go_singleton() {
        assert_eq!(parse(None, no_aliases), Ok(None));
        assert_eq!(
            parse(Some(&json!({})), no_aliases),
            Ok(Some(json!({"mode": "skip"})))
        );
        assert_eq!(
            parse(
                Some(&json!({"key": "event.data.user", "mode": "cancel"})),
                no_aliases
            ),
            Ok(Some(json!({"key": "event.data.user", "mode": "cancel"})))
        );
        assert!(parse(Some(&json!({"mode": "replace"})), no_aliases).is_err());
        assert!(parse(Some(&json!({"mode": 1})), no_aliases).is_err());
        assert!(parse(Some(&json!({"key": 5})), no_aliases).is_err());
        assert!(parse(Some(&json!({"key": "event.data."})), no_aliases).is_err());
        assert!(parse(Some(&json!("skip")), no_aliases).is_err());
    }

    #[test]
    fn key_is_the_function_or_a_hash_of_the_evaluated_key() {
        let event = json!({"data": {"user": "u1", "off": false}});
        let plain = Singleton::from_config(&json!({"mode": "skip"})).unwrap();
        assert_eq!(plain.key("fn-1", &event), Ok(Some("fn-1".to_owned())));
        let keyed =
            Singleton::from_config(&json!({"key": "event.data.user", "mode": "skip"})).unwrap();
        assert_eq!(
            keyed.key("fn-1", &event),
            Ok(Some(format!("fn-1-{}", crate::flow::xxhash36("u1"))))
        );
        // `false`, which is what Go reads a missing field as, is not a
        // singleton; an expression that cannot be evaluated (or an empty one)
        // is ignored.
        let off =
            Singleton::from_config(&json!({"key": "event.data.off", "mode": "skip"})).unwrap();
        assert_eq!(off.key("fn-1", &event), Ok(None));
        let missing =
            Singleton::from_config(&json!({"key": "event.data.nope", "mode": "skip"})).unwrap();
        assert_eq!(missing.key("fn-1", &event), Ok(None));
        let broken = Singleton::from_config(&json!({"key": "int('q')", "mode": "skip"})).unwrap();
        assert_eq!(broken.key("fn-1", &event), Err(()));
        let empty = Singleton::from_config(&json!({"key": "", "mode": "skip"})).unwrap();
        assert_eq!(empty.key("fn-1", &event), Err(()));
    }

    async fn pool() -> sqlx::SqlitePool {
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
            include_str!("../native_migrations/000014_singletons.sql"),
        ] {
            sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
                .execute(&pool)
                .await
                .unwrap();
        }
        pool
    }

    #[tokio::test]
    async fn skip_keeps_the_holder_and_release_frees_the_key() {
        let pool = pool().await;
        let mut connection = pool.acquire().await.unwrap();
        let singleton = Singleton::from_config(&json!({"mode": "skip"})).unwrap();
        let event = json!({"data": {}});
        let (s, e, r) = (singleton, event, "r1");
        assert_eq!(
            super::admit(&mut connection, "fn", "acct", &s, &e, r, 1)
                .await
                .unwrap(),
            Admission::Run
        );
        assert_eq!(
            super::admit(&mut connection, "fn", "acct", &s, &e, "r2", 2)
                .await
                .unwrap(),
            Admission::Skip
        );
        // The skipped event took nothing and cancelled nothing.
        let holder: String = sqlx::query_scalar("SELECT run_id FROM native_singletons")
            .fetch_one(&mut *connection)
            .await
            .unwrap();
        assert_eq!(holder, "r1");
        assert!(
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM native_pauses")
                .fetch_one(&mut *connection)
                .await
                .unwrap()
                == 0
        );
        // Only the owner's end frees the key.
        release(&mut connection, "r2").await.unwrap();
        assert_eq!(
            super::admit(&mut connection, "fn", "acct", &s, &e, "r3", 3)
                .await
                .unwrap(),
            Admission::Skip
        );
        release(&mut connection, "r1").await.unwrap();
        assert_eq!(
            super::admit(&mut connection, "fn", "acct", &s, &e, "r4", 4)
                .await
                .unwrap(),
            Admission::Run
        );
    }

    #[tokio::test]
    async fn cancel_cancels_the_holder_and_takes_the_key() {
        let pool = pool().await;
        let mut connection = pool.acquire().await.unwrap();
        let singleton = Singleton::from_config(&json!({"mode": "cancel"})).unwrap();
        let event = json!({"data": {}});
        super::admit(&mut connection, "fn", "acct", &singleton, &event, "r1", 1)
            .await
            .unwrap();
        assert_eq!(
            super::admit(&mut connection, "fn", "acct", &singleton, &event, "r2", 2)
                .await
                .unwrap(),
            Admission::Run
        );
        let holder: String = sqlx::query_scalar("SELECT run_id FROM native_singletons")
            .fetch_one(&mut *connection)
            .await
            .unwrap();
        assert_eq!(holder, "r2");
        let cancelled: Vec<(String, String)> =
            sqlx::query_as("SELECT run_id, state FROM native_pauses WHERE cancel = 1")
                .fetch_all(&mut *connection)
                .await
                .unwrap();
        assert_eq!(cancelled, vec![("r1".to_owned(), "consumed".to_owned())]);
        // The cancelled run ending later does not free the new holder's key.
        release(&mut connection, "r1").await.unwrap();
        let holder: String = sqlx::query_scalar("SELECT run_id FROM native_singletons")
            .fetch_one(&mut *connection)
            .await
            .unwrap();
        assert_eq!(holder, "r2");
    }
}
