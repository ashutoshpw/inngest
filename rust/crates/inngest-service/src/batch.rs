//! Event batching. Go: `inngest.EventBatchConfig` (`key`, `maxSize`,
//! `timeout`, `if`), `pkg/execution/batch` (`Append`, `StartExecution`,
//! `RetrieveItems`) and `executor.AppendAndScheduleBatch` /
//! `RetrieveAndScheduleBatch`, which schedule one run of the batch's events.
//!
//! An event of a batching function is appended to the open batch of its key.
//! The first event of a batch starts its timeout; the batch runs when it holds
//! `maxSize` events or the timeout passes, whichever comes first. An event that
//! does not satisfy `if` (or whose key cannot be evaluated) is not batched and
//! runs on its own.
use crate::expression::{Expression, validate};
use serde_json::{Map, Value, json};
use sqlx::{Connection, Row, SqliteConnection, SqlitePool};

/// Go `consts.MinBatchTimeout`-style check of `EventBatchConfig.IsValid`.
const MIN_TIMEOUT_NS: i128 = 1_000_000_000;
/// A batch is started instead of growing past this many event bytes, so the
/// run's schedule source stays inside the admission limits (Go: the batch
/// `sizeLimit`, which also starts the batch).
const MAX_BATCH_EVENT_BYTES: i64 = 96 * 1024;
/// What the schedule source and run context add per event beside the event.
const BATCH_ITEM_OVERHEAD: usize = 128;
const MAX_FIRES_PER_PASS: usize = 64;

/// Go `time.ParseDuration`, which unlike the SDK duration parser has no day or
/// week units.
pub(crate) fn go_duration_ns(text: &str) -> Option<i128> {
    if text.contains(['d', 'w']) {
        return None;
    }
    sdk_transport::sleep::parse_duration_ns(text)
}

/// Registration: Go `EventBatchConfig.IsValid`. Returns the canonical
/// `{key?, maxSize, timeout, if?}`.
pub(crate) fn parse(value: Option<&Value>) -> Result<Option<Value>, &'static str> {
    let fields = match value {
        None | Some(Value::Null) => return Ok(None),
        Some(Value::Object(fields)) => fields,
        Some(_) => return Err("batchEvents must be an object"),
    };
    let mut canonical = Map::new();
    let max_size = match fields.get("maxSize") {
        None | Some(Value::Null) => 0,
        Some(Value::Number(number)) => number
            .as_i64()
            .or_else(|| {
                number
                    .as_f64()
                    .filter(|float| float.fract() == 0.0)
                    .map(|float| float as i64)
            })
            .ok_or("batch maxSize must be an integer")?,
        Some(_) => return Err("batch maxSize must be an integer"),
    };
    if max_size < 2 {
        return Err("batch size cannot be smaller than 2");
    }
    let timeout = match fields.get("timeout") {
        None | Some(Value::Null) => "",
        Some(Value::String(timeout)) => timeout,
        Some(_) => return Err("batch timeout must be a string"),
    };
    match go_duration_ns(timeout) {
        None => return Err("invalid batch timeout string"),
        Some(nanoseconds) if nanoseconds < MIN_TIMEOUT_NS => {
            return Err("batch timeout should be more than 1s");
        }
        Some(_) => {}
    }
    for (name, message) in [
        ("key", "batch key expression is invalid"),
        ("if", "conditional batch expression is invalid"),
    ] {
        match fields.get(name) {
            None | Some(Value::Null) => {}
            Some(Value::String(expression)) => {
                validate(expression, None).map_err(|_| message)?;
                canonical.insert(name.to_owned(), json!(expression));
            }
            Some(_) => return Err(message),
        }
    }
    canonical.insert("maxSize".to_owned(), json!(max_size));
    canonical.insert("timeout".to_owned(), json!(timeout));
    Ok(Some(Value::Object(canonical)))
}

/// The most events a batch may hold; Go's limit is deployment configuration.
pub(crate) const MAX_SIZE: i64 = native_step_state::schedule::MAX_BATCH_EVENTS as i64;

/// A registered function's batching.
#[derive(Clone)]
pub(crate) struct Batch {
    key: Option<Expression>,
    max_size: i64,
    timeout_ms: i64,
    condition: Option<Expression>,
}

impl Batch {
    pub(crate) fn from_config(value: &Value) -> Option<Self> {
        let expression = |name: &str| match value.get(name).and_then(Value::as_str) {
            None => Ok(None),
            Some(text) => Expression::parse(text).map(Some).map_err(|_| ()),
        };
        Some(Self {
            key: expression("key").ok()?,
            // Go bounds a batch by deployment configuration, not registration.
            max_size: value.get("maxSize")?.as_i64()?.min(MAX_SIZE - 1),
            timeout_ms: i64::try_from(go_duration_ns(value.get("timeout")?.as_str()?)? / 1_000_000)
                .ok()?,
            condition: expression("if").ok()?,
        })
    }

    /// Go runner.handleEvent: with an `if`, only an event for which it is true
    /// is batched; an evaluation error runs the event on its own.
    fn eligible(&self, event: &Value) -> bool {
        match &self.condition {
            None => true,
            Some(condition) => condition
                .value(event)
                .is_ok_and(|value| value == Value::Bool(true)),
        }
    }

    /// Go `batchKey`: `default`, or the key expression's value as text.
    fn key(&self, event: &Value) -> Result<String, ()> {
        let Some(key) = &self.key else {
            return Ok("default".to_owned());
        };
        let value = key.value(event).map_err(|_| ())?;
        Ok(crate::expression::display_value(&value))
    }
}

/// An event of a batch.
#[derive(Clone)]
pub(crate) struct Item<M = native_step_state::terminal::InternalBatchMemberV1> {
    pub(crate) internal_id: [u8; 16],
    /// Go `Event.Map()`.
    pub(crate) event: Value,
    /// Present only for generated deferred events; bound into Internal V4 at
    /// batch start and checked against the originating terminal receipt.
    pub(crate) internal_member: Option<M>,
}

/// A batch that started.
#[derive(Clone)]
pub(crate) struct Started<M = native_step_state::terminal::InternalBatchMemberV1> {
    pub(crate) id: String,
    pub(crate) items: Vec<Item<M>>,
}

pub(crate) enum Appended {
    /// Not eligible for batching: the event runs on its own.
    Unbatched,
    /// The event joined an open batch (or was already in it).
    Held,
    /// The batch that was open started (it is full, or the event did not fit).
    Started(Started),
}

pub(crate) enum AppendedWithMember<M = native_step_state::terminal::InternalBatchMemberV1> {
    Unbatched,
    Held {
        batch_id: String,
    },
    Started {
        started: Started<M>,
        /// False only when this append overflowed and started a previous batch
        /// while keeping the incoming item in a new open batch.
        incoming_item_started: bool,
        held_batch_id: Option<String>,
    },
}

/// Go `AppendAndScheduleBatch` for one event of `function_id`, in the caller's
/// transaction.
pub(crate) async fn append(
    connection: &mut SqliteConnection,
    function_id: &str,
    batch: &Batch,
    event: &Value,
    internal_id: &[u8; 16],
    now_ms: i64,
) -> Result<Appended, sqlx::Error> {
    Ok(
        match append_with_member(
            connection,
            function_id,
            batch,
            event,
            internal_id,
            now_ms,
            None,
        )
        .await?
        {
            AppendedWithMember::Unbatched => Appended::Unbatched,
            AppendedWithMember::Held { .. } => Appended::Held,
            AppendedWithMember::Started { started, .. } => Appended::Started(started),
        },
    )
}

pub(crate) async fn append_with_member(
    connection: &mut SqliteConnection,
    function_id: &str,
    batch: &Batch,
    event: &Value,
    internal_id: &[u8; 16],
    now_ms: i64,
    internal_member: Option<&native_step_state::terminal::InternalBatchMemberV1>,
) -> Result<AppendedWithMember, sqlx::Error> {
    append_with_member_inner::<native_step_state::terminal::InternalBatchMemberV1>(
        connection,
        function_id,
        batch,
        event,
        internal_id,
        now_ms,
        internal_member,
    )
    .await
}

/// Private, explicit selection point for storing version-aware batch member
/// provenance. Its typed result cannot be passed to the legacy batch scheduler.
#[cfg(test)]
pub(crate) async fn append_with_member_versioned(
    connection: &mut SqliteConnection,
    function_id: &str,
    batch: &Batch,
    event: &Value,
    internal_id: &[u8; 16],
    now_ms: i64,
    internal_member: Option<&native_step_state::terminal::InternalBatchMemberVersioned>,
) -> Result<
    AppendedWithMember<native_step_state::terminal::InternalBatchMemberVersioned>,
    sqlx::Error,
> {
    append_with_member_inner::<native_step_state::terminal::InternalBatchMemberVersioned>(
        connection,
        function_id,
        batch,
        event,
        internal_id,
        now_ms,
        internal_member,
    )
    .await
}

async fn append_with_member_inner<M>(
    connection: &mut SqliteConnection,
    function_id: &str,
    batch: &Batch,
    event: &Value,
    internal_id: &[u8; 16],
    now_ms: i64,
    internal_member: Option<&M>,
) -> Result<AppendedWithMember<M>, sqlx::Error>
where
    M: serde::Serialize + serde::de::DeserializeOwned,
{
    if !batch.eligible(event) {
        return Ok(AppendedWithMember::Unbatched);
    }
    let Ok(key) = batch.key(event) else {
        eprintln!("inngest-service: function {function_id}: error evaluating batch key expression");
        return Ok(AppendedWithMember::Unbatched);
    };
    let event_text = event.to_string();
    let event_id = event.get("id").and_then(Value::as_str).unwrap_or_default();
    let open: Option<(String, i64)> = sqlx::query_as(
        "SELECT batch_id, event_bytes FROM native_batches WHERE function_id = ? AND batch_key = ?",
    )
    .bind(function_id)
    .bind(&key)
    .fetch_optional(&mut *connection)
    .await?;
    // The limits apply both to this encoding and to Go's, which escapes `<`,
    // `>` and `&` but writes whole numbers shorter: count the longer one.
    let escaped = native_step_state::go_json::go_json(event)
        .map_err(|_| sqlx::Error::Protocol("could not encode a batch event".into()))?;
    let size = i64::try_from(event_text.len().max(escaped.len()) + BATCH_ITEM_OVERHEAD)
        .unwrap_or(i64::MAX);
    let mut started = None;
    let mut target = None;
    if let Some((batch_id, bytes)) = open {
        let exists = sqlx::query(
            "SELECT source_provenance FROM native_batch_items WHERE batch_id = ? AND event_id = ?",
        )
        .bind(&batch_id)
        .bind(event_id)
        .fetch_optional(&mut *connection)
        .await?;
        // Go BatchItemExists.
        if let Some(row) = exists {
            let stored: Option<String> = row.try_get("source_provenance")?;
            let expected = internal_member
                .map(serde_json::to_string)
                .transpose()
                .map_err(|error| sqlx::Error::Protocol(error.to_string()))?;
            if stored != expected {
                return Err(sqlx::Error::Protocol(
                    "batch duplicate has different source provenance".into(),
                ));
            }
            return Ok(AppendedWithMember::Held { batch_id });
        }
        if bytes.saturating_add(size) > MAX_BATCH_EVENT_BYTES {
            started = Some(take::<M>(connection, &batch_id).await?);
        } else {
            target = Some(batch_id);
        }
    }
    let batch_id = match target {
        Some(batch_id) => batch_id,
        None => {
            // The first event of a batch schedules its timeout job.
            let batch_id = crate::intake::ulid_string(
                &crate::intake::random_ulid(now_ms)
                    .map_err(|_| sqlx::Error::Protocol("could not create a batch ID".into()))?,
            );
            sqlx::query(
                "INSERT INTO native_batches (batch_id, function_id, batch_key, fire_at_ms, event_bytes)
                 VALUES (?, ?, ?, ?, 0)",
            )
            .bind(&batch_id)
            .bind(function_id)
            .bind(&key)
            .bind(now_ms.saturating_add(batch.timeout_ms))
            .execute(&mut *connection)
            .await?;
            batch_id
        }
    };
    let provenance = internal_member
        .map(serde_json::to_string)
        .transpose()
        .map_err(|error| sqlx::Error::Protocol(error.to_string()))?;
    sqlx::query(
        "INSERT INTO native_batch_items (batch_id, seq, event_id, event_internal_id, event, source_provenance)
         VALUES (?, (SELECT COUNT(*) FROM native_batch_items WHERE batch_id = ?), ?, ?, ?, ?)",
    )
    .bind(&batch_id)
    .bind(&batch_id)
    .bind(event_id)
    .bind(internal_id.as_slice())
    .bind(&event_text)
    .bind(provenance)
    .execute(&mut *connection)
    .await?;
    sqlx::query("UPDATE native_batches SET event_bytes = event_bytes + ? WHERE batch_id = ?")
        .bind(size)
        .bind(&batch_id)
        .execute(&mut *connection)
        .await?;
    if started.is_none() {
        let count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM native_batch_items WHERE batch_id = ?")
                .bind(&batch_id)
                .fetch_one(&mut *connection)
                .await?;
        // Go BatchFull.
        if count >= batch.max_size {
            started = Some(take::<M>(connection, &batch_id).await?);
        }
    }
    Ok(match started {
        Some(started) => {
            let incoming_item_started = started
                .items
                .iter()
                .any(|item| item.internal_id.as_slice() == internal_id);
            AppendedWithMember::Started {
                held_batch_id: (!incoming_item_started).then_some(batch_id),
                started,
                incoming_item_started,
            }
        }
        None => AppendedWithMember::Held { batch_id },
    })
}

/// Go `StartExecution` + `RetrieveItems` + `DeleteKeys`: removes the batch and
/// returns its events in append order.
async fn take<M>(
    connection: &mut SqliteConnection,
    batch_id: &str,
) -> Result<Started<M>, sqlx::Error>
where
    M: serde::de::DeserializeOwned,
{
    let rows = sqlx::query(
        "SELECT event_internal_id, event, source_provenance FROM native_batch_items WHERE batch_id = ? ORDER BY seq",
    )
    .bind(batch_id)
    .fetch_all(&mut *connection)
    .await?;
    let mut items = Vec::with_capacity(rows.len());
    for row in rows {
        let internal_id: Vec<u8> = row.try_get("event_internal_id")?;
        let event: String = row.try_get("event")?;
        let source_provenance: Option<String> = row.try_get("source_provenance")?;
        let internal_member = source_provenance
            .as_deref()
            .map(serde_json::from_str::<M>)
            .transpose()
            .map_err(|error| sqlx::Error::Decode(Box::new(error)))?;
        items.push(Item {
            internal_id: internal_id
                .try_into()
                .map_err(|_| sqlx::Error::Protocol("invalid batch event ID".into()))?,
            event: serde_json::from_str(&event)
                .map_err(|error| sqlx::Error::Decode(Box::new(error)))?,
            internal_member,
        });
    }
    sqlx::query("DELETE FROM native_batch_items WHERE batch_id = ?")
        .bind(batch_id)
        .execute(&mut *connection)
        .await?;
    sqlx::query("DELETE FROM native_batches WHERE batch_id = ?")
        .bind(batch_id)
        .execute(&mut *connection)
        .await?;
    Ok(Started {
        id: batch_id.to_owned(),
        items,
    })
}

/// Go the batch timeout jobs: runs the function of every batch whose timeout
/// has passed at `now_ms`. Returns how many ran.
pub(crate) async fn fire_due(db: &SqlitePool, now_ms: i64) -> Result<usize, String> {
    let due: Vec<String> = sqlx::query_scalar(
        "SELECT batch_id FROM native_batches WHERE fire_at_ms <= ? ORDER BY fire_at_ms LIMIT ?",
    )
    .bind(now_ms)
    .bind(MAX_FIRES_PER_PASS as i64)
    .fetch_all(db)
    .await
    .map_err(|error| format!("could not read due batches: {error}"))?;
    let mut fired = 0;
    for batch_id in due {
        if fire_one(db, &batch_id, now_ms).await? {
            fired += 1;
        }
    }
    Ok(fired)
}

/// Inactive version-aware sibling of `fire_due`. It is deliberately not
/// selected by the service loop; callers must opt into the V4 member codec.
#[cfg(test)]
pub(crate) async fn fire_due_versioned(db: &SqlitePool, now_ms: i64) -> Result<usize, String> {
    let due: Vec<String> = sqlx::query_scalar(
        "SELECT batch_id FROM native_batches WHERE fire_at_ms <= ? ORDER BY fire_at_ms LIMIT ?",
    )
    .bind(now_ms)
    .bind(MAX_FIRES_PER_PASS as i64)
    .fetch_all(db)
    .await
    .map_err(|error| format!("could not read due batches: {error}"))?;
    let mut fired = 0;
    for batch_id in due {
        if fire_one_versioned(db, &batch_id, now_ms).await? {
            fired += 1;
        }
    }
    Ok(fired)
}

async fn fire_one(db: &SqlitePool, batch_id: &str, now_ms: i64) -> Result<bool, String> {
    let sql = |error: sqlx::Error| format!("batch {batch_id}: {error}");
    let mut connection = db.acquire().await.map_err(sql)?;
    let mut transaction = connection
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(sql)?;
    let function_id: Option<String> = sqlx::query_scalar(
        "SELECT function_id FROM native_batches WHERE batch_id = ? AND fire_at_ms <= ?",
    )
    .bind(batch_id)
    .bind(now_ms)
    .fetch_optional(&mut *transaction)
    .await
    .map_err(sql)?;
    // The batch started when it filled up.
    let Some(function_id) = function_id else {
        transaction.rollback().await.map_err(sql)?;
        return Ok(false);
    };
    let started =
        take::<native_step_state::terminal::InternalBatchMemberV1>(&mut transaction, batch_id)
            .await
            .map_err(sql)?;
    let fired =
        crate::intake::schedule_started_batch(&mut transaction, &function_id, started, now_ms)
            .await?;
    transaction.commit().await.map_err(sql)?;
    Ok(fired)
}

#[cfg(test)]
async fn fire_one_versioned(db: &SqlitePool, batch_id: &str, now_ms: i64) -> Result<bool, String> {
    let sql = |error: sqlx::Error| format!("batch {batch_id}: {error}");
    let mut connection = db.acquire().await.map_err(sql)?;
    let mut transaction = connection
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(sql)?;
    let function_id: Option<String> = sqlx::query_scalar(
        "SELECT function_id FROM native_batches WHERE batch_id = ? AND fire_at_ms <= ?",
    )
    .bind(batch_id)
    .bind(now_ms)
    .fetch_optional(&mut *transaction)
    .await
    .map_err(sql)?;
    let Some(function_id) = function_id else {
        transaction.rollback().await.map_err(sql)?;
        return Ok(false);
    };
    let started = take::<native_step_state::terminal::InternalBatchMemberVersioned>(
        &mut transaction,
        batch_id,
    )
    .await
    .map_err(sql)?;
    let scheduled = crate::intake::schedule_started_batch_with_receipt_versioned(
        &mut transaction,
        &function_id,
        started,
        now_ms,
    )
    .await
    .map_err(|error| format!("batch {batch_id}: {error}"))?;
    #[cfg(test)]
    if let Some(scheduled) = &scheduled {
        crate::operation_store::terminal_store::matcher::batch_v2::link_deferred_spans_after_take(
            &mut transaction,
            &scheduled.source_payload,
            &scheduled.run_id,
        )
        .await
        .map_err(|error| format!("batch {batch_id}: {error}"))?;
    }
    let fired = scheduled.is_some();
    transaction.commit().await.map_err(sql)?;
    Ok(fired)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::sqlite::SqlitePoolOptions;

    #[test]
    fn registration_follows_go_event_batch_config() {
        assert_eq!(parse(None), Ok(None));
        let accepted = json!({"key": "event.data.user", "maxSize": 10, "timeout": "5s", "if": "event.data.n > 1"});
        assert_eq!(parse(Some(&accepted)), Ok(Some(accepted.clone())));
        assert_eq!(
            parse(Some(&json!({"maxSize": 2.0, "timeout": "1s"}))),
            Ok(Some(json!({"maxSize": 2, "timeout": "1s"})))
        );
        let rejected = |value: Value| parse(Some(&value)).unwrap_err();
        rejected(json!({}));
        rejected(json!({"maxSize": 1, "timeout": "5s"}));
        rejected(json!({"maxSize": 2.5, "timeout": "5s"}));
        rejected(json!({"maxSize": "2", "timeout": "5s"}));
        rejected(json!({"maxSize": 5}));
        rejected(json!({"maxSize": 5, "timeout": "soon"}));
        rejected(json!({"maxSize": 5, "timeout": "999ms"}));
        // Go's time.ParseDuration has no day unit.
        rejected(json!({"maxSize": 5, "timeout": "1d"}));
        rejected(json!({"maxSize": 5, "timeout": 5}));
        rejected(json!({"maxSize": 5, "timeout": "5s", "key": 1}));
        rejected(json!({"maxSize": 5, "timeout": "5s", "key": "event.data."}));
        rejected(json!({"maxSize": 5, "timeout": "5s", "if": ""}));
        rejected(json!("5s"));
        // Go bounds no batch at registration; the run is capped here instead.
        let huge = parse(Some(&json!({"maxSize": 100_000, "timeout": "5s"}))).unwrap();
        assert_eq!(
            Batch::from_config(&huge.unwrap()).unwrap().max_size,
            MAX_SIZE - 1
        );
    }

    async fn pool() -> SqlitePool {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::raw_sql(sqlx::AssertSqlSafe(include_str!(
            "../native_migrations/000016_batches.sql"
        )))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::raw_sql(sqlx::AssertSqlSafe(include_str!(
            "../native_migrations/000028_internal_batch_provenance.sql"
        )))
        .execute(&pool)
        .await
        .unwrap();
        pool
    }

    fn event(id: &str, user: &str) -> Value {
        json!({"name": "a/b", "data": {"user": user}, "user": {}, "id": id, "ts": 1})
    }

    fn versioned_member(
        version: u32,
        generated_index: u16,
    ) -> native_step_state::terminal::InternalBatchMemberVersioned {
        use native_step_state::terminal::{
            InternalBatchMemberVersioned, TerminalProvenanceV1, TerminalProvenanceV2,
            TerminalProvenanceWire, TerminalStatus,
        };

        let provenance = match version {
            1 => TerminalProvenanceWire::V1(TerminalProvenanceV1 {
                v: 1,
                parent_run_id: "parent-run".into(),
                parent_outbox_id: 7,
                parent_source_sha256: "source-sha".into(),
                parent_schedule_sha256: "schedule-sha".into(),
                terminal_sha256: "terminal-sha".into(),
                status: TerminalStatus::Completed,
                generated_index: u8::try_from(generated_index).unwrap(),
                event_rowid: 11,
                external_event_id: "generated-event".into(),
                internal_event_id: "generated-internal".into(),
            }),
            2 => TerminalProvenanceWire::V2(TerminalProvenanceV2 {
                v: 2,
                parent_run_id: "parent-run".into(),
                parent_outbox_id: 7,
                parent_source_sha256: "source-sha".into(),
                parent_schedule_sha256: "schedule-sha".into(),
                terminal_sha256: "terminal-sha".into(),
                status: TerminalStatus::Completed,
                generated_index,
                event_rowid: 11,
                external_event_id: "generated-event".into(),
                internal_event_id: "generated-internal".into(),
            }),
            _ => panic!("unsupported test provenance version {version}"),
        };
        InternalBatchMemberVersioned {
            event_json: Some(format!("source-{version}-{generated_index}")),
            provenance: Some(provenance),
        }
    }

    async fn append_versioned_event(
        pool: &SqlitePool,
        config: &Batch,
        now: i64,
        id: &str,
        user: &str,
        member: Option<&native_step_state::terminal::InternalBatchMemberVersioned>,
    ) -> AppendedWithMember<native_step_state::terminal::InternalBatchMemberVersioned> {
        let mut connection = pool.acquire().await.unwrap();
        append_with_member_versioned(
            &mut connection,
            "fn",
            config,
            &event(id, user),
            &[id.len() as u8; 16],
            now,
            member,
        )
        .await
        .unwrap()
    }

    async fn append_event(
        pool: &SqlitePool,
        config: &Batch,
        now: i64,
        id: &str,
        user: &str,
    ) -> Appended {
        let mut connection = pool.acquire().await.unwrap();
        append(
            &mut connection,
            "fn",
            config,
            &event(id, user),
            &[id.len() as u8; 16],
            now,
        )
        .await
        .unwrap()
    }

    fn started(appended: Appended) -> Started {
        match appended {
            Appended::Started(started) => started,
            Appended::Held => panic!("held"),
            Appended::Unbatched => panic!("unbatched"),
        }
    }

    #[tokio::test]
    async fn a_batch_starts_when_it_is_full_with_its_events_in_order() {
        let pool = pool().await;
        let config = Batch::from_config(&json!({"maxSize": 3, "timeout": "10s"})).unwrap();
        assert!(matches!(
            append_event(&pool, &config, 1_000, "e1", "u").await,
            Appended::Held
        ));
        let public_provenance: Option<String> = sqlx::query_scalar(
            "SELECT source_provenance FROM native_batch_items WHERE event_id = 'e1'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(public_provenance, None);
        assert!(matches!(
            append_event(&pool, &config, 1_100, "e2", "u").await,
            Appended::Held
        ));
        // The same event ID again is not appended twice (Go BatchItemExists).
        assert!(matches!(
            append_event(&pool, &config, 1_150, "e2", "u").await,
            Appended::Held
        ));
        let full = started(append_event(&pool, &config, 1_200, "e3", "u").await);
        let ids: Vec<&str> = full
            .items
            .iter()
            .map(|i| i.event["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, ["e1", "e2", "e3"]);
        let open: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM native_batches")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(open, 0);
        // The next event starts a new batch with its own timeout.
        assert!(matches!(
            append_event(&pool, &config, 5_000, "e4", "u").await,
            Appended::Held
        ));
        let fire_at: i64 = sqlx::query_scalar("SELECT fire_at_ms FROM native_batches")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(fire_at, 15_000);
    }

    #[tokio::test]
    async fn started_batch_retains_ordered_internal_source_provenance() {
        let pool = pool().await;
        let config = Batch::from_config(&json!({"maxSize":2,"timeout":"5s"})).unwrap();
        let first = native_step_state::terminal::InternalBatchMemberV1 {
            event_json: Some("first-source".into()),
            provenance: None,
        };
        let mut connection = pool.acquire().await.unwrap();
        let first_outcome = append_with_member(
            &mut connection,
            "fn",
            &config,
            &event("first", "u"),
            &[1_u8; 16],
            1_800_000_000_000,
            Some(&first),
        )
        .await
        .unwrap();
        let AppendedWithMember::Held { batch_id } = first_outcome else {
            panic!("first item should be held");
        };
        let stored_first: String = sqlx::query_scalar(
            "SELECT source_provenance FROM native_batch_items WHERE event_id = 'first'",
        )
        .fetch_one(&mut *connection)
        .await
        .unwrap();
        assert_eq!(stored_first, serde_json::to_string(&first).unwrap());
        let second_outcome = append_with_member(
            &mut connection,
            "fn",
            &config,
            &event("second", "u"),
            &[2_u8; 16],
            1_800_000_000_001,
            None,
        )
        .await
        .unwrap();
        let AppendedWithMember::Started {
            started,
            incoming_item_started,
            held_batch_id,
        } = second_outcome
        else {
            panic!("second item should start the full batch");
        };
        assert!(incoming_item_started);
        assert_eq!(held_batch_id, None);
        assert_eq!(started.id, batch_id);
        assert_eq!(started.items.len(), 2);
        assert_eq!(started.items[0].event["id"], "first");
        assert_eq!(
            started.items[0]
                .internal_member
                .as_ref()
                .unwrap()
                .event_json
                .as_deref(),
            Some("first-source")
        );
        assert_eq!(started.items[1].event["id"], "second");
        assert!(started.items[1].internal_member.is_none());
        drop(connection);
        pool.close().await;
    }

    #[tokio::test]
    async fn versioned_members_keep_order_with_public_items_in_either_position() {
        for version in [1, 2] {
            for generated_first in [true, false] {
                let pool = pool().await;
                let config = Batch::from_config(&json!({"maxSize":3,"timeout":"5s"})).unwrap();
                let generated_index = if version == 2 { 256 } else { 17 };
                let member = versioned_member(version, generated_index);
                let expected_provenance = serde_json::to_string(&member).unwrap();
                let (generated_id, public_id) = if generated_first {
                    ("generated-first", "public-second")
                } else {
                    ("generated-second", "public-first")
                };

                let first = if generated_first {
                    append_versioned_event(&pool, &config, 1_000, generated_id, "u", Some(&member))
                        .await
                } else {
                    append_versioned_event(&pool, &config, 1_000, public_id, "u", None).await
                };
                assert!(matches!(first, AppendedWithMember::Held { .. }));
                let second = if generated_first {
                    append_versioned_event(&pool, &config, 1_001, public_id, "u", None).await
                } else {
                    append_versioned_event(&pool, &config, 1_001, generated_id, "u", Some(&member))
                        .await
                };
                assert!(matches!(second, AppendedWithMember::Held { .. }));

                let stored_generated: Option<String> = sqlx::query_scalar(
                    "SELECT source_provenance FROM native_batch_items WHERE event_id = ?",
                )
                .bind(generated_id)
                .fetch_one(&pool)
                .await
                .unwrap();
                let stored_public: Option<String> = sqlx::query_scalar(
                    "SELECT source_provenance FROM native_batch_items WHERE event_id = ?",
                )
                .bind(public_id)
                .fetch_one(&pool)
                .await
                .unwrap();
                assert_eq!(
                    stored_generated.as_deref(),
                    Some(expected_provenance.as_str())
                );
                assert_eq!(stored_public, None);

                let AppendedWithMember::Started {
                    started,
                    incoming_item_started,
                    held_batch_id,
                } = append_versioned_event(&pool, &config, 1_002, "last-public", "u", None).await
                else {
                    panic!("third item should take the full batch");
                };
                assert!(incoming_item_started);
                assert_eq!(held_batch_id, None);
                let ids: Vec<&str> = started
                    .items
                    .iter()
                    .map(|item| item.event["id"].as_str().unwrap())
                    .collect();
                let expected_ids = if generated_first {
                    [generated_id, public_id, "last-public"]
                } else {
                    [public_id, generated_id, "last-public"]
                };
                assert_eq!(ids, expected_ids);
                assert_eq!(
                    started.items[usize::from(!generated_first)]
                        .internal_member
                        .as_ref()
                        .map(serde_json::to_string)
                        .transpose()
                        .unwrap()
                        .as_deref(),
                    Some(expected_provenance.as_str())
                );
                assert!(
                    started.items[usize::from(generated_first)]
                        .internal_member
                        .is_none()
                );
                assert!(started.items[2].internal_member.is_none());
                if version == 2 {
                    let provenance = started.items[usize::from(!generated_first)]
                        .internal_member
                        .as_ref()
                        .unwrap()
                        .provenance
                        .as_ref()
                        .unwrap();
                    let native_step_state::terminal::TerminalProvenanceWire::V2(provenance) =
                        provenance
                    else {
                        panic!("V2 member should retain V2 provenance");
                    };
                    assert_eq!(provenance.generated_index, 256);
                }
                pool.close().await;
            }
        }
    }

    #[test]
    fn versioned_batch_member_rejects_unknown_fields_at_each_level() {
        use native_step_state::terminal::InternalBatchMemberVersioned;

        let valid = serde_json::to_value(versioned_member(2, 256)).unwrap();
        let decoded: InternalBatchMemberVersioned =
            serde_json::from_value(valid.clone()).expect("valid versioned member should decode");
        assert_eq!(serde_json::to_value(decoded).unwrap(), valid);

        let mut unknown_member_field = valid.clone();
        unknown_member_field
            .as_object_mut()
            .unwrap()
            .insert("unexpected_member_field".into(), json!(true));
        assert!(
            serde_json::from_value::<InternalBatchMemberVersioned>(unknown_member_field).is_err(),
            "unknown member field was accepted"
        );

        let mut unknown_provenance_field = valid;
        unknown_provenance_field["provenance"]
            .as_object_mut()
            .unwrap()
            .insert("unexpected_provenance_field".into(), json!(true));
        assert!(
            serde_json::from_value::<InternalBatchMemberVersioned>(unknown_provenance_field)
                .is_err(),
            "unknown nested provenance field was accepted"
        );
    }

    #[tokio::test]
    async fn malformed_versioned_provenance_rolls_back_overflow_append() {
        let pool = pool().await;
        let config = Batch::from_config(&json!({"maxSize":50,"timeout":"10s"})).unwrap();
        let big = "x".repeat(60 * 1024);
        let member = versioned_member(2, 256);
        assert!(matches!(
            append_versioned_event(&pool, &config, 1, "old", &big, Some(&member)).await,
            AppendedWithMember::Held { .. }
        ));
        let original: String = sqlx::query_scalar(
            "SELECT source_provenance FROM native_batch_items WHERE event_id = 'old'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await.unwrap();
        sqlx::query("UPDATE native_batch_items SET source_provenance = ? WHERE event_id = 'old'")
            .bind(r#"{"event_json":"bad","provenance":{"v":3}}"#)
            .execute(&mut *transaction)
            .await
            .unwrap();
        let result = append_with_member_versioned(
            &mut transaction,
            "fn",
            &config,
            &event("incoming", &big),
            &[9_u8; 16],
            2,
            None,
        )
        .await;
        assert!(matches!(result, Err(sqlx::Error::Decode(_))));
        transaction.rollback().await.unwrap();
        drop(connection);

        let restored: String = sqlx::query_scalar(
            "SELECT source_provenance FROM native_batch_items WHERE event_id = 'old'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM native_batch_items WHERE event_id = 'incoming'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let batch_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM native_batches WHERE function_id = 'fn'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(restored, original);
        assert_eq!(count, 0);
        assert_eq!(batch_count, 1);
    }

    #[tokio::test]
    async fn versioned_max_size_append_rolls_back_after_insert_then_decode_failure() {
        let pool = pool().await;
        let config = Batch::from_config(&json!({"maxSize":2,"timeout":"10s"})).unwrap();
        let member = versioned_member(2, 256);
        assert!(matches!(
            append_versioned_event(&pool, &config, 1, "old", "u", Some(&member)).await,
            AppendedWithMember::Held { .. }
        ));

        let original_batch: (String, String, String, i64, i64) = sqlx::query_as(
            "SELECT batch_id, function_id, batch_key, fire_at_ms, event_bytes FROM native_batches",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let original_items: Vec<(String, i64, String, Vec<u8>, String, Option<String>)> =
            sqlx::query_as(
                "SELECT batch_id, seq, event_id, event_internal_id, event, source_provenance
                 FROM native_batch_items ORDER BY batch_id, seq",
            )
            .fetch_all(&pool)
            .await
            .unwrap();
        assert_eq!(original_items.len(), 1);

        let incoming = event("incoming", "u");
        let incoming_text = incoming.to_string();
        let incoming_escaped = native_step_state::go_json::go_json(&incoming).unwrap();
        let incoming_bytes =
            i64::try_from(incoming_text.len().max(incoming_escaped.len()) + BATCH_ITEM_OVERHEAD)
                .unwrap();
        assert!(original_batch.4 + incoming_bytes <= MAX_BATCH_EVENT_BYTES);

        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await.unwrap();
        sqlx::query("UPDATE native_batch_items SET source_provenance = ? WHERE event_id = 'old'")
            .bind(r#"{"event_json":"bad","provenance":{"v":3}}"#)
            .execute(&mut *transaction)
            .await
            .unwrap();
        let result = append_with_member_versioned(
            &mut transaction,
            "fn",
            &config,
            &incoming,
            &[9_u8; 16],
            2,
            None,
        )
        .await;
        assert!(matches!(result, Err(sqlx::Error::Decode(_))));

        let inserted_in_transaction: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM native_batch_items WHERE batch_id = ? AND event_id = 'incoming'",
        )
        .bind(&original_batch.0)
        .fetch_one(&mut *transaction)
        .await
        .unwrap();
        assert_eq!(inserted_in_transaction, 1);
        let rows_in_transaction: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM native_batch_items WHERE batch_id = ?")
                .bind(&original_batch.0)
                .fetch_one(&mut *transaction)
                .await
                .unwrap();
        assert_eq!(rows_in_transaction, 2);
        let event_bytes_in_transaction: i64 =
            sqlx::query_scalar("SELECT event_bytes FROM native_batches WHERE batch_id = ?")
                .bind(&original_batch.0)
                .fetch_one(&mut *transaction)
                .await
                .unwrap();
        assert_eq!(
            event_bytes_in_transaction,
            original_batch.4 + incoming_bytes
        );

        transaction.rollback().await.unwrap();
        drop(connection);

        let restored_batch: (String, String, String, i64, i64) = sqlx::query_as(
            "SELECT batch_id, function_id, batch_key, fire_at_ms, event_bytes FROM native_batches",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let restored_items: Vec<(String, i64, String, Vec<u8>, String, Option<String>)> =
            sqlx::query_as(
                "SELECT batch_id, seq, event_id, event_internal_id, event, source_provenance
                 FROM native_batch_items ORDER BY batch_id, seq",
            )
            .fetch_all(&pool)
            .await
            .unwrap();
        assert_eq!(restored_batch, original_batch);
        assert_eq!(restored_items, original_items);
        pool.close().await;
    }

    #[tokio::test]
    async fn overflow_starts_the_old_batch_and_holds_the_incoming_identity() {
        let pool = pool().await;
        let config = Batch::from_config(&json!({"maxSize":50,"timeout":"10s"})).unwrap();
        let big = "x".repeat(60 * 1024);
        let first = append_versioned_event(&pool, &config, 1, "old", &big, None).await;
        let AppendedWithMember::Held {
            batch_id: old_batch_id,
        } = first
        else {
            panic!("first item should be held");
        };
        let AppendedWithMember::Started {
            started,
            incoming_item_started,
            held_batch_id,
        } = append_versioned_event(&pool, &config, 2, "incoming", &big, None).await
        else {
            panic!("overflow should start the old batch");
        };
        assert_eq!(started.id, old_batch_id);
        assert_eq!(
            started
                .items
                .iter()
                .map(|item| item.event["id"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["old"]
        );
        assert!(!incoming_item_started);
        let held_batch_id = held_batch_id.expect("incoming event should have a new open batch");
        assert_ne!(started.id, held_batch_id);
        let rows: Vec<(String, String)> =
            sqlx::query_as("SELECT batch_id, event_id FROM native_batch_items ORDER BY event_id")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(rows, [(held_batch_id, "incoming".into())]);
    }

    #[tokio::test]
    async fn keys_batch_separately_and_the_condition_skips_batching() {
        let pool = pool().await;
        let config = Batch::from_config(&json!({
            "maxSize": 2, "timeout": "10s", "key": "event.data.user", "if": "event.data.user != 'skip'"
        }))
        .unwrap();
        assert!(matches!(
            append_event(&pool, &config, 1, "e1", "u1").await,
            Appended::Held
        ));
        assert!(matches!(
            append_event(&pool, &config, 2, "e2", "u2").await,
            Appended::Held
        ));
        assert!(matches!(
            append_event(&pool, &config, 3, "e3", "skip").await,
            Appended::Unbatched
        ));
        let full = started(append_event(&pool, &config, 4, "e4", "u1").await);
        let ids: Vec<&str> = full
            .items
            .iter()
            .map(|i| i.event["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, ["e1", "e4"]);
        // A key that cannot be evaluated runs the event on its own.
        let broken =
            Batch::from_config(&json!({"maxSize": 2, "timeout": "10s", "key": "int('q')"}))
                .unwrap();
        assert!(matches!(
            append_event(&pool, &broken, 5, "e5", "u").await,
            Appended::Unbatched
        ));
    }

    #[tokio::test]
    async fn a_batch_that_would_outgrow_the_size_limit_starts_without_the_new_event() {
        let pool = pool().await;
        let config = Batch::from_config(&json!({"maxSize": 50, "timeout": "10s"})).unwrap();
        let big = "x".repeat(60 * 1024);
        assert!(matches!(
            append_event(&pool, &config, 1, "e1", &big).await,
            Appended::Held
        ));
        let first = started(append_event(&pool, &config, 2, "e2", &big).await);
        assert_eq!(first.items.len(), 1);
        // The event that did not fit opened the next batch.
        let open: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM native_batch_items")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(open, 1);
    }
}
