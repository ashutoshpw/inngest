//! Idempotent writes to the legacy-compatible function run history table.
//!
//! The caller owns the surrounding SQLite transaction. A lifecycle transition
//! can therefore persist its history row together with the state change it records.

use chrono::{DateTime, NaiveDateTime, TimeZone, Utc};
use native_step_state::{run_state::Identifier, schedule::ScheduleSource};
use serde::Serialize;
use serde_json::Value;
use sqlx::{Connection, Row, Sqlite, SqliteConnection, SqlitePool, Transaction};
use ulid::Ulid;
use uuid::Uuid;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HistoryType {
    FunctionScheduled,
    FunctionStarted,
    FunctionCompleted,
    FunctionFailed,
    FunctionCancelled,
    FunctionStatusUpdated,
    StepScheduled,
    StepStarted,
    StepCompleted,
    StepErrored,
    StepFailed,
    StepWaiting,
    StepSleeping,
    StepInvoking,
    FunctionSkipped,
}

impl HistoryType {
    fn as_str(self) -> &'static str {
        match self {
            Self::FunctionScheduled => "FunctionScheduled",
            Self::FunctionStarted => "FunctionStarted",
            Self::FunctionCompleted => "FunctionCompleted",
            Self::FunctionFailed => "FunctionFailed",
            Self::FunctionCancelled => "FunctionCancelled",
            Self::FunctionStatusUpdated => "FunctionStatusUpdated",
            Self::StepScheduled => "StepScheduled",
            Self::StepStarted => "StepStarted",
            Self::StepCompleted => "StepCompleted",
            Self::StepErrored => "StepErrored",
            Self::StepFailed => "StepFailed",
            Self::StepWaiting => "StepWaiting",
            Self::StepSleeping => "StepSleeping",
            Self::StepInvoking => "StepInvoking",
            Self::FunctionSkipped => "FunctionSkipped",
        }
    }
}

#[derive(Clone, Debug)]
pub struct HistoryFact {
    pub account_id: Uuid,
    pub workspace_id: Uuid,
    pub function_id: Uuid,
    pub function_version: i64,
    pub run_id: Ulid,
    pub event_id: Ulid,
    pub batch_id: Option<Ulid>,
    pub group_id: Option<Uuid>,
    pub idempotency_key: String,
    pub kind: HistoryType,
    pub attempt: i64,
    pub latency_ms: Option<i64>,
    pub step_name: Option<String>,
    pub step_id: Option<String>,
    pub step_type: Option<String>,
    pub url: Option<String>,
    pub cancel_request: Option<Value>,
    pub sleep: Option<HistorySleep>,
    pub wait_for_event: Option<HistoryWaitForEvent>,
    pub wait_result: Option<HistoryWaitResult>,
    pub invoke_function: Option<HistoryInvokeFunction>,
    pub invoke_function_result: Option<HistoryInvokeFunctionResult>,
    pub result: Option<HistoryResult>,
}

#[derive(Clone, Debug, Serialize)]
pub struct HistorySleep {
    pub until: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct HistoryWaitForEvent {
    pub event_name: String,
    pub expression: Option<String>,
    pub timeout: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct HistoryWaitResult {
    pub event_id: Option<String>,
    pub timeout: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct HistoryInvokeFunction {
    pub correlation_id: String,
    pub event_id: String,
    pub function_id: String,
    pub timeout: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct HistoryInvokeFunctionResult {
    pub event_id: Option<String>,
    pub run_id: Option<String>,
    pub timeout: bool,
}

/// Field order and names match Go's `history.Result` JSON encoding.
#[derive(Clone, Debug, Serialize)]
pub struct HistoryResult {
    #[serde(rename = "response_duration_ms")]
    pub duration_ms: i64,
    pub error_code: Option<String>,
    pub framework: Option<String>,
    pub response_headers: Option<std::collections::BTreeMap<String, Vec<String>>>,
    pub output: String,
    pub raw_output: Value,
    pub platform: Option<String>,
    pub sdk_language: String,
    pub sdk_version: String,
    #[serde(rename = "response_size_bytes")]
    pub size_bytes: i64,
    pub stack: Option<Vec<std::collections::BTreeMap<String, Value>>>,
}

/// Builds the shared identity fields from the immutable schedule source and
/// exact queue item metadata. Callers fill in operation-specific step/result
/// facts after this has verified the tenant and run binding.
pub(crate) fn fact_from_source_item(
    source: &ScheduleSource,
    identifier: &Identifier,
    attempt: i64,
    group_id: Option<&str>,
    kind: HistoryType,
) -> Result<HistoryFact, String> {
    let identity = source.identity();
    if identifier.run_id != identity.run_id
        || identifier.function_id != identity.function_id
        || identifier.function_version != i64::from(source.function().version)
        || identifier.event_id != *source.internal_event_id()
        || identifier.account_id != identity.account_id
        || identifier.env_id != identity.env_id
        || identifier.app_id != identity.app_id
        || attempt < 0
    {
        return Err("history item does not match retained schedule identity".to_owned());
    }
    let mut fact = fact_from_identifier(identifier, attempt, group_id, kind)?;
    let source_batch = match source {
        ScheduleSource::PublicV1(public) => public.batch.as_ref().map(|batch| batch.id.as_str()),
        ScheduleSource::InternalV2(_) => None,
    }
    .map(|value| Ulid::from_string(value).map_err(|error| format!("invalid batch ID: {error}")))
    .transpose()?;
    match (source_batch, fact.batch_id) {
        (Some(source), Some(item)) if source != item => {
            return Err("history batch ID does not match retained schedule".to_owned());
        }
        // V1 queue identifiers omit batch_id too. The retained schedule is
        // authoritative when it has a batch; a queue-only batch is invalid.
        (Some(source), _) => fact.batch_id = Some(source),
        (None, Some(_)) => {
            return Err("history item has a batch ID absent from retained schedule".to_owned());
        }
        (None, None) => {}
    }
    Ok(fact)
}

pub(crate) fn fact_from_identifier(
    identifier: &Identifier,
    attempt: i64,
    group_id: Option<&str>,
    kind: HistoryType,
) -> Result<HistoryFact, String> {
    if attempt < 0 {
        return Err("history attempt must be non-negative".to_owned());
    }
    let parse_ulid = |value: &str, field: &str| {
        Ulid::from_string(value).map_err(|error| format!("invalid {field}: {error}"))
    };
    let group_id = group_id.and_then(|group| Uuid::parse_str(group).ok());
    let batch_id = identifier
        .batch_id
        .as_deref()
        .map(|value| parse_ulid(value, "history batch ID"))
        .transpose()?;
    Ok(HistoryFact {
        account_id: Uuid::parse_str(&identifier.account_id)
            .map_err(|error| format!("invalid account ID: {error}"))?,
        workspace_id: Uuid::parse_str(&identifier.env_id)
            .map_err(|error| format!("invalid workspace ID: {error}"))?,
        function_id: Uuid::parse_str(&identifier.function_id)
            .map_err(|error| format!("invalid function ID: {error}"))?,
        function_version: identifier.function_version,
        run_id: parse_ulid(&identifier.run_id, "history run ID")?,
        event_id: parse_ulid(&identifier.event_id, "history event ID")?,
        batch_id,
        group_id,
        idempotency_key: format!(
            "{}:{}",
            identifier.function_id,
            if identifier.key.is_empty() {
                identifier.run_id.as_str()
            } else {
                identifier.key.as_str()
            }
        ),
        kind,
        attempt,
        latency_ms: None,
        step_name: None,
        step_id: None,
        step_type: None,
        url: None,
        cancel_request: None,
        sleep: None,
        wait_for_event: None,
        wait_result: None,
        invoke_function: None,
        invoke_function_result: None,
        result: None,
    })
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct PersistedFact {
    account_id: String,
    workspace_id: String,
    function_id: String,
    function_version: i64,
    run_id: Vec<u8>,
    event_id: Vec<u8>,
    batch_id: Option<Vec<u8>>,
    group_id: Option<String>,
    idempotency_key: String,
    kind: String,
    attempt: i64,
    latency_ms: Option<i64>,
    step_name: Option<String>,
    step_id: Option<String>,
    step_type: Option<String>,
    url: Option<String>,
    cancel_request: Option<String>,
    sleep: Option<String>,
    wait_for_event: Option<String>,
    wait_result: Option<String>,
    invoke_function: Option<String>,
    invoke_function_result: Option<String>,
    result: Option<String>,
}

impl HistoryFact {
    fn persisted(&self) -> Result<PersistedFact, String> {
        if self.function_version < 0 || self.attempt < 0 {
            return Err("history function version and attempt must be non-negative".to_owned());
        }
        Ok(PersistedFact {
            account_id: self.account_id.to_string(),
            workspace_id: self.workspace_id.to_string(),
            function_id: self.function_id.to_string(),
            function_version: self.function_version,
            run_id: self.run_id.to_bytes().to_vec(),
            event_id: self.event_id.to_bytes().to_vec(),
            batch_id: self.batch_id.map(|id| id.to_bytes().to_vec()),
            group_id: self.group_id.map(|id| id.to_string()),
            idempotency_key: self.idempotency_key.clone(),
            kind: self.kind.as_str().to_owned(),
            attempt: self.attempt,
            latency_ms: self.latency_ms,
            step_name: self.step_name.clone(),
            step_id: self.step_id.clone(),
            step_type: self.step_type.clone(),
            url: self.url.clone(),
            cancel_request: json_text(&self.cancel_request)?,
            sleep: json_text(&self.sleep)?,
            wait_for_event: json_text(&self.wait_for_event)?,
            wait_result: json_text(&self.wait_result)?,
            invoke_function: json_text(&self.invoke_function)?,
            invoke_function_result: json_text(&self.invoke_function_result)?,
            result: json_text(&self.result)?,
        })
    }
}

fn json_text<T: Serialize>(value: &Option<T>) -> Result<Option<String>, String> {
    serde_json::to_string(value)
        .map(Some)
        .map_err(|error| format!("could not serialize history JSON field: {error}"))
}

/// Inserts a history row once, or returns the original ULID for an exact replay.
///
/// The caller must pass a stable operation key for the lifecycle fact and keep
/// this call in the same transaction as the state change it records. A replay
/// with the same operation key but any changed tenant or row fact is rejected.
pub async fn write_history_in(
    transaction: &mut Transaction<'_, Sqlite>,
    operation_key: &str,
    fact: &HistoryFact,
) -> Result<Ulid, String> {
    write_history_on_connection(transaction, operation_key, fact).await
}

/// Writes through an existing SQL connection. The caller must own an active
/// transaction; terminal projection uses this to keep history and finish rows
/// in the same commit.
pub(crate) async fn write_history_on_connection(
    connection: &mut SqliteConnection,
    operation_key: &str,
    fact: &HistoryFact,
) -> Result<Ulid, String> {
    write_history_with_id(connection, operation_key, fact, Ulid::new()).await
}

/// Writes one lifecycle fact in its own short SQLite transaction. Use
/// `write_history_in` when the associated state transition already owns a
/// transaction; this wrapper is for idempotent projections after an external
/// Valkey effect has been accepted.
pub async fn write_history(
    pool: &SqlitePool,
    operation_key: &str,
    fact: &HistoryFact,
) -> Result<Ulid, String> {
    let mut connection = pool
        .acquire()
        .await
        .map_err(|error| format!("could not acquire history connection: {error}"))?;
    let mut transaction = connection
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|error| format!("could not begin history transaction: {error}"))?;
    let id = write_history_in(&mut transaction, operation_key, fact).await?;
    transaction
        .commit()
        .await
        .map_err(|error| format!("could not commit history transaction: {error}"))?;
    Ok(id)
}

async fn write_history_with_id(
    connection: &mut SqliteConnection,
    operation_key: &str,
    fact: &HistoryFact,
    id: Ulid,
) -> Result<Ulid, String> {
    if operation_key.trim().is_empty() || operation_key.len() > 512 {
        return Err("history operation key must contain 1 to 512 bytes".to_owned());
    }
    let expected = fact.persisted()?;
    let run_started_at = sqlite_time(fact.run_id.timestamp_ms())?;
    let created_at = sqlite_time(id.timestamp_ms())?;

    let result = sqlx::query(
        "INSERT INTO history (
            id, created_at, run_started_at, function_id, function_version, run_id,
            event_id, batch_id, group_id, idempotency_key, type, attempt,
            latency_ms, step_name, step_id, url, cancel_request, sleep,
            wait_for_event, wait_result, invoke_function, invoke_function_result,
            result, step_type, operation_key, account_id, workspace_id
         ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT DO NOTHING",
    )
    .bind(id.to_bytes().to_vec())
    .bind(&created_at)
    .bind(&run_started_at)
    .bind(&expected.function_id)
    .bind(expected.function_version)
    .bind(&expected.run_id)
    .bind(&expected.event_id)
    .bind(&expected.batch_id)
    .bind(&expected.group_id)
    .bind(&expected.idempotency_key)
    .bind(&expected.kind)
    .bind(expected.attempt)
    .bind(expected.latency_ms)
    .bind(&expected.step_name)
    .bind(&expected.step_id)
    .bind(&expected.url)
    .bind(&expected.cancel_request)
    .bind(&expected.sleep)
    .bind(&expected.wait_for_event)
    .bind(&expected.wait_result)
    .bind(&expected.invoke_function)
    .bind(&expected.invoke_function_result)
    .bind(&expected.result)
    .bind(&expected.step_type)
    .bind(operation_key)
    .bind(&expected.account_id)
    .bind(&expected.workspace_id)
    .execute(&mut *connection)
    .await
    .map_err(|error| format!("could not insert history row: {error}"))?;

    if result.rows_affected() == 1 {
        return Ok(id);
    }

    load_replayed_history(connection, operation_key, &expected, &run_started_at).await
}

fn sqlite_time(timestamp_ms: u64) -> Result<String, String> {
    let timestamp_ms =
        i64::try_from(timestamp_ms).map_err(|_| "history timestamp is out of range".to_owned())?;
    let timestamp = DateTime::<Utc>::from_timestamp_millis(timestamp_ms)
        .ok_or_else(|| "history timestamp is out of range".to_owned())?;
    Ok(timestamp.format("%Y-%m-%d %H:%M:%S%.3f").to_string())
}

fn parse_sqlite_time_ms(value: &str) -> Option<u64> {
    let naive = ["%Y-%m-%d %H:%M:%S%.3f", "%Y-%m-%d %H:%M:%S%.f"]
        .iter()
        .find_map(|format| NaiveDateTime::parse_from_str(value, format).ok())
        .map(|timestamp| Utc.from_utc_datetime(&timestamp).timestamp_millis())
        .and_then(|timestamp| u64::try_from(timestamp).ok());
    naive.or_else(|| {
        ["%Y-%m-%dT%H:%M:%S%.fZ", "%Y-%m-%dT%H:%M:%S%.f%:z"]
            .iter()
            .find_map(|format| {
                DateTime::parse_from_str(value, format)
                    .ok()
                    .and_then(|timestamp| u64::try_from(timestamp.timestamp_millis()).ok())
            })
    })
}

async fn load_replayed_history(
    connection: &mut SqliteConnection,
    operation_key: &str,
    expected: &PersistedFact,
    run_started_at: &str,
) -> Result<Ulid, String> {
    let row = sqlx::query(
        "SELECT id, created_at, run_started_at, function_id, function_version, run_id,
                event_id, batch_id, group_id, idempotency_key, type, attempt,
                latency_ms, step_name, step_id, url, cancel_request, sleep,
                wait_for_event, wait_result, invoke_function, invoke_function_result,
                result, step_type, account_id, workspace_id
         FROM history WHERE operation_key = ?",
    )
    .bind(operation_key)
    .fetch_optional(&mut *connection)
    .await
    .map_err(|error| format!("could not read replayed history row: {error}"))?
    .ok_or_else(|| "history insert conflicted without a matching operation key".to_owned())?;

    let stored_id = row
        .try_get::<Vec<u8>, _>("id")
        .map_err(|error| format!("stored history ID is invalid: {error}"))?;
    let stored_id = <[u8; 16]>::try_from(stored_id.as_slice())
        .map(Ulid::from_bytes)
        .map_err(|_| "stored history ID is not a ULID".to_owned())?;
    let stored_created_at: String = row
        .try_get("created_at")
        .map_err(|error| format!("stored history timestamp is invalid: {error}"))?;
    if parse_sqlite_time_ms(&stored_created_at) != Some(stored_id.timestamp_ms()) {
        return Err("stored history ID and created_at timestamp disagree".to_owned());
    }

    let stored = persisted_fact_from_row(&row)?;
    let stored_run_started_at: String = row
        .try_get("run_started_at")
        .map_err(|error| format!("stored history run timestamp is invalid: {error}"))?;
    if stored != *expected || stored_run_started_at != run_started_at {
        return Err("history operation key was replayed with different lifecycle facts".to_owned());
    }
    Ok(stored_id)
}

fn persisted_fact_from_row(row: &sqlx::sqlite::SqliteRow) -> Result<PersistedFact, String> {
    macro_rules! field {
        ($name:literal, $description:literal) => {
            row.try_get($name).map_err(|error| {
                format!(
                    concat!("stored history ", $description, " is invalid: {}"),
                    error
                )
            })?
        };
    }

    Ok(PersistedFact {
        account_id: field!("account_id", "account"),
        workspace_id: field!("workspace_id", "workspace"),
        function_id: field!("function_id", "function"),
        function_version: field!("function_version", "function version"),
        run_id: field!("run_id", "run ID"),
        event_id: field!("event_id", "event ID"),
        batch_id: field!("batch_id", "batch ID"),
        group_id: field!("group_id", "group ID"),
        idempotency_key: field!("idempotency_key", "idempotency key"),
        kind: field!("type", "type"),
        attempt: field!("attempt", "attempt"),
        latency_ms: field!("latency_ms", "latency"),
        step_name: field!("step_name", "step name"),
        step_id: field!("step_id", "step ID"),
        step_type: field!("step_type", "step type"),
        url: field!("url", "URL"),
        cancel_request: field!("cancel_request", "cancellation"),
        sleep: field!("sleep", "sleep"),
        wait_for_event: field!("wait_for_event", "wait"),
        wait_result: field!("wait_result", "wait result"),
        invoke_function: field!("invoke_function", "invoke"),
        invoke_function_result: field!("invoke_function_result", "invoke result"),
        result: field!("result", "result"),
    })
}

#[cfg(test)]
mod tests {
    use super::{
        HistoryFact, HistoryResult, HistoryType, json_text, parse_sqlite_time_ms, write_history_in,
        write_history_with_id,
    };
    use native_step_state::run_state::Identifier;
    use sqlx::sqlite::SqlitePoolOptions;
    use uuid::Uuid;

    async fn database() -> sqlx::SqlitePool {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&pool).await.unwrap();
        pool
    }

    #[test]
    fn metadata_idempotency_falls_back_to_run_id_when_config_key_is_empty() {
        let identifier = Identifier {
            run_id: "01J7Y9W6GQ0000000000000000".to_owned(),
            function_id: "018f76f2-4c61-7b11-8c75-f4305d1cd103".to_owned(),
            function_version: 7,
            event_id: "01J7Y9W6GQ0000000000000001".to_owned(),
            account_id: "018f76f2-4c61-7b11-8c75-f4305d1cd101".to_owned(),
            env_id: "018f76f2-4c61-7b11-8c75-f4305d1cd102".to_owned(),
            app_id: "018f76f2-4c61-7b11-8c75-f4305d1cd105".to_owned(),
            ..Identifier::default()
        };
        let fact = super::fact_from_identifier(&identifier, 0, None, HistoryType::FunctionStarted)
            .unwrap();
        assert_eq!(
            fact.idempotency_key,
            format!("{}:{}", identifier.function_id, identifier.run_id)
        );
    }

    fn fact() -> HistoryFact {
        HistoryFact {
            account_id: Uuid::parse_str("018f76f2-4c61-7b11-8c75-f4305d1cd101").unwrap(),
            workspace_id: Uuid::parse_str("018f76f2-4c61-7b11-8c75-f4305d1cd102").unwrap(),
            function_id: Uuid::parse_str("018f76f2-4c61-7b11-8c75-f4305d1cd103").unwrap(),
            function_version: 7,
            run_id: ulid::Ulid::new(),
            event_id: ulid::Ulid::new(),
            batch_id: None,
            group_id: Some(Uuid::parse_str("018f76f2-4c61-7b11-8c75-f4305d1cd104").unwrap()),
            idempotency_key: "run-idempotency-key".to_owned(),
            kind: HistoryType::StepCompleted,
            attempt: 2,
            latency_ms: Some(19),
            step_name: Some("persisted step".to_owned()),
            step_id: Some("step-id".to_owned()),
            step_type: Some("Step".to_owned()),
            url: Some("https://example.test/step".to_owned()),
            cancel_request: None,
            sleep: None,
            wait_for_event: None,
            wait_result: None,
            invoke_function: None,
            invoke_function_result: None,
            result: Some(HistoryResult {
                duration_ms: 19,
                error_code: None,
                framework: None,
                response_headers: None,
                output: "{\"value\":1}".to_owned(),
                raw_output: serde_json::json!({"value": 1}),
                platform: None,
                sdk_language: "ts".to_owned(),
                sdk_version: "3.0.0".to_owned(),
                size_bytes: 11,
                stack: None,
            }),
        }
    }

    #[tokio::test]
    async fn replay_returns_original_ulid_and_keeps_go_timestamp_contract() {
        let pool = database().await;
        let fact = fact();
        let mut tx = pool.begin().await.unwrap();
        let first = write_history_in(&mut tx, "run:step:step-id:attempt:2", &fact)
            .await
            .unwrap();
        tx.commit().await.unwrap();

        let mut tx = pool.begin().await.unwrap();
        let replay = write_history_in(&mut tx, "run:step:step-id:attempt:2", &fact)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        assert_eq!(replay, first);

        let (created_at, run_started_at, id, count): (String, String, Vec<u8>, i64) =
            sqlx::query_as(
                "SELECT created_at, run_started_at, id,
                        (SELECT COUNT(*) FROM history WHERE operation_key = ?)
                 FROM history WHERE operation_key = ?",
            )
            .bind("run:step:step-id:attempt:2")
            .bind("run:step:step-id:attempt:2")
            .fetch_one(&pool)
            .await
            .unwrap();
        let persisted_id = ulid::Ulid::from_bytes(id.try_into().unwrap());
        assert_eq!(persisted_id, first);
        assert_eq!(
            parse_sqlite_time_ms(&created_at),
            Some(first.timestamp_ms())
        );
        assert_eq!(
            parse_sqlite_time_ms(&run_started_at),
            Some(fact.run_id.timestamp_ms())
        );
        assert_eq!(count, 1);
        let null_json: (String, String, String, String, String, String) = sqlx::query_as(
            "SELECT cancel_request, sleep, wait_for_event, wait_result,
                    invoke_function, invoke_function_result
             FROM history WHERE operation_key = ?",
        )
        .bind("run:step:step-id:attempt:2")
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            null_json,
            (
                "null".into(),
                "null".into(),
                "null".into(),
                "null".into(),
                "null".into(),
                "null".into()
            )
        );
    }

    #[tokio::test]
    async fn replay_rejects_changed_or_tampered_canonical_facts() {
        let pool = database().await;
        let fact = fact();
        let mut tx = pool.begin().await.unwrap();
        write_history_in(&mut tx, "function:run:scheduled", &fact)
            .await
            .unwrap();
        tx.commit().await.unwrap();

        let mut changed = fact.clone();
        changed.account_id = Uuid::new_v4();
        let mut tx = pool.begin().await.unwrap();
        let error = write_history_in(&mut tx, "function:run:scheduled", &changed)
            .await
            .unwrap_err();
        assert!(error.contains("different lifecycle facts"));
        tx.rollback().await.unwrap();

        sqlx::query("UPDATE history SET account_id = ? WHERE operation_key = ?")
            .bind(Uuid::new_v4().to_string())
            .bind("function:run:scheduled")
            .execute(&pool)
            .await
            .unwrap();
        let mut tx = pool.begin().await.unwrap();
        assert!(
            write_history_in(&mut tx, "function:run:scheduled", &fact)
                .await
                .is_err()
        );
        tx.rollback().await.unwrap();
    }

    #[tokio::test]
    async fn rollback_leaves_operation_key_available_for_replay() {
        let pool = database().await;
        let fact = fact();
        let mut tx = pool.begin().await.unwrap();
        write_history_in(&mut tx, "run:attempt:1", &fact)
            .await
            .unwrap();
        tx.rollback().await.unwrap();

        let remaining: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM history WHERE operation_key = 'run:attempt:1'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(remaining, 0);

        let mut tx = pool.begin().await.unwrap();
        let id = write_history_in(&mut tx, "run:attempt:1", &fact)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        let remaining: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM history WHERE operation_key = 'run:attempt:1'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(remaining, 1);
        assert!(json_text(&fact.result).unwrap().is_some());
        assert_ne!(id, ulid::Ulid::nil());
    }

    #[test]
    fn result_json_uses_go_field_order_and_null_omissions() {
        let result = HistoryResult {
            duration_ms: 4,
            error_code: None,
            framework: None,
            response_headers: None,
            output: "ok".to_owned(),
            raw_output: serde_json::json!({"value": 1}),
            platform: None,
            sdk_language: String::new(),
            sdk_version: String::new(),
            size_bytes: 12,
            stack: None,
        };
        assert_eq!(
            serde_json::to_string(&result).unwrap(),
            r#"{"response_duration_ms":4,"error_code":null,"framework":null,"response_headers":null,"output":"ok","raw_output":{"value":1},"platform":null,"sdk_language":"","sdk_version":"","response_size_bytes":12,"stack":null}"#
        );
    }

    #[tokio::test]
    async fn created_at_order_follows_the_stable_ulid_millisecond() {
        let pool = database().await;
        let later_id = ulid::Ulid::from_parts(1_800_000_000_002, 2);
        let earlier_id = ulid::Ulid::from_parts(1_800_000_000_001, 1);
        let fact = fact();

        let mut tx = pool.begin().await.unwrap();
        assert_eq!(
            write_history_with_id(&mut tx, "history:later", &fact, later_id)
                .await
                .unwrap(),
            later_id
        );
        assert_eq!(
            write_history_with_id(&mut tx, "history:earlier", &fact, earlier_id)
                .await
                .unwrap(),
            earlier_id
        );
        tx.commit().await.unwrap();

        let ids: Vec<Vec<u8>> =
            sqlx::query_scalar("SELECT id FROM history ORDER BY created_at ASC")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(
            ids.into_iter()
                .map(|bytes| ulid::Ulid::from_bytes(bytes.try_into().unwrap()))
                .collect::<Vec<_>>(),
            vec![earlier_id, later_id]
        );
    }
}
