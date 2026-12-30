//! Transaction-scoped persistence for accepted events and scheduled runs.
//!
//! The caller owns the connection and transaction. Repository operations never
//! commit, so event rows, flow reservations, run rows, and immutable native
//! schedule sources share one atomic acceptance boundary.

use std::{error::Error, fmt};

use native_step_state::schedule::{ScheduleSource, VersionedScheduleSource};
use sha2::{Digest, Sha256};

#[derive(Debug)]
pub(crate) enum EventRunRepositoryError {
    Sql {
        operation: &'static str,
        source: sqlx::Error,
    },
    InvalidSource(&'static str),
}

impl EventRunRepositoryError {
    pub(crate) fn sql(operation: &'static str, source: sqlx::Error) -> Self {
        Self::Sql { operation, source }
    }
}

impl fmt::Display for EventRunRepositoryError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sql { operation, source } => write!(formatter, "{operation}: {source}"),
            Self::InvalidSource(reason) => write!(formatter, "invalid scheduled source: {reason}"),
        }
    }
}

impl Error for EventRunRepositoryError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Sql { source, .. } => Some(source),
            Self::InvalidSource(_) => None,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct EventRow {
    pub internal_id: [u8; 16],
    pub received_at_ms: i64,
    pub event_id: String,
    pub event_name: String,
    pub event_data: String,
    pub event_user: String,
    pub event_v: Option<String>,
    pub event_ts_ms: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct FunctionEventReservation {
    pub account_id: String,
    pub workspace_id: String,
    pub function_id: String,
    pub event_id: String,
    pub run_id: [u8; 16],
    pub created_at_ms: i64,
    pub expires_at_ms: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct EventBatchRow {
    pub id: String,
    pub account_id: String,
    pub workspace_id: String,
    pub app_id: String,
    pub function_id: String,
    pub run_id: String,
    pub started_at_ms: i64,
    pub executed_at_ms: i64,
    pub event_ids: Vec<u8>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ScheduledRunRow {
    pub account_id: String,
    pub workspace_id: String,
    pub app_id: String,
    pub function_id: String,
    pub function_version: i64,
    pub run_id: [u8; 16],
    pub event_internal_id: [u8; 16],
    pub batch_id: Option<[u8; 16]>,
    pub original_run_id: Option<[u8; 16]>,
    pub cron: Option<String>,
    pub available_at_ms: i64,
    /// Exact canonical source bytes; repository code must not regenerate them.
    pub source_payload: String,
    /// Optional versioned witness prepared with an inactive V4 source.
    pub prepared_payload: Option<String>,
    pub prepared_sha256: Option<String>,
    pub batch: Option<EventBatchRow>,
}

/// Shared contract used by the active SQLite intake path and PostgreSQL
/// contract tests. Each method participates in the caller's transaction.
#[allow(async_fn_in_trait)]
pub(crate) trait EventRunSchedulingRepository {
    type Connection;

    async fn insert_event(
        &self,
        connection: &mut Self::Connection,
        row: &EventRow,
    ) -> Result<i64, EventRunRepositoryError>;

    async fn prune_expired_function_events(
        &self,
        connection: &mut Self::Connection,
        now_ms: i64,
    ) -> Result<(), EventRunRepositoryError>;

    async fn reserve_function_event(
        &self,
        connection: &mut Self::Connection,
        reservation: &FunctionEventReservation,
    ) -> Result<bool, EventRunRepositoryError>;

    async fn release_function_event(
        &self,
        connection: &mut Self::Connection,
        account_id: &str,
        workspace_id: &str,
        function_id: &str,
        event_id: &str,
    ) -> Result<(), EventRunRepositoryError>;

    async fn persist_scheduled_run(
        &self,
        connection: &mut Self::Connection,
        run: &ScheduledRunRow,
    ) -> Result<(), EventRunRepositoryError>;
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct SqliteEventRunRepository;

impl EventRunSchedulingRepository for SqliteEventRunRepository {
    type Connection = sqlx::SqliteConnection;

    async fn insert_event(
        &self,
        connection: &mut Self::Connection,
        row: &EventRow,
    ) -> Result<i64, EventRunRepositoryError> {
        let inserted = sqlx::query(
            "INSERT INTO events
             (internal_id, received_at, event_id, event_name, event_data, event_user, event_v, event_ts)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(row.internal_id.as_slice())
        .bind(crate::intake::sqlite_timestamp(row.received_at_ms))
        .bind(&row.event_id)
        .bind(&row.event_name)
        .bind(&row.event_data)
        .bind(&row.event_user)
        .bind(&row.event_v)
        .bind(crate::intake::sqlite_timestamp(row.event_ts_ms))
        .execute(&mut *connection)
        .await
        .map_err(|error| EventRunRepositoryError::sql("insert accepted event", error))?;
        Ok(inserted.last_insert_rowid())
    }

    async fn prune_expired_function_events(
        &self,
        connection: &mut Self::Connection,
        now_ms: i64,
    ) -> Result<(), EventRunRepositoryError> {
        sqlx::query(
            "DELETE FROM native_function_event_dedupe
             WHERE rowid IN (
                 SELECT rowid FROM native_function_event_dedupe
                 WHERE expires_at_ms < ? ORDER BY expires_at_ms LIMIT 256
             )",
        )
        .bind(now_ms)
        .execute(&mut *connection)
        .await
        .map_err(|error| {
            EventRunRepositoryError::sql("prune function event reservations", error)
        })?;
        Ok(())
    }

    async fn reserve_function_event(
        &self,
        connection: &mut Self::Connection,
        reservation: &FunctionEventReservation,
    ) -> Result<bool, EventRunRepositoryError> {
        let result = sqlx::query(
            "INSERT INTO native_function_event_dedupe
             (account_id, workspace_id, function_id, event_id, run_id, created_at_ms, expires_at_ms)
             VALUES (?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT (account_id, workspace_id, function_id, event_id) DO UPDATE SET
               run_id = excluded.run_id,
               created_at_ms = excluded.created_at_ms,
               expires_at_ms = excluded.expires_at_ms
             WHERE native_function_event_dedupe.expires_at_ms < excluded.created_at_ms",
        )
        .bind(&reservation.account_id)
        .bind(&reservation.workspace_id)
        .bind(&reservation.function_id)
        .bind(&reservation.event_id)
        .bind(reservation.run_id.as_slice())
        .bind(reservation.created_at_ms)
        .bind(reservation.expires_at_ms)
        .execute(&mut *connection)
        .await
        .map_err(|error| EventRunRepositoryError::sql("reserve function event", error))?;
        Ok(result.rows_affected() == 1)
    }

    async fn release_function_event(
        &self,
        connection: &mut Self::Connection,
        account_id: &str,
        workspace_id: &str,
        function_id: &str,
        event_id: &str,
    ) -> Result<(), EventRunRepositoryError> {
        sqlx::query(
            "DELETE FROM native_function_event_dedupe
             WHERE account_id = ? AND workspace_id = ? AND function_id = ? AND event_id = ?",
        )
        .bind(account_id)
        .bind(workspace_id)
        .bind(function_id)
        .bind(event_id)
        .execute(&mut *connection)
        .await
        .map_err(|error| EventRunRepositoryError::sql("release function event", error))?;
        Ok(())
    }

    async fn persist_scheduled_run(
        &self,
        connection: &mut Self::Connection,
        run: &ScheduledRunRow,
    ) -> Result<(), EventRunRepositoryError> {
        validate_scheduled_run(run)?;
        persist_sqlite_run(connection, run).await
    }
}

async fn persist_sqlite_run(
    connection: &mut sqlx::SqliteConnection,
    run: &ScheduledRunRow,
) -> Result<(), EventRunRepositoryError> {
    let batch_id = run.batch_id.map(|id| id.to_vec());
    let original_run_id = run.original_run_id.map(|id| id.to_vec());
    sqlx::query(
        "INSERT INTO function_runs
         (run_id, function_id, function_version, trigger_type, event_id, batch_id, original_run_id, workspace_id, cron)
         VALUES (?, ?, ?, 'event', ?, ?, ?, ?, ?)",
    )
    .bind(run.run_id.as_slice())
    .bind(&run.function_id)
    .bind(run.function_version)
    .bind(run.event_internal_id.as_slice())
    .bind(batch_id.as_deref())
    .bind(original_run_id.as_deref())
    .bind(&run.workspace_id)
    .bind(&run.cron)
    .execute(&mut *connection)
    .await
    .map_err(|error| EventRunRepositoryError::sql("insert scheduled function run", error))?;

    if let Some(batch) = &run.batch {
        let inserted = sqlx::query(
            "INSERT INTO event_batches
             (id, account_id, workspace_id, app_id, workflow_id, run_id,
              started_at, executed_at, event_ids)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT(id) DO NOTHING",
        )
        .bind(&batch.id)
        .bind(&batch.account_id)
        .bind(&batch.workspace_id)
        .bind(&batch.app_id)
        .bind(&batch.function_id)
        .bind(&batch.run_id)
        .bind(crate::run_trace::sqlite_timestamp(batch.started_at_ms))
        .bind(crate::run_trace::sqlite_timestamp(batch.executed_at_ms))
        .bind(&batch.event_ids)
        .execute(&mut *connection)
        .await
        .map_err(|error| EventRunRepositoryError::sql("insert event batch association", error))?;
        if inserted.rows_affected() == 0 {
            let existing = sqlx::query(
                "SELECT account_id, workspace_id, app_id, workflow_id, run_id, event_ids
                 FROM event_batches WHERE id = ?",
            )
            .bind(&batch.id)
            .fetch_optional(&mut *connection)
            .await
            .map_err(|error| EventRunRepositoryError::sql("read existing event batch", error))?;
            use sqlx::Row;
            let matches = existing.is_some_and(|row| {
                row.try_get::<String, _>("account_id").ok().as_deref()
                    == Some(batch.account_id.as_str())
                    && row.try_get::<String, _>("workspace_id").ok().as_deref()
                        == Some(batch.workspace_id.as_str())
                    && row.try_get::<String, _>("app_id").ok().as_deref()
                        == Some(batch.app_id.as_str())
                    && row.try_get::<String, _>("workflow_id").ok().as_deref()
                        == Some(batch.function_id.as_str())
                    && row.try_get::<String, _>("run_id").ok().as_deref()
                        == Some(batch.run_id.as_str())
                    && row.try_get::<Vec<u8>, _>("event_ids").ok().as_deref()
                        == Some(batch.event_ids.as_slice())
            });
            if !matches {
                return Err(EventRunRepositoryError::InvalidSource(
                    "batch ID belongs to a different association",
                ));
            }
        }
    }

    sqlx::query(
        "INSERT INTO native_run_status (run_id, function_id, event_internal_id, status)
         VALUES (?, ?, ?, 'queued')",
    )
    .bind(run.run_id.as_slice())
    .bind(&run.function_id)
    .bind(run.event_internal_id.as_slice())
    .execute(&mut *connection)
    .await
    .map_err(|error| EventRunRepositoryError::sql("insert native run status", error))?;

    let run_id = ulid::Ulid::from_bytes(run.run_id).to_string();
    let inserted = sqlx::query(
        "INSERT INTO native_outbox
         (account_id, workspace_id, dedupe_key, kind, payload, available_at,
          prepared_payload, prepared_sha256)
         VALUES (?, ?, ?, 'schedule_run', ?, ?, ?, ?)",
    )
    .bind(&run.account_id)
    .bind(&run.workspace_id)
    .bind(format!("schedule:{run_id}"))
    .bind(&run.source_payload)
    .bind(crate::intake::sqlite_timestamp(run.available_at_ms))
    .bind(&run.prepared_payload)
    .bind(&run.prepared_sha256)
    .execute(&mut *connection)
    .await
    .map_err(|error| EventRunRepositoryError::sql("insert native schedule source", error))?;
    let outbox_id = inserted.last_insert_rowid();

    use sqlx::Row;
    let owner = sqlx::query("SELECT run_id, owner FROM native_run_owners WHERE outbox_id = ?")
        .bind(outbox_id)
        .fetch_optional(&mut *connection)
        .await
        .map_err(|error| EventRunRepositoryError::sql("verify schedule source owner", error))?;
    let expected_run_id = ulid::Ulid::from_bytes(run.run_id).to_string();
    if !owner.is_some_and(|row| {
        row.try_get::<String, _>("run_id").ok().as_deref() == Some(expected_run_id.as_str())
            && row.try_get::<String, _>("owner").ok().as_deref() == Some("legacy")
    }) {
        return Err(EventRunRepositoryError::InvalidSource(
            "schedule outbox owner is missing or mismatched",
        ));
    }
    Ok(())
}

pub(crate) fn validate_scheduled_run(run: &ScheduledRunRow) -> Result<(), EventRunRepositoryError> {
    if run.function_version <= 0 {
        return Err(EventRunRepositoryError::InvalidSource(
            "function version is not positive",
        ));
    }
    let source = match ScheduleSource::from_bytes(run.source_payload.as_bytes()) {
        Ok(source) => source,
        Err(_) => return validate_versioned_batch_scheduled_run(run),
    };
    let canonical = source
        .to_bytes()
        .map_err(|_| EventRunRepositoryError::InvalidSource("source cannot be serialized"))?;
    if canonical.as_slice() != run.source_payload.as_bytes() {
        return Err(EventRunRepositoryError::InvalidSource(
            "source bytes are not canonical",
        ));
    }
    let run_id = ulid::Ulid::from_bytes(run.run_id).to_string();
    let event_id = ulid::Ulid::from_bytes(run.event_internal_id).to_string();
    if source.identity().run_id != run_id
        || source.identity().function_id != run.function_id
        || source.identity().account_id != run.account_id
        || source.identity().env_id != run.workspace_id
        || source.identity().app_id != run.app_id
        || source.internal_event_id() != &event_id
        || i64::from(source.function().version) != run.function_version
        || source.batch_id().map(str::to_owned) != run.batch.as_ref().map(|batch| batch.id.clone())
        || source.original_run_id().map(str::to_owned)
            != run
                .original_run_id
                .map(|id| ulid::Ulid::from_bytes(id).to_string())
    {
        return Err(EventRunRepositoryError::InvalidSource(
            "run columns do not match exact source identity",
        ));
    }
    if let Some(batch) = &run.batch {
        let batch_id = ulid::Ulid::from_string(&batch.id)
            .map_err(|_| EventRunRepositoryError::InvalidSource("batch ID is not a ULID"))?;
        let expected_event_ids = match &source {
            ScheduleSource::PublicV1(source) => std::iter::once(source.internal_event_id.as_str())
                .chain(source.batch.iter().flat_map(|batch| {
                    batch
                        .events
                        .iter()
                        .map(|event| event.internal_event_id.as_str())
                }))
                .collect::<Vec<_>>(),
            ScheduleSource::InternalBatchV4(source) => {
                std::iter::once(source.schedule.internal_event_id.as_str())
                    .chain(source.schedule.batch.iter().flat_map(|batch| {
                        batch
                            .events
                            .iter()
                            .map(|event| event.internal_event_id.as_str())
                    }))
                    .collect::<Vec<_>>()
            }
            ScheduleSource::InternalV2(_) | ScheduleSource::RerunV3(_) => Vec::new(),
        }
        .join(",");
        if run.batch_id != Some(batch_id.to_bytes())
            || source.batch_id() != Some(batch.id.as_str())
            || batch.run_id != run_id
            || batch.app_id != run.app_id
            || batch.function_id != run.function_id
            || batch.account_id != run.account_id
            || batch.workspace_id != run.workspace_id
            || batch.started_at_ms != batch_id.timestamp_ms() as i64
            || batch.executed_at_ms != ulid::Ulid::from_bytes(run.run_id).timestamp_ms() as i64
            || batch.event_ids.as_slice() != expected_event_ids.as_bytes()
        {
            return Err(EventRunRepositoryError::InvalidSource(
                "batch columns do not match run identity",
            ));
        }
    }
    validate_prepared_witness(run, false)?;
    Ok(())
}

fn validate_versioned_batch_scheduled_run(
    run: &ScheduledRunRow,
) -> Result<(), EventRunRepositoryError> {
    let source_sha256 = format!("{:x}", Sha256::digest(run.source_payload.as_bytes()));
    let source = native_step_state::terminal::InternalScheduleBatchVersionedV4::from_bytes(
        run.source_payload.as_bytes(),
        &source_sha256,
    )
    .map_err(|_| {
        EventRunRepositoryError::InvalidSource("versioned batch source does not validate")
    })?;
    let canonical = source.to_bytes().map_err(|_| {
        EventRunRepositoryError::InvalidSource("versioned batch source cannot be serialized")
    })?;
    if canonical.as_slice() != run.source_payload.as_bytes() {
        return Err(EventRunRepositoryError::InvalidSource(
            "versioned batch source is not canonical",
        ));
    }
    let identity = &source.schedule.identity;
    let batch = source
        .schedule
        .batch
        .as_ref()
        .ok_or(EventRunRepositoryError::InvalidSource(
            "versioned batch source has no batch",
        ))?;
    let run_id = ulid::Ulid::from_bytes(run.run_id).to_string();
    let event_id = ulid::Ulid::from_bytes(run.event_internal_id).to_string();
    if identity.run_id != run_id
        || identity.function_id != run.function_id
        || identity.account_id != run.account_id
        || identity.env_id != run.workspace_id
        || identity.app_id != run.app_id
        || source.schedule.internal_event_id != event_id
        || i64::from(source.schedule.function.version) != run.function_version
        || run.original_run_id.is_some()
    {
        return Err(EventRunRepositoryError::InvalidSource(
            "versioned batch columns do not match exact source identity",
        ));
    }

    let stored_batch = run
        .batch
        .as_ref()
        .ok_or(EventRunRepositoryError::InvalidSource(
            "versioned batch association is missing",
        ))?;
    let batch_ulid = ulid::Ulid::from_string(&batch.id)
        .map_err(|_| EventRunRepositoryError::InvalidSource("batch ID is not a ULID"))?;
    let expected_event_ids = std::iter::once(source.schedule.internal_event_id.as_str())
        .chain(
            batch
                .events
                .iter()
                .map(|event| event.internal_event_id.as_str()),
        )
        .collect::<Vec<_>>()
        .join(",");
    if run.batch_id != Some(batch_ulid.to_bytes())
        || stored_batch.id != batch.id
        || stored_batch.run_id != run_id
        || stored_batch.app_id != run.app_id
        || stored_batch.function_id != run.function_id
        || stored_batch.account_id != run.account_id
        || stored_batch.workspace_id != run.workspace_id
        || stored_batch.started_at_ms != batch_ulid.timestamp_ms() as i64
        || stored_batch.executed_at_ms != ulid::Ulid::from_bytes(run.run_id).timestamp_ms() as i64
        || stored_batch.event_ids.as_slice() != expected_event_ids.as_bytes()
    {
        return Err(EventRunRepositoryError::InvalidSource(
            "versioned batch columns do not match source batch",
        ));
    }
    validate_prepared_witness(run, true)
}

fn validate_prepared_witness(
    run: &ScheduledRunRow,
    required: bool,
) -> Result<(), EventRunRepositoryError> {
    let (Some(payload), Some(digest)) = (&run.prepared_payload, &run.prepared_sha256) else {
        if run.prepared_payload.is_some() || run.prepared_sha256.is_some() {
            return Err(EventRunRepositoryError::InvalidSource(
                "prepared schedule witness is incomplete",
            ));
        }
        if required {
            return Err(EventRunRepositoryError::InvalidSource(
                "versioned batch source requires a prepared schedule witness",
            ));
        }
        return Ok(());
    };
    let source =
        VersionedScheduleSource::from_bytes(run.source_payload.as_bytes()).map_err(|_| {
            EventRunRepositoryError::InvalidSource("prepared schedule source does not validate")
        })?;
    let witness = native_step_state::schedule::PreparedScheduleV1::from_bytes_versioned(
        payload.as_bytes(),
        digest,
    )
    .map_err(|_| {
        EventRunRepositoryError::InvalidSource("prepared schedule witness does not validate")
    })?;
    if source.to_bytes().map_err(|_| {
        EventRunRepositoryError::InvalidSource("prepared schedule source cannot be serialized")
    })? != run.source_payload.as_bytes()
        || witness.source_digest()
            != source.source_digest().map_err(|_| {
                EventRunRepositoryError::InvalidSource("prepared schedule source digest is invalid")
            })?
        || witness.run_id() != source.run_id()
    {
        return Err(EventRunRepositoryError::InvalidSource(
            "prepared schedule witness does not bind exact source",
        ));
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use native_step_state::{
        RunIdentity,
        schedule::{
            ScheduleBatch, ScheduleBatchEvent, ScheduleEvent, ScheduleFunction, ScheduleSource,
            ScheduleSourceV1,
        },
        terminal::{
            InternalBatchMemberVersioned, InternalScheduleBatchVersionedV4, TerminalProvenanceV2,
            TerminalProvenanceWire, TerminalStatus,
        },
    };
    use serde_json::json;
    use sqlx::{
        Connection, SqlitePool,
        sqlite::{SqliteConnectOptions, SqlitePoolOptions},
    };
    use std::{path::Path, time::Duration};

    const ACCOUNT: &str = "00000000-0000-4000-a000-000000000000";
    const WORKSPACE: &str = "00000000-0000-4000-b000-000000000000";

    async fn database() -> (tempfile::TempDir, SqlitePool) {
        let directory = tempfile::tempdir().unwrap();
        let pool = open(directory.path(), 4).await;
        crate::migrations::migrate(&pool).await.unwrap();
        (directory, pool)
    }

    async fn open(directory: &Path, max_connections: u32) -> SqlitePool {
        SqlitePoolOptions::new()
            .max_connections(max_connections)
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(directory.join("event-run.sqlite"))
                    .create_if_missing(true)
                    .busy_timeout(Duration::from_secs(5)),
            )
            .await
            .unwrap()
    }

    pub(crate) fn fixture() -> (EventRow, FunctionEventReservation, ScheduledRunRow) {
        let received_at_ms = ulid::Ulid::new().timestamp_ms() as i64;
        let event_id = ulid::Ulid::new();
        let run_id = ulid::Ulid::new();
        let function_id = uuid::Uuid::new_v4().to_string();
        let app_id = uuid::Uuid::new_v4().to_string();
        let source = ScheduleSource::PublicV1(ScheduleSourceV1 {
            v: 1,
            identity: RunIdentity {
                run_id: run_id.to_string(),
                function_id: function_id.clone(),
                account_id: ACCOUNT.to_owned(),
                env_id: WORKSPACE.to_owned(),
                app_id: app_id.clone(),
            },
            internal_event_id: event_id.to_string(),
            function: ScheduleFunction {
                version: 1,
                name: "Example Function".to_owned(),
                slug: "example-function".to_owned(),
                step_id: "step".to_owned(),
                step_name: "Step".to_owned(),
                step_uri: "https://example.test/step".to_owned(),
                retries: 0,
                priority_factor: None,
            },
            event: ScheduleEvent {
                id: "external-event".to_owned(),
                name: "example/event".to_owned(),
                data: json!({"value": 1}),
                ts: received_at_ms,
                v: None,
                user: json!({}),
                meta: None,
            },
            constraints: None,
            received_at_ms,
            scheduled_at_ms: received_at_ms
                .max(event_id.timestamp_ms() as i64)
                .max(run_id.timestamp_ms() as i64)
                + 5_000,
            batch: None,
        });
        let source_payload = String::from_utf8(source.to_bytes().unwrap()).unwrap();
        let event = EventRow {
            internal_id: event_id.to_bytes(),
            received_at_ms,
            event_id: "external-event".to_owned(),
            event_name: "example/event".to_owned(),
            event_data: "{\"value\":1}".to_owned(),
            event_user: "{}".to_owned(),
            event_v: None,
            event_ts_ms: received_at_ms,
        };
        let reservation = FunctionEventReservation {
            account_id: ACCOUNT.to_owned(),
            workspace_id: WORKSPACE.to_owned(),
            function_id: function_id.clone(),
            event_id: "external-event".to_owned(),
            run_id: run_id.to_bytes(),
            created_at_ms: received_at_ms,
            expires_at_ms: received_at_ms + 86_400_000,
        };
        let run = ScheduledRunRow {
            account_id: ACCOUNT.to_owned(),
            workspace_id: WORKSPACE.to_owned(),
            app_id,
            function_id,
            function_version: 1,
            run_id: run_id.to_bytes(),
            event_internal_id: event_id.to_bytes(),
            batch_id: None,
            original_run_id: None,
            cron: None,
            available_at_ms: received_at_ms,
            source_payload,
            prepared_payload: None,
            prepared_sha256: None,
            batch: None,
        };
        (event, reservation, run)
    }

    fn versioned_batch_run(mut run: ScheduledRunRow) -> ScheduledRunRow {
        let ScheduleSource::PublicV1(mut schedule) =
            ScheduleSource::from_bytes(run.source_payload.as_bytes()).unwrap()
        else {
            panic!("the base fixture uses a public V1 source")
        };
        let batch_id = ulid::Ulid::new();
        let batch_event_id = ulid::Ulid::new();
        let batch_internal_id = ulid::Ulid::new();
        let parent_run_id = ulid::Ulid::new();

        let data = json!({
            "_inngest": {
                "fn_slug": &schedule.function.slug,
                "parent_app_id": &schedule.identity.app_id,
                "parent_defer_span": {
                    "tp": format!("00-{}-{}-00", "1".repeat(32), "2".repeat(16)),
                    "dstp": format!("00-{}-{}-00", "1".repeat(32), "3".repeat(16)),
                    "dsid": "2".repeat(16)
                },
                "parent_fn_id": &schedule.identity.function_id,
                "parent_fn_slug": &schedule.function.slug,
                "parent_run_id": parent_run_id.to_string()
            }
        });
        let data_json = native_step_state::go_json::go_json(&data).unwrap();
        let event_json = format!(
            "{{\"id\":{},\"name\":\"inngest/deferred.schedule\",\"data\":{data_json},\"ts\":{}}}",
            serde_json::to_string(&batch_event_id.to_string()).unwrap(),
            schedule.event.ts,
        );
        let projected =
            native_step_state::terminal::ProjectionEventV1::from_json(&event_json).unwrap();
        let event: ScheduleEvent = serde_json::from_str(&projected.map_json().unwrap()).unwrap();
        schedule.batch = Some(ScheduleBatch {
            id: batch_id.to_string(),
            events: vec![ScheduleBatchEvent {
                internal_event_id: batch_internal_id.to_string(),
                event,
            }],
        });
        let source = InternalScheduleBatchVersionedV4 {
            v: 4,
            schedule,
            members: vec![
                InternalBatchMemberVersioned {
                    event_json: None,
                    provenance: None,
                },
                InternalBatchMemberVersioned {
                    event_json: Some(event_json),
                    provenance: Some(TerminalProvenanceWire::V2(TerminalProvenanceV2 {
                        v: 2,
                        parent_run_id: parent_run_id.to_string(),
                        parent_outbox_id: 1,
                        parent_source_sha256: "1".repeat(64),
                        parent_schedule_sha256: "2".repeat(64),
                        terminal_sha256: "3".repeat(64),
                        status: TerminalStatus::Completed,
                        generated_index: 256,
                        event_rowid: 1,
                        external_event_id: batch_event_id.to_string(),
                        internal_event_id: batch_internal_id.to_string(),
                    })),
                },
            ],
        };
        run.source_payload = String::from_utf8(source.to_bytes().unwrap()).unwrap();
        run.batch_id = Some(batch_id.to_bytes());
        run.batch = Some(EventBatchRow {
            id: batch_id.to_string(),
            account_id: run.account_id.clone(),
            workspace_id: run.workspace_id.clone(),
            app_id: run.app_id.clone(),
            function_id: run.function_id.clone(),
            run_id: ulid::Ulid::from_bytes(run.run_id).to_string(),
            started_at_ms: batch_id.timestamp_ms() as i64,
            executed_at_ms: ulid::Ulid::from_bytes(run.run_id).timestamp_ms() as i64,
            event_ids: format!(
                "{},{}",
                ulid::Ulid::from_bytes(run.event_internal_id),
                batch_internal_id,
            )
            .into_bytes(),
        });
        run
    }

    #[tokio::test]
    async fn sqlite_repository_rejects_versioned_batch_without_complete_witness_before_writes() {
        let (_directory, pool) = database().await;
        let (_, _, base_run) = fixture();
        let base_run = versioned_batch_run(base_run);
        let store = SqliteEventRunRepository;
        let mut connection = pool.acquire().await.unwrap();
        let versioned_source =
            VersionedScheduleSource::from_bytes(base_run.source_payload.as_bytes())
                .expect("the fixture should produce a valid versioned batch source");
        let prepared = native_step_state::schedule::prepare_source_versioned(
            &versioned_source,
            base_run.available_at_ms,
        )
        .unwrap();
        let mut valid_run = base_run.clone();
        valid_run.prepared_payload = Some(String::from_utf8(prepared.as_bytes().to_vec()).unwrap());
        valid_run.prepared_sha256 = Some(prepared.digest().to_owned());
        validate_scheduled_run(&valid_run).unwrap();

        let invalid_witnesses = [
            (
                None,
                None,
                "versioned batch source requires a prepared schedule witness",
            ),
            (
                Some("prepared bytes".to_owned()),
                None,
                "prepared schedule witness is incomplete",
            ),
            (
                None,
                Some("a".repeat(64)),
                "prepared schedule witness is incomplete",
            ),
        ];

        for (prepared_payload, prepared_sha256, expected_error) in invalid_witnesses {
            let mut run = base_run.clone();
            run.prepared_payload = prepared_payload;
            run.prepared_sha256 = prepared_sha256;
            let error = store
                .persist_scheduled_run(&mut connection, &run)
                .await
                .expect_err("incomplete V4 witness must be rejected");
            assert_eq!(
                error.to_string(),
                format!("invalid scheduled source: {expected_error}")
            );

            let durable_rows: (i64, i64, i64, i64, i64) = sqlx::query_as(
                "SELECT
                   (SELECT count(*) FROM function_runs),
                   (SELECT count(*) FROM event_batches),
                   (SELECT count(*) FROM native_run_status),
                   (SELECT count(*) FROM native_outbox),
                   (SELECT count(*) FROM native_run_owners)",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(durable_rows, (0, 0, 0, 0, 0));
        }
    }

    #[tokio::test]
    async fn sqlite_repository_preserves_source_owner_and_caller_rollback() {
        let (_directory, pool) = database().await;
        let (event, reservation, run) = fixture();
        let store = SqliteEventRunRepository;
        let mut connection = pool.acquire().await.unwrap();

        let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await.unwrap();
        assert!(store.insert_event(&mut transaction, &event).await.unwrap() > 0);
        assert!(
            store
                .reserve_function_event(&mut transaction, &reservation)
                .await
                .unwrap()
        );
        store
            .persist_scheduled_run(&mut transaction, &run)
            .await
            .unwrap();
        transaction.rollback().await.unwrap();

        let event_count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM events WHERE internal_id = ?")
                .bind(event.internal_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        let run_count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM function_runs WHERE run_id = ?")
                .bind(run.run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        let native_count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_run_status WHERE run_id = ?")
                .bind(run.run_id.as_slice())
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!((event_count, run_count, native_count), (0, 0, 0));
        let reservation_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM native_function_event_dedupe WHERE event_id = ?",
        )
        .bind(&reservation.event_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(reservation_count, 0);

        let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await.unwrap();
        store.insert_event(&mut transaction, &event).await.unwrap();
        assert!(
            store
                .reserve_function_event(&mut transaction, &reservation)
                .await
                .unwrap()
        );
        assert!(
            !store
                .reserve_function_event(&mut transaction, &reservation)
                .await
                .unwrap()
        );
        store
            .persist_scheduled_run(&mut transaction, &run)
            .await
            .unwrap();
        transaction.commit().await.unwrap();

        let (outbox_id, source): (i64, String) =
            sqlx::query_as("SELECT id, payload FROM native_outbox WHERE dedupe_key = ?")
                .bind(format!("schedule:{}", ulid::Ulid::from_bytes(run.run_id)))
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(source, run.source_payload);
        let owner: (String, String) =
            sqlx::query_as("SELECT run_id, owner FROM native_run_owners WHERE outbox_id = ?")
                .bind(outbox_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(owner.0, ulid::Ulid::from_bytes(run.run_id).to_string());
        assert_eq!(owner.1, "legacy");
    }
}
