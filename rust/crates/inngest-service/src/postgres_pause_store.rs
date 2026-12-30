//! PostgreSQL waitForSignal storage. The adapter is not selected by service
//! startup yet; its pause transition and trace update are one transaction.

use native_step_state::schedule::{PreparedScheduleV1, ScheduleSource};
use sha2::{Digest, Sha256};
use sqlx::{
    Row,
    postgres::{PgConnection, PgPool},
};

use crate::pause::{NewPause, PauseOpcode, SignalWrite};

const SIGNAL_INDEX_MIGRATION_VERSION: i64 = 1;
const SIGNAL_INDEX_MIGRATION_SQL: &str =
    include_str!("../postgres_migrations/000005_native_signal_pause_index.sql");
const SIGNAL_REPLACEMENT_MIGRATION_VERSION: i64 = 2;
const SIGNAL_REPLACEMENT_MIGRATION_SQL: &str =
    include_str!("../postgres_migrations/000006_native_signal_pause_replacement.sql");
const SIGNAL_WORKSPACE_MIGRATION_VERSION: i64 = 3;
const SIGNAL_WORKSPACE_MIGRATION_SQL: &str =
    include_str!("../postgres_migrations/000008_native_signal_pause_workspace.sql");
const MAX_RESUME_DATA: usize = 65_000;
const MAX_EXACT_MS: i64 = (1_i64 << 53) - 1;

#[derive(Debug)]
pub(crate) enum PostgresPauseError {
    Sql(sqlx::Error),
    InvalidPause,
    InvalidSource,
    TooLarge,
}

impl std::fmt::Display for PostgresPauseError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "PostgreSQL pause store: {self:?}")
    }
}

impl std::error::Error for PostgresPauseError {}

impl From<sqlx::Error> for PostgresPauseError {
    fn from(error: sqlx::Error) -> Self {
        Self::Sql(error)
    }
}

#[derive(Clone, Debug)]
pub(crate) struct PostgresPauseStore {
    pool: PgPool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ResumedSignal {
    pub run_id: String,
    pub step_id: String,
    pub resume_data: String,
}

struct SignalSpanCompletion<'a> {
    run_id: &'a str,
    step_id: &'a str,
    function_id: &'a str,
    account_id: &'a str,
    workspace_id: &'a str,
    ended_at_ms: i64,
    resume_data: &'a str,
}

impl PostgresPauseStore {
    pub(crate) fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    pub(crate) async fn migrate(&self) -> Result<(), String> {
        let mut tx = self.pool.begin().await.map_err(|error| {
            format!("could not begin PostgreSQL signal-pause migration: {error}")
        })?;
        sqlx::query("SELECT pg_advisory_xact_lock(1229866567, 1414679637)")
            .execute(&mut *tx)
            .await
            .map_err(|error| {
                format!("could not lock PostgreSQL signal-pause migration: {error}")
            })?;
        let table_exists: bool =
            sqlx::query_scalar("SELECT to_regclass('native_pauses') IS NOT NULL")
                .fetch_one(&mut *tx)
                .await
                .map_err(|error| format!("could not inspect PostgreSQL pause table: {error}"))?;
        if !table_exists {
            return Err(
                "PostgreSQL native_pauses must be installed before signal-pause migration".into(),
            );
        }
        let ledger_exists: bool =
            sqlx::query_scalar("SELECT to_regclass('inngest_rust_pause_migrations') IS NOT NULL")
                .fetch_one(&mut *tx)
                .await
                .map_err(|error| {
                    format!("could not inspect signal-pause migration ledger: {error}")
                })?;
        if !ledger_exists {
            let artifact_exists: bool = sqlx::query_scalar(
                "SELECT to_regclass('native_pauses_pending_signal_unique') IS NOT NULL
                     OR EXISTS (SELECT 1 FROM information_schema.columns
                                WHERE table_schema=current_schema()
                                  AND table_name='native_pauses'
                                  AND column_name='workspace_id')",
            )
            .fetch_one(&mut *tx)
            .await
            .map_err(|error| {
                format!("could not inspect signal-pause migration artifact: {error}")
            })?;
            if artifact_exists {
                return Err(
                    "unversioned PostgreSQL signal-pause index exists; refusing to adopt it".into(),
                );
            }
            sqlx::raw_sql(
                "CREATE TABLE inngest_rust_pause_migrations (
                    version BIGINT PRIMARY KEY,
                    checksum BYTEA NOT NULL,
                    applied_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
                )",
            )
            .execute(&mut *tx)
            .await
            .map_err(|error| format!("could not create signal-pause migration ledger: {error}"))?;
        }
        validate_pause_ledger(&mut tx).await?;
        let rows: Vec<(i64, Vec<u8>)> = sqlx::query_as(
            "SELECT version, checksum FROM inngest_rust_pause_migrations ORDER BY version",
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(|error| format!("could not read signal-pause migration ledger: {error}"))?;
        if rows.len() > 3
            || rows
                .iter()
                .enumerate()
                .any(|(index, (version, _))| *version != index as i64 + 1)
        {
            return Err("PostgreSQL signal-pause migration ledger is not contiguous".into());
        }
        let migrations = [
            (SIGNAL_INDEX_MIGRATION_VERSION, SIGNAL_INDEX_MIGRATION_SQL),
            (
                SIGNAL_REPLACEMENT_MIGRATION_VERSION,
                SIGNAL_REPLACEMENT_MIGRATION_SQL,
            ),
            (
                SIGNAL_WORKSPACE_MIGRATION_VERSION,
                SIGNAL_WORKSPACE_MIGRATION_SQL,
            ),
        ];
        for (index, (version, stored)) in rows.iter().enumerate() {
            let (_, sql) = migrations[index];
            if stored != &Sha256::digest(sql.as_bytes()).to_vec() {
                return Err(format!(
                    "PostgreSQL signal-pause migration {version} checksum changed"
                ));
            }
        }
        for (version, sql) in migrations.iter().skip(rows.len()) {
            if *version == SIGNAL_INDEX_MIGRATION_VERSION {
                let artifact_exists: bool = sqlx::query_scalar(
                    "SELECT to_regclass('native_pauses_pending_signal_unique') IS NOT NULL",
                )
                .fetch_one(&mut *tx)
                .await
                .map_err(|error| {
                    format!("could not inspect signal-pause migration artifact: {error}")
                })?;
                if artifact_exists {
                    return Err(
                        "unversioned PostgreSQL signal-pause index exists; refusing to adopt it"
                            .into(),
                    );
                }
            }
            sqlx::raw_sql(sqlx::AssertSqlSafe(*sql))
                .execute(&mut *tx)
                .await
                .map_err(|error| {
                    format!("PostgreSQL signal-pause migration {version} failed: {error}")
                })?;
            sqlx::query(
                "INSERT INTO inngest_rust_pause_migrations(version, checksum) VALUES ($1,$2)",
            )
            .bind(version)
            .bind(Sha256::digest(sql.as_bytes()).to_vec())
            .execute(&mut *tx)
            .await
            .map_err(|error| {
                format!("could not record signal-pause migration {version}: {error}")
            })?;
        }
        let workspace_scoped = sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM inngest_rust_pause_migrations WHERE version=3)",
        )
        .fetch_one(&mut *tx)
        .await
        .map_err(|error| format!("could not inspect signal-pause workspace migration: {error}"))?;
        validate_signal_index(&mut tx, workspace_scoped).await?;
        validate_signal_shape(&mut tx).await?;
        if workspace_scoped {
            validate_workspace_column(&mut tx).await?;
        }
        tx.commit()
            .await
            .map_err(|error| format!("could not commit signal-pause migration: {error}"))
    }

    /// Create a signal pause for an active legacy-owned run. The advisory lock
    /// serializes absent-row races; the partial unique index remains the final
    /// invariant. Direct-owned runs are rejected because their pauses belong
    /// to the Valkey keyspace, not this SQL table.
    pub(crate) async fn create_signal(
        &self,
        pause: &NewPause<'_>,
        replace: bool,
        now_ms: i64,
    ) -> Result<SignalWrite, PostgresPauseError> {
        if pause.opcode != PauseOpcode::WaitForSignal
            || pause.event_name.is_some()
            || pause.signal_id.is_none_or(|signal| {
                signal.is_empty() || signal.len() > 1024 || signal.contains('\0')
            })
            || pause.step_id.is_empty()
            || pause.step_id.chars().count() > 1024
            || pause
                .expression
                .is_some_and(|expression| !expression.is_empty())
            || pause.expires_at_ms < now_ms
            || pause.expires_at_ms > MAX_EXACT_MS
            || !(0..=MAX_EXACT_MS).contains(&now_ms)
            || pause.trigger_event.len() > native_step_state::terminal::MAX_SCHEDULE_EVENT_BYTES
            || !serde_json::from_str::<serde_json::Value>(pause.trigger_event)
                .is_ok_and(|value| value.is_object())
        {
            return Err(PostgresPauseError::InvalidPause);
        }
        let mut tx = self.pool.begin().await?;
        let workspace_id =
            validate_legacy_run(&mut tx, pause.run_id, pause.function_id, pause.account_id).await?;
        let signal_lock_key = format!("{workspace_id}:{}", pause.signal_id.unwrap());
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(&signal_lock_key)
            .execute(&mut *tx)
            .await?;
        let same_step = sqlx::query(
            "SELECT signal_id,state,opcode,function_id,account_id,workspace_id,expires_at_ms
             FROM native_pauses WHERE run_id=$1 AND step_id=$2 FOR UPDATE",
        )
        .bind(pause.run_id)
        .bind(pause.step_id)
        .fetch_optional(&mut *tx)
        .await?;
        if let Some(row) = same_step {
            let signal_id: Option<String> = row.try_get("signal_id")?;
            let state: String = row.try_get("state")?;
            let opcode: String = row.try_get("opcode")?;
            let function_id: String = row.try_get("function_id")?;
            let account_id: String = row.try_get("account_id")?;
            let stored_workspace_id: String = row.try_get("workspace_id")?;
            let expires_at_ms: i64 = row.try_get("expires_at_ms")?;
            if signal_id.as_deref() != pause.signal_id
                || opcode != "WaitForSignal"
                || function_id != pause.function_id
                || account_id != pause.account_id
                || stored_workspace_id != workspace_id
                || !matches!(state.as_str(), "pending" | "consumed" | "timed_out")
            {
                return Err(PostgresPauseError::InvalidSource);
            }
            tx.commit().await?;
            return Ok(SignalWrite::Written(expires_at_ms));
        }
        let waiting = sqlx::query(
            "SELECT run_id, step_id, function_id, account_id, workspace_id, expires_at_ms
             FROM native_pauses
             WHERE workspace_id=$1 AND signal_id=$2 AND state='pending' FOR UPDATE",
        )
        .bind(&workspace_id)
        .bind(pause.signal_id.expect("validated signal id"))
        .fetch_optional(&mut *tx)
        .await?;
        if let Some(row) = waiting {
            let run_id: String = row.try_get("run_id")?;
            let step_id: String = row.try_get("step_id")?;
            let function_id: String = row.try_get("function_id")?;
            let account_id: String = row.try_get("account_id")?;
            let stored_workspace_id: String = row.try_get("workspace_id")?;
            let expires_at_ms: i64 = row.try_get("expires_at_ms")?;
            if stored_workspace_id != workspace_id {
                return Err(PostgresPauseError::InvalidSource);
            }
            if run_id == pause.run_id && step_id == pause.step_id {
                if function_id != pause.function_id || account_id != pause.account_id {
                    return Err(PostgresPauseError::InvalidSource);
                }
                tx.commit().await?;
                return Ok(SignalWrite::Written(expires_at_ms));
            }
            if !replace {
                tx.commit().await?;
                return Ok(SignalWrite::Conflict);
            }
            let released = sqlx::query(
                "UPDATE native_pauses SET signal_id=NULL
                 WHERE run_id=$1 AND step_id=$2 AND signal_id=$3 AND state='pending'
                   AND function_id=$5 AND account_id=$6 AND workspace_id=$7
                   AND EXISTS (
                     SELECT 1 FROM native_run_owners ro
                     JOIN native_run_status n ON n.run_id=$4
                     WHERE ro.run_id=$1 AND ro.owner='legacy'
                       AND n.function_id=$5 AND n.status IN ('queued','running')
                       AND NOT EXISTS (SELECT 1 FROM native_finalizations t WHERE t.run_id=n.run_id)
                       AND NOT EXISTS (SELECT 1 FROM function_finishes f WHERE f.run_id=n.run_id)
                   )",
            )
            .bind(&run_id)
            .bind(&step_id)
            .bind(pause.signal_id.expect("validated signal id"))
            .bind(
                ulid::Ulid::from_string(&run_id)
                    .map_err(|_| PostgresPauseError::InvalidSource)?
                    .to_bytes()
                    .as_slice(),
            )
            .bind(&function_id)
            .bind(&account_id)
            .bind(&workspace_id)
            .execute(&mut *tx)
            .await?;
            if released.rows_affected() != 1 {
                return Err(PostgresPauseError::InvalidSource);
            }
        }
        sqlx::query(
            "INSERT INTO native_pauses
             (run_id,step_id,function_id,account_id,workspace_id,event_name,expression,trigger_event,
              created_at_ms,expires_at_ms,state,opcode,signal_id)
             VALUES ($1,$2,$3,$4,$5,NULL,$6,$7,$8,$9,'pending','WaitForSignal',$10)
             ON CONFLICT (run_id,step_id) DO NOTHING",
        )
        .bind(pause.run_id)
        .bind(pause.step_id)
        .bind(pause.function_id)
        .bind(pause.account_id)
        .bind(&workspace_id)
        .bind(pause.expression)
        .bind(pause.trigger_event)
        .bind(now_ms)
        .bind(pause.expires_at_ms)
        .bind(pause.signal_id.expect("validated signal id"))
        .execute(&mut *tx)
        .await?;
        let row = sqlx::query(
            "SELECT signal_id,state,opcode,function_id,account_id,workspace_id,expires_at_ms
             FROM native_pauses WHERE run_id=$1 AND step_id=$2 FOR UPDATE",
        )
        .bind(pause.run_id)
        .bind(pause.step_id)
        .fetch_one(&mut *tx)
        .await?;
        let signal_id: Option<String> = row.try_get("signal_id")?;
        let state: String = row.try_get("state")?;
        let opcode: String = row.try_get("opcode")?;
        let function_id: String = row.try_get("function_id")?;
        let account_id: String = row.try_get("account_id")?;
        let stored_workspace_id: String = row.try_get("workspace_id")?;
        let expires_at_ms: i64 = row.try_get("expires_at_ms")?;
        if signal_id.as_deref() != pause.signal_id
            || state != "pending"
            || opcode != "WaitForSignal"
            || function_id != pause.function_id
            || account_id != pause.account_id
            || stored_workspace_id != workspace_id
        {
            return Err(PostgresPauseError::InvalidSource);
        }
        tx.commit().await?;
        Ok(SignalWrite::Written(expires_at_ms))
    }

    /// Consume an unexpired signal and finish its wait span atomically. The
    /// returned run ID is the wake request; repeat calls see no pending row.
    pub(crate) async fn resume_signal(
        &self,
        workspace_id: &str,
        signal_id: &str,
        data: Option<&serde_json::value::RawValue>,
        now_ms: i64,
    ) -> Result<Option<ResumedSignal>, PostgresPauseError> {
        if uuid::Uuid::parse_str(workspace_id).is_err()
            || signal_id.is_empty()
            || !(0..=MAX_EXACT_MS).contains(&now_ms)
        {
            return Err(PostgresPauseError::InvalidPause);
        }
        let null = serde_json::value::RawValue::from_string("null".into()).expect("null is JSON");
        #[derive(serde::Serialize)]
        struct SignalStepReturn<'a> {
            signal: &'a str,
            data: &'a serde_json::value::RawValue,
        }
        #[derive(serde::Serialize)]
        struct Resumed<'a> {
            data: SignalStepReturn<'a>,
        }
        let resume_data = serde_json::to_string(&Resumed {
            data: SignalStepReturn {
                signal: signal_id,
                data: data.unwrap_or(&null),
            },
        })
        .map_err(|_| PostgresPauseError::TooLarge)?;
        if resume_data.len() > MAX_RESUME_DATA {
            return Err(PostgresPauseError::TooLarge);
        }
        let signal_lock_key = format!("{workspace_id}:{signal_id}");
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(&signal_lock_key)
            .execute(&mut *tx)
            .await?;
        let row = sqlx::query(
            "SELECT run_id,step_id,function_id,account_id,workspace_id,expires_at_ms
             FROM native_pauses
             WHERE workspace_id=$1 AND signal_id=$2
               AND opcode='WaitForSignal' AND state='pending' AND expires_at_ms >= $3",
        )
        .bind(workspace_id)
        .bind(signal_id)
        .bind(now_ms)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(row) = row else {
            tx.commit().await?;
            return Ok(None);
        };
        let run_id: String = row.try_get("run_id")?;
        let step_id: String = row.try_get("step_id")?;
        let function_id: String = row.try_get("function_id")?;
        let account_id: String = row.try_get("account_id")?;
        let stored_workspace_id: String = row.try_get("workspace_id")?;
        let retained_workspace_id =
            validate_legacy_run(&mut tx, &run_id, &function_id, &account_id).await?;
        if stored_workspace_id != workspace_id || retained_workspace_id != workspace_id {
            return Err(PostgresPauseError::InvalidSource);
        }
        let locked = sqlx::query(
            "SELECT run_id,step_id,function_id,account_id,workspace_id FROM native_pauses
             WHERE workspace_id=$1 AND signal_id=$2
               AND opcode='WaitForSignal' AND state='pending' AND expires_at_ms >= $3 FOR UPDATE",
        )
        .bind(workspace_id)
        .bind(signal_id)
        .bind(now_ms)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(locked) = locked else {
            tx.commit().await?;
            return Ok(None);
        };
        if locked.try_get::<String, _>("run_id")? != run_id
            || locked.try_get::<String, _>("step_id")? != step_id
            || locked.try_get::<String, _>("function_id")? != function_id
            || locked.try_get::<String, _>("account_id")? != account_id
            || locked.try_get::<String, _>("workspace_id")? != workspace_id
        {
            return Err(PostgresPauseError::InvalidSource);
        }
        let consumed = sqlx::query(
            "UPDATE native_pauses SET state='consumed',resume_data=$1
             WHERE run_id=$2 AND step_id=$3 AND workspace_id=$4 AND signal_id=$5
               AND opcode='WaitForSignal' AND state='pending' AND expires_at_ms >= $6",
        )
        .bind(&resume_data)
        .bind(&run_id)
        .bind(&step_id)
        .bind(workspace_id)
        .bind(signal_id)
        .bind(now_ms)
        .execute(&mut *tx)
        .await?;
        if consumed.rows_affected() != 1 {
            return Err(PostgresPauseError::InvalidSource);
        }
        finish_signal_span(
            &mut tx,
            SignalSpanCompletion {
                run_id: &run_id,
                step_id: &step_id,
                function_id: &function_id,
                account_id: &account_id,
                workspace_id,
                ended_at_ms: now_ms,
                resume_data: &resume_data,
            },
        )
        .await?;
        tx.commit().await?;
        Ok(Some(ResumedSignal {
            run_id,
            step_id,
            resume_data,
        }))
    }
}

async fn validate_legacy_run(
    tx: &mut PgConnection,
    run_id: &str,
    function_id: &str,
    account_id: &str,
) -> Result<String, PostgresPauseError> {
    let run_bytes = ulid::Ulid::from_string(run_id)
        .map_err(|_| PostgresPauseError::InvalidSource)?
        .to_bytes();
    let rows = sqlx::query(
        "SELECT o.payload,o.prepared_payload,o.prepared_sha256,o.account_id,o.workspace_id,ro.owner,
                n.function_id AS status_function_id,n.event_internal_id,n.status,
                fr.run_id AS function_run_id,fr.function_id AS run_function_id,
                fr.function_version,fr.event_id AS run_event_id,fr.workspace_id::text AS run_workspace_id,
                f.app_id
         FROM native_outbox o
         JOIN native_run_owners ro ON ro.outbox_id=o.id AND ro.run_id=$1
         JOIN native_run_status n ON n.run_id=$2
         JOIN function_runs fr ON fr.run_id=$2 AND fr.function_id=n.function_id
         JOIN functions f ON f.id=fr.function_id
         WHERE o.kind='schedule_run' AND o.dedupe_key='schedule:' || ro.run_id
         FOR UPDATE OF o,ro,n,fr",
    ).bind(run_id).bind(run_bytes.as_slice()).fetch_all(&mut *tx).await?;
    if rows.len() != 1 {
        return Err(PostgresPauseError::InvalidSource);
    }
    let row = &rows[0];
    let source_bytes: String = row.try_get("payload")?;
    let source = ScheduleSource::from_bytes(source_bytes.as_bytes())
        .map_err(|_| PostgresPauseError::InvalidSource)?;
    let prepared_payload: Option<String> = row.try_get("prepared_payload")?;
    let prepared_sha256: Option<String> = row.try_get("prepared_sha256")?;
    let prepared_matches = match (prepared_payload, prepared_sha256) {
        (None, None) => true,
        (Some(payload), Some(digest)) => {
            let witness = PreparedScheduleV1::from_bytes(payload.as_bytes(), &digest)
                .map_err(|_| PostgresPauseError::InvalidSource)?;
            witness.run_id() == run_id
                && witness.source_digest()
                    == format!("{:x}", Sha256::digest(source_bytes.as_bytes()))
        }
        _ => false,
    };
    if source
        .to_bytes()
        .map_err(|_| PostgresPauseError::InvalidSource)?
        != source_bytes.as_bytes()
        || source.internal_batch().is_some()
        || source.identity().run_id != run_id
        || source.identity().function_id != function_id
        || source.identity().account_id != account_id
        || !prepared_matches
        || row.try_get::<String, _>("owner")? != "legacy"
        || row.try_get::<String, _>("account_id")? != source.identity().account_id
        || row.try_get::<String, _>("workspace_id")? != source.identity().env_id
        || row.try_get::<String, _>("status_function_id")? != function_id
        || row.try_get::<String, _>("run_function_id")? != function_id
        || row.try_get::<Vec<u8>, _>("function_run_id")?.as_slice() != run_bytes
        || !matches!(
            row.try_get::<String, _>("status")?.as_str(),
            "queued" | "running"
        )
        || i64::from(row.try_get::<i32, _>("function_version")?)
            != i64::from(source.function().version)
        || row
            .try_get::<Option<String>, _>("run_workspace_id")?
            .as_deref()
            != Some(source.identity().env_id.as_str())
        || row.try_get::<Option<String>, _>("app_id")?.as_deref()
            != Some(source.identity().app_id.as_str())
    {
        return Err(PostgresPauseError::InvalidSource);
    }
    let expected_event = source
        .event()
        .map_err(|_| PostgresPauseError::InvalidSource)?;
    let event_id = ulid::Ulid::from_string(source.internal_event_id())
        .map_err(|_| PostgresPauseError::InvalidSource)?
        .to_bytes();
    let status_event_id: Vec<u8> = row.try_get("event_internal_id")?;
    let run_event_id: Vec<u8> = row.try_get("run_event_id")?;
    if status_event_id.as_slice() != event_id.as_slice()
        || run_event_id.as_slice() != event_id.as_slice()
    {
        return Err(PostgresPauseError::InvalidSource);
    }
    let event_rows = sqlx::query(
        "SELECT internal_id,event_id,event_name,event_data,event_user,event_v,
                round(EXTRACT(EPOCH FROM event_ts) * 1000)::bigint AS event_ts_ms,
                account_id,workspace_id,source,source_id
         FROM events WHERE internal_id=$1",
    )
    .bind(event_id.as_slice())
    .fetch_all(&mut *tx)
    .await?;
    let exact_event_count = event_rows
        .iter()
        .filter(|event| {
            let Ok(internal_id) = event.try_get::<Option<Vec<u8>>, _>("internal_id") else {
                return false;
            };
            let Ok(event_external_id) = event.try_get::<String, _>("event_id") else {
                return false;
            };
            let Ok(event_name) = event.try_get::<String, _>("event_name") else {
                return false;
            };
            let Ok(event_data) = event.try_get::<String, _>("event_data") else {
                return false;
            };
            let Ok(event_user) = event.try_get::<String, _>("event_user") else {
                return false;
            };
            let Ok(event_v) = event.try_get::<Option<String>, _>("event_v") else {
                return false;
            };
            let Ok(event_ts_ms) = event.try_get::<i64, _>("event_ts_ms") else {
                return false;
            };
            internal_id.as_deref() == Some(event_id.as_slice())
                && event_external_id == expected_event.id
                && event_name == expected_event.name
                && event_v == expected_event.v
                && event_ts_ms == expected_event.ts
                && crate::internal_source::stored_event_json_matches(
                    &event_data,
                    &expected_event.data,
                )
                .unwrap_or(false)
                && crate::internal_source::stored_event_json_matches(
                    &event_user,
                    &expected_event.user,
                )
                .unwrap_or(false)
                && event
                    .try_get::<Option<String>, _>("account_id")
                    .ok()
                    .flatten()
                    .is_none()
                && event
                    .try_get::<Option<String>, _>("workspace_id")
                    .ok()
                    .flatten()
                    .is_none()
                && event
                    .try_get::<Option<String>, _>("source")
                    .ok()
                    .flatten()
                    .is_none()
                && event
                    .try_get::<Option<String>, _>("source_id")
                    .ok()
                    .flatten()
                    .is_none()
        })
        .count();
    if exact_event_count != 1 {
        return Err(PostgresPauseError::InvalidSource);
    }
    let terminal: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM native_finalizations WHERE run_id=$1)
             OR EXISTS(SELECT 1 FROM function_finishes WHERE run_id=$1)",
    )
    .bind(run_bytes.as_slice())
    .fetch_one(&mut *tx)
    .await?;
    if terminal {
        return Err(PostgresPauseError::InvalidSource);
    }
    Ok(source.identity().env_id.clone())
}

async fn finish_signal_span(
    tx: &mut PgConnection,
    completion: SignalSpanCompletion<'_>,
) -> Result<(), PostgresPauseError> {
    let SignalSpanCompletion {
        run_id,
        step_id,
        function_id,
        account_id,
        workspace_id,
        ended_at_ms,
        resume_data,
    } = completion;
    let trace_id = crate::run_trace::trace_id(run_id);
    let root_span_id = crate::run_trace::root_span_id(run_id);
    let span = sqlx::query(
        "SELECT s.span_id,s.attributes::text AS attributes,s.name,s.parent_span_id,
                s.account_id::text AS span_account_id,s.app_id::text AS span_app_id,
                s.function_id::text AS span_function_id,s.env_id::text AS span_env_id,
                t.account_id::text AS trace_account_id,t.app_id::text AS trace_app_id,
                t.function_id::text AS trace_function_id,
                t.workspace_id::text AS trace_workspace_id
         FROM spans s
         JOIN trace_runs t ON t.run_id=s.run_id
                           AND t.trace_id=convert_to(s.trace_id,'UTF8')
         WHERE s.trace_id=$1 AND s.run_id=$2 AND s.status IN ('Queued','Waiting')
           AND s.attributes->>'step.id'=$3 AND s.attributes->>'step.op'='WaitForSignal'
         ORDER BY s.start_time DESC,s.span_id DESC LIMIT 1 FOR UPDATE OF s",
    )
    .bind(&trace_id)
    .bind(run_id)
    .bind(step_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(span) = span else {
        return Ok(());
    };
    let span_id: String = span.try_get("span_id")?;
    if span.try_get::<String, _>("name")? != "step.waitForSignal"
        || span
            .try_get::<Option<String>, _>("parent_span_id")?
            .as_deref()
            != Some(root_span_id.as_str())
        || span.try_get::<String, _>("span_account_id")? != account_id
        || span.try_get::<String, _>("span_function_id")? != function_id
        || span.try_get::<Option<String>, _>("span_env_id")?.as_deref() != Some(workspace_id)
        || span.try_get::<String, _>("trace_account_id")? != account_id
        || span.try_get::<String, _>("trace_function_id")? != function_id
        || span.try_get::<Option<String>, _>("span_app_id")?
            != span.try_get::<Option<String>, _>("trace_app_id")?
        || span.try_get::<Option<String>, _>("span_env_id")?
            != span.try_get::<Option<String>, _>("trace_workspace_id")?
        || span
            .try_get::<Option<String>, _>("trace_workspace_id")?
            .as_deref()
            != Some(workspace_id)
    {
        return Err(PostgresPauseError::InvalidSource);
    }
    let raw_attributes: String = span.try_get("attributes")?;
    let mut attributes: serde_json::Value =
        serde_json::from_str(&raw_attributes).map_err(|_| PostgresPauseError::InvalidSource)?;
    let output_id = crate::run_trace::span_output_id(run_id, &trace_id, &span_id);
    attributes["dynamic.status"] = "Completed".into();
    attributes["ended_at"] = ended_at_ms.into();
    attributes["step.timed_out"] = false.into();
    attributes["output.id"] = output_id.into();
    let result = sqlx::query(
        "UPDATE spans SET
           end_time=TIMESTAMP WITH TIME ZONE 'epoch' + ($1::double precision * INTERVAL '1 millisecond'),
           status='Completed',attributes=$2::jsonb,output=$3::jsonb
         WHERE trace_id=$4 AND span_id=$5 AND run_id=$6 AND status IN ('Queued','Waiting')",
    ).bind(ended_at_ms).bind(attributes.to_string()).bind(resume_data)
        .bind(&trace_id).bind(&span_id).bind(run_id)
        .execute(&mut *tx).await?;
    if result.rows_affected() != 1 {
        return Err(PostgresPauseError::InvalidSource);
    }
    Ok(())
}

async fn validate_pause_ledger(tx: &mut PgConnection) -> Result<(), String> {
    let columns: Vec<(String, String, String, Option<String>)> = sqlx::query_as(
        "SELECT column_name,data_type,is_nullable,column_default
         FROM information_schema.columns
         WHERE table_schema=current_schema()
           AND table_name='inngest_rust_pause_migrations'
         ORDER BY ordinal_position",
    )
    .fetch_all(&mut *tx)
    .await
    .map_err(|error| format!("could not validate signal-pause ledger columns: {error}"))?;
    let expected_columns = [
        ("version", "bigint", "NO", None),
        ("checksum", "bytea", "NO", None),
        (
            "applied_at",
            "timestamp with time zone",
            "NO",
            Some("CURRENT_TIMESTAMP"),
        ),
    ];
    if columns.len() != expected_columns.len()
        || !expected_columns
            .iter()
            .all(|(name, data_type, nullable, default)| {
                columns.iter().any(
                    |(actual_name, actual_type, actual_nullable, actual_default)| {
                        actual_name == name
                            && actual_type == data_type
                            && actual_nullable == nullable
                            && match (default, actual_default) {
                                (None, None) => true,
                                (Some(expected), Some(actual)) => {
                                    normalize_sql_definition(actual)
                                        == normalize_sql_definition(expected)
                                }
                                _ => false,
                            }
                    },
                )
            })
    {
        return Err("PostgreSQL signal-pause migration ledger columns drifted".into());
    }
    let constraints: Vec<(String, String, bool, bool, bool)> = sqlx::query_as(
        "SELECT constraint_row.conname,pg_get_constraintdef(constraint_row.oid,TRUE),
                constraint_row.condeferrable,constraint_row.condeferred,constraint_row.convalidated
         FROM pg_constraint constraint_row
         JOIN pg_class relation ON relation.oid=constraint_row.conrelid
         JOIN pg_namespace namespace ON namespace.oid=relation.relnamespace
         WHERE namespace.nspname=current_schema()
           AND relation.relname='inngest_rust_pause_migrations'
         ORDER BY constraint_row.conname",
    )
    .fetch_all(&mut *tx)
    .await
    .map_err(|error| format!("could not validate signal-pause ledger constraints: {error}"))?;
    let constraint_ok = constraints.len() == 1
        && constraints
            .iter()
            .any(|(name, definition, deferrable, deferred, validated)| {
                name == "inngest_rust_pause_migrations_pkey"
                    && normalize_sql_definition(definition) == "primarykey(version)"
                    && !deferrable
                    && !deferred
                    && *validated
            });
    if !constraint_ok {
        return Err("PostgreSQL signal-pause migration ledger constraints drifted".into());
    }
    Ok(())
}

fn normalize_sql_definition(definition: &str) -> String {
    definition
        .chars()
        .filter(|character| !character.is_ascii_whitespace())
        .flat_map(char::to_lowercase)
        .collect()
}

fn normalize_sql_predicate(predicate: &str) -> String {
    predicate
        .chars()
        .filter(|character| {
            !character.is_ascii_whitespace() && *character != '(' && *character != ')'
        })
        .flat_map(char::to_lowercase)
        .collect()
}

async fn validate_signal_index(
    tx: &mut PgConnection,
    workspace_scoped: bool,
) -> Result<(), String> {
    let row = sqlx::query(
        "SELECT table_class.relname,access_method.amname,index_info.indisunique,
                index_info.indisvalid,index_info.indisready,index_info.indnkeyatts,
                index_info.indnatts,
                ARRAY(SELECT pg_get_indexdef(index_info.indexrelid,key.position,TRUE)
                      FROM generate_series(1,index_info.indnkeyatts::integer) AS key(position)
                      ORDER BY key.position),
                pg_get_expr(index_info.indpred,index_info.indrelid)
         FROM pg_class index_class
         JOIN pg_namespace namespace ON namespace.oid=index_class.relnamespace
         JOIN pg_index index_info ON index_info.indexrelid=index_class.oid
         JOIN pg_class table_class ON table_class.oid=index_info.indrelid
         JOIN pg_am access_method ON access_method.oid=index_class.relam
         WHERE namespace.nspname=current_schema()
           AND index_class.relname='native_pauses_pending_signal_unique'",
    )
    .fetch_all(&mut *tx)
    .await
    .map_err(|error| format!("could not inspect PostgreSQL signal index: {error}"))?;
    if row.len() != 1 {
        return Err("PostgreSQL pending-signal index is missing or duplicated".into());
    }
    let row = &row[0];
    let predicate: String = row
        .try_get(8)
        .map_err(|error| format!("could not read PostgreSQL signal index predicate: {error}"))?;
    let keys: Vec<String> = row
        .try_get(7)
        .map_err(|error| format!("could not read PostgreSQL signal index keys: {error}"))?;
    let expected_keys = if workspace_scoped {
        vec!["workspace_id", "signal_id"]
    } else {
        vec!["signal_id"]
    };
    let matches = row.try_get::<String, _>(0).ok().as_deref() == Some("native_pauses")
        && row.try_get::<String, _>(1).ok().as_deref() == Some("btree")
        && row.try_get::<bool, _>(2).unwrap_or(false)
        && row.try_get::<bool, _>(3).unwrap_or(false)
        && row.try_get::<bool, _>(4).unwrap_or(false)
        && row.try_get::<i16, _>(5).unwrap_or_default() == expected_keys.len() as i16
        && row.try_get::<i16, _>(6).unwrap_or_default() == expected_keys.len() as i16
        && keys == expected_keys
        && normalize_sql_predicate(&predicate) == "signal_idisnotnullandstate='pending'::text";
    if !matches {
        return Err("PostgreSQL pending-signal index does not match its migration".into());
    }
    Ok(())
}

async fn validate_workspace_column(tx: &mut PgConnection) -> Result<(), String> {
    let columns: Vec<(String, Option<i32>, String, Option<String>)> = sqlx::query_as(
        "SELECT data_type,character_maximum_length,is_nullable,column_default
         FROM information_schema.columns
         WHERE table_schema=current_schema() AND table_name='native_pauses'
           AND column_name='workspace_id'",
    )
    .fetch_all(&mut *tx)
    .await
    .map_err(|error| format!("could not inspect signal-pause workspace column: {error}"))?;
    if columns.as_slice() != [("character".into(), Some(36), "NO".into(), None)] {
        return Err("PostgreSQL signal-pause workspace column does not match its migration".into());
    }
    Ok(())
}

async fn validate_signal_shape(tx: &mut PgConnection) -> Result<(), String> {
    let rows: Vec<(String, String, bool, bool, bool)> = sqlx::query_as(
        "SELECT constraint_row.conname,pg_get_constraintdef(constraint_row.oid,TRUE),
                constraint_row.condeferrable,constraint_row.condeferred,constraint_row.convalidated
         FROM pg_constraint constraint_row
         JOIN pg_class relation ON relation.oid=constraint_row.conrelid
         JOIN pg_namespace namespace ON namespace.oid=relation.relnamespace
         WHERE namespace.nspname=current_schema()
           AND relation.relname='native_pauses'
           AND constraint_row.contype='c'
           AND constraint_row.conname='native_pauses_signal_shape'",
    )
    .fetch_all(&mut *tx)
    .await
    .map_err(|error| format!("could not inspect signal-pause shape constraint: {error}"))?;
    let expected = "check(opcode='waitforsignal'::textandevent_nameisnulloropcode<>'waitforsignal'::textandsignal_idisnullandevent_nameisnotnull)";
    let matches = rows.len() == 1
        && rows
            .iter()
            .any(|(name, definition, deferrable, deferred, validated)| {
                name == "native_pauses_signal_shape"
                    && normalize_sql_definition(definition) == expected
                    && !deferrable
                    && !deferred
                    && *validated
            });
    if !matches {
        return Err("PostgreSQL signal-pause shape constraint does not match its migration".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        event_run_store::{EventRunSchedulingRepository, tests::fixture},
        postgres_event_run_store::PostgresEventRunRepository,
        postgres_terminal_store::PostgresTerminalStore,
    };
    use sqlx::{
        Connection,
        postgres::{PgPool, PgPoolOptions},
    };
    use std::{env, time::Duration};

    const TERMINAL_V1: &str =
        include_str!("../postgres_migrations/000004_native_terminal_projection.sql");
    const TERMINAL_V2: &str =
        include_str!("../postgres_migrations/000007_native_terminal_completed_failed.sql");

    async fn database(uri: &str) -> PgPool {
        PgPoolOptions::new()
            .max_connections(4)
            .acquire_timeout(Duration::from_secs(5))
            .connect(uri)
            .await
            .unwrap()
    }

    async fn install_pause_v2_only(pool: &PgPool) {
        crate::postgres_schedule_store::PostgresScheduleStore::new(pool.clone())
            .migrate()
            .await
            .unwrap();
        crate::postgres_history::migrate(pool).await.unwrap();
        sqlx::raw_sql(
            "CREATE TABLE inngest_rust_terminal_migrations (
                version BIGINT PRIMARY KEY,
                checksum BYTEA NOT NULL,
                applied_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
            )",
        )
        .execute(pool)
        .await
        .unwrap();
        sqlx::raw_sql(TERMINAL_V1).execute(pool).await.unwrap();
        sqlx::query("INSERT INTO inngest_rust_terminal_migrations(version,checksum) VALUES (1,$1)")
            .bind(Sha256::digest(TERMINAL_V1.as_bytes()).to_vec())
            .execute(pool)
            .await
            .unwrap();
        sqlx::raw_sql(TERMINAL_V2).execute(pool).await.unwrap();
        sqlx::query("INSERT INTO inngest_rust_terminal_migrations(version,checksum) VALUES (2,$1)")
            .bind(Sha256::digest(TERMINAL_V2.as_bytes()).to_vec())
            .execute(pool)
            .await
            .unwrap();
        sqlx::raw_sql(
            "CREATE TABLE inngest_rust_pause_migrations (
                version BIGINT PRIMARY KEY,
                checksum BYTEA NOT NULL,
                applied_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
            )",
        )
        .execute(pool)
        .await
        .unwrap();
        sqlx::raw_sql(SIGNAL_INDEX_MIGRATION_SQL)
            .execute(pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO inngest_rust_pause_migrations(version,checksum) VALUES (1,$1)")
            .bind(Sha256::digest(SIGNAL_INDEX_MIGRATION_SQL.as_bytes()).to_vec())
            .execute(pool)
            .await
            .unwrap();
        sqlx::raw_sql(SIGNAL_REPLACEMENT_MIGRATION_SQL)
            .execute(pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO inngest_rust_pause_migrations(version,checksum) VALUES (2,$1)")
            .bind(Sha256::digest(SIGNAL_REPLACEMENT_MIGRATION_SQL.as_bytes()).to_vec())
            .execute(pool)
            .await
            .unwrap();
    }

    async fn seed_legacy_run(pool: &PgPool) -> ScheduleSource {
        seed_legacy_run_in_workspace(pool, "00000000-0000-4000-8000-000000000001").await
    }

    async fn seed_legacy_run_in_workspace(pool: &PgPool, workspace_id: &str) -> ScheduleSource {
        let (event, mut reservation, mut run) = fixture();
        let mut public: native_step_state::schedule::ScheduleSourceV1 =
            serde_json::from_str(&run.source_payload).unwrap();
        public.identity.env_id = workspace_id.to_owned();
        let source = ScheduleSource::PublicV1(public);
        run.workspace_id = workspace_id.to_owned();
        run.source_payload = String::from_utf8(source.to_bytes().unwrap()).unwrap();
        reservation.workspace_id = workspace_id.to_owned();
        let repository = PostgresEventRunRepository;
        let mut connection = pool.acquire().await.unwrap();
        let mut tx = connection.begin().await.unwrap();
        repository.insert_event(&mut tx, &event).await.unwrap();
        sqlx::query("INSERT INTO functions(id,app_id,name,slug,config) VALUES ($1,$2,$3,$4,'{}')")
            .bind(&source.identity().function_id)
            .bind(&source.identity().app_id)
            .bind(&source.function().name)
            .bind(&source.function().slug)
            .execute(&mut *tx)
            .await
            .unwrap();
        assert!(
            repository
                .reserve_function_event(&mut tx, &reservation)
                .await
                .unwrap()
        );
        repository
            .persist_scheduled_run(&mut tx, &run)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        source
    }

    fn signal_pause<'a>(
        source: &'a ScheduleSource,
        step_id: &'a str,
        signal_id: &'a str,
        expires_at_ms: i64,
    ) -> NewPause<'a> {
        NewPause {
            run_id: &source.identity().run_id,
            step_id,
            function_id: &source.identity().function_id,
            account_id: &source.identity().account_id,
            event_name: None,
            expression: None,
            trigger_event: "{}",
            expires_at_ms,
            opcode: PauseOpcode::WaitForSignal,
            signal_id: Some(signal_id),
        }
    }

    async fn add_wait_span(pool: &PgPool, source: &ScheduleSource) {
        let identity = source.identity();
        let trace_id = crate::run_trace::trace_id(&identity.run_id);
        let root_span = crate::run_trace::root_span_id(&identity.run_id);
        sqlx::query(
            "INSERT INTO trace_runs
             (run_id,account_id,workspace_id,app_id,function_id,trace_id,queued_at,started_at,ended_at,
              status,source_id,trigger_ids,is_debounce,has_ai)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$7,$7,$8,'',$9,FALSE,FALSE)
             ON CONFLICT(run_id) DO NOTHING",
        )
        .bind(&identity.run_id)
        .bind(&identity.account_id)
        .bind(&identity.env_id)
        .bind(&identity.app_id)
        .bind(&identity.function_id)
        .bind(trace_id.as_bytes())
        .bind(source.scheduled_at_ms())
        .bind(crate::run_trace::RUN_RUNNING)
        .bind(source.internal_event_id().as_bytes())
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO spans
             (span_id,trace_id,parent_span_id,name,start_time,end_time,attributes,links,
              dynamic_span_id,account_id,app_id,function_id,run_id,env_id,output,status,input,
              event_ids,is_deferred)
             VALUES ($1,$2,$3,'step.waitForSignal',
               TIMESTAMP WITH TIME ZONE 'epoch' + ($4::double precision * INTERVAL '1 millisecond'),
               TIMESTAMP WITH TIME ZONE 'epoch' + ($4::double precision * INTERVAL '1 millisecond'),
               $5::jsonb,NULL,$1,$6,$7,$8,$9,$10,NULL,'Waiting',NULL,NULL,FALSE)
             ON CONFLICT(trace_id,span_id) DO NOTHING",
        )
        .bind("wait-signal-step")
        .bind(&trace_id)
        .bind(root_span)
        .bind(source.scheduled_at_ms())
        .bind(serde_json::json!({"step.id":"wait","step.op":"WaitForSignal"}).to_string())
        .bind(&identity.account_id)
        .bind(&identity.app_id)
        .bind(&identity.function_id)
        .bind(&identity.run_id)
        .bind(&identity.env_id)
        .execute(pool)
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn postgres_signal_pause_conflict_replace_and_resume_are_atomic() {
        let Some(fresh_uri) = env::var("RUST_PAUSE_TEST_FRESH_URI").ok() else {
            eprintln!("skipping PostgreSQL pause test; run rust/scripts/test-postgres-history.sh");
            return;
        };
        let Some(go_uri) = env::var("RUST_PAUSE_TEST_GO_URI").ok() else {
            eprintln!("skipping PostgreSQL pause test; run rust/scripts/test-postgres-history.sh");
            return;
        };
        for uri in [fresh_uri, go_uri] {
            let pool = database(&uri).await;
            PostgresTerminalStore::new(pool.clone())
                .migrate()
                .await
                .unwrap();
            let first = seed_legacy_run(&pool).await;
            let second = seed_legacy_run(&pool).await;
            let other_workspace =
                seed_legacy_run_in_workspace(&pool, "00000000-0000-4000-8000-000000000002").await;
            let store = PostgresPauseStore::new(pool.clone());
            let now = first.scheduled_at_ms() + 10_000;
            let first_pause = signal_pause(&first, "wait", "approve", now + 60_000);
            assert_eq!(
                store.create_signal(&first_pause, false, now).await.unwrap(),
                SignalWrite::Written(now + 60_000)
            );
            let changed_signal = signal_pause(&first, "wait", "changed", now + 90_000);
            assert!(matches!(
                store.create_signal(&changed_signal, false, now).await,
                Err(PostgresPauseError::InvalidSource)
            ));
            let replay = signal_pause(&first, "wait", "approve", now + 90_000);
            assert_eq!(
                store.create_signal(&replay, false, now).await.unwrap(),
                SignalWrite::Written(now + 60_000),
                "the stored expiry wins on same-step retry"
            );
            let second_pause = signal_pause(&second, "wait", "approve", now + 120_000);
            assert_eq!(
                store
                    .create_signal(&second_pause, false, now)
                    .await
                    .unwrap(),
                SignalWrite::Conflict
            );
            assert_eq!(
                store.create_signal(&second_pause, true, now).await.unwrap(),
                SignalWrite::Written(now + 120_000)
            );
            let other_pause = signal_pause(&other_workspace, "wait", "approve", now + 150_000);
            assert_eq!(
                store.create_signal(&other_pause, false, now).await.unwrap(),
                SignalWrite::Written(now + 150_000),
                "the same signal ID is independent in another workspace"
            );
            let old_signal: Option<String> = sqlx::query_scalar(
                "SELECT signal_id FROM native_pauses WHERE run_id=$1 AND step_id='wait'",
            )
            .bind(&first.identity().run_id)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(
                old_signal, None,
                "replacement leaves the prior pause pending"
            );

            add_wait_span(&pool, &second).await;
            add_wait_span(&pool, &other_workspace).await;
            let raw =
                serde_json::value::RawValue::from_string(r#"{"approved":true}"#.into()).unwrap();
            assert_eq!(
                store
                    .resume_signal(
                        "00000000-0000-4000-8000-000000000003",
                        "approve",
                        Some(&raw),
                        now + 1,
                    )
                    .await
                    .unwrap(),
                None,
                "a different workspace cannot consume the signal"
            );
            let resumed = store
                .resume_signal(
                    "00000000-0000-4000-8000-000000000001",
                    "approve",
                    Some(&raw),
                    now + 1,
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(resumed.run_id, second.identity().run_id);
            assert_eq!(resumed.step_id, "wait");
            assert_eq!(
                resumed.resume_data,
                r#"{"data":{"signal":"approve","data":{"approved":true}}}"#
            );
            assert_eq!(
                store
                    .resume_signal(
                        "00000000-0000-4000-8000-000000000001",
                        "approve",
                        Some(&raw),
                        now + 2,
                    )
                    .await
                    .unwrap(),
                None
            );
            let other_resumed = store
                .resume_signal(
                    "00000000-0000-4000-8000-000000000002",
                    "approve",
                    Some(&raw),
                    now + 3,
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(other_resumed.run_id, other_workspace.identity().run_id);
            assert_eq!(other_resumed.step_id, "wait");

            let persisted: (String, String, String) = sqlx::query_as(
                "SELECT p.state,p.resume_data,s.status FROM native_pauses p
                 JOIN spans s ON s.run_id=p.run_id AND s.attributes->>'step.id'=p.step_id
                 WHERE p.run_id=$1 AND p.step_id='wait'",
            )
            .bind(&second.identity().run_id)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(persisted.0, "consumed");
            assert_eq!(persisted.1, resumed.resume_data);
            assert_eq!(persisted.2, "Completed");

            let expiring = seed_legacy_run(&pool).await;
            let expiring_pause = signal_pause(&expiring, "wait", "later", now + 5);
            assert!(matches!(
                store
                    .create_signal(&expiring_pause, false, now)
                    .await
                    .unwrap(),
                SignalWrite::Written(_)
            ));
            assert_eq!(
                store
                    .resume_signal(
                        "00000000-0000-4000-8000-000000000001",
                        "later",
                        None,
                        now + 6,
                    )
                    .await
                    .unwrap(),
                None
            );

            let direct = seed_legacy_run(&pool).await;
            sqlx::query("UPDATE native_run_owners SET owner='direct' WHERE run_id=$1")
                .bind(&direct.identity().run_id)
                .execute(&pool)
                .await
                .unwrap();
            let direct_pause = signal_pause(&direct, "wait", "direct-signal", now + 60_000);
            assert!(matches!(
                store.create_signal(&direct_pause, false, now).await,
                Err(PostgresPauseError::InvalidSource)
            ));
        }
    }

    #[tokio::test]
    async fn postgres_signal_pause_migration_rejects_weakened_index() {
        let Some(uri) = env::var("RUST_PAUSE_TEST_DRIFT_URI").ok() else {
            eprintln!(
                "skipping PostgreSQL pause drift test; run rust/scripts/test-postgres-history.sh"
            );
            return;
        };
        let pool = database(&uri).await;
        let terminal = PostgresTerminalStore::new(pool.clone());
        terminal.migrate().await.unwrap();
        terminal
            .migrate()
            .await
            .expect("terminal migration must replay after signal replacement migration");
        sqlx::query("DROP INDEX native_pauses_pending_signal_unique")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "CREATE INDEX native_pauses_pending_signal_unique ON native_pauses(signal_id)
             WHERE signal_id IS NOT NULL",
        )
        .execute(&pool)
        .await
        .unwrap();
        assert!(PostgresPauseStore::new(pool).migrate().await.is_err());
    }

    #[tokio::test]
    async fn postgres_signal_pause_migration_rejects_ledger_schema_drift() {
        let Some(uri) = env::var("RUST_PAUSE_LEDGER_DRIFT_URI").ok() else {
            eprintln!(
                "skipping PostgreSQL pause ledger drift test; run rust/scripts/test-postgres-history.sh"
            );
            return;
        };
        let pool = database(&uri).await;
        PostgresTerminalStore::new(pool.clone())
            .migrate()
            .await
            .unwrap();
        sqlx::query(
            "ALTER TABLE inngest_rust_pause_migrations
             ALTER COLUMN checksum TYPE TEXT USING encode(checksum, 'hex')",
        )
        .execute(&pool)
        .await
        .unwrap();
        assert!(PostgresPauseStore::new(pool).migrate().await.is_err());
    }

    #[tokio::test]
    async fn postgres_signal_pause_workspace_backfill_is_exact_and_unknown_owner_rolls_back() {
        let Some(backfill_uri) = env::var("RUST_PAUSE_BACKFILL_TEST_URI").ok() else {
            eprintln!(
                "skipping PostgreSQL pause workspace backfill test; run rust/scripts/test-postgres-history.sh"
            );
            return;
        };
        let Some(unknown_owner_uri) = env::var("RUST_PAUSE_UNKNOWN_OWNER_TEST_URI").ok() else {
            eprintln!(
                "skipping PostgreSQL pause ownership rollback test; run rust/scripts/test-postgres-history.sh"
            );
            return;
        };

        let backfill_pool = database(&backfill_uri).await;
        install_pause_v2_only(&backfill_pool).await;
        let source = seed_legacy_run(&backfill_pool).await;
        let now = source.scheduled_at_ms() + 10_000;
        sqlx::query(
            "INSERT INTO native_pauses
             (run_id,step_id,function_id,account_id,event_name,expression,trigger_event,
              created_at_ms,expires_at_ms,state,opcode,signal_id)
             VALUES ($1,'wait',$2,$3,NULL,NULL,'{}',$4,$5,'pending','WaitForSignal','backfill')",
        )
        .bind(&source.identity().run_id)
        .bind(&source.identity().function_id)
        .bind(&source.identity().account_id)
        .bind(now)
        .bind(now + 60_000)
        .execute(&backfill_pool)
        .await
        .unwrap();
        for version in [2_u32, 3, 4] {
            let run_id = ulid::Ulid::new().to_string();
            let identity = serde_json::json!({
                "runId": run_id,
                "accountId": source.identity().account_id,
                "functionId": source.identity().function_id,
                "envId": source.identity().env_id,
            });
            let retained_source = if version <= 2 {
                serde_json::json!({"v": version, "identity": identity})
            } else {
                serde_json::json!({
                    "v": version,
                    "schedule": {"v": 1, "identity": identity}
                })
            };
            sqlx::query(
                "INSERT INTO native_outbox(account_id,workspace_id,dedupe_key,kind,payload)
                 VALUES ($1,$2,$3,'schedule_run',$4)",
            )
            .bind(&source.identity().account_id)
            .bind(&source.identity().env_id)
            .bind(format!("schedule:{run_id}"))
            .bind(retained_source.to_string())
            .execute(&backfill_pool)
            .await
            .unwrap();
            sqlx::query(
                "INSERT INTO native_pauses
                 (run_id,step_id,function_id,account_id,event_name,expression,trigger_event,
                  created_at_ms,expires_at_ms,state,opcode,signal_id)
                 VALUES ($1,$2,$3,$4,NULL,NULL,'{}',$5,$6,'pending','WaitForSignal',$7)",
            )
            .bind(&run_id)
            .bind(format!("wait-v{version}"))
            .bind(&source.identity().function_id)
            .bind(&source.identity().account_id)
            .bind(now)
            .bind(now + 60_000)
            .bind(format!("backfill-v{version}"))
            .execute(&backfill_pool)
            .await
            .unwrap();
        }
        PostgresPauseStore::new(backfill_pool.clone())
            .migrate()
            .await
            .unwrap();
        let workspace_id: String = sqlx::query_scalar(
            "SELECT workspace_id FROM native_pauses WHERE run_id=$1 AND step_id='wait'",
        )
        .bind(&source.identity().run_id)
        .fetch_one(&backfill_pool)
        .await
        .unwrap();
        assert_eq!(workspace_id, source.identity().env_id);
        let versioned_workspaces: Vec<String> = sqlx::query_scalar(
            "SELECT workspace_id FROM native_pauses WHERE signal_id LIKE 'backfill-v%' ORDER BY signal_id",
        )
        .fetch_all(&backfill_pool)
        .await
        .unwrap();
        assert_eq!(
            versioned_workspaces,
            vec![source.identity().env_id.clone(); 3],
            "all supported retained-source identity paths backfill the same tenant"
        );
        let versions: Vec<i64> = sqlx::query_scalar(
            "SELECT version FROM inngest_rust_pause_migrations ORDER BY version",
        )
        .fetch_all(&backfill_pool)
        .await
        .unwrap();
        assert_eq!(versions, [1, 2, 3]);

        let unknown_pool = database(&unknown_owner_uri).await;
        install_pause_v2_only(&unknown_pool).await;
        let unknown_run_id = ulid::Ulid::new().to_string();
        sqlx::query(
            "INSERT INTO native_pauses
             (run_id,step_id,function_id,account_id,event_name,expression,trigger_event,
              created_at_ms,expires_at_ms,state,opcode,signal_id)
             VALUES ($1,'orphan','00000000-0000-4000-8000-000000000099',
               '00000000-0000-4000-8000-000000000098',NULL,NULL,'{}',1,60001,
               'pending','WaitForSignal','unknown-owner')",
        )
        .bind(&unknown_run_id)
        .execute(&unknown_pool)
        .await
        .unwrap();
        let mismatched_run_id = ulid::Ulid::new().to_string();
        let mismatched_source_run_id = ulid::Ulid::new().to_string();
        let mismatched_source = serde_json::json!({
            "v": 1,
            "identity": {
                "runId": mismatched_source_run_id,
                "accountId": "00000000-0000-4000-8000-000000000098",
                "functionId": "00000000-0000-4000-8000-000000000099",
                "envId": "00000000-0000-4000-8000-000000000097"
            }
        });
        sqlx::query(
            "INSERT INTO native_outbox(account_id,workspace_id,dedupe_key,kind,payload)
             VALUES ('00000000-0000-4000-8000-000000000098',
               '00000000-0000-4000-8000-000000000097',$1,'schedule_run',$2)",
        )
        .bind(format!("schedule:{mismatched_run_id}"))
        .bind(mismatched_source.to_string())
        .execute(&unknown_pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO native_pauses
             (run_id,step_id,function_id,account_id,event_name,expression,trigger_event,
              created_at_ms,expires_at_ms,state,opcode,signal_id)
             VALUES ($1,'mismatched','00000000-0000-4000-8000-000000000099',
               '00000000-0000-4000-8000-000000000098',NULL,NULL,'{}',1,60001,
               'pending','WaitForSignal','mismatched-source')",
        )
        .bind(&mismatched_run_id)
        .execute(&unknown_pool)
        .await
        .unwrap();
        for (signal_id, run_id, retained_source) in [
            {
                let run_id = ulid::Ulid::new().to_string();
                let conflicting_identity = ulid::Ulid::new().to_string();
                (
                    "v4-conflicting-top-level",
                    run_id.clone(),
                    serde_json::json!({
                        "v": 4,
                        "identity": {
                            "runId": conflicting_identity,
                            "accountId": "00000000-0000-4000-8000-000000000098",
                            "functionId": "00000000-0000-4000-8000-000000000099",
                            "envId": "00000000-0000-4000-8000-000000000097"
                        },
                        "schedule": {
                            "v": 1,
                            "identity": {
                                "runId": run_id,
                                "accountId": "00000000-0000-4000-8000-000000000098",
                                "functionId": "00000000-0000-4000-8000-000000000099",
                                "envId": "00000000-0000-4000-8000-000000000097"
                            }
                        }
                    }),
                )
            },
            {
                let run_id = ulid::Ulid::new().to_string();
                let wrong_nested_run_id = ulid::Ulid::new().to_string();
                (
                    "v4-wrong-nested-run-id",
                    run_id,
                    serde_json::json!({
                        "v": 4,
                        "schedule": {
                            "v": 1,
                            "identity": {
                                "runId": wrong_nested_run_id,
                                "accountId": "00000000-0000-4000-8000-000000000098",
                                "functionId": "00000000-0000-4000-8000-000000000099",
                                "envId": "00000000-0000-4000-8000-000000000097"
                            }
                        }
                    }),
                )
            },
        ] {
            sqlx::query(
                "INSERT INTO native_outbox(account_id,workspace_id,dedupe_key,kind,payload)
                 VALUES ('00000000-0000-4000-8000-000000000098',
                   '00000000-0000-4000-8000-000000000097',$1,'schedule_run',$2)",
            )
            .bind(format!("schedule:{run_id}"))
            .bind(retained_source.to_string())
            .execute(&unknown_pool)
            .await
            .unwrap();
            sqlx::query(
                "INSERT INTO native_pauses
                 (run_id,step_id,function_id,account_id,event_name,expression,trigger_event,
                  created_at_ms,expires_at_ms,state,opcode,signal_id)
                 VALUES ($1,$2,'00000000-0000-4000-8000-000000000099',
                   '00000000-0000-4000-8000-000000000098',NULL,NULL,'{}',1,60001,
                   'pending','WaitForSignal',$3)",
            )
            .bind(&run_id)
            .bind(format!("step-{signal_id}"))
            .bind(signal_id)
            .execute(&unknown_pool)
            .await
            .unwrap();
        }
        assert!(
            PostgresPauseStore::new(unknown_pool.clone())
                .migrate()
                .await
                .is_err(),
            "workspace migration must reject a pause with no exact retained owner"
        );
        let workspace_column_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM information_schema.columns
                            WHERE table_schema=current_schema() AND table_name='native_pauses'
                              AND column_name='workspace_id')",
        )
        .fetch_one(&unknown_pool)
        .await
        .unwrap();
        let unknown_versions: Vec<i64> = sqlx::query_scalar(
            "SELECT version FROM inngest_rust_pause_migrations ORDER BY version",
        )
        .fetch_all(&unknown_pool)
        .await
        .unwrap();
        assert!(
            !workspace_column_exists,
            "failed migration rolls back its DDL"
        );
        assert_eq!(unknown_versions, [1, 2]);
    }
}
