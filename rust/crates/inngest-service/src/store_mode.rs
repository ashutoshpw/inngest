//! Read-only inspection of the SQLite store's durable worker ownership.

use serde::Serialize;
use sqlx::{Row, Sqlite, SqlitePool, Transaction, sqlite::SqlitePoolOptions};
use std::{path::Path, time::Duration};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StoreMode {
    Uninitialized,
    LegacyUntracked,
    Legacy,
    Direct,
    Invalid,
}

impl StoreMode {
    fn label(self) -> &'static str {
        match self {
            Self::Uninitialized => "uninitialized",
            Self::LegacyUntracked => "legacy (ownership not tracked yet)",
            Self::Legacy => "legacy",
            Self::Direct => "direct",
            Self::Invalid => "invalid or incomplete ownership schema",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ActiveStoreSession {
    pub mode: String,
    pub lease_until_ms: i64,
    pub created_at_ms: i64,
}

/// A point-in-time, read-only view. Startup always rechecks these conditions
/// under its `BEGIN IMMEDIATE` transaction before recording a mode lease.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct StoreModeReport {
    pub sqlite_path: Option<String>,
    pub mode: StoreMode,
    pub schema_version: Option<i64>,
    pub direct_store_id: Option<String>,
    pub active_sessions: Vec<ActiveStoreSession>,
    pub expired_sessions: i64,
    pub active_non_direct_runs: i64,
    pub application_data_present: bool,
    pub legacy_schedule_assignments: i64,
    pub pending_legacy_schedule_assignments: i64,
    pub untouched_legacy_schedule_assignments: i64,
    pub touched_legacy_schedule_assignments: i64,
    pub direct_start_ready: bool,
    pub legacy_start_ready: bool,
    pub blockers: Vec<String>,
    pub legacy_start_blocker: Option<String>,
    pub operator_action: String,
}

pub async fn inspect_path(path: &Path) -> Result<StoreModeReport, String> {
    if !path.is_file() {
        return Err(format!(
            "SQLite store does not exist: {} (inspection does not create stores)",
            path.display()
        ));
    }

    let options = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(path)
        .read_only(true)
        .create_if_missing(false)
        .busy_timeout(Duration::from_secs(2));
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await
        .map_err(|error| format!("could not open SQLite store read-only: {error}"))?;
    let result = inspect_pool(&pool, wall_now_ms()).await.map(|mut report| {
        report.sqlite_path = Some(path.display().to_string());
        report
    });
    pool.close().await;
    result
}

pub(crate) async fn inspect_pool(
    pool: &SqlitePool,
    now_ms: i64,
) -> Result<StoreModeReport, String> {
    let mut transaction = pool
        .begin()
        .await
        .map_err(|_| "could not open read-only store inspection snapshot".to_owned())?;
    let has_schema_version = table_exists(&mut transaction, "native_schema_version")
        .await
        .map_err(|_| "could not inspect the native schema version".to_owned())?;
    let schema_version = if has_schema_version {
        sqlx::query_scalar::<_, Option<i64>>("SELECT max(version) FROM native_schema_version")
            .fetch_one(&mut *transaction)
            .await
            .map_err(|_| "could not read the native schema version".to_owned())?
    } else {
        None
    };
    let user_table_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM sqlite_master
         WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
    )
    .fetch_one(&mut *transaction)
    .await
    .map_err(|_| "could not inspect SQLite schema tables".to_owned())?;

    let has_direct_store = table_exists(&mut transaction, "native_direct_store")
        .await
        .map_err(|_| "could not inspect the direct store marker".to_owned())?;
    let has_sessions = table_exists(&mut transaction, "native_service_sessions")
        .await
        .map_err(|_| "could not inspect the service session table".to_owned())?;
    let has_status = table_exists(&mut transaction, "native_run_status")
        .await
        .map_err(|_| "could not inspect native run status".to_owned())?;
    let has_owners = table_exists(&mut transaction, "native_run_owners")
        .await
        .map_err(|_| "could not inspect native run owners".to_owned())?;
    let has_outbox = table_exists(&mut transaction, "native_outbox")
        .await
        .map_err(|_| "could not inspect native schedule outbox".to_owned())?;

    let mut report = StoreModeReport {
        sqlite_path: None,
        mode: if user_table_count == 0 {
            StoreMode::Uninitialized
        } else {
            StoreMode::LegacyUntracked
        },
        schema_version,
        direct_store_id: None,
        active_sessions: Vec::new(),
        expired_sessions: 0,
        active_non_direct_runs: 0,
        application_data_present: false,
        legacy_schedule_assignments: 0,
        pending_legacy_schedule_assignments: 0,
        untouched_legacy_schedule_assignments: 0,
        touched_legacy_schedule_assignments: 0,
        direct_start_ready: false,
        legacy_start_ready: true,
        blockers: Vec::new(),
        legacy_start_blocker: None,
        operator_action: String::new(),
    };

    report.application_data_present = has_application_data(&mut transaction).await?;

    if user_table_count == 0 {
        report.legacy_start_ready = false;
        report.legacy_start_blocker = Some("the SQLite store has no application schema".to_owned());
        report
            .blockers
            .push("the SQLite store has no application schema".to_owned());
        report.operator_action =
            "start the existing service mode against this path to initialize its schema".to_owned();
        transaction
            .commit()
            .await
            .map_err(|_| "could not close read-only store inspection snapshot".to_owned())?;
        return Ok(report);
    }

    if !has_direct_store && !has_sessions {
        report.blockers.push(
            "service ownership tables are not installed; direct mode cannot be evaluated safely"
                .to_owned(),
        );
        report.operator_action =
            "run the existing legacy service once to apply additive ownership migrations, then inspect again"
                .to_owned();
        transaction
            .commit()
            .await
            .map_err(|_| "could not close read-only store inspection snapshot".to_owned())?;
        return Ok(report);
    }

    if !has_direct_store || !has_sessions || !has_status || !has_owners || !has_outbox {
        report.mode = StoreMode::Invalid;
        report.legacy_start_ready = false;
        report.legacy_start_blocker = Some("the ownership schema is partial".to_owned());
        report.blockers.push(
            "the ownership schema is partial; startup must not select or change a mode".to_owned(),
        );
        report.operator_action =
            "preserve this database and repair or restore the schema before starting workers"
                .to_owned();
        transaction
            .commit()
            .await
            .map_err(|_| "could not close read-only store inspection snapshot".to_owned())?;
        return Ok(report);
    }

    let sessions: Vec<(String, i64, i64)> = sqlx::query_as(
        "SELECT mode, lease_until_ms, created_at_ms FROM native_service_sessions
         WHERE lease_until_ms > ? ORDER BY mode, created_at_ms",
    )
    .bind(now_ms)
    .fetch_all(&mut *transaction)
    .await
    .map_err(|_| "could not read active service sessions".to_owned())?;
    report.expired_sessions = sqlx::query_scalar(
        "SELECT count(*) FROM native_service_sessions WHERE lease_until_ms <= ?",
    )
    .bind(now_ms)
    .fetch_one(&mut *transaction)
    .await
    .map_err(|_| "could not count expired service sessions".to_owned())?;
    report.active_sessions = sessions
        .iter()
        .map(|(mode, lease_until_ms, created_at_ms)| ActiveStoreSession {
            mode: mode.clone(),
            lease_until_ms: *lease_until_ms,
            created_at_ms: *created_at_ms,
        })
        .collect();
    let direct_ids: Vec<String> = sqlx::query_scalar(
        "SELECT store_id FROM native_direct_store WHERE singleton = 1 ORDER BY singleton",
    )
    .fetch_all(&mut *transaction)
    .await
    .map_err(|_| "could not read the durable direct store identity".to_owned())?;
    if direct_ids.len() > 1
        || direct_ids
            .first()
            .is_some_and(|id| uuid::Uuid::parse_str(id).is_err())
    {
        report.mode = StoreMode::Invalid;
        report.legacy_start_ready = false;
        report.legacy_start_blocker = Some("the direct store identity is malformed".to_owned());
        report
            .blockers
            .push("the direct store identity is malformed".to_owned());
        report.operator_action =
            "preserve the database and investigate the ownership marker before startup".to_owned();
        transaction
            .commit()
            .await
            .map_err(|_| "could not close read-only store inspection snapshot".to_owned())?;
        return Ok(report);
    }
    report.direct_store_id = direct_ids.first().cloned();
    report.mode = if report.direct_store_id.is_some() {
        StoreMode::Direct
    } else {
        StoreMode::Legacy
    };
    let direct_marker_exists = report.direct_store_id.is_some();

    if sessions
        .iter()
        .any(|(mode, _, _)| mode != "legacy" && mode != "direct")
    {
        report.mode = StoreMode::Invalid;
        report.legacy_start_ready = false;
        report.legacy_start_blocker = Some("a service lease has an unknown owner mode".to_owned());
        report
            .blockers
            .push("a service lease has an unknown owner mode".to_owned());
        report.operator_action =
            "preserve the database and investigate the ownership lease before startup".to_owned();
        transaction
            .commit()
            .await
            .map_err(|_| "could not close read-only store inspection snapshot".to_owned())?;
        return Ok(report);
    }
    if report.direct_store_id.is_none()
        && report
            .active_sessions
            .iter()
            .any(|session| session.mode == "direct")
    {
        report.mode = StoreMode::Invalid;
        report.legacy_start_ready = false;
        report.legacy_start_blocker =
            Some("a live direct lease exists without the durable direct store marker".to_owned());
        report
            .blockers
            .push("a live direct lease exists without the durable direct store marker".to_owned());
        report.operator_action =
            "preserve the database and investigate this inconsistent ownership state".to_owned();
        transaction
            .commit()
            .await
            .map_err(|_| "could not close read-only store inspection snapshot".to_owned())?;
        return Ok(report);
    }

    if report.direct_store_id.is_none() {
        let direct_owner_exists: i64 = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM native_run_owners WHERE owner = 'direct')",
        )
        .fetch_one(&mut *transaction)
        .await
        .map_err(|_| "could not inspect direct run ownership".to_owned())?;
        if direct_owner_exists != 0 {
            report.mode = StoreMode::Invalid;
            report.legacy_start_ready = false;
            report.legacy_start_blocker = Some(
                "direct-owned run records exist without the durable direct store marker".to_owned(),
            );
            report.blockers.push(
                "direct-owned run records exist without the durable direct store marker".to_owned(),
            );
            report.operator_action =
                "preserve this database and investigate the inconsistent direct ownership state"
                    .to_owned();
            transaction
                .commit()
                .await
                .map_err(|_| "could not close read-only store inspection snapshot".to_owned())?;
            return Ok(report);
        }
    }

    let (active_non_direct_runs, active_runs_blocking_direct) =
        inspect_active_runs(&mut transaction, direct_marker_exists).await?;
    report.active_non_direct_runs = active_non_direct_runs;
    report.legacy_schedule_assignments = sqlx::query_scalar(
        "SELECT count(*) FROM native_run_owners ro
         JOIN native_outbox o ON o.id = ro.outbox_id
         WHERE ro.owner = 'legacy' AND o.kind = 'schedule_run'",
    )
    .fetch_one(&mut *transaction)
    .await
    .map_err(|_| "could not inspect legacy schedule assignments".to_owned())?;
    report.touched_legacy_schedule_assignments = sqlx::query_scalar(
        "SELECT count(*) FROM native_run_owners ro
         JOIN native_outbox o ON o.id = ro.outbox_id
         WHERE ro.owner = 'legacy' AND o.kind = 'schedule_run'
           AND (o.outcome IS NOT NULL OR o.completed_at IS NOT NULL
                OR o.recovery_halt IS NOT NULL OR o.attempts <> 0
                OR o.claim_token IS NOT NULL OR o.claim_until IS NOT NULL
                OR o.claim_until_ms IS NOT NULL OR o.prepared_payload IS NOT NULL
                OR o.prepared_sha256 IS NOT NULL OR o.had_unknown <> 0)",
    )
    .fetch_one(&mut *transaction)
    .await
    .map_err(|_| "could not inspect legacy schedule progress".to_owned())?;
    report.pending_legacy_schedule_assignments = sqlx::query_scalar(
        "SELECT count(*) FROM native_outbox o
         LEFT JOIN native_run_owners ro ON ro.outbox_id = o.id
         WHERE o.kind = 'schedule_run' AND o.outcome IS NULL
           AND o.completed_at IS NULL
           AND (ro.owner IS NULL OR ro.owner = 'legacy')",
    )
    .fetch_one(&mut *transaction)
    .await
    .map_err(|_| "could not inspect pending legacy schedule work".to_owned())?;
    report.untouched_legacy_schedule_assignments = report
        .legacy_schedule_assignments
        .saturating_sub(report.touched_legacy_schedule_assignments);

    let opposite_live_sessions = report
        .active_sessions
        .iter()
        .filter(|session| session.mode == "legacy")
        .count();
    if opposite_live_sessions > 0 {
        report.blockers.push(format!(
            "{opposite_live_sessions} live {} service session(s) still hold the store",
            "legacy"
        ));
    }
    if active_runs_blocking_direct > 0 {
        report.blockers.push(format!(
            "{active_runs_blocking_direct} active run(s) are not owned by the direct worker"
        ));
    }
    let schedule_blockers: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM native_outbox o
         LEFT JOIN native_run_owners ro ON ro.outbox_id = o.id
         WHERE o.kind = 'schedule_run' AND o.outcome IS NULL
           AND o.completed_at IS NULL
           AND (ro.owner IS NULL OR ro.owner = 'legacy')
           AND (? = 0 OR ro.owner IS NULL OR o.recovery_halt IS NOT NULL
                OR o.attempts <> 0 OR o.claim_token IS NOT NULL
                OR o.claim_until IS NOT NULL OR o.claim_until_ms IS NOT NULL
                OR o.prepared_payload IS NOT NULL OR o.prepared_sha256 IS NOT NULL
                OR o.had_unknown <> 0)",
    )
    .bind(i64::from(direct_marker_exists))
    .fetch_one(&mut *transaction)
    .await
    .map_err(|_| "could not inspect legacy schedule blockers".to_owned())?;
    if schedule_blockers > 0 {
        report.blockers.push(format!(
            "{schedule_blockers} legacy schedule assignment(s) must drain before direct startup"
        ));
    }
    report.direct_start_ready = report.blockers.is_empty();
    report.legacy_start_ready = !direct_marker_exists
        && !report
            .active_sessions
            .iter()
            .any(|session| session.mode == "direct");
    if !report.legacy_start_ready && direct_marker_exists {
        report.legacy_start_blocker = Some(
            "the direct ownership marker is durable; automatic downgrade is not available"
                .to_owned(),
        );
    }

    report.operator_action = if direct_marker_exists {
        if report.direct_start_ready {
            "restart only with --direct-worker; the durable direct keyspace is already selected"
                .to_owned()
        } else {
            "keep the database intact and inspect each listed legacy-owned blocker; there is no automatic downgrade or ownership reset".to_owned()
        }
    } else if report.direct_start_ready && report.application_data_present {
        "existing application or workflow data is present; automatic startup stays on the legacy dispatcher even though work is drained. After reviewing the store and taking a backup, choose --direct-worker explicitly to install the durable direct marker".to_owned()
    } else if report.direct_start_ready {
        "the migrated store has no application or workflow rows; automatic startup selects direct and installs the durable marker. Use --legacy-worker to keep the legacy dispatcher. Startup rechecks ownership transactionally".to_owned()
    } else {
        "automatic startup keeps the legacy dispatcher while legacy leases or pending work remain; allow them to drain, then restart. An explicit --direct-worker request fails closed until the blockers clear".to_owned()
    };

    transaction
        .commit()
        .await
        .map_err(|_| "could not close read-only store inspection snapshot".to_owned())?;
    Ok(report)
}

pub fn render_human(path: &Path, report: &StoreModeReport) -> String {
    let schema = report.schema_version.map_or_else(
        || "not installed".to_owned(),
        |version| format!("v{version}"),
    );
    let marker = report
        .direct_store_id
        .as_deref()
        .unwrap_or("none (legacy ownership)");
    let mut output = format!(
        "SQLite store: {}\nMode: {}\nNative schema: {}\nDirect store ID: {}\nApplication/workflow data: {}\nActive service sessions: {}\nExpired service sessions: {}\nActive non-direct runs: {}\nLegacy schedule assignments: {} ({} pending, {} untouched, {} progressed)\nDirect start: {}\nLegacy start: {}\n",
        path.display(),
        report.mode.label(),
        schema,
        marker,
        if report.application_data_present {
            "present"
        } else {
            "none"
        },
        report.active_sessions.len(),
        report.expired_sessions,
        report.active_non_direct_runs,
        report.legacy_schedule_assignments,
        report.pending_legacy_schedule_assignments,
        report.untouched_legacy_schedule_assignments,
        report.touched_legacy_schedule_assignments,
        if report.direct_start_ready {
            "ready to recheck at startup"
        } else {
            "blocked"
        },
        if report.legacy_start_ready {
            "available"
        } else {
            "blocked"
        },
    );
    for session in &report.active_sessions {
        output.push_str(&format!(
            "  live {} lease through {} ms (created {} ms)\n",
            session.mode, session.lease_until_ms, session.created_at_ms
        ));
    }
    if let Some(blocker) = &report.legacy_start_blocker {
        output.push_str("Legacy start blocker: ");
        output.push_str(blocker);
        output.push('\n');
    }
    if report.blockers.is_empty() {
        output.push_str("Blockers: none\n");
    } else {
        output.push_str("Blockers:\n");
        for blocker in &report.blockers {
            output.push_str("  - ");
            output.push_str(blocker);
            output.push('\n');
        }
    }
    output.push_str("Next action: ");
    output.push_str(&report.operator_action);
    output.push_str("\nThis report is read-only and point-in-time; startup rechecks ownership transactionally.\n");
    output
}

const APPLICATION_DATA_TABLES: &[&str] = &[
    "apps",
    "functions",
    "events",
    "function_runs",
    "function_finishes",
    "history",
    "event_batches",
    "traces",
    "trace_runs",
    "queue_snapshot_chunks",
    "spans",
    "worker_connections",
    "native_outbox",
    "native_run_status",
    "native_run_owners",
    "native_finalizations",
    "native_pauses",
];

/// Returns whether any application or workflow table contains durable rows.
/// Migration ledgers, schema versions, service leases, and the direct marker
/// itself are intentionally excluded from this fresh-store check.
pub(crate) async fn has_application_data(
    transaction: &mut Transaction<'_, Sqlite>,
) -> Result<bool, String> {
    for table in APPLICATION_DATA_TABLES {
        if !table_exists(transaction, table)
            .await
            .map_err(|_| "could not inspect application and workflow tables".to_owned())?
        {
            continue;
        }
        let has_rows: i64 = match *table {
            "apps" => sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM apps)"),
            "functions" => sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM functions)"),
            "events" => sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM events)"),
            "function_runs" => sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM function_runs)"),
            "function_finishes" => {
                sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM function_finishes)")
            }
            "history" => sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM history)"),
            "event_batches" => sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM event_batches)"),
            "traces" => sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM traces)"),
            "trace_runs" => sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM trace_runs)"),
            "queue_snapshot_chunks" => {
                sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM queue_snapshot_chunks)")
            }
            "spans" => sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM spans)"),
            "worker_connections" => {
                sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM worker_connections)")
            }
            "native_outbox" => sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM native_outbox)"),
            "native_run_status" => {
                sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM native_run_status)")
            }
            "native_run_owners" => {
                sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM native_run_owners)")
            }
            "native_finalizations" => {
                sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM native_finalizations)")
            }
            "native_pauses" => sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM native_pauses)"),
            _ => unreachable!("application table list is matched above"),
        }
        .fetch_one(&mut **transaction)
        .await
        .map_err(|_| "could not inspect application and workflow rows".to_owned())?;
        if has_rows != 0 {
            return Ok(true);
        }
    }
    Ok(false)
}

fn wall_now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |time| time.as_millis().min(i64::MAX as u128) as i64)
}

async fn table_exists(
    transaction: &mut Transaction<'_, Sqlite>,
    name: &str,
) -> Result<bool, sqlx::Error> {
    let exists: i64 = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?)",
    )
    .bind(name)
    .fetch_one(&mut **transaction)
    .await?;
    Ok(exists != 0)
}

async fn inspect_active_runs(
    transaction: &mut Transaction<'_, Sqlite>,
    direct_marker_exists: bool,
) -> Result<(i64, i64), String> {
    const PAGE_SIZE: i64 = 128;
    let mut after_rowid = 0_i64;
    let mut active_non_direct_runs = 0_i64;
    let mut active_runs_blocking_direct = 0_i64;
    loop {
        let rows = sqlx::query(
            "SELECT rowid, run_id FROM native_run_status
             WHERE rowid > ? AND status IN ('queued', 'running')
             ORDER BY rowid LIMIT ?",
        )
        .bind(after_rowid)
        .bind(PAGE_SIZE)
        .fetch_all(&mut **transaction)
        .await
        .map_err(|_| "could not inspect active run ownership".to_owned())?;
        if rows.is_empty() {
            break;
        }
        after_rowid = rows
            .last()
            .and_then(|row| row.try_get::<i64, _>("rowid").ok())
            .ok_or_else(|| "active run ownership row is malformed".to_owned())?;
        for row in &rows {
            let bytes: Vec<u8> = row
                .try_get("run_id")
                .map_err(|_| "active run identity is malformed".to_owned())?;
            let bytes: [u8; 16] = bytes
                .try_into()
                .map_err(|_| "active run identity is malformed".to_owned())?;
            let run_id = ulid::Ulid::from_bytes(bytes).to_string();
            let owner: Option<String> =
                sqlx::query_scalar("SELECT owner FROM native_run_owners WHERE run_id = ?")
                    .bind(&run_id)
                    .fetch_optional(&mut **transaction)
                    .await
                    .map_err(|_| "could not read active run owner".to_owned())?;
            if owner.as_deref() == Some("direct") {
                continue;
            }
            active_non_direct_runs += 1;

            let recoverable_legacy = direct_marker_exists
                && owner.as_deref() == Some("legacy")
                && sqlx::query_scalar::<_, i64>(
                    "SELECT EXISTS(
                         SELECT 1 FROM native_run_owners ro
                         JOIN native_outbox o ON o.id = ro.outbox_id
                         WHERE ro.run_id = ? AND ro.owner = 'legacy'
                           AND o.kind = 'schedule_run'
                           AND o.outcome IS NULL AND o.completed_at IS NULL
                           AND o.recovery_halt IS NULL AND o.attempts = 0
                           AND o.claim_token IS NULL AND o.claim_until IS NULL
                           AND o.claim_until_ms IS NULL AND o.prepared_payload IS NULL
                           AND o.prepared_sha256 IS NULL AND o.had_unknown = 0
                     )",
                )
                .bind(&run_id)
                .fetch_one(&mut **transaction)
                .await
                .map_err(|_| "could not inspect recoverable legacy run ownership".to_owned())?
                    != 0;
            if !recoverable_legacy {
                active_runs_blocking_direct += 1;
            }
        }
        if rows.len() < PAGE_SIZE as usize {
            break;
        }
    }
    Ok((active_non_direct_runs, active_runs_blocking_direct))
}

#[cfg(test)]
mod tests {
    use super::{StoreMode, inspect_path, render_human};
    use crate::migrations::migrate;
    use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
    use std::fs;
    use tempfile::TempDir;

    #[tokio::test]
    async fn inspection_refuses_missing_path_without_creating_a_store() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("missing.db");
        assert!(
            inspect_path(&path)
                .await
                .unwrap_err()
                .contains("does not exist")
        );
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn inspection_of_initialized_legacy_store_is_read_only() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("main.db");
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(&path)
                    .create_if_missing(true),
            )
            .await
            .unwrap();
        migrate(&pool).await.unwrap();
        pool.close().await;

        let bytes_before = fs::read(&path).unwrap();
        let report = inspect_path(&path).await.unwrap();
        let bytes_after = fs::read(&path).unwrap();
        assert_eq!(report.sqlite_path.as_deref(), path.to_str());
        assert_eq!(report.mode, StoreMode::Legacy);
        assert!(report.direct_start_ready);
        assert!(report.legacy_start_ready);
        assert_eq!(report.direct_store_id, None);
        assert!(!report.application_data_present);
        assert_eq!(report.pending_legacy_schedule_assignments, 0);
        assert!(
            report
                .operator_action
                .contains("automatic startup selects direct")
        );
        assert!(report.active_sessions.is_empty());
        assert_eq!(
            bytes_after, bytes_before,
            "inspection must not mutate SQLite"
        );
    }

    #[tokio::test]
    async fn inspection_classifies_go_event_rows_as_existing_application_data() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("go-history.db");
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(&path)
                    .create_if_missing(true),
            )
            .await
            .unwrap();
        migrate(&pool).await.unwrap();
        sqlx::query(
            "INSERT INTO events(
                internal_id, account_id, workspace_id, event_id, event_name,
                event_data, event_user, event_ts
             ) VALUES (zeroblob(16), 'account', 'workspace',
                       '01J7Y9W6GQ0000000000000002', 'example.event', '{}', '{}',
                       '2026-12-28 00:00:00.000')",
        )
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        let report = inspect_path(&path).await.unwrap();
        assert!(report.application_data_present);
        assert!(report.direct_start_ready);
        assert!(
            report
                .operator_action
                .contains("stays on the legacy dispatcher")
        );
        assert!(render_human(&path, &report).contains("Application/workflow data: present"));
    }

    #[tokio::test]
    async fn malformed_marker_report_keeps_active_sessions_visible() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("malformed.db");
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(&path)
                    .create_if_missing(true),
            )
            .await
            .unwrap();
        migrate(&pool).await.unwrap();
        sqlx::query("DROP TABLE native_direct_store")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "CREATE TABLE native_direct_store (
                singleton INTEGER, store_id TEXT, created_at_ms INTEGER
            )",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO native_direct_store(singleton, store_id, created_at_ms)
             VALUES (1, 'not-a-uuid', 1)",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO native_service_sessions(session_id, mode, lease_until_ms, created_at_ms)
             VALUES ('00000000-0000-4000-8000-000000000033', 'legacy', 2000000000000, 1)",
        )
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        let report = inspect_path(&path).await.unwrap();
        assert_eq!(report.mode, StoreMode::Invalid);
        assert_eq!(report.active_sessions.len(), 1);
        assert_eq!(report.active_sessions[0].mode, "legacy");
    }

    #[tokio::test]
    async fn inspection_reports_uninitialized_file_without_migrating_it() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("empty.db");
        fs::write(&path, []).unwrap();
        let report = inspect_path(&path).await.unwrap();
        assert_eq!(report.mode, StoreMode::Uninitialized);
        assert!(!report.direct_start_ready);
        assert!(!report.legacy_start_ready);
        assert!(
            report
                .blockers
                .iter()
                .any(|message| message.contains("no application schema"))
        );
        assert_eq!(fs::metadata(&path).unwrap().len(), 0);
    }
}
