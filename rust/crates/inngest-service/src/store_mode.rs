//! Inspection and explicitly confirmed transition of SQLite worker ownership.

use serde::Serialize;
use sqlx::{Connection, Row, Sqlite, SqlitePool, Transaction, sqlite::SqlitePoolOptions};
use std::{
    collections::BTreeMap,
    ffi::{CStr, CString},
    fs::{self, OpenOptions},
    os::raw::c_char,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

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
    pub direct_start_blocker: Option<String>,
    pub legacy_start_ready: bool,
    pub blockers: Vec<String>,
    pub legacy_start_blocker: Option<String>,
    pub operator_action: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct StoreTransitionReport {
    pub store: StoreModeReport,
    pub target_mode: StoreMode,
    pub ready: bool,
    pub applied: bool,
    pub backup_path: Option<String>,
    pub blockers: Vec<String>,
    pub message: String,
}

const TRANSITION_CONFIRMATION: &str = "--confirm-legacy-drained is required to assert that all Go and Rust legacy workers are stopped and their external Valkey work is drained";
static BACKUP_STAGING_SEQUENCE: AtomicU64 = AtomicU64::new(0);

struct BackupStaging {
    directory: PathBuf,
    database: PathBuf,
    reserved: fs::File,
}

impl BackupStaging {
    fn cleanup(self) -> Result<(), String> {
        let Self {
            directory,
            database,
            reserved,
        } = self;
        drop(reserved);

        let artifacts = backup_artifact_paths(&database);
        let entries = fs::read_dir(&directory).map_err(|error| {
            format!(
                "could not inspect owned backup staging directory {}: {error}",
                directory.display()
            )
        })?;
        let mut errors = Vec::new();
        for entry in entries {
            match entry {
                Ok(entry) => {
                    let entry_path = entry.path();
                    if !artifacts.iter().any(|artifact| artifact == &entry_path) {
                        errors.push(format!(
                            "unexpected backup staging entry was left untouched: {}",
                            entry_path.display()
                        ));
                    }
                }
                Err(error) => errors.push(format!(
                    "could not inspect an entry in backup staging directory {}: {error}",
                    directory.display()
                )),
            }
        }

        for artifact in artifacts {
            match fs::symlink_metadata(&artifact) {
                Ok(metadata) if metadata.file_type().is_file() => {
                    if let Err(error) = fs::remove_file(&artifact) {
                        errors.push(format!(
                            "could not remove owned backup staging file {}: {error}",
                            artifact.display()
                        ));
                    }
                }
                Ok(_) => errors.push(format!(
                    "unexpected non-file backup staging entry was left untouched: {}",
                    artifact.display()
                )),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => errors.push(format!(
                    "could not inspect backup staging file {}: {error}",
                    artifact.display()
                )),
            }
        }

        if let Err(error) = fs::remove_dir(&directory) {
            errors.push(format!(
                "could not remove backup staging directory {}: {error}",
                directory.display()
            ));
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("; "))
        }
    }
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

/// Reviews or explicitly applies the one-way legacy-to-direct store transition.
/// The dry-run opens SQLite read-only. Apply rechecks under `BEGIN IMMEDIATE`,
/// creates and validates an online backup, then installs only the durable mode
/// marker; it never starts a service session or applies schema migrations.
pub async fn transition_path(
    path: &Path,
    backup_path: Option<&Path>,
    apply: bool,
    confirm_legacy_drained: bool,
) -> Result<StoreTransitionReport, String> {
    if !path.is_file() {
        return Err(format!(
            "SQLite store does not exist: {} (transition does not create stores)",
            path.display()
        ));
    }
    if apply && !confirm_legacy_drained {
        return Err(TRANSITION_CONFIRMATION.to_owned());
    }
    if apply && backup_path.is_none() {
        return Err(
            "--apply requires --backup-path for a verified, no-clobber SQLite backup".to_owned(),
        );
    }

    let normalized_backup = backup_path
        .map(|backup| normalize_backup_path(path, backup))
        .transpose()?;
    let options = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(path)
        .read_only(!apply)
        .create_if_missing(false)
        .busy_timeout(Duration::from_secs(5));
    let pool = SqlitePoolOptions::new()
        .max_connections(2)
        .connect_with(options)
        .await
        .map_err(|error| format!("could not open SQLite store for transition review: {error}"))?;
    let mut connection = pool
        .acquire()
        .await
        .map_err(|_| "could not acquire SQLite transition connection".to_owned())?;
    let mut transaction = if apply {
        connection
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(|error| format!("could not lock SQLite store for transition: {error}"))?
    } else {
        connection
            .begin()
            .await
            .map_err(|error| format!("could not open read-only transition snapshot: {error}"))?
    };

    let now_ms = wall_now_ms();
    let store = inspect_pool(&pool, now_ms).await?;
    let mut blockers = transition_storage_blockers(&mut transaction).await?;
    blockers.extend(store.blockers.iter().cloned());
    if store.mode != StoreMode::Legacy {
        blockers.push(match store.mode {
            StoreMode::Direct => {
                "the durable direct marker already exists; no transition is needed".to_owned()
            }
            StoreMode::Uninitialized => {
                "the store has no application schema; run normal service migrations first"
                    .to_owned()
            }
            StoreMode::LegacyUntracked => {
                "ownership tables are not installed; run normal service migrations first".to_owned()
            }
            StoreMode::Invalid => {
                "the ownership state is invalid or incomplete; offline repair is required"
                    .to_owned()
            }
            StoreMode::Legacy => unreachable!(),
        });
    }
    blockers.sort();
    blockers.dedup();

    if !apply {
        transaction
            .commit()
            .await
            .map_err(|_| "could not close read-only transition snapshot".to_owned())?;
        let ready = blockers.is_empty();
        let message = if ready {
            "dry run only: no SQLite or backup files were written. Apply requires an explicit backup path and confirmation that legacy workers and external Valkey work are drained".to_owned()
        } else {
            "dry run only: no SQLite or backup files were written. Resolve every blocker, then run the transition again".to_owned()
        };
        return Ok(StoreTransitionReport {
            store,
            target_mode: StoreMode::Direct,
            ready,
            applied: false,
            backup_path: normalized_backup.map(|path| path.display().to_string()),
            blockers,
            message,
        });
    }

    if !blockers.is_empty() {
        transaction
            .rollback()
            .await
            .map_err(|_| "could not roll back blocked store transition".to_owned())?;
        drop(connection);
        pool.close().await;
        return Err(format!("store transition blocked: {}", blockers.join("; ")));
    }

    let backup_path = normalized_backup.expect("apply requires a normalized backup path");
    let backup_source = inspect_pool(&pool, now_ms).await?;
    if backup_source.mode != StoreMode::Legacy || !backup_source.blockers.is_empty() {
        transaction
            .rollback()
            .await
            .map_err(|_| "could not roll back changed store transition preflight".to_owned())?;
        drop(connection);
        pool.close().await;
        return Err(
            "store ownership changed during transition preflight; no backup or marker was written"
                .to_owned(),
        );
    }

    let staging = match create_backup_staging(&backup_path) {
        Ok(staging) => staging,
        Err(error) => {
            transaction
                .rollback()
                .await
                .map_err(|_| "could not roll back after backup staging failure".to_owned())?;
            drop(connection);
            pool.close().await;
            return Err(error);
        }
    };
    if let Err(error) = online_backup(path, &staging) {
        let error = with_staging_cleanup(error, staging.cleanup());
        transaction
            .rollback()
            .await
            .map_err(|_| "could not roll back after backup failure".to_owned())?;
        drop(connection);
        pool.close().await;
        return Err(error);
    }
    if let Err(error) = verify_backup(&staging.database, &backup_source, now_ms).await {
        let error = with_staging_cleanup(
            format!("SQLite backup verification failed: {error}"),
            staging.cleanup(),
        );
        transaction
            .rollback()
            .await
            .map_err(|_| "could not roll back after backup verification failure".to_owned())?;
        drop(connection);
        pool.close().await;
        return Err(error);
    }
    if let Err(error) = publish_backup(&staging, &backup_path) {
        let error = with_staging_cleanup(error, staging.cleanup());
        transaction
            .rollback()
            .await
            .map_err(|_| "could not roll back after backup publication failure".to_owned())?;
        drop(connection);
        pool.close().await;
        return Err(error);
    }
    let cleanup = staging.cleanup();
    let directory_sync = sync_backup_parent_directory(&backup_path);
    if cleanup.is_err() || directory_sync.is_err() {
        let cleanup_error = cleanup.err();
        let directory_sync_error = directory_sync.err();
        let cleanup_detail = cleanup_error
            .map(|error| format!("staging cleanup failed: {error}"))
            .unwrap_or_default();
        let sync_detail = directory_sync_error
            .map(|error| format!("directory sync failed: {error}"))
            .unwrap_or_default();
        let separator = if !cleanup_detail.is_empty() && !sync_detail.is_empty() {
            "; "
        } else {
            ""
        };
        let rollback_error = transaction
            .rollback()
            .await
            .err()
            .map(|rollback| format!("; rollback also failed: {rollback}"));
        drop(connection);
        pool.close().await;
        return Err(format!(
            "could not finalize the verified backup before installing the direct marker: {}{}{}{}; backup remains at {}",
            cleanup_detail,
            separator,
            sync_detail,
            rollback_error.unwrap_or_default(),
            backup_path.display()
        ));
    }

    sqlx::query(
        "INSERT INTO native_direct_store(singleton, store_id, created_at_ms)
         VALUES (1, ?, ?)",
    )
    .bind(uuid::Uuid::new_v4().to_string())
    .bind(now_ms)
    .execute(&mut *transaction)
    .await
    .map_err(|_| {
        "could not install direct marker; the verified pre-transition backup remains available"
            .to_owned()
    })?;
    transaction.commit().await.map_err(|_| {
        "could not confirm direct marker commit; verify store mode before retrying; the verified pre-transition backup remains available".to_owned()
    })?;
    drop(connection);
    pool.close().await;

    let store = inspect_path(path).await?;
    if store.mode != StoreMode::Direct {
        return Err(format!(
            "direct marker was committed but post-transition inspection returned {:?}; backup remains at {}",
            store.mode,
            backup_path.display()
        ));
    }
    Ok(StoreTransitionReport {
        store,
        target_mode: StoreMode::Direct,
        ready: true,
        applied: true,
        backup_path: Some(backup_path.display().to_string()),
        blockers: Vec::new(),
        message: "direct mode is selected. The verified backup contains the legacy-mode database from immediately before the marker was committed".to_owned(),
    })
}

pub fn render_transition_human(report: &StoreTransitionReport) -> String {
    let mut output = format!(
        "Store transition: legacy -> direct\nReady: {}\nApplied: {}\n",
        report.ready, report.applied
    );
    if let Some(path) = &report.backup_path {
        output.push_str(&format!("Backup: {path}\n"));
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
    output.push_str(&report.message);
    output.push('\n');
    output.push_str("The report cannot inspect external Valkey queues. Legacy workers must be stopped and their queue work drained before applying.\n");
    output.push_str("Rollback requires stopping all workers and restoring both this SQLite backup and a matching Valkey snapshot; direct-mode writes made after transition cannot be merged back automatically.\n");
    output
}

fn normalize_backup_path(source: &Path, backup: &Path) -> Result<PathBuf, String> {
    let source = source
        .canonicalize()
        .map_err(|error| format!("could not resolve SQLite store path: {error}"))?;
    let name = backup
        .file_name()
        .filter(|name| !name.is_empty())
        .ok_or_else(|| "backup path must name a new file".to_owned())?;
    let parent = backup.parent().unwrap_or_else(|| Path::new("."));
    let parent = if parent.as_os_str().is_empty() {
        std::env::current_dir()
            .map_err(|error| format!("could not resolve backup directory: {error}"))?
    } else {
        parent
            .canonicalize()
            .map_err(|error| format!("backup directory must already exist: {error}"))?
    };
    let backup = parent.join(name);
    let source_artifacts = backup_artifact_paths(&source);
    let backup_artifacts = backup_artifact_paths(&backup);
    if let Some(overlap) = source_artifacts
        .iter()
        .find(|source_artifact| backup_artifacts.contains(source_artifact))
    {
        return Err(format!(
            "backup path or SQLite sidecar overlaps the source store or one of its sidecars: {}",
            overlap.display()
        ));
    }
    #[cfg(unix)]
    {
        let source_parent = source
            .parent()
            .ok_or_else(|| "could not resolve SQLite store directory".to_owned())?;
        let backup_parent = backup
            .parent()
            .ok_or_else(|| "could not resolve backup directory".to_owned())?;
        let source_parent_identity = directory_identity(source_parent, "SQLite store")?;
        let backup_parent_identity = directory_identity(backup_parent, "backup")?;
        if let Some(overlap_name) = same_directory_artifact_overlap(
            &source,
            &backup,
            source_parent_identity,
            backup_parent_identity,
        ) {
            return Err(format!(
                "backup path or SQLite sidecar overlaps the source store or one of its sidecars: {}",
                source_parent.join(overlap_name).display()
            ));
        }
    }
    ensure_backup_paths_absent(&backup)?;
    Ok(backup)
}

#[cfg(unix)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct DirectoryIdentity {
    device: u64,
    inode: u64,
}

#[cfg(unix)]
fn directory_identity(path: &Path, description: &str) -> Result<DirectoryIdentity, String> {
    use std::os::unix::fs::MetadataExt;

    let metadata = fs::metadata(path).map_err(|error| {
        format!(
            "could not inspect {description} directory {}: {error}",
            path.display()
        )
    })?;
    Ok(DirectoryIdentity {
        device: metadata.dev(),
        inode: metadata.ino(),
    })
}

#[cfg(unix)]
fn same_directory_artifact_overlap(
    source: &Path,
    backup: &Path,
    source_parent_identity: DirectoryIdentity,
    backup_parent_identity: DirectoryIdentity,
) -> Option<PathBuf> {
    if source_parent_identity != backup_parent_identity {
        return None;
    }

    let source_artifacts = backup_artifact_paths(source);
    let backup_artifacts = backup_artifact_paths(backup);
    source_artifacts.iter().find_map(|source_artifact| {
        let source_name = source_artifact.file_name()?;
        backup_artifacts
            .iter()
            .any(|backup_artifact| backup_artifact.file_name() == Some(source_name))
            .then(|| PathBuf::from(source_name))
    })
}

fn backup_artifact_paths(path: &Path) -> Vec<PathBuf> {
    let mut artifacts = vec![path.to_path_buf()];
    for suffix in ["-wal", "-shm", "-journal"] {
        let mut candidate = path.as_os_str().to_os_string();
        candidate.push(suffix);
        artifacts.push(PathBuf::from(candidate));
    }
    artifacts
}

fn ensure_backup_paths_absent(path: &Path) -> Result<(), String> {
    for candidate in backup_artifact_paths(path) {
        match fs::symlink_metadata(&candidate) {
            Ok(_) => {
                return Err(format!(
                    "backup path or SQLite sidecar already exists; no-clobber transition requires all four paths to be new: {}",
                    candidate.display()
                ));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(format!(
                    "could not inspect backup path or SQLite sidecar {}; refusing transition: {error}",
                    candidate.display()
                ));
            }
        }
    }
    Ok(())
}

fn create_backup_staging(backup_path: &Path) -> Result<BackupStaging, String> {
    let parent = backup_path.parent().unwrap_or_else(|| Path::new("."));
    for _ in 0..128 {
        let sequence = BACKUP_STAGING_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let directory = parent.join(format!(
            ".inngest-store-transition-{}-{sequence}",
            std::process::id()
        ));
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        match builder.create(&directory) {
            Ok(()) => {
                let database = directory.join("backup.sqlite");
                let mut options = OpenOptions::new();
                options.read(true).write(true).create_new(true);
                #[cfg(unix)]
                {
                    use std::os::unix::fs::OpenOptionsExt;
                    options.mode(0o600);
                }
                match options.open(&database) {
                    Ok(reserved) => {
                        return Ok(BackupStaging {
                            directory,
                            database,
                            reserved,
                        });
                    }
                    Err(error) => {
                        let cleanup = fs::remove_dir(&directory).err().map(|cleanup| {
                            format!(
                                "; could not remove empty staging directory {}: {cleanup}",
                                directory.display()
                            )
                        });
                        return Err(format!(
                            "could not reserve SQLite backup inside staging directory {}: {error}{}",
                            directory.display(),
                            cleanup.unwrap_or_default()
                        ));
                    }
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => {
                return Err(format!(
                    "could not create private SQLite backup staging directory {}: {error}",
                    directory.display()
                ));
            }
        }
    }
    Err("could not allocate a unique SQLite backup staging directory".to_owned())
}

fn with_staging_cleanup(error: String, cleanup: Result<(), String>) -> String {
    match cleanup {
        Ok(()) => error,
        Err(cleanup) => format!("{error}; backup staging cleanup failed: {cleanup}"),
    }
}

fn publish_backup(staging: &BackupStaging, destination: &Path) -> Result<(), String> {
    ensure_backup_paths_absent(destination)?;
    fs::hard_link(&staging.database, destination).map_err(|error| {
        format!(
            "could not publish verified SQLite backup at {} without clobbering an existing path: {error}",
            destination.display()
        )
    })
}

async fn transition_storage_blockers(
    transaction: &mut Transaction<'_, Sqlite>,
) -> Result<Vec<String>, String> {
    let latest_goose = crate::migrations::latest_goose_version();
    let latest_native = crate::migrations::latest_native_version();
    let goose_rows = sqlx::query("SELECT version_id, is_applied FROM goose_db_version ORDER BY id")
        .fetch_all(&mut **transaction)
        .await
        .map_err(|_| "the shared Goose migration ledger is missing or unreadable".to_owned())?;
    let mut goose_state = BTreeMap::<i64, bool>::new();
    for row in goose_rows {
        let version: i64 = row
            .try_get("version_id")
            .map_err(|_| "the shared Goose migration ledger has an invalid version".to_owned())?;
        let applied: i64 = row
            .try_get("is_applied")
            .map_err(|_| "the shared Goose migration ledger has an invalid state".to_owned())?;
        if version < 0 || !(0..=1).contains(&applied) {
            return Ok(vec![
                "the shared Goose migration ledger contains an invalid entry".to_owned(),
            ]);
        }
        if version > latest_goose {
            return Ok(vec![format!(
                "SQLite Goose migration {version} is newer than this binary"
            )]);
        }
        // Startup uses the last row for a version as its effective state.
        goose_state.insert(version, applied == 1);
    }
    if goose_state.is_empty() {
        return Ok(vec![
            "SQLite application schema has an empty Goose migration ledger; refusing to guess its version"
                .to_owned(),
        ]);
    }
    let applied_goose_version = goose_state
        .iter()
        .filter_map(|(version, applied)| applied.then_some(*version))
        .max()
        .unwrap_or(0);
    for version in 1..=applied_goose_version {
        if goose_state.get(&version) != Some(&true) {
            return Ok(vec![format!(
                "SQLite Goose migration history has a gap at version {version}"
            )]);
        }
    }
    if goose_state.get(&0) != Some(&true) {
        return Ok(vec![
            "Goose migration ledger is missing its applied initial version 0; refusing to adopt it"
                .to_owned(),
        ]);
    }
    if applied_goose_version != latest_goose {
        return Ok(vec![format!(
            "shared SQLite migrations must be current at version {latest_goose}; transition does not apply migrations"
        )]);
    }
    let native_versions: Vec<i64> =
        sqlx::query_scalar("SELECT version FROM native_schema_version ORDER BY version")
            .fetch_all(&mut **transaction)
            .await
            .map_err(|_| {
                "the native SQLite migration ledger is missing or unreadable".to_owned()
            })?;
    let expected_versions: Vec<i64> = (1..=latest_native).collect();
    if native_versions != expected_versions {
        return Ok(vec![format!(
            "native SQLite migrations must be contiguous and current at version {latest_native}; transition does not apply migrations"
        )]);
    }
    if let Err(error) =
        crate::migrations::validate_schema(transaction, latest_goose, Some(latest_native)).await
    {
        return Ok(vec![format!(
            "SQLite schema does not match its migration history: {error}"
        )]);
    }
    let mut blockers = Vec::new();
    if let Err(error) = crate::migrations::validate_native_storage(transaction).await {
        // Continue collecting row-count blockers below. On a current schema,
        // these read-only queries remain safe even when the shared validator
        // finds malformed retained work, and give the operator a useful list
        // alongside the fail-closed validation error.
        blockers.push(format!("retained native work failed validation: {error}"));
    }

    let pending_operations: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM native_operation_intents WHERE state IN ('pending', 'halted')",
    )
    .fetch_one(&mut **transaction)
    .await
    .map_err(|_| "could not inspect pending native operations".to_owned())?;
    let unknown_run_owners: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM native_run_owners WHERE owner NOT IN ('legacy', 'direct')",
    )
    .fetch_one(&mut **transaction)
    .await
    .map_err(|_| "could not inspect native run owners".to_owned())?;
    let unknown_pending_outbox: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM native_outbox
         WHERE outcome IS NULL AND completed_at IS NULL AND kind <> 'schedule_run'",
    )
    .fetch_one(&mut **transaction)
    .await
    .map_err(|_| "could not inspect pending native outbox rows".to_owned())?;
    let unreconciled_finalizations: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_finalizations WHERE reconciled_at IS NULL")
            .fetch_one(&mut **transaction)
            .await
            .map_err(|_| "could not inspect pending native finalizations".to_owned())?;
    let recovery_blocks: i64 = sqlx::query_scalar("SELECT count(*) FROM native_recovery_blocks")
        .fetch_one(&mut **transaction)
        .await
        .map_err(|_| "could not inspect native recovery blocks".to_owned())?;
    let pending_pauses: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_pauses WHERE state = 'pending'")
            .fetch_one(&mut **transaction)
            .await
            .map_err(|_| "could not inspect pending native pauses".to_owned())?;
    let pending_direct_events: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_direct_event_deliveries")
            .fetch_one(&mut **transaction)
            .await
            .map_err(|_| "could not inspect pending direct event deliveries".to_owned())?;
    let pending_direct_signals: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM native_direct_signal_receipts WHERE state = 'pending'",
    )
    .fetch_one(&mut **transaction)
    .await
    .map_err(|_| "could not inspect pending direct signals".to_owned())?;
    let pending_trace_receipts: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_run_trace_receipts")
            .fetch_one(&mut **transaction)
            .await
            .map_err(|_| "could not inspect pending direct trace receipts".to_owned())?;
    let terminal_v2_evidence: i64 =
        sqlx::query_scalar("SELECT count(*) FROM native_terminal_evidence_v2")
            .fetch_one(&mut **transaction)
            .await
            .map_err(|_| "could not inspect compact terminal evidence".to_owned())?;

    for (count, label) in [
        (unknown_run_owners, "invalid native run owner record(s)"),
        (
            unknown_pending_outbox,
            "unsupported pending native outbox row(s)",
        ),
    ] {
        if count > 0 {
            blockers.push(format!(
                "{count} {label} must be repaired before transition"
            ));
        }
    }
    for (count, label) in [
        (
            pending_operations,
            "pending or halted native operation intent(s)",
        ),
        (
            unreconciled_finalizations,
            "unreconciled native finalization(s)",
        ),
        (recovery_blocks, "durable native recovery block(s)"),
        (pending_pauses, "pending native pause(s)"),
        (
            pending_direct_events,
            "pending direct event delivery receipt(s)",
        ),
        (pending_direct_signals, "pending direct signal receipt(s)"),
        (
            pending_trace_receipts,
            "unprojected direct trace receipt(s)",
        ),
        (
            terminal_v2_evidence,
            "compact direct terminal evidence record(s)",
        ),
    ] {
        if count > 0 {
            blockers.push(format!(
                "{count} {label} must be resolved before transition"
            ));
        }
    }
    Ok(blockers)
}

async fn verify_backup(
    backup_path: &Path,
    expected: &StoreModeReport,
    now_ms: i64,
) -> Result<(), String> {
    let options = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(backup_path)
        .read_only(true)
        .create_if_missing(false)
        .busy_timeout(Duration::from_secs(2));
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await
        .map_err(|error| format!("could not open backup read-only: {error}"))?;
    let checks: Vec<String> = sqlx::query_scalar("PRAGMA integrity_check")
        .fetch_all(&pool)
        .await
        .map_err(|error| format!("backup integrity check failed: {error}"))?;
    if checks.len() != 1 || checks[0] != "ok" {
        pool.close().await;
        return Err(format!("backup integrity check returned {checks:?}"));
    }
    let actual = inspect_pool(&pool, now_ms).await?;
    pool.close().await;
    if actual != *expected {
        return Err(
            "backup inspection does not match the pre-transition SQLite snapshot".to_owned(),
        );
    }
    Ok(())
}

fn online_backup(source: &Path, staging: &BackupStaging) -> Result<(), String> {
    let source_name = path_cstring(source)?;
    let destination_name = path_cstring(&staging.database)?;
    let main = c"main";
    let mut source_db = std::ptr::null_mut();
    let mut destination_db = std::ptr::null_mut();
    let mut result = Ok(());

    // SQLite's online backup API reads the committed database and WAL through
    // its VFS while BEGIN IMMEDIATE prevents another writer from changing the
    // snapshot. It also materializes a standalone database at the destination.
    unsafe {
        let open_source = libsqlite3_sys::sqlite3_open_v2(
            source_name.as_ptr(),
            &mut source_db,
            libsqlite3_sys::SQLITE_OPEN_READONLY | libsqlite3_sys::SQLITE_OPEN_FULLMUTEX,
            std::ptr::null(),
        );
        if open_source != libsqlite3_sys::SQLITE_OK {
            result = Err(sqlite_error(
                source_db,
                open_source,
                "could not open backup source",
            ));
        } else {
            let open_destination = libsqlite3_sys::sqlite3_open_v2(
                destination_name.as_ptr(),
                &mut destination_db,
                libsqlite3_sys::SQLITE_OPEN_READWRITE | libsqlite3_sys::SQLITE_OPEN_FULLMUTEX,
                std::ptr::null(),
            );
            if open_destination != libsqlite3_sys::SQLITE_OK {
                result = Err(sqlite_error(
                    destination_db,
                    open_destination,
                    "could not open reserved backup destination",
                ));
            } else {
                let backup = libsqlite3_sys::sqlite3_backup_init(
                    destination_db,
                    main.as_ptr(),
                    source_db,
                    main.as_ptr(),
                );
                if backup.is_null() {
                    result = Err(sqlite_error(
                        destination_db,
                        libsqlite3_sys::sqlite3_errcode(destination_db),
                        "could not initialize SQLite online backup",
                    ));
                } else {
                    let step = libsqlite3_sys::sqlite3_backup_step(backup, -1);
                    let finish = libsqlite3_sys::sqlite3_backup_finish(backup);
                    if step != libsqlite3_sys::SQLITE_DONE {
                        result = Err(sqlite_error(
                            destination_db,
                            step,
                            "could not copy the full SQLite backup snapshot",
                        ));
                    } else if finish != libsqlite3_sys::SQLITE_OK {
                        result = Err(sqlite_error(
                            destination_db,
                            finish,
                            "could not finish SQLite online backup",
                        ));
                    }
                }
            }
        }
        if !destination_db.is_null() {
            let close = libsqlite3_sys::sqlite3_close(destination_db);
            if close != libsqlite3_sys::SQLITE_OK && result.is_ok() {
                result = Err(sqlite_error(
                    destination_db,
                    close,
                    "could not close SQLite backup destination",
                ));
            }
        }
        if !source_db.is_null() {
            let close = libsqlite3_sys::sqlite3_close(source_db);
            if close != libsqlite3_sys::SQLITE_OK && result.is_ok() {
                result = Err(sqlite_error(
                    source_db,
                    close,
                    "could not close SQLite backup source",
                ));
            }
        }
    }
    if result.is_ok() {
        staging
            .reserved
            .sync_all()
            .map_err(|error| format!("could not flush SQLite backup file: {error}"))
    } else {
        result
    }
}

#[cfg(unix)]
fn sync_backup_parent_directory(path: &Path) -> Result<(), String> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    fs::File::open(parent)
        .and_then(|directory| directory.sync_all())
        .map_err(|error| format!("{}: {error}", parent.display()))
}

#[cfg(not(unix))]
fn sync_backup_parent_directory(_path: &Path) -> Result<(), String> {
    Err("directory fsync is unavailable on this platform".to_owned())
}

fn path_cstring(path: &Path) -> Result<CString, String> {
    let value = path
        .to_str()
        .ok_or_else(|| "SQLite backup paths must be valid UTF-8".to_owned())?;
    CString::new(value.as_bytes()).map_err(|_| "SQLite path contains a NUL byte".to_owned())
}

fn sqlite_error(database: *mut libsqlite3_sys::sqlite3, code: i32, context: &str) -> String {
    let detail = if database.is_null() {
        // SQLite returns a process-lifetime description for each result code.
        unsafe { CStr::from_ptr(libsqlite3_sys::sqlite3_errstr(code) as *const c_char) }
            .to_string_lossy()
            .into_owned()
    } else {
        // SQLite owns this nul-terminated error string until the handle closes.
        unsafe { CStr::from_ptr(libsqlite3_sys::sqlite3_errmsg(database) as *const c_char) }
            .to_string_lossy()
            .into_owned()
    };
    format!("{context}: {detail} (SQLite code {code})")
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
        direct_start_blocker: None,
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
    report.direct_start_blocker = if !direct_marker_exists && report.application_data_present {
        Some(
            "existing application or workflow data requires the offline store transition before direct startup"
                .to_owned(),
        )
    } else {
        None
    };
    report.direct_start_ready = report.blockers.is_empty() && report.direct_start_blocker.is_none();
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
    } else if report.application_data_present {
        "existing application or workflow data is present; automatic startup stays on the legacy dispatcher even when work is drained, and --direct-worker is refused. Review and apply `inngest store transition` with a verified backup and confirmation that legacy workers and external Valkey work are drained".to_owned()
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
    if let Some(blocker) = &report.direct_start_blocker {
        output.push_str("Direct start blocker: ");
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
    #[cfg(unix)]
    use super::{DirectoryIdentity, same_directory_artifact_overlap};
    use super::{StoreMode, create_backup_staging, inspect_path, render_human, transition_path};
    use crate::migrations::migrate;
    use sqlx::Connection;
    use sqlx::{
        SqlitePool,
        sqlite::{SqliteConnectOptions, SqlitePoolOptions},
    };
    use std::{
        fs,
        path::{Path, PathBuf},
    };
    use tempfile::TempDir;

    async fn migrated_pool(path: &Path) -> SqlitePool {
        let pool = SqlitePoolOptions::new()
            .max_connections(2)
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(path)
                    .create_if_missing(true),
            )
            .await
            .unwrap();
        migrate(&pool).await.unwrap();
        pool
    }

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
        assert!(!report.direct_start_ready);
        assert!(
            report
                .direct_start_blocker
                .as_deref()
                .is_some_and(|blocker| { blocker.contains("offline store transition") })
        );
        assert!(
            report
                .operator_action
                .contains("--direct-worker is refused")
        );
        let rendered = render_human(&path, &report);
        assert!(rendered.contains("Application/workflow data: present"));
        assert!(rendered.contains("Direct start blocker: existing application or workflow data"));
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

    #[tokio::test]
    async fn dry_run_is_read_only_and_explicit_apply_makes_verified_backup_first() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("legacy.db");
        let backup = directory.path().join("before-direct.db");
        let pool = migrated_pool(&path).await;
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
        let journal_mode: String = sqlx::query_scalar("PRAGMA journal_mode")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(journal_mode, "delete");
        pool.close().await;

        let bytes_before = fs::read(&path).unwrap();
        let dry_run = transition_path(&path, Some(&backup), false, false)
            .await
            .unwrap();
        assert!(dry_run.ready);
        assert!(!dry_run.applied);
        assert_eq!(dry_run.store.mode, StoreMode::Legacy);
        assert!(dry_run.store.application_data_present);
        assert!(dry_run.message.contains("dry run only"));
        assert!(!backup.exists());
        assert_eq!(fs::read(&path).unwrap(), bytes_before);

        let applied = transition_path(&path, Some(&backup), true, true)
            .await
            .unwrap();
        assert!(applied.ready && applied.applied);
        assert_eq!(applied.store.mode, StoreMode::Direct);
        assert!(applied.store.direct_store_id.is_some());
        assert!(applied.store.active_sessions.is_empty());
        assert!(backup.is_file());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&backup).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }

        let backup_report = inspect_path(&backup).await.unwrap();
        assert_eq!(backup_report.mode, StoreMode::Legacy);
        assert_eq!(backup_report.direct_store_id, None);
        assert!(backup_report.application_data_present);
        assert!(
            transition_path(&path, Some(&directory.path().join("second.db")), true, true)
                .await
                .unwrap_err()
                .contains("direct marker already exists")
        );
    }

    #[tokio::test]
    async fn transition_rejects_absent_source_sidecar_backup_paths_before_open_in_delete_mode() {
        for suffix in ["-wal", "-shm", "-journal"] {
            for apply in [false, true] {
                let directory = TempDir::new().unwrap();
                let path = directory.path().join("legacy.db");
                let pool = migrated_pool(&path).await;
                let journal_mode: String = sqlx::query_scalar("PRAGMA journal_mode")
                    .fetch_one(&pool)
                    .await
                    .unwrap();
                assert_eq!(journal_mode, "delete");
                pool.close().await;

                let source_before = fs::read(&path).unwrap();
                let backup = append_suffix(&path, suffix);
                assert!(!backup.exists(), "{suffix} must be absent before review");

                let error = transition_path(&path, Some(&backup), apply, apply)
                    .await
                    .unwrap_err();
                assert!(error.contains("overlaps the source store"), "{error}");
                assert!(error.contains(backup.to_str().unwrap()), "{error}");
                assert_eq!(fs::read(&path).unwrap(), source_before);
                assert!(!backup.exists());

                let report = inspect_path(&path).await.unwrap();
                assert_eq!(report.mode, StoreMode::Legacy);
                assert_eq!(report.direct_store_id, None);
            }
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn transition_rejects_source_sidecar_overlap_through_canonical_path_aliases() {
        use std::os::unix::fs::symlink;

        for apply in [false, true] {
            let directory = TempDir::new().unwrap();
            let path = directory.path().join("legacy.db");
            let pool = migrated_pool(&path).await;
            let journal_mode: String = sqlx::query_scalar("PRAGMA journal_mode")
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(journal_mode, "delete");
            pool.close().await;

            let source_alias = directory.path().join("source-alias.db");
            symlink(&path, &source_alias).unwrap();
            let parent_alias = directory.path().join("parent-alias");
            symlink(directory.path(), &parent_alias).unwrap();
            let backup = parent_alias.join("legacy.db-journal");
            assert!(!backup.exists());
            let source_before = fs::read(&path).unwrap();

            let error = transition_path(&source_alias, Some(&backup), apply, apply)
                .await
                .unwrap_err();
            assert!(error.contains("overlaps the source store"), "{error}");
            assert_eq!(fs::read(&path).unwrap(), source_before);
            assert!(!backup.exists());

            let report = inspect_path(&path).await.unwrap();
            assert_eq!(report.mode, StoreMode::Legacy);
            assert_eq!(report.direct_store_id, None);
        }
    }

    #[cfg(unix)]
    #[test]
    fn backup_alias_overlap_uses_parent_identity_across_different_path_spellings() {
        let source = Path::new("/source-mount/legacy.db");
        let backup_sidecar = Path::new("/bind-mount/legacy.db-journal");
        assert_ne!(source.parent(), backup_sidecar.parent());

        let same_directory = DirectoryIdentity {
            device: 12,
            inode: 34,
        };
        assert_eq!(
            same_directory_artifact_overlap(source, backup_sidecar, same_directory, same_directory,),
            Some(PathBuf::from("legacy.db-journal"))
        );

        let distinct_backup = Path::new("/bind-mount/before-direct.db");
        assert_eq!(
            same_directory_artifact_overlap(
                source,
                distinct_backup,
                same_directory,
                same_directory,
            ),
            None,
            "a distinct backup basename in the same directory remains valid"
        );

        assert_eq!(
            same_directory_artifact_overlap(
                source,
                backup_sidecar,
                same_directory,
                DirectoryIdentity {
                    device: 12,
                    inode: 35,
                },
            ),
            None,
            "matching names in different directories do not overlap"
        );
    }

    #[tokio::test]
    async fn transition_rejects_goose_gap_with_intact_schema_in_dry_run_and_apply() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("goose-gap.db");
        let pool = migrated_pool(&path).await;
        sqlx::query("DELETE FROM goose_db_version WHERE version_id = 3")
            .execute(&pool)
            .await
            .unwrap();
        let intact_events_table: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = 'events'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(intact_events_table, 1);
        pool.close().await;

        let dry_run_backup = directory.path().join("dry-run.db");
        let dry_run = transition_path(&path, Some(&dry_run_backup), false, false)
            .await
            .unwrap();
        assert!(!dry_run.ready);
        assert!(
            dry_run
                .blockers
                .iter()
                .any(|blocker| blocker.contains("gap at version 3"))
        );
        assert!(!dry_run_backup.exists());

        let apply_backup = directory.path().join("apply.db");
        let error = transition_path(&path, Some(&apply_backup), true, true)
            .await
            .unwrap_err();
        assert!(error.contains("gap at version 3"), "{error}");
        assert!(!apply_backup.exists());
        let report = inspect_path(&path).await.unwrap();
        assert_eq!(report.mode, StoreMode::Legacy);
        assert_eq!(report.direct_store_id, None);
    }

    #[tokio::test]
    async fn transition_reports_malformed_prepared_witness_without_mutating_store() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("malformed-witness.db");
        let dry_run_backup = directory.path().join("dry-run-backup.db");
        let apply_backup = directory.path().join("apply-backup.db");
        let pool = migrated_pool(&path).await;
        sqlx::query(
            "INSERT INTO native_outbox(
                account_id, workspace_id, dedupe_key, kind, payload,
                outcome, completed_at, prepared_payload, prepared_sha256
             ) VALUES ('account', 'workspace', 'schedule:malformed-witness', 'schedule_run', '{}',
                       'applied', '2026-12-28 00:00:00', '{}', ?)",
        )
        .bind("0".repeat(64))
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        let bytes_before = fs::read(&path).unwrap();
        let dry_run = transition_path(&path, Some(&dry_run_backup), false, false)
            .await
            .unwrap();
        assert!(!dry_run.ready);
        assert!(!dry_run.applied);
        assert!(
            dry_run
                .blockers
                .iter()
                .any(|blocker| { blocker.contains("invalid prepared payload/SHA-256 pair") })
        );
        assert!(!dry_run_backup.exists());
        assert_eq!(fs::read(&path).unwrap(), bytes_before);

        let error = transition_path(&path, Some(&apply_backup), true, true)
            .await
            .unwrap_err();
        assert!(
            error.contains("invalid prepared payload/SHA-256 pair"),
            "{error}"
        );
        assert!(!apply_backup.exists());
        assert_eq!(fs::read(&path).unwrap(), bytes_before);
        let report = inspect_path(&path).await.unwrap();
        assert_eq!(report.mode, StoreMode::Legacy);
        assert_eq!(report.direct_store_id, None);
    }

    #[tokio::test]
    async fn transition_preserves_preexisting_backup_sidecars_in_dry_run_and_apply() {
        for suffix in ["-wal", "-shm", "-journal"] {
            for apply in [false, true] {
                let directory = TempDir::new().unwrap();
                let path = directory.path().join("legacy.db");
                let backup = directory.path().join("before-direct.db");
                let pool = migrated_pool(&path).await;
                pool.close().await;

                let sidecar = append_suffix(&backup, suffix);
                fs::write(&sidecar, format!("operator-owned {suffix} contents")).unwrap();
                let contents_before = fs::read(&sidecar).unwrap();
                let result = transition_path(&path, Some(&backup), apply, apply).await;
                let error = result.unwrap_err();
                assert!(error.contains("already exists"), "{error}");
                assert!(error.contains(sidecar.to_str().unwrap()), "{error}");
                assert_eq!(fs::read(&sidecar).unwrap(), contents_before);
                assert!(!backup.exists());
                let report = inspect_path(&path).await.unwrap();
                assert_eq!(report.mode, StoreMode::Legacy);
                assert_eq!(report.direct_store_id, None);
            }
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn transition_rejects_dangling_backup_sidecar_symlink_without_removing_it() {
        use std::os::unix::fs::symlink;

        for apply in [false, true] {
            let directory = TempDir::new().unwrap();
            let path = directory.path().join("legacy.db");
            let backup = directory.path().join("before-direct.db");
            let pool = migrated_pool(&path).await;
            pool.close().await;

            let sidecar = append_suffix(&backup, "-wal");
            let target = directory.path().join("missing-target");
            symlink(&target, &sidecar).unwrap();
            let error = transition_path(&path, Some(&backup), apply, apply)
                .await
                .unwrap_err();
            assert!(error.contains("already exists"), "{error}");
            assert_eq!(fs::read_link(&sidecar).unwrap(), target);
            assert!(fs::symlink_metadata(&sidecar).is_ok());
            assert!(!backup.exists());
            let report = inspect_path(&path).await.unwrap();
            assert_eq!(report.mode, StoreMode::Legacy);
            assert_eq!(report.direct_store_id, None);
        }
    }

    #[test]
    fn backup_staging_cleanup_reports_and_preserves_unexpected_entries() {
        let directory = TempDir::new().unwrap();
        let staging = create_backup_staging(&directory.path().join("backup.db")).unwrap();
        let staging_directory = staging.directory.clone();
        let staged_database = staging.database.clone();
        let unexpected = staging_directory.join("operator-file");
        fs::write(&unexpected, b"leave this file alone").unwrap();

        let error = staging.cleanup().unwrap_err();
        assert!(error.contains("unexpected backup staging entry"), "{error}");
        assert_eq!(fs::read(&unexpected).unwrap(), b"leave this file alone");
        assert!(!staged_database.exists());
        assert!(staging_directory.exists());
        fs::remove_dir_all(staging_directory).unwrap();
    }

    #[tokio::test]
    async fn apply_refuses_active_legacy_lease_and_preserves_no_clobber_backup() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("legacy.db");
        let backup = directory.path().join("existing-backup.db");
        let pool = migrated_pool(&path).await;
        sqlx::query(
            "INSERT INTO native_service_sessions(session_id, mode, lease_until_ms, created_at_ms)
             VALUES ('00000000-0000-4000-8000-000000000033', 'legacy', 9000000000000, 1)",
        )
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;
        fs::write(&backup, b"existing operator backup").unwrap();
        let source_before = fs::read(&path).unwrap();

        let report = transition_path(&path, None, false, false).await.unwrap();
        assert!(!report.ready);
        assert!(
            report
                .blockers
                .iter()
                .any(|blocker| blocker.contains("live"))
        );
        assert!(fs::read(&backup).unwrap() == b"existing operator backup");

        let fresh_backup = directory.path().join("must-not-be-created.db");
        let error = transition_path(&path, Some(&fresh_backup), true, true)
            .await
            .unwrap_err();
        assert!(error.contains("live"));
        assert!(!fresh_backup.exists());

        let error = transition_path(&path, Some(&backup), true, true)
            .await
            .unwrap_err();
        assert!(error.contains("already exists"));
        assert_eq!(fs::read(&path).unwrap(), source_before);
        assert_eq!(fs::read(&backup).unwrap(), b"existing operator backup");
        assert_eq!(inspect_path(&path).await.unwrap().mode, StoreMode::Legacy);
    }

    #[tokio::test]
    async fn dry_run_lists_pending_schedule_finalization_recovery_and_pause_blockers() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("blocked-legacy.db");
        let pool = migrated_pool(&path).await;
        sqlx::query(
            "INSERT INTO native_outbox(account_id, workspace_id, dedupe_key, kind, payload)
             VALUES ('account', 'workspace', 'schedule:pending', 'schedule_run', '{}')",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO native_finalizations(run_id, payload) VALUES (zeroblob(16), '{}')",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO native_recovery_blocks(resource_key, reason)
             VALUES ('legacy-test', 'unresolved')",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO native_pauses(
                run_id, step_id, function_id, account_id, event_name, trigger_event,
                created_at_ms, expires_at_ms, state
             ) VALUES ('run', 'step', 'function', 'account', 'event', '{}', 1, 2, 'pending')",
        )
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        let report = transition_path(&path, None, false, false).await.unwrap();
        assert!(!report.ready);
        assert!(
            report
                .blockers
                .iter()
                .any(|blocker| { blocker.contains("legacy schedule assignment") })
        );
        assert!(
            report
                .blockers
                .iter()
                .any(|blocker| { blocker.contains("unreconciled native finalization") })
        );
        assert!(
            report
                .blockers
                .iter()
                .any(|blocker| { blocker.contains("durable native recovery block") })
        );
        assert!(
            report
                .blockers
                .iter()
                .any(|blocker| { blocker.contains("pending native pause") })
        );
    }

    #[tokio::test]
    async fn transition_rechecks_under_immediate_lock_after_concurrent_legacy_startup() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("legacy.db");
        let backup = directory.path().join("before-direct.db");
        let pool = migrated_pool(&path).await;
        let mut connection = pool.acquire().await.unwrap();
        let mut startup = connection.begin_with("BEGIN IMMEDIATE").await.unwrap();
        sqlx::query(
            "INSERT INTO native_service_sessions(session_id, mode, lease_until_ms, created_at_ms)
             VALUES ('00000000-0000-4000-8000-000000000044', 'legacy', 9000000000000, 1)",
        )
        .execute(&mut *startup)
        .await
        .unwrap();

        let mut transition = tokio::spawn({
            let path = path.clone();
            let backup = backup.clone();
            async move { transition_path(&path, Some(&backup), true, true).await }
        });
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), &mut transition)
                .await
                .is_err(),
            "transition must wait behind the concurrent startup transaction"
        );
        startup.commit().await.unwrap();
        drop(connection);
        pool.close().await;
        let result = transition.await.unwrap();
        assert!(result.unwrap_err().contains("live"));
        assert!(!backup.exists());
        assert_eq!(inspect_path(&path).await.unwrap().mode, StoreMode::Legacy);
    }

    #[tokio::test]
    async fn invalid_apply_configuration_is_rejected_without_writing_store_or_backup() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("legacy.db");
        let backup = directory.path().join("before-direct.db");
        let pool = migrated_pool(&path).await;
        pool.close().await;
        let bytes_before = fs::read(&path).unwrap();

        assert!(
            transition_path(&path, Some(&backup), true, false)
                .await
                .unwrap_err()
                .contains("--confirm-legacy-drained")
        );
        assert!(
            transition_path(&path, None, true, true)
                .await
                .unwrap_err()
                .contains("--backup-path")
        );
        assert_eq!(fs::read(&path).unwrap(), bytes_before);
        assert!(!backup.exists());
    }

    fn append_suffix(path: &Path, suffix: &str) -> PathBuf {
        let mut candidate = path.as_os_str().to_os_string();
        candidate.push(suffix);
        PathBuf::from(candidate)
    }
}
