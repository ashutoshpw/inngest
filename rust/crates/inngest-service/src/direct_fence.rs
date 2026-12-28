//! Durable cancellation barriers for the isolated direct Valkey keyspace.
//!
//! The pause, run-state, idempotency, and queue keys live in separate Redis
//! slots. A consumed SQLite cancellation pause is the durable intent; this
//! module replays each idempotent marker in order before a caller wakes or
//! finalizes the run.

use native_step_state::{
    pause_store::{PauseKeys, PauseStore},
    queue_store::{QueueKeys, QueueStore},
    run_state::{Identifier, RunStateKeys, RunStateStore},
    schedule::{PreparedScheduleV1, ScheduleSource},
};
use redis::aio::ConnectionLike;
use sha2::{Digest, Sha256};
use sqlx::{Row, SqlitePool};
use std::time::Duration;
use ulid::Ulid;

const FENCE_TTL: Duration = Duration::from_secs(24 * 60 * 60);
const RECONCILE_PAGE: i64 = 64;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct DirectFenceTarget {
    pub run_id: String,
    pub function_id: String,
    pub account_id: String,
    pub workspace_id: String,
    pub app_id: String,
}

#[derive(Clone, Debug)]
struct CancellationAuthority {
    target: DirectFenceTarget,
}

struct CancellationRunIdentity {
    status: String,
    event_internal_id: Vec<u8>,
    function_version: i64,
    run_event_id: Vec<u8>,
    workspace_id: String,
    app_id: String,
}

/// Installs barriers for one already-consumed direct cancellation. `false`
/// means there is no consumed cancellation row for this run. A mismatch or
/// incomplete retained source is an error so callers fail closed.
pub(crate) async fn ensure_consumed_cancel_fenced<C>(
    pool: &SqlitePool,
    connection: &C,
    state_keys: &RunStateKeys,
    pause_keys: &PauseKeys,
    queue_keys: &QueueKeys,
    expected: &DirectFenceTarget,
) -> Result<bool, String>
where
    C: ConnectionLike + Clone + Send + Sync,
{
    let Some(authority) = load_cancellation_authority(pool, &expected.run_id).await? else {
        return Ok(false);
    };
    if &authority.target != expected {
        return Err("consumed cancellation does not match the direct run identity".into());
    }
    install_fences(
        connection,
        state_keys,
        pause_keys,
        queue_keys,
        &authority.target,
    )
    .await?;
    Ok(true)
}

/// Replays all direct consumed-cancellation barriers before a direct worker or
/// dispatcher starts. The scan pages run IDs; marker writes are idempotent, so
/// a restart at any page or marker boundary safely begins again from the start.
pub(crate) async fn reconcile_consumed_cancel_fences<C>(
    pool: &SqlitePool,
    connection: &C,
    state_keys: &RunStateKeys,
    pause_keys: &PauseKeys,
    queue_keys: &QueueKeys,
) -> Result<(), String>
where
    C: ConnectionLike + Clone + Send + Sync,
{
    let mut after = String::new();
    loop {
        let run_ids: Vec<String> = sqlx::query_scalar(
            "SELECT p.run_id
             FROM native_pauses p
             JOIN native_run_owners ro
               ON ro.run_id = p.run_id AND ro.owner = 'direct'
             WHERE p.cancel = 1 AND p.state = 'consumed' AND p.run_id > ?
             GROUP BY p.run_id
             ORDER BY p.run_id
             LIMIT ?",
        )
        .bind(&after)
        .bind(RECONCILE_PAGE)
        .fetch_all(pool)
        .await
        .map_err(|error| format!("scan direct cancellation fences: {error}"))?;
        if run_ids.is_empty() {
            return Ok(());
        }
        for run_id in &run_ids {
            if confirmed_cancelled_terminal(pool, run_id).await? {
                continue;
            }
            let Some(authority) = load_cancellation_authority(pool, run_id).await? else {
                continue;
            };
            install_fences(
                connection,
                state_keys,
                pause_keys,
                queue_keys,
                &authority.target,
            )
            .await?;
        }
        after = run_ids
            .last()
            .cloned()
            .ok_or_else(|| "direct cancellation fence page lost its cursor".to_owned())?;
        if run_ids.len() < RECONCILE_PAGE as usize {
            return Ok(());
        }
    }
}

/// A consumed cancellation may remain visible if projection committed but
/// cleanup/restart raced. Skip reconciliation only when the exact direct
/// schedule owner has a sealed, reconciled cancelled receipt and matching
/// legacy finish row. Other inactive or mismatched rows still fail closed in
/// `load_cancellation_authority`.
async fn confirmed_cancelled_terminal(pool: &SqlitePool, run_id: &str) -> Result<bool, String> {
    let Some(run) = Ulid::from_string(run_id).ok() else {
        return Ok(false);
    };
    sqlx::query_scalar(
        "SELECT EXISTS(
           SELECT 1
           FROM native_run_owners ro
           JOIN native_outbox o ON o.id = ro.outbox_id
           JOIN native_run_status n ON n.run_id = ?
           JOIN native_pauses p ON p.run_id = ro.run_id
                                AND p.function_id = n.function_id
                                AND p.account_id = o.account_id
           JOIN function_finishes ff ON ff.run_id = n.run_id
           JOIN native_finalizations nf ON nf.run_id = n.run_id
           JOIN native_terminal_anchors a
             ON a.run_id = nf.run_id AND a.receipt_rowid = nf.rowid
           WHERE ro.run_id = ? AND ro.owner = 'direct'
             AND o.kind = 'schedule_run' AND o.dedupe_key = 'schedule:' || ro.run_id
             AND o.account_id = p.account_id
             AND o.workspace_id = (SELECT workspace_id FROM function_runs
                                   WHERE run_id = n.run_id AND function_id = n.function_id)
             AND p.cancel = 1 AND p.state = 'consumed'
             AND n.status = 'cancelled'
             AND ff.status = 'Cancelled'
             AND nf.reconciled_at IS NOT NULL
             AND a.sealed = 1 AND a.legacy_unknown = 0
         )",
    )
    .bind(run.to_bytes().as_slice())
    .bind(run_id)
    .fetch_one(pool)
    .await
    .map_err(|error| format!("check persisted cancelled terminal evidence: {error}"))
}

async fn load_cancellation_authority(
    pool: &SqlitePool,
    run_id: &str,
) -> Result<Option<CancellationAuthority>, String> {
    let pauses: Vec<(String, String)> = sqlx::query_as(
        "SELECT DISTINCT function_id, account_id FROM native_pauses
         WHERE run_id = ? AND cancel = 1 AND state = 'consumed'",
    )
    .bind(run_id)
    .fetch_all(pool)
    .await
    .map_err(|error| format!("read consumed direct cancellations: {error}"))?;
    if pauses.is_empty() {
        return Ok(None);
    }

    let rows = sqlx::query(
        "SELECT ro.run_id, o.id, o.kind, o.dedupe_key, o.account_id,
                o.workspace_id, o.payload, o.prepared_payload, o.prepared_sha256
         FROM native_run_owners ro
         JOIN native_outbox o ON o.id = ro.outbox_id
         WHERE ro.run_id = ? AND ro.owner = 'direct'
         LIMIT 2",
    )
    .bind(run_id)
    .fetch_all(pool)
    .await
    .map_err(|error| format!("load direct cancellation owner: {error}"))?;
    if rows.len() != 1 {
        return Err("consumed cancellation has no exact direct schedule owner".into());
    }
    let owner = &rows[0];
    let owner_run_id: String = owner
        .try_get("run_id")
        .map_err(|error| format!("read direct cancellation owner run: {error}"))?;
    let kind: String = owner
        .try_get("kind")
        .map_err(|error| format!("read direct cancellation source kind: {error}"))?;
    let dedupe_key: String = owner
        .try_get("dedupe_key")
        .map_err(|error| format!("read direct cancellation dedupe key: {error}"))?;
    let outbox_account: String = owner
        .try_get("account_id")
        .map_err(|error| format!("read direct cancellation source account: {error}"))?;
    let outbox_workspace: String = owner
        .try_get("workspace_id")
        .map_err(|error| format!("read direct cancellation source workspace: {error}"))?;
    let payload: Option<String> = owner
        .try_get("payload")
        .map_err(|error| format!("read direct cancellation source payload: {error}"))?;
    let prepared_payload: Option<String> = owner
        .try_get("prepared_payload")
        .map_err(|error| format!("read direct cancellation prepared source: {error}"))?;
    let prepared_sha256: Option<String> = owner
        .try_get("prepared_sha256")
        .map_err(|error| format!("read direct cancellation source hash: {error}"))?;
    if owner_run_id != run_id
        || kind != "schedule_run"
        || dedupe_key != format!("schedule:{run_id}")
    {
        return Err("consumed cancellation schedule owner binding is invalid".into());
    }

    let payload =
        payload.ok_or_else(|| "direct cancellation source payload is missing".to_owned())?;
    let source = ScheduleSource::from_bytes(payload.as_bytes())
        .map_err(|_| "direct cancellation source is invalid".to_owned())?;
    let canonical = source
        .to_bytes()
        .map_err(|_| "direct cancellation source is invalid".to_owned())?;
    if canonical.as_slice() != payload.as_bytes() {
        return Err("direct cancellation source is not canonical".into());
    }
    let identity = source.identity();
    if identity.run_id != run_id
        || identity.account_id != outbox_account
        || identity.env_id != outbox_workspace
    {
        return Err("direct cancellation source does not match its schedule owner".into());
    }

    match (prepared_payload, prepared_sha256) {
        // A cancellation may arrive after the direct owner is committed but
        // before the scheduler has prepared its first witness. Source and
        // owner identity are sufficient to install barriers; terminalization
        // remains disabled until the scheduler has persisted and validated a
        // complete witness.
        (None, None) => {}
        (Some(prepared_payload), Some(prepared_sha256)) => {
            let witness =
                PreparedScheduleV1::from_bytes(prepared_payload.as_bytes(), &prepared_sha256)
                    .map_err(|_| "direct cancellation schedule witness is invalid".to_owned())?;
            let source_digest = format!("{:x}", Sha256::digest(&canonical));
            if witness.run_id() != run_id || witness.source_digest() != source_digest {
                return Err("direct cancellation schedule witness does not bind its source".into());
            }
        }
        _ => {
            return Err("direct cancellation schedule witness is incomplete".into());
        }
    }

    let target = DirectFenceTarget {
        run_id: identity.run_id.clone(),
        function_id: identity.function_id.clone(),
        account_id: identity.account_id.clone(),
        workspace_id: identity.env_id.clone(),
        app_id: identity.app_id.clone(),
    };
    if pauses.iter().any(|(function_id, account_id)| {
        function_id != &target.function_id || account_id != &target.account_id
    }) {
        return Err("consumed cancellation pause has the wrong tenant or function".into());
    }

    let run = Ulid::from_string(run_id)
        .map_err(|_| "consumed cancellation run ID is invalid".to_owned())?;
    let status_row = sqlx::query(
        "SELECT n.status, n.event_internal_id, fr.function_version,
                fr.event_id AS run_event_id, fr.workspace_id, f.app_id
         FROM native_run_status n
         JOIN function_runs fr ON fr.run_id = n.run_id AND fr.function_id = n.function_id
         JOIN functions f ON f.id = n.function_id
         WHERE n.run_id = ? AND n.function_id = ?",
    )
    .bind(run.to_bytes().as_slice())
    .bind(&target.function_id)
    .fetch_optional(pool)
    .await
    .map_err(|error| format!("load direct cancellation run identity: {error}"))?;
    let Some(status_row) = status_row else {
        return Err("consumed cancellation has no matching direct run status".into());
    };
    let status = CancellationRunIdentity {
        status: status_row
            .try_get("status")
            .map_err(|error| format!("read direct cancellation status: {error}"))?,
        event_internal_id: status_row
            .try_get("event_internal_id")
            .map_err(|error| format!("read direct cancellation event: {error}"))?,
        function_version: status_row
            .try_get("function_version")
            .map_err(|error| format!("read direct cancellation function version: {error}"))?,
        run_event_id: status_row
            .try_get("run_event_id")
            .map_err(|error| format!("read direct run event: {error}"))?,
        workspace_id: status_row
            .try_get("workspace_id")
            .map_err(|error| format!("read direct run workspace: {error}"))?,
        app_id: status_row
            .try_get("app_id")
            .map_err(|error| format!("read direct run app: {error}"))?,
    };
    if !matches!(status.status.as_str(), "queued" | "running") {
        return Err("consumed cancellation run is not active".into());
    }
    let source_event_id = Ulid::from_string(source.internal_event_id())
        .map_err(|_| "direct cancellation source event ID is invalid".to_owned())?
        .to_bytes();
    if status.function_version != i64::from(source.function().version)
        || status.event_internal_id != source_event_id
        || status.run_event_id != source_event_id
        || status.workspace_id != target.workspace_id
        || status.app_id != target.app_id
    {
        return Err("consumed cancellation run status does not match its retained source".into());
    }

    Ok(Some(CancellationAuthority { target }))
}

async fn install_fences<C>(
    connection: &C,
    state_keys: &RunStateKeys,
    pause_keys: &PauseKeys,
    queue_keys: &QueueKeys,
    target: &DirectFenceTarget,
) -> Result<(), String>
where
    C: ConnectionLike + Clone + Send + Sync,
{
    PauseStore::new_direct(connection.clone(), pause_keys.clone())
        .mark_run_fenced(&target.run_id, FENCE_TTL)
        .await
        .map_err(|error| format!("install direct pause fence: {error}"))?;
    let identifier = Identifier {
        run_id: target.run_id.clone(),
        account_id: target.account_id.clone(),
        ..Identifier::default()
    };
    RunStateStore::new_direct(connection.clone(), state_keys.clone())
        .mark_run_fenced(&identifier, FENCE_TTL)
        .await
        .map_err(|error| format!("install direct run-state fence: {error}"))?;
    QueueStore::new_direct(connection.clone(), queue_keys.clone())
        .mark_run_fenced(&target.run_id, FENCE_TTL)
        .await
        .map_err(|error| format!("install direct queue fence: {error}"))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event_delivery::test_support::{
        ACCOUNT_ID, APP_ID, FUNCTION_ID, Fixture, WORKSPACE_ID,
    };
    use native_step_state::{
        RunIdentity,
        pause_store::PauseKeys,
        queue_store::QueueKeys,
        run_state::{Identifier, RunStateKeys},
        schedule::{ScheduleEvent, ScheduleFunction, ScheduleSourceV1, prepare},
    };
    use redis::{Cmd, Pipeline, RedisFuture, Value};
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    #[derive(Clone)]
    struct FailKeyOnce {
        inner: redis::aio::MultiplexedConnection,
        key: String,
        apply_before_error: bool,
        failed: Arc<AtomicBool>,
    }

    impl redis::aio::ConnectionLike for FailKeyOnce {
        fn req_packed_command<'a>(&'a mut self, command: &'a Cmd) -> RedisFuture<'a, Value> {
            let should_fail = !self.failed.load(Ordering::SeqCst)
                && command
                    .get_packed_command()
                    .windows(self.key.len())
                    .any(|part| part == self.key.as_bytes());
            if should_fail && !self.failed.swap(true, Ordering::SeqCst) {
                if self.apply_before_error {
                    let mut inner = self.inner.clone();
                    return Box::pin(async move {
                        inner.req_packed_command(command).await?;
                        Err(
                            std::io::Error::other("injected lost reply after direct fence write")
                                .into(),
                        )
                    });
                }
                return Box::pin(async {
                    Err(std::io::Error::other("injected direct fence write failure").into())
                });
            }
            self.inner.req_packed_command(command)
        }

        fn req_packed_commands<'a>(
            &'a mut self,
            commands: &'a Pipeline,
            offset: usize,
            count: usize,
        ) -> RedisFuture<'a, Vec<Value>> {
            self.inner.req_packed_commands(commands, offset, count)
        }

        fn get_db(&self) -> i64 {
            self.inner.get_db()
        }
    }

    async fn fenced_fixture(
        invalid_witness: Option<bool>,
    ) -> (Fixture, ScheduleSourceV1, DirectFenceTarget) {
        let fixture = Fixture::new().await;
        let source = ScheduleSourceV1 {
            v: 1,
            identity: RunIdentity {
                run_id: fixture.run_id.clone(),
                function_id: FUNCTION_ID.into(),
                account_id: ACCOUNT_ID.into(),
                env_id: WORKSPACE_ID.into(),
                app_id: APP_ID.into(),
            },
            internal_event_id: Ulid::from_bytes(fixture.event_internal_id).to_string(),
            function: ScheduleFunction {
                version: 1,
                name: "direct-delivery-test".into(),
                slug: "direct-delivery-test".into(),
                step_id: "step".into(),
                step_name: "step".into(),
                step_uri: "http://localhost:3000/serve".into(),
                retries: 0,
                priority_factor: None,
            },
            event: ScheduleEvent {
                id: "trigger-event".into(),
                name: "direct/test.started".into(),
                data: serde_json::json!({}),
                ts: fixture.now_ms,
                v: None,
                user: serde_json::json!({}),
                meta: None,
            },
            constraints: None,
            received_at_ms: fixture.now_ms,
            scheduled_at_ms: fixture.now_ms.saturating_add(1),
            batch: None,
        };
        let witness = prepare(&source, source.scheduled_at_ms).unwrap();
        if let Some(invalid_witness) = invalid_witness {
            let witness_digest = if invalid_witness {
                if witness.digest().starts_with('0') {
                    "1".repeat(64)
                } else {
                    "0".repeat(64)
                }
            } else {
                witness.digest().to_owned()
            };
            sqlx::query(
                "UPDATE native_outbox SET prepared_payload = ?, prepared_sha256 = ?
                 WHERE dedupe_key = ?",
            )
            .bind(String::from_utf8(witness.as_bytes().to_vec()).unwrap())
            .bind(witness_digest)
            .bind(format!("schedule:{}", fixture.run_id))
            .execute(&fixture.pool)
            .await
            .unwrap();
        }

        let trigger = serde_json::json!({
            "id": source.event.id.clone(),
            "name": source.event.name.clone(),
            "ts": source.event.ts,
            "data": source.event.data.clone(),
            "user": source.event.user.clone(),
        });
        let cancellations = [serde_json::json!({"event": "direct/test.cancel"})];
        let mut transaction = fixture.pool.begin().await.unwrap();
        crate::pause::create_cancellations(
            &mut transaction,
            &crate::pause::NewCancellations {
                run_id: &source.identity.run_id,
                function_id: &source.identity.function_id,
                account_id: &source.identity.account_id,
                cancel: &cancellations,
                trigger_event: &trigger,
            },
            fixture.now_ms,
        )
        .await
        .unwrap();
        sqlx::query(
            "UPDATE native_pauses SET state = 'consumed'
             WHERE run_id = ? AND cancel = 1",
        )
        .bind(&fixture.run_id)
        .execute(&mut *transaction)
        .await
        .unwrap();
        transaction.commit().await.unwrap();

        let target = DirectFenceTarget {
            run_id: source.identity.run_id.clone(),
            function_id: source.identity.function_id.clone(),
            account_id: source.identity.account_id.clone(),
            workspace_id: source.identity.env_id.clone(),
            app_id: source.identity.app_id.clone(),
        };
        (fixture, source, target)
    }

    fn keys() -> (RunStateKeys, PauseKeys, QueueKeys) {
        let prefix = format!("direct-cancel-fence-test:{}", uuid::Uuid::new_v4());
        (
            RunStateKeys {
                prefix: format!("{prefix}:estate"),
                sharded: true,
            },
            PauseKeys::new(format!("{prefix}:state")),
            QueueKeys {
                prefix: format!("{prefix}:queue"),
            },
        )
    }

    fn identifier(source: &ScheduleSourceV1) -> Identifier {
        Identifier {
            run_id: source.identity.run_id.clone(),
            function_id: source.identity.function_id.clone(),
            function_version: i64::from(source.function.version),
            event_id: source.internal_event_id.clone(),
            event_ids: vec![source.internal_event_id.clone()],
            account_id: source.identity.account_id.clone(),
            env_id: source.identity.env_id.clone(),
            app_id: source.identity.app_id.clone(),
            ..Identifier::default()
        }
    }

    async fn exists(connection: &mut redis::aio::MultiplexedConnection, key: &str) -> bool {
        redis::cmd("EXISTS")
            .arg(key)
            .query_async::<i64>(connection)
            .await
            .unwrap()
            != 0
    }

    async fn clear_markers(
        connection: &mut redis::aio::MultiplexedConnection,
        marker_keys: &[String],
    ) {
        redis::cmd("DEL")
            .arg(marker_keys)
            .query_async::<i64>(connection)
            .await
            .unwrap();
    }

    fn marker_keys_for(
        source: &ScheduleSourceV1,
        state_keys: &RunStateKeys,
        pause_keys: &PauseKeys,
        queue_keys: &QueueKeys,
    ) -> Vec<String> {
        vec![
            pause_keys.run_fence(&source.identity.run_id),
            state_keys.run_fence(&source.identity.run_id),
            state_keys.idempotency_fence(&identifier(source)),
            queue_keys.run_cancel_wake(&source.identity.run_id),
        ]
    }

    #[tokio::test]
    async fn blocked_cancel_replays_each_partial_fence_and_expired_markers() {
        let (fixture, source, target) = fenced_fixture(Some(false)).await;
        let (state_keys, pause_keys, queue_keys) = keys();
        let marker_keys = marker_keys_for(&source, &state_keys, &pause_keys, &queue_keys);
        let run_bytes = Ulid::from_string(&source.identity.run_id)
            .unwrap()
            .to_bytes();
        sqlx::query("UPDATE native_run_status SET blocked_reason = 'native halt' WHERE run_id = ?")
            .bind(run_bytes.as_slice())
            .execute(&fixture.pool)
            .await
            .unwrap();

        let base = fixture.queue.connection_clone();
        for apply_before_error in [false, true] {
            for failed_index in 0..marker_keys.len() {
                let mut connection = base.clone();
                clear_markers(&mut connection, &marker_keys).await;
                let faulty = FailKeyOnce {
                    inner: base.clone(),
                    key: marker_keys[failed_index].clone(),
                    apply_before_error,
                    failed: Arc::new(AtomicBool::new(false)),
                };
                assert!(
                    ensure_consumed_cancel_fenced(
                        &fixture.pool,
                        &faulty,
                        &state_keys,
                        &pause_keys,
                        &queue_keys,
                        &target,
                    )
                    .await
                    .is_err(),
                    "the {}th fence write must report the injected failure",
                    failed_index + 1
                );

                let mut connection = base.clone();
                for (index, key) in marker_keys.iter().enumerate() {
                    let was_written =
                        index < failed_index || (apply_before_error && index == failed_index);
                    assert_eq!(exists(&mut connection, key).await, was_written);
                }
                assert!(
                    ensure_consumed_cancel_fenced(
                        &fixture.pool,
                        &base,
                        &state_keys,
                        &pause_keys,
                        &queue_keys,
                        &target,
                    )
                    .await
                    .unwrap()
                );
                let mut connection = base.clone();
                for key in &marker_keys {
                    assert!(exists(&mut connection, key).await);
                }
            }
        }

        let mut connection = base.clone();
        for key in &marker_keys {
            redis::cmd("PEXPIRE")
                .arg(key)
                .arg(1)
                .query_async::<i64>(&mut connection)
                .await
                .unwrap();
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
        let mut connection = base.clone();
        for key in &marker_keys {
            assert!(!exists(&mut connection, key).await);
        }
        reconcile_consumed_cancel_fences(
            &fixture.pool,
            &base,
            &state_keys,
            &pause_keys,
            &queue_keys,
        )
        .await
        .unwrap();
        let mut connection = base;
        for key in &marker_keys {
            assert!(exists(&mut connection, key).await);
        }
    }

    #[tokio::test]
    async fn invalid_witness_and_wrong_tenant_do_not_install_cancel_fences() {
        let (fixture, source, target) = fenced_fixture(Some(false)).await;
        let (state_keys, pause_keys, queue_keys) = keys();
        let marker_keys = marker_keys_for(&source, &state_keys, &pause_keys, &queue_keys);
        let connection = fixture.queue.connection_clone();
        let mut wrong_tenant = target.clone();
        wrong_tenant.account_id = uuid::Uuid::new_v4().to_string();
        assert!(
            ensure_consumed_cancel_fenced(
                &fixture.pool,
                &connection,
                &state_keys,
                &pause_keys,
                &queue_keys,
                &wrong_tenant,
            )
            .await
            .is_err()
        );
        let mut connection = connection.clone();
        for key in &marker_keys {
            assert!(!exists(&mut connection, key).await);
        }

        // The schedule source and pause remain intact; only the persisted
        // witness digest is corrupted so the authority loader must reject it.
        let (fixture, source, target) = fenced_fixture(Some(true)).await;
        let (state_keys, pause_keys, queue_keys) = keys();
        let marker_keys = marker_keys_for(&source, &state_keys, &pause_keys, &queue_keys);
        let connection = fixture.queue.connection_clone();
        assert!(
            ensure_consumed_cancel_fenced(
                &fixture.pool,
                &connection,
                &state_keys,
                &pause_keys,
                &queue_keys,
                &target,
            )
            .await
            .is_err()
        );
        let mut connection = connection;
        for key in &marker_keys {
            assert!(!exists(&mut connection, key).await);
        }
    }

    #[tokio::test]
    async fn startup_reconciliation_fences_consumed_cancel_before_witness_exists() {
        let (fixture, source, target) = fenced_fixture(None).await;
        let (state_keys, pause_keys, queue_keys) = keys();
        let connection = fixture.queue.connection_clone();

        reconcile_consumed_cancel_fences(
            &fixture.pool,
            &connection,
            &state_keys,
            &pause_keys,
            &queue_keys,
        )
        .await
        .expect("pre-witness cancellation must not block startup reconciliation");
        let mut connection = connection.clone();
        for marker in marker_keys_for(&source, &state_keys, &pause_keys, &queue_keys) {
            assert!(
                exists(&mut connection, &marker).await,
                "missing fence: {marker}"
            );
        }
        assert!(matches!(
            native_step_state::run_state::RunStateStore::new_direct(
                connection.clone(),
                state_keys.clone(),
            )
            .create(native_step_state::run_state::CreateState {
                identifier: identifier(&source),
                ..Default::default()
            })
            .await,
            Err(native_step_state::run_state::RunStateError::Fenced)
        ));

        let witness = prepare(&source, source.scheduled_at_ms).unwrap();
        sqlx::query(
            "UPDATE native_outbox SET prepared_payload = ?, prepared_sha256 = ?
             WHERE dedupe_key = ?",
        )
        .bind(String::from_utf8(witness.as_bytes().to_vec()).unwrap())
        .bind(witness.digest())
        .bind(format!("schedule:{}", source.identity.run_id))
        .execute(&fixture.pool)
        .await
        .unwrap();
        assert!(
            ensure_consumed_cancel_fenced(
                &fixture.pool,
                &connection,
                &state_keys,
                &pause_keys,
                &queue_keys,
                &target,
            )
            .await
            .unwrap(),
            "the completed witness must remain valid after pre-witness fence installation"
        );
    }
}
