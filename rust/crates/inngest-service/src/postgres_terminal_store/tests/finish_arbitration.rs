use super::super::{PostgresTerminalError, PostgresTerminalStore, load_retained_parent};
use super::{
    database, require_pg17, seed_cancellable_run, seed_running_trace, settle_and_build_terminal,
    terminal_projection_snapshot,
};
use native_step_state::terminal::TerminalStatus;
use sqlx::{Connection, PgPool, postgres::PgConnection};
use std::{env, future::Future, pin::Pin};
use ulid::Ulid;

async fn isolated_database(uri: &str) -> PgPool {
    let mut template_url = url::Url::parse(uri).unwrap();
    let template_name = template_url.path().trim_start_matches('/').to_owned();
    assert!(
        !template_name.is_empty()
            && template_name
                .chars()
                .all(|character| character.is_ascii_lowercase() || character == '_'),
        "unexpected PostgreSQL template database name"
    );
    let database_name = format!("finish_arbitration_{}", uuid::Uuid::new_v4().simple());

    template_url.set_path("/postgres");
    let admin_pool = database(template_url.as_str()).await;
    let create_database = format!("CREATE DATABASE {database_name} TEMPLATE {template_name}");
    sqlx::query(sqlx::AssertSqlSafe(create_database))
        .execute(&admin_pool)
        .await
        .unwrap();
    admin_pool.close().await;

    template_url.set_path(&format!("/{database_name}"));
    database(template_url.as_str()).await
}

#[derive(Clone, Copy)]
struct PauseIdentity<'a> {
    run_id: &'a str,
    function_id: &'a str,
    account_id: &'a str,
    workspace_id: &'a str,
}

async fn insert_wait_for_event_pause(
    pool: &PgPool,
    source: &native_step_state::schedule::ScheduleSource,
    step_id: &str,
    state: &str,
    applied: i16,
) {
    let identity = source.identity();
    insert_wait_for_event_pause_for_identity(
        pool,
        PauseIdentity {
            run_id: &identity.run_id,
            function_id: &identity.function_id,
            account_id: &identity.account_id,
            workspace_id: &identity.env_id,
        },
        step_id,
        state,
        applied,
    )
    .await;
}

async fn insert_wait_for_event_pause_for_identity(
    pool: &PgPool,
    identity: PauseIdentity<'_>,
    step_id: &str,
    state: &str,
    applied: i16,
) {
    let now_ms = Ulid::from_string(identity.run_id).unwrap().timestamp_ms() as i64;
    let resume_data = (state == "consumed")
        .then_some(r#"{"id":"resume-event","name":"sample/resume","data":{},"ts":1}"#);
    sqlx::query(
        "INSERT INTO native_pauses
         (run_id,step_id,function_id,account_id,workspace_id,event_name,expression,trigger_event,
          created_at_ms,expires_at_ms,state,resume_data,applied,opcode,cancel)
         VALUES ($1,$2,$3,$4,$5,'sample/resume',NULL,'{}',$6,$7,$8,$9,$10,'WaitForEvent',FALSE)",
    )
    .bind(identity.run_id)
    .bind(step_id)
    .bind(identity.function_id)
    .bind(identity.account_id)
    .bind(identity.workspace_id)
    .bind(now_ms)
    .bind(now_ms + 60_000)
    .bind(state)
    .bind(resume_data)
    .bind(applied)
    .execute(pool)
    .await
    .unwrap();
}

async fn running_terminal(
    pool: &PgPool,
) -> (
    native_step_state::schedule::ScheduleSource,
    native_step_state::terminal::TerminalPayload,
) {
    let (source, run) = seed_cancellable_run(pool).await;
    let terminal =
        settle_and_build_terminal(pool, &source, &run, TerminalStatus::Completed, false).await;
    seed_running_trace(pool, &source).await;
    (source, terminal)
}

async fn pid_waits_on(observer: &mut PgConnection, pid: i32, blocker_pid: i32) -> bool {
    sqlx::query_scalar("SELECT $2=ANY(pg_blocking_pids($1))")
        .bind(pid)
        .bind(blocker_pid)
        .fetch_one(&mut *observer)
        .await
        .unwrap()
}

async fn waiter_for_blocker(observer: &mut PgConnection, blocker_pid: i32) -> Option<i32> {
    sqlx::query_scalar(
        "SELECT activity.pid
         FROM pg_stat_activity activity
         WHERE activity.wait_event_type='Lock'
           AND $1=ANY(pg_blocking_pids(activity.pid))
         ORDER BY activity.pid
         LIMIT 1",
    )
    .bind(blocker_pid)
    .fetch_optional(&mut *observer)
    .await
    .unwrap()
}

async fn wait_for_terminal_lock_wait<F>(
    observer: &mut PgConnection,
    blocker_pid: i32,
    operation: &mut Pin<Box<F>>,
) -> i32
where
    F: Future,
{
    for _ in 0..10_000 {
        tokio::select! {
            biased;
            _ = operation.as_mut() => panic!("terminal projection completed before the observed lock barrier"),
            _ = tokio::task::yield_now() => {}
        }
        if let Some(pid) = waiter_for_blocker(observer, blocker_pid).await {
            return pid;
        }
    }
    panic!("terminal projection did not wait on the observed PostgreSQL lock");
}

async fn wait_for_pid_lock_wait(observer: &mut PgConnection, pid: i32, blocker_pid: i32) {
    for _ in 0..10_000 {
        if pid_waits_on(observer, pid, blocker_pid).await {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("backend {pid} did not wait on PostgreSQL lock held by {blocker_pid}");
}

#[tokio::test]
async fn postgres_terminal_rejects_consumed_unapplied_wait_for_event_without_writes() {
    let Some(uri) = env::var("RUST_TERMINAL_TEST_FRESH_URI").ok() else {
        return;
    };
    let pool = isolated_database(&uri).await;
    require_pg17(&pool).await;
    let store = PostgresTerminalStore::new(pool.clone());
    store.migrate().await.unwrap();

    let (source, terminal) = running_terminal(&pool).await;
    insert_wait_for_event_pause(&pool, &source, "wait", "consumed", 0).await;
    let before = terminal_projection_snapshot(&pool).await;

    match store.project_non_cancelled(&terminal).await {
        Err(PostgresTerminalError::Conflict) => {}
        Err(error) => panic!("unexpected terminal error: {error:?}"),
        Ok(_) => panic!("terminal projection accepted a consumed unapplied pause"),
    }
    assert_eq!(terminal_projection_snapshot(&pool).await, before);
}

#[tokio::test]
async fn postgres_terminal_allows_applied_wait_for_event_and_replays_before_guard() {
    let Some(uri) = env::var("RUST_TERMINAL_TEST_FRESH_URI").ok() else {
        return;
    };
    let pool = isolated_database(&uri).await;
    require_pg17(&pool).await;
    let store = PostgresTerminalStore::new(pool.clone());
    store.migrate().await.unwrap();

    let (source, terminal) = running_terminal(&pool).await;
    insert_wait_for_event_pause(&pool, &source, "wait", "consumed", 1).await;
    let projected = store.project_non_cancelled(&terminal).await.unwrap();
    assert!(!projected.replayed);
    let pause_count: i64 =
        sqlx::query_scalar("SELECT count(*)::bigint FROM native_pauses WHERE run_id=$1")
            .bind(&source.identity().run_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(pause_count, 0);

    // A replay remains authoritative even if a later event-side row appears.
    insert_wait_for_event_pause(&pool, &source, "late-wait", "consumed", 0).await;
    let replay = store.project_non_cancelled(&terminal).await.unwrap();
    assert!(replay.replayed);
    let replay_pause_count: i64 =
        sqlx::query_scalar("SELECT count(*)::bigint FROM native_pauses WHERE run_id=$1")
            .bind(&source.identity().run_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(replay_pause_count, 1);
}

#[tokio::test]
async fn postgres_terminal_rejects_pause_with_single_identity_mismatch() {
    let Some(uri) = env::var("RUST_TERMINAL_TEST_FRESH_URI").ok() else {
        return;
    };
    let pool = isolated_database(&uri).await;
    require_pg17(&pool).await;
    let store = PostgresTerminalStore::new(pool.clone());
    store.migrate().await.unwrap();

    for mismatch in ["function", "account", "workspace"] {
        let (source, terminal) = running_terminal(&pool).await;
        let identity = source.identity();
        let mut pause_identity = PauseIdentity {
            run_id: &identity.run_id,
            function_id: &identity.function_id,
            account_id: &identity.account_id,
            workspace_id: &identity.env_id,
        };
        let foreign_id = uuid::Uuid::new_v4().to_string();
        match mismatch {
            "function" => pause_identity.function_id = &foreign_id,
            "account" => pause_identity.account_id = &foreign_id,
            "workspace" => pause_identity.workspace_id = &foreign_id,
            _ => unreachable!(),
        }
        insert_wait_for_event_pause_for_identity(&pool, pause_identity, mismatch, "pending", 0)
            .await;
        let before = terminal_projection_snapshot(&pool).await;

        assert!(
            matches!(
                store.project_non_cancelled(&terminal).await,
                Err(PostgresTerminalError::Conflict)
            ),
            "terminal projection accepted a pause with only its {mismatch} mismatched"
        );
        assert_eq!(
            terminal_projection_snapshot(&pool).await,
            before,
            "{mismatch}"
        );
    }
}

#[tokio::test]
async fn postgres_terminal_fails_closed_for_wrong_tenant_pause_identity() {
    let Some(uri) = env::var("RUST_TERMINAL_TEST_FRESH_URI").ok() else {
        return;
    };
    let pool = isolated_database(&uri).await;
    require_pg17(&pool).await;
    let store = PostgresTerminalStore::new(pool.clone());
    store.migrate().await.unwrap();

    let (source, terminal) = running_terminal(&pool).await;
    let wrong_account = uuid::Uuid::new_v4().to_string();
    let wrong_workspace = uuid::Uuid::new_v4().to_string();
    insert_wait_for_event_pause_for_identity(
        &pool,
        PauseIdentity {
            run_id: &source.identity().run_id,
            function_id: &source.identity().function_id,
            account_id: &wrong_account,
            workspace_id: &wrong_workspace,
        },
        "foreign-tenant",
        "consumed",
        0,
    )
    .await;
    let before = terminal_projection_snapshot(&pool).await;

    assert!(matches!(
        store.project_non_cancelled(&terminal).await,
        Err(PostgresTerminalError::Conflict)
    ));
    assert_eq!(terminal_projection_snapshot(&pool).await, before);
}

#[tokio::test]
async fn postgres_terminal_finishes_pending_pause_and_ignores_unrelated_run_tenant() {
    let Some(uri) = env::var("RUST_TERMINAL_TEST_FRESH_URI").ok() else {
        return;
    };
    let pool = isolated_database(&uri).await;
    require_pg17(&pool).await;
    let store = PostgresTerminalStore::new(pool.clone());
    store.migrate().await.unwrap();

    let (source, terminal) = running_terminal(&pool).await;
    insert_wait_for_event_pause(&pool, &source, "pending-wait", "pending", 0).await;

    let (unrelated_source, _) = seed_cancellable_run(&pool).await;
    let unrelated_account = uuid::Uuid::new_v4().to_string();
    let unrelated_workspace = uuid::Uuid::new_v4().to_string();
    insert_wait_for_event_pause_for_identity(
        &pool,
        PauseIdentity {
            run_id: &unrelated_source.identity().run_id,
            function_id: &unrelated_source.identity().function_id,
            account_id: &unrelated_account,
            workspace_id: &unrelated_workspace,
        },
        "other-run",
        "consumed",
        0,
    )
    .await;

    let projected = store.project_non_cancelled(&terminal).await.unwrap();
    assert!(!projected.replayed);
    let target_pause_count: i64 =
        sqlx::query_scalar("SELECT count(*)::bigint FROM native_pauses WHERE run_id=$1")
            .bind(&source.identity().run_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    let unrelated_pause_count: i64 =
        sqlx::query_scalar("SELECT count(*)::bigint FROM native_pauses WHERE run_id=$1")
            .bind(&unrelated_source.identity().run_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(target_pause_count, 0);
    assert_eq!(unrelated_pause_count, 1);
}

#[tokio::test]
async fn postgres_terminal_consumed_pause_lock_order_is_observed_without_sleeps() {
    let Some(uri) = env::var("RUST_TERMINAL_TEST_FRESH_URI").ok() else {
        return;
    };
    let pool = isolated_database(&uri).await;
    require_pg17(&pool).await;
    let store = PostgresTerminalStore::new(pool.clone());
    store.migrate().await.unwrap();

    // Event-side lock first: its consumed row commits before terminal projection
    // can acquire native_run_status, so terminal observes the intent and rejects.
    let (event_first_source, event_first_terminal) = running_terminal(&pool).await;
    insert_wait_for_event_pause(&pool, &event_first_source, "event-first", "pending", 0).await;
    let event_first_run = Ulid::from_string(&event_first_source.identity().run_id)
        .unwrap()
        .to_bytes();
    let mut event_first_connection = pool.acquire().await.unwrap();
    let mut event_first_transaction = event_first_connection.begin().await.unwrap();
    let event_first_blocker_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *event_first_transaction)
        .await
        .unwrap();
    let _: Vec<u8> =
        sqlx::query_scalar("SELECT run_id FROM native_run_status WHERE run_id=$1 FOR UPDATE")
            .bind(event_first_run.as_slice())
            .fetch_one(&mut *event_first_transaction)
            .await
            .unwrap();
    sqlx::query(
        "UPDATE native_pauses SET state='consumed',resume_data=$1
         WHERE run_id=$2 AND step_id='event-first' AND state='pending'",
    )
    .bind(r#"{"id":"resume-event","name":"sample/resume","data":{},"ts":1}"#)
    .bind(&event_first_source.identity().run_id)
    .execute(&mut *event_first_transaction)
    .await
    .unwrap();
    let mut event_first_projection = Box::pin(store.project_non_cancelled(&event_first_terminal));
    let _terminal_pid = wait_for_terminal_lock_wait(
        &mut event_first_transaction,
        event_first_blocker_pid,
        &mut event_first_projection,
    )
    .await;
    event_first_transaction.commit().await.unwrap();
    let event_first_before = terminal_projection_snapshot(&pool).await;
    assert!(matches!(
        event_first_projection.await,
        Err(PostgresTerminalError::Conflict)
    ));
    assert_eq!(
        terminal_projection_snapshot(&pool).await,
        event_first_before
    );

    // Terminal lock first: hold an event row so projection visibly owns the
    // run-status lock, then queue event application behind that lock. Releasing
    // the event-row barrier lets finish delete the pending pause; the event-side
    // waiter sees completed status and cannot consume the deleted pause.
    let (finish_first_source, finish_first_terminal) = running_terminal(&pool).await;
    insert_wait_for_event_pause(&pool, &finish_first_source, "finish-first", "pending", 0).await;
    let event_internal_id = Ulid::from_string(finish_first_source.internal_event_id())
        .unwrap()
        .to_bytes();
    let mut finish_first_connection = pool.acquire().await.unwrap();
    let mut finish_first_transaction = finish_first_connection.begin().await.unwrap();
    let finish_first_blocker_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *finish_first_transaction)
        .await
        .unwrap();
    let _: i64 =
        sqlx::query_scalar("SELECT rust_row_id FROM events WHERE internal_id=$1 FOR UPDATE")
            .bind(event_internal_id.as_slice())
            .fetch_one(&mut *finish_first_transaction)
            .await
            .unwrap();

    let mut finish_first_projection = Box::pin(store.project_non_cancelled(&finish_first_terminal));
    let terminal_pid = wait_for_terminal_lock_wait(
        &mut finish_first_transaction,
        finish_first_blocker_pid,
        &mut finish_first_projection,
    )
    .await;

    let finish_first_run = Ulid::from_string(&finish_first_source.identity().run_id)
        .unwrap()
        .to_bytes();
    let mut event_connection = pool.acquire().await.unwrap();
    let mut event_transaction = event_connection.begin().await.unwrap();
    let event_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *event_transaction)
        .await
        .unwrap();
    let mut event_status = Box::pin(
        sqlx::query_scalar::<_, String>(
            "SELECT status FROM native_run_status WHERE run_id=$1 FOR UPDATE",
        )
        .bind(finish_first_run.as_slice())
        .fetch_one(&mut *event_transaction),
    );
    let mut event_waiting_for_terminal = false;
    for _ in 0..10_000 {
        tokio::select! {
            biased;
            _ = &mut event_status => panic!("event side acquired native_run_status before terminal projection committed"),
            _ = tokio::task::yield_now() => {}
        }
        if pid_waits_on(&mut finish_first_transaction, event_pid, terminal_pid).await {
            event_waiting_for_terminal = true;
            break;
        }
    }
    assert!(
        event_waiting_for_terminal,
        "event side did not wait behind terminal's native_run_status lock"
    );

    finish_first_transaction.commit().await.unwrap();
    let finish_first_result = finish_first_projection.await.unwrap();
    assert!(!finish_first_result.replayed);
    let status = event_status.await.unwrap();
    assert_eq!(status, "completed");
    event_transaction.commit().await.unwrap();

    let remaining: i64 =
        sqlx::query_scalar("SELECT count(*)::bigint FROM native_pauses WHERE run_id=$1")
            .bind(&finish_first_source.identity().run_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(remaining, 0);
}

#[tokio::test]
async fn postgres_terminal_parent_loader_rejects_source_app_mismatch() {
    let Some(uri) = env::var("RUST_TERMINAL_TEST_FRESH_URI").ok() else {
        return;
    };
    let pool = isolated_database(&uri).await;
    require_pg17(&pool).await;

    let (source, terminal) = running_terminal(&pool).await;
    let wrong_app_id = uuid::Uuid::new_v4().to_string();
    sqlx::query("UPDATE functions SET app_id=$1 WHERE id=$2")
        .bind(wrong_app_id)
        .bind(&source.identity().function_id)
        .execute(&pool)
        .await
        .unwrap();

    let mut connection = pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    let result = load_retained_parent(
        &mut transaction,
        terminal.payload().source.clone(),
        Some(&terminal),
    )
    .await;
    assert!(matches!(result, Err(PostgresTerminalError::InvalidSource)));
}

#[tokio::test]
async fn postgres_terminal_retries_original_after_consumed_pause_is_applied() {
    let Some(uri) = env::var("RUST_TERMINAL_TEST_FRESH_URI").ok() else {
        return;
    };
    let pool = isolated_database(&uri).await;
    require_pg17(&pool).await;
    let store = PostgresTerminalStore::new(pool.clone());
    store.migrate().await.unwrap();

    let (source, terminal) = running_terminal(&pool).await;
    insert_wait_for_event_pause(&pool, &source, "wait", "consumed", 0).await;
    let before = terminal_projection_snapshot(&pool).await;

    assert!(matches!(
        store.project_non_cancelled(&terminal).await,
        Err(PostgresTerminalError::Conflict)
    ));
    assert_eq!(terminal_projection_snapshot(&pool).await, before);
    let pause_state: (String, i16) = sqlx::query_as(
        "SELECT state,applied FROM native_pauses WHERE run_id=$1 AND step_id='wait'",
    )
    .bind(&source.identity().run_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(pause_state, ("consumed".to_owned(), 0));

    let updated = sqlx::query(
        "UPDATE native_pauses SET applied=1
         WHERE run_id=$1 AND step_id='wait' AND state='consumed' AND applied=0",
    )
    .bind(&source.identity().run_id)
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(updated.rows_affected(), 1);

    let projected = store.project_non_cancelled(&terminal).await.unwrap();
    assert!(!projected.replayed);
    let after_projection = terminal_projection_snapshot(&pool).await;
    let replay = store.project_non_cancelled(&terminal).await.unwrap();
    assert!(replay.replayed);
    assert_eq!(terminal_projection_snapshot(&pool).await, after_projection);
}
