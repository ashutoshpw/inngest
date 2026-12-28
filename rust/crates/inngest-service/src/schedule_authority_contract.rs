//! Shared real-store contract assertions for SQLite and PostgreSQL schedule
//! authority adapters plus their terminal history repositories. The tests use
//! the same claim-to-receipt and finish/history sequence against each store;
//! callers own schema setup, seeding, and transaction boundaries.

use crate::schedule_authority::{
    PersistedScheduleWitness, PreparedWitness, ScheduleAuthorityRepository, ScheduleCasResult,
    ScheduleClaim, ScheduleClaimOwner,
};
use native_step_state::{
    run_state::Identifier,
    schedule::{PreparedScheduleV1, ScheduleSource},
};

pub(crate) async fn assert_schedule_authority_contract<S>(
    store: &S,
    claim: &ScheduleClaim,
    source: &ScheduleSource,
    sampled_valkey_time_ms: i64,
) where
    S: ScheduleAuthorityRepository,
{
    assert_eq!(claim.owner, ScheduleClaimOwner::Direct);
    assert_eq!(claim.source_payload.as_bytes(), source.to_bytes().unwrap());
    assert_eq!(claim.run_id, source.identity().run_id);
    assert_eq!(claim.account_id, source.identity().account_id);
    assert_eq!(claim.workspace_id, source.identity().env_id);

    let prepared = native_step_state::schedule::prepare_source(source, sampled_valkey_time_ms)
        .expect("valid schedule source prepares");
    let candidate = PreparedWitness::new(
        String::from_utf8(prepared.as_bytes().to_vec()).expect("prepared source is UTF-8"),
    );
    assert_eq!(candidate.sha256(), prepared.digest());

    let first = store
        .persist_prepared(claim, sampled_valkey_time_ms, &candidate)
        .await
        .expect("first witness write succeeds")
        .expect("live claim retains its witness");
    let stored = match first {
        PersistedScheduleWitness::Inserted(stored) => stored,
        PersistedScheduleWitness::Existing(_) => panic!("first witness must be inserted"),
    };
    assert_eq!(stored, candidate);

    let replacement = PreparedWitness::new("{\"prepared\":\"different bytes\"}".to_owned());
    let replay = store
        .persist_prepared(claim, sampled_valkey_time_ms + 1, &replacement)
        .await
        .expect("same-claim witness replay succeeds")
        .expect("live claim retains its persisted witness");
    match replay {
        PersistedScheduleWitness::Existing(replayed) => assert_eq!(replayed, stored),
        PersistedScheduleWitness::Inserted(_) => panic!("persisted witness was replaced"),
    }

    let identity = source.identity();
    let identifier = Identifier {
        run_id: identity.run_id.clone(),
        function_id: identity.function_id.clone(),
        function_version: i64::from(source.function().version),
        event_id: source.internal_event_id().to_owned(),
        account_id: identity.account_id.clone(),
        env_id: identity.env_id.clone(),
        app_id: identity.app_id.clone(),
        ..Identifier::default()
    };
    let history = crate::history_store::fact_from_source_item(
        source,
        &identifier,
        0,
        None,
        crate::history_store::HistoryType::FunctionScheduled,
    )
    .expect("valid schedule source projects scheduled history");

    assert_eq!(
        store
            .settle_receipt(
                claim,
                sampled_valkey_time_ms + 2,
                stored.sha256(),
                source,
                false,
                Some(&history),
            )
            .await
            .expect("receipt and history settle atomically"),
        ScheduleCasResult::Written
    );
    assert_eq!(
        store
            .settle_receipt(
                claim,
                sampled_valkey_time_ms + 3,
                stored.sha256(),
                source,
                false,
                Some(&history),
            )
            .await
            .expect("replayed settlement is a lost CAS"),
        ScheduleCasResult::NotWritten
    );
    assert!(
        store
            .claim_next_direct(sampled_valkey_time_ms + 4)
            .await
            .expect("settled source is no longer claimable")
            .is_none()
    );

    assert!(PreparedScheduleV1::from_bytes(stored.payload().as_bytes(), stored.sha256()).is_ok());
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event_run_store::{EventRunSchedulingRepository, SqliteEventRunRepository};
    use crate::history_store::{
        HistoryResult, HistoryTerminalRepository, SqliteHistoryTerminalRepository, TerminalFinish,
        TerminalWrite,
    };
    use native_step_state::schedule::ScheduleSource;
    use serde_json::json;
    use sqlx::{
        Connection, SqlitePool,
        sqlite::{SqliteConnectOptions, SqlitePoolOptions},
    };
    use std::{path::Path, time::Duration};
    use ulid::Ulid;

    async fn seed_sqlite(pool: &SqlitePool) -> crate::event_run_store::ScheduledRunRow {
        let (event, reservation, run) = crate::event_run_store::tests::fixture();
        let repository = SqliteEventRunRepository;
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await.unwrap();
        repository
            .insert_event(&mut transaction, &event)
            .await
            .unwrap();
        assert!(
            repository
                .reserve_function_event(&mut transaction, &reservation)
                .await
                .unwrap()
        );
        repository
            .persist_scheduled_run(&mut transaction, &run)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        run
    }

    async fn open_sqlite(path: &Path) -> SqlitePool {
        SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(path)
                    .create_if_missing(true)
                    .busy_timeout(Duration::from_secs(5)),
            )
            .await
            .unwrap()
    }

    fn terminal_write(source: &ScheduleSource) -> TerminalWrite {
        let identity = source.identity();
        let run_id = Ulid::from_string(&identity.run_id).unwrap();
        let identifier = Identifier {
            run_id: identity.run_id.clone(),
            function_id: identity.function_id.clone(),
            function_version: i64::from(source.function().version),
            event_id: source.internal_event_id().to_owned(),
            account_id: identity.account_id.clone(),
            env_id: identity.env_id.clone(),
            app_id: identity.app_id.clone(),
            ..Identifier::default()
        };
        let mut history = crate::history_store::fact_from_source_item(
            source,
            &identifier,
            0,
            None,
            crate::history_store::HistoryType::FunctionCompleted,
        )
        .unwrap();
        history.result = Some(HistoryResult {
            duration_ms: 0,
            error_code: None,
            framework: None,
            response_headers: None,
            output: "{\"ok\":true}".to_owned(),
            raw_output: json!({"ok": true}),
            platform: None,
            sdk_language: "rust".to_owned(),
            sdk_version: "schedule-contract".to_owned(),
            size_bytes: 11,
            stack: None,
        });
        let created_at_ms = i64::try_from(run_id.timestamp_ms()).unwrap() + 1_000;
        let created_at = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(created_at_ms)
            .unwrap()
            .format("%Y-%m-%d %H:%M:%S%.3f")
            .to_string();

        TerminalWrite {
            operation_key: format!("function-terminal:{run_id}:Completed"),
            finish: TerminalFinish {
                run_id,
                status: native_step_state::terminal::TerminalStatus::Completed,
                completed_step_count: 0,
                created_at,
                created_at_ms,
                output: "{\"ok\":true}".to_owned(),
            },
            history,
        }
    }

    async fn assert_terminal_write_contract<R>(
        repository: &R,
        connection: &mut R::Connection,
        terminal: &TerminalWrite,
    ) where
        R: HistoryTerminalRepository,
    {
        repository
            .write_terminal(connection, terminal)
            .await
            .expect("terminal finish and completion history write together");
    }

    #[tokio::test]
    async fn sqlite_schedule_and_terminal_history_contract() {
        let directory = tempfile::tempdir().unwrap();
        let pool = open_sqlite(&directory.path().join("schedule-contract.sqlite")).await;
        crate::migrations::migrate(&pool).await.unwrap();
        let run = seed_sqlite(&pool).await;
        let source = ScheduleSource::from_bytes(run.source_payload.as_bytes()).unwrap();
        let sampled = run.available_at_ms + 1;
        let store = crate::direct_backend::DirectScheduleAuthority::sqlite(pool.clone());
        let claim = store.claim_next_direct(sampled).await.unwrap().unwrap();

        assert_schedule_authority_contract(&store, &claim, &source, sampled).await;

        let history_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM history WHERE operation_key = ?")
                .bind(format!("function-scheduled:{}", source.identity().run_id))
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(history_count, 1);

        let terminal = terminal_write(&source);
        let repository = SqliteHistoryTerminalRepository;
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await.unwrap();
        assert_terminal_write_contract(&repository, &mut transaction, &terminal).await;
        transaction.rollback().await.unwrap();
        let rolled_back_finishes: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM function_finishes WHERE run_id = ?")
                .bind(terminal.finish.run_id.to_bytes().to_vec())
                .fetch_one(&mut *connection)
                .await
                .unwrap();
        let rolled_back_history: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM history WHERE operation_key = ?")
                .bind(&terminal.operation_key)
                .fetch_one(&mut *connection)
                .await
                .unwrap();
        assert_eq!(rolled_back_finishes, 0);
        assert_eq!(rolled_back_history, 0);

        let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await.unwrap();
        assert_terminal_write_contract(&repository, &mut transaction, &terminal).await;
        transaction.commit().await.unwrap();
        drop(connection);
        let finish_status: String =
            sqlx::query_scalar("SELECT status FROM function_finishes WHERE run_id = ?")
                .bind(terminal.finish.run_id.to_bytes().to_vec())
                .fetch_one(&pool)
                .await
                .unwrap();
        let completed_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM history WHERE operation_key = ? AND type = 'FunctionCompleted'",
        )
        .bind(&terminal.operation_key)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(finish_status, "Completed");
        assert_eq!(completed_count, 1);
        pool.close().await;
    }

    #[cfg(feature = "postgres-history")]
    #[tokio::test]
    async fn postgres_schedule_and_terminal_history_contract() {
        use crate::{
            direct_backend::DirectScheduleAuthority,
            postgres_event_run_store::PostgresEventRunRepository,
        };
        use sqlx::postgres::PgPoolOptions;

        let Ok(uri) = std::env::var("RUST_SCHEDULE_CONTRACT_TEST_URI") else {
            eprintln!(
                "skipping PostgreSQL shared schedule contract; run rust/scripts/test-postgres-history.sh"
            );
            return;
        };
        let pool = PgPoolOptions::new()
            .max_connections(4)
            .acquire_timeout(Duration::from_secs(5))
            .connect(&uri)
            .await
            .unwrap();
        let version: i32 = sqlx::query_scalar("SELECT current_setting('server_version_num')::int")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(version >= 170_000, "PostgreSQL 17 or newer is required");

        let store = DirectScheduleAuthority::postgres(pool.clone());
        crate::postgres_schedule_store::PostgresScheduleStore::new(pool.clone())
            .migrate()
            .await
            .unwrap();
        crate::postgres_history::migrate(&pool).await.unwrap();
        let (event, reservation, run) = crate::event_run_store::tests::fixture();
        let repository = PostgresEventRunRepository;
        let mut connection = pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        repository
            .insert_event(&mut transaction, &event)
            .await
            .unwrap();
        assert!(
            repository
                .reserve_function_event(&mut transaction, &reservation)
                .await
                .unwrap()
        );
        repository
            .persist_scheduled_run(&mut transaction, &run)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        drop(connection);

        let source = ScheduleSource::from_bytes(run.source_payload.as_bytes()).unwrap();
        let sampled = run.available_at_ms + 1;
        let claim = store.claim_next_direct(sampled).await.unwrap().unwrap();
        assert_schedule_authority_contract(&store, &claim, &source, sampled).await;

        let history_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*)::bigint FROM history WHERE operation_key = $1")
                .bind(format!("function-scheduled:{}", source.identity().run_id))
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(history_count, 1);

        let terminal = terminal_write(&source);
        let repository = crate::postgres_history::PostgresHistoryTerminalRepository;
        let mut transaction = pool.begin().await.unwrap();
        assert_terminal_write_contract(&repository, &mut transaction, &terminal).await;
        transaction.rollback().await.unwrap();
        let rolled_back_finishes: i64 =
            sqlx::query_scalar("SELECT COUNT(*)::bigint FROM function_finishes WHERE run_id = $1")
                .bind(terminal.finish.run_id.to_bytes().to_vec())
                .fetch_one(&pool)
                .await
                .unwrap();
        let rolled_back_history: i64 =
            sqlx::query_scalar("SELECT COUNT(*)::bigint FROM history WHERE operation_key = $1")
                .bind(&terminal.operation_key)
                .fetch_one(&pool)
                .await
                .unwrap();
        let rolled_back_receipts: i64 = sqlx::query_scalar(
            "SELECT COUNT(*)::bigint FROM inngest_rust_terminal_operations WHERE run_id = $1",
        )
        .bind(terminal.finish.run_id.to_bytes().to_vec())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(rolled_back_finishes, 0);
        assert_eq!(rolled_back_history, 0);
        assert_eq!(rolled_back_receipts, 0);

        let mut transaction = pool.begin().await.unwrap();
        assert_terminal_write_contract(&repository, &mut transaction, &terminal).await;
        transaction.commit().await.unwrap();
        let finish_status: String =
            sqlx::query_scalar("SELECT status FROM function_finishes WHERE run_id = $1")
                .bind(terminal.finish.run_id.to_bytes().to_vec())
                .fetch_one(&pool)
                .await
                .unwrap();
        let completed_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*)::bigint FROM history WHERE operation_key = $1 AND type = 'FunctionCompleted'",
        )
        .bind(&terminal.operation_key)
        .fetch_one(&pool)
        .await
        .unwrap();
        let terminal_receipt_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*)::bigint FROM inngest_rust_terminal_operations WHERE run_id = $1",
        )
        .bind(terminal.finish.run_id.to_bytes().to_vec())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(finish_status, "Completed");
        assert_eq!(completed_count, 1);
        assert_eq!(terminal_receipt_count, 1);
        pool.close().await;
    }
}
