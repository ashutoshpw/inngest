//! PostgreSQL implementation of the app/function repository contract.
//!
//! This is an additive adapter over Go's existing tables. It is not selected
//! by service startup while the remaining runtime repositories are SQLite-only.

use sqlx::postgres::PgConnection;

use crate::{
    app_function_store::{
        AppFunctionRepository, AppFunctionRepositoryError, AppIdentity, PollableApp,
        StoredFunction, SyncedApp,
    },
    registration::{ParsedFunction, ParsedRegistration},
};

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct PostgresAppFunctionRepository;

impl AppFunctionRepository for PostgresAppFunctionRepository {
    type Connection = PgConnection;

    async fn reconcile_placeholders(
        &self,
        connection: &mut Self::Connection,
        registration: &ParsedRegistration,
    ) -> Result<(), AppFunctionRepositoryError> {
        let normalized_url = crate::go_url::normalize_app_url(&registration.url);
        let rows: Vec<(String, String)> =
            sqlx::query_as("SELECT id, url FROM apps WHERE name = '' AND archived_at IS NULL")
                .fetch_all(&mut *connection)
                .await
                .map_err(|error| AppFunctionRepositoryError::new("list unnamed apps", error))?;
        for (id, url) in rows {
            if crate::go_url::normalize_app_url(&url) != normalized_url {
                continue;
            }
            if self.count_active_functions(connection, &id).await? == 0 {
                self.archive_app(connection, &id).await?;
                continue;
            }
            sqlx::query(
                "UPDATE apps SET name = $1 WHERE id = $2 AND NOT EXISTS
                 (SELECT 1 FROM apps AS other WHERE other.name = $1 AND other.id <> apps.id)",
            )
            .bind(&registration.app_name)
            .bind(&id)
            .execute(&mut *connection)
            .await
            .map_err(|error| AppFunctionRepositoryError::new("adopt named app", error))?;
        }
        Ok(())
    }

    async fn find_synced(
        &self,
        connection: &mut Self::Connection,
        checksum: &str,
    ) -> Result<Option<SyncedApp>, AppFunctionRepositoryError> {
        let row: Option<(String, Option<String>)> = sqlx::query_as(
            "SELECT id, error FROM apps WHERE checksum = $1 AND archived_at IS NULL LIMIT 1",
        )
        .bind(checksum)
        .fetch_optional(&mut *connection)
        .await
        .map_err(|error| AppFunctionRepositoryError::new("find synced app", error))?;
        Ok(row.map(|(id, error)| SyncedApp { id, error }))
    }

    async fn upsert_app(
        &self,
        connection: &mut Self::Connection,
        registration: &ParsedRegistration,
        error: Option<&str>,
    ) -> Result<String, AppFunctionRepositoryError> {
        sqlx::query_scalar(
            "INSERT INTO apps (id, name, sdk_language, sdk_version, framework, metadata, status, error, checksum, url, method, app_version, archived_at)
             VALUES ($1, $2, $3, $4, $5, $6, '', $7, $8, $9, $10, $11, NULL)
             ON CONFLICT(name) WHERE name <> '' DO UPDATE SET
                sdk_language = excluded.sdk_language, sdk_version = excluded.sdk_version,
                framework = excluded.framework, metadata = excluded.metadata,
                status = excluded.status, error = excluded.error,
                checksum = excluded.checksum, url = excluded.url, method = excluded.method,
                app_version = excluded.app_version, archived_at = NULL
             RETURNING id",
        )
        .bind(crate::app_function_store::deterministic_app_id(&registration.app_name))
        .bind(&registration.app_name)
        .bind(&registration.sdk_language)
        .bind(&registration.sdk_version)
        .bind(&registration.framework)
        .bind(registration.metadata.as_deref().unwrap_or("{}"))
        .bind(error)
        .bind(&registration.checksum)
        .bind(&registration.url)
        .bind(registration.method)
        .bind(&registration.app_version)
        .fetch_one(&mut *connection)
        .await
        .map_err(|error| AppFunctionRepositoryError::new("upsert app registration", error))
    }

    async fn upsert_placeholder(
        &self,
        connection: &mut Self::Connection,
        id: &str,
        url: &str,
        error: &str,
    ) -> Result<(), AppFunctionRepositoryError> {
        sqlx::query(
            "INSERT INTO apps (id, name, sdk_language, sdk_version, status, error, checksum, url, method)
             VALUES ($1, '', '', '', '', $2, '', $3, 'serve')
             ON CONFLICT(id) DO UPDATE SET
                sdk_language = CASE WHEN apps.name <> '' AND apps.archived_at IS NULL THEN apps.sdk_language ELSE excluded.sdk_language END,
                sdk_version = CASE WHEN apps.name <> '' AND apps.archived_at IS NULL THEN apps.sdk_version ELSE excluded.sdk_version END,
                framework = CASE WHEN apps.name <> '' AND apps.archived_at IS NULL THEN apps.framework ELSE excluded.framework END,
                metadata = CASE WHEN apps.name <> '' AND apps.archived_at IS NULL THEN apps.metadata ELSE excluded.metadata END,
                status = CASE WHEN apps.name <> '' AND apps.archived_at IS NULL THEN apps.status ELSE excluded.status END,
                error = CASE WHEN apps.name <> '' AND apps.archived_at IS NULL THEN apps.error ELSE excluded.error END,
                checksum = CASE WHEN apps.archived_at IS NULL THEN apps.checksum ELSE excluded.checksum END,
                method = CASE WHEN apps.name <> '' AND apps.archived_at IS NULL THEN apps.method ELSE excluded.method END,
                app_version = CASE WHEN apps.name <> '' AND apps.archived_at IS NULL THEN apps.app_version ELSE excluded.app_version END,
                archived_at = NULL, url = excluded.url",
        )
        .bind(id)
        .bind(error)
        .bind(crate::go_url::normalize_app_url(url))
        .execute(&mut *connection)
        .await
        .map_err(|error| AppFunctionRepositoryError::new("upsert app placeholder", error))?;
        Ok(())
    }

    async fn active_app_by_url(
        &self,
        connection: &mut Self::Connection,
        normalized_url: &str,
    ) -> Result<Option<AppIdentity>, AppFunctionRepositoryError> {
        let row: Option<(String, String)> = sqlx::query_as(
            "SELECT id, name FROM apps WHERE url = $1 AND archived_at IS NULL LIMIT 1",
        )
        .bind(normalized_url)
        .fetch_optional(&mut *connection)
        .await
        .map_err(|error| AppFunctionRepositoryError::new("read app by URL", error))?;
        Ok(row.map(|(id, name)| AppIdentity { id, name }))
    }

    async fn active_app_by_url_ordered(
        &self,
        connection: &mut Self::Connection,
        normalized_url: &str,
    ) -> Result<Option<AppIdentity>, AppFunctionRepositoryError> {
        let row: Option<(String, String)> = sqlx::query_as(
            "SELECT id, name FROM apps WHERE url = $1 AND archived_at IS NULL ORDER BY id LIMIT 1",
        )
        .bind(normalized_url)
        .fetch_optional(&mut *connection)
        .await
        .map_err(|error| AppFunctionRepositoryError::new("read ordered app by URL", error))?;
        Ok(row.map(|(id, name)| AppIdentity { id, name }))
    }

    async fn update_app_error(
        &self,
        connection: &mut Self::Connection,
        id: &str,
        error: Option<&str>,
    ) -> Result<(), AppFunctionRepositoryError> {
        sqlx::query("UPDATE apps SET error = $1 WHERE id = $2")
            .bind(error)
            .bind(id)
            .execute(&mut *connection)
            .await
            .map_err(|error| AppFunctionRepositoryError::new("update app error", error))?;
        Ok(())
    }

    async fn active_apps(
        &self,
        connection: &mut Self::Connection,
    ) -> Result<Vec<PollableApp>, AppFunctionRepositoryError> {
        let rows: Vec<(String, String, Option<String>)> = sqlx::query_as(
            "SELECT id, url, error FROM apps WHERE archived_at IS NULL
             AND method NOT IN ('connect', 'api') ORDER BY id",
        )
        .fetch_all(&mut *connection)
        .await
        .map_err(|error| AppFunctionRepositoryError::new("list active apps", error))?;
        Ok(rows
            .into_iter()
            .map(|(id, url, error)| PollableApp { id, url, error })
            .collect())
    }

    async fn count_active_apps(
        &self,
        connection: &mut Self::Connection,
    ) -> Result<i64, AppFunctionRepositoryError> {
        sqlx::query_scalar("SELECT COUNT(*) FROM apps WHERE archived_at IS NULL")
            .fetch_one(&mut *connection)
            .await
            .map_err(|error| AppFunctionRepositoryError::new("count active apps", error))
    }

    async fn count_active_functions(
        &self,
        connection: &mut Self::Connection,
        app_id: &str,
    ) -> Result<i64, AppFunctionRepositoryError> {
        sqlx::query_scalar(
            "SELECT COUNT(*) FROM functions WHERE app_id = $1 AND archived_at IS NULL",
        )
        .bind(app_id)
        .fetch_one(&mut *connection)
        .await
        .map_err(|error| AppFunctionRepositoryError::new("count active functions", error))
    }

    async fn active_functions(
        &self,
        connection: &mut Self::Connection,
        app_id: &str,
    ) -> Result<Vec<StoredFunction>, AppFunctionRepositoryError> {
        let rows: Vec<(String, String, String)> = sqlx::query_as(
            "SELECT id, slug, config FROM functions WHERE app_id = $1 AND archived_at IS NULL",
        )
        .bind(app_id)
        .fetch_all(&mut *connection)
        .await
        .map_err(|error| AppFunctionRepositoryError::new("list active functions", error))?;
        Ok(rows
            .into_iter()
            .map(|(id, slug, config)| StoredFunction { id, slug, config })
            .collect())
    }

    async fn function_config(
        &self,
        connection: &mut Self::Connection,
        id: &str,
    ) -> Result<Option<String>, AppFunctionRepositoryError> {
        sqlx::query_scalar("SELECT config FROM functions WHERE id = $1 LIMIT 1")
            .bind(id)
            .fetch_optional(&mut *connection)
            .await
            .map_err(|error| AppFunctionRepositoryError::new("read function version", error))
    }

    async fn archive_function(
        &self,
        connection: &mut Self::Connection,
        id: &str,
    ) -> Result<(), AppFunctionRepositoryError> {
        sqlx::query("UPDATE functions SET archived_at = CURRENT_TIMESTAMP WHERE id = $1")
            .bind(id)
            .execute(&mut *connection)
            .await
            .map_err(|error| AppFunctionRepositoryError::new("archive function", error))?;
        Ok(())
    }

    async fn upsert_function(
        &self,
        connection: &mut Self::Connection,
        app_id: &str,
        function: &ParsedFunction,
        id: &str,
        version: i64,
    ) -> Result<(), AppFunctionRepositoryError> {
        sqlx::query(
            "INSERT INTO functions (id, app_id, name, slug, config, archived_at)
             VALUES ($1, $2, $3, $4, $5, NULL) ON CONFLICT(id) DO UPDATE SET
             app_id = excluded.app_id, name = excluded.name, slug = excluded.slug,
             config = excluded.config, archived_at = NULL",
        )
        .bind(id)
        .bind(app_id)
        .bind(&function.name)
        .bind(&function.slug)
        .bind(function.config(id, version))
        .execute(&mut *connection)
        .await
        .map_err(|error| AppFunctionRepositoryError::new("upsert function", error))?;
        Ok(())
    }

    async fn archive_functions_for_app(
        &self,
        connection: &mut Self::Connection,
        app_id: &str,
    ) -> Result<(), AppFunctionRepositoryError> {
        sqlx::query("UPDATE functions SET archived_at = CURRENT_TIMESTAMP WHERE app_id = $1")
            .bind(app_id)
            .execute(&mut *connection)
            .await
            .map_err(|error| AppFunctionRepositoryError::new("archive app functions", error))?;
        Ok(())
    }

    async fn archive_app(
        &self,
        connection: &mut Self::Connection,
        app_id: &str,
    ) -> Result<(), AppFunctionRepositoryError> {
        sqlx::query("UPDATE apps SET archived_at = CURRENT_TIMESTAMP WHERE id = $1")
            .bind(app_id)
            .execute(&mut *connection)
            .await
            .map_err(|error| AppFunctionRepositoryError::new("archive app", error))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use sqlx::postgres::PgPoolOptions;
    use std::time::Duration;
    use uuid::Uuid;

    #[tokio::test]
    async fn repository_contract_matches_fresh_and_go_created_databases() {
        let Some(fresh_url) = std::env::var("RUST_APP_FUNCTION_TEST_FRESH_URI").ok() else {
            eprintln!("skipping PostgreSQL app/function contract: disposable PG URIs are unset");
            return;
        };
        let Some(go_url) = std::env::var("RUST_APP_FUNCTION_TEST_GO_URI").ok() else {
            eprintln!("skipping PostgreSQL app/function contract: disposable PG URIs are unset");
            return;
        };

        for url in [fresh_url, go_url] {
            let pool = PgPoolOptions::new()
                .max_connections(1)
                .acquire_timeout(Duration::from_secs(2))
                .connect(&url)
                .await
                .unwrap();
            let mut transaction = pool.begin().await.unwrap();
            crate::app_function_store::exercise_contract(
                &PostgresAppFunctionRepository,
                &mut transaction,
                &format!(
                    "http://repository-contract-{}.example.test/inngest",
                    Uuid::new_v4()
                ),
            )
            .await
            .unwrap();
            transaction.commit().await.unwrap();

            let rollback_url = format!(
                "http://rollback-contract-{}.example.test/inngest",
                Uuid::new_v4()
            );
            let mut transaction = pool.begin().await.unwrap();
            PostgresAppFunctionRepository
                .upsert_placeholder(
                    &mut transaction,
                    &crate::app_function_store::deterministic_app_id(&rollback_url),
                    &rollback_url,
                    "unreachable",
                )
                .await
                .unwrap();
            transaction.rollback().await.unwrap();
            let mut connection = pool.acquire().await.unwrap();
            assert!(
                PostgresAppFunctionRepository
                    .active_app_by_url(&mut connection, &rollback_url)
                    .await
                    .unwrap()
                    .is_none()
            );
            drop(connection);
            pool.close().await;
        }
    }
}
