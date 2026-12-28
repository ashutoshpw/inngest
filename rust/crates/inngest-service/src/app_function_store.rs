//! Typed app/function persistence for SDK registration and discovery.
//!
//! The caller owns the connection and transaction. Repository methods never
//! commit, which keeps app, function-version and archive changes atomic.

use std::{error::Error, fmt};

use serde_json::Value;
use sqlx::SqliteConnection;

use crate::registration::{ParsedFunction, ParsedRegistration};

#[derive(Debug)]
pub(crate) struct AppFunctionRepositoryError {
    operation: &'static str,
    source: sqlx::Error,
}

impl AppFunctionRepositoryError {
    pub(crate) fn new(operation: &'static str, source: sqlx::Error) -> Self {
        Self { operation, source }
    }
}

impl fmt::Display for AppFunctionRepositoryError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}: {}", self.operation, self.source)
    }
}

impl Error for AppFunctionRepositoryError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&self.source)
    }
}

impl From<sqlx::Error> for AppFunctionRepositoryError {
    fn from(source: sqlx::Error) -> Self {
        Self::new("app/function transaction", source)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct SyncedApp {
    pub id: String,
    pub error: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct AppIdentity {
    pub id: String,
    pub name: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct PollableApp {
    pub id: String,
    pub url: String,
    pub error: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StoredFunction {
    pub id: String,
    pub slug: String,
    pub config: String,
}

/// Statically dispatched so SQLite and PostgreSQL keep their native
/// connection types while sharing one registration/discovery contract.
#[allow(async_fn_in_trait)]
pub(crate) trait AppFunctionRepository {
    type Connection;

    async fn reconcile_placeholders(
        &self,
        connection: &mut Self::Connection,
        registration: &ParsedRegistration,
    ) -> Result<(), AppFunctionRepositoryError>;
    async fn find_synced(
        &self,
        connection: &mut Self::Connection,
        checksum: &str,
    ) -> Result<Option<SyncedApp>, AppFunctionRepositoryError>;
    async fn upsert_app(
        &self,
        connection: &mut Self::Connection,
        registration: &ParsedRegistration,
        error: Option<&str>,
    ) -> Result<String, AppFunctionRepositoryError>;
    async fn upsert_placeholder(
        &self,
        connection: &mut Self::Connection,
        id: &str,
        url: &str,
        error: &str,
    ) -> Result<(), AppFunctionRepositoryError>;
    async fn active_app_by_url(
        &self,
        connection: &mut Self::Connection,
        normalized_url: &str,
    ) -> Result<Option<AppIdentity>, AppFunctionRepositoryError>;
    async fn active_app_by_url_ordered(
        &self,
        connection: &mut Self::Connection,
        normalized_url: &str,
    ) -> Result<Option<AppIdentity>, AppFunctionRepositoryError>;
    async fn update_app_error(
        &self,
        connection: &mut Self::Connection,
        id: &str,
        error: Option<&str>,
    ) -> Result<(), AppFunctionRepositoryError>;
    async fn active_apps(
        &self,
        connection: &mut Self::Connection,
    ) -> Result<Vec<PollableApp>, AppFunctionRepositoryError>;
    async fn count_active_apps(
        &self,
        connection: &mut Self::Connection,
    ) -> Result<i64, AppFunctionRepositoryError>;
    async fn count_active_functions(
        &self,
        connection: &mut Self::Connection,
        app_id: &str,
    ) -> Result<i64, AppFunctionRepositoryError>;
    async fn active_functions(
        &self,
        connection: &mut Self::Connection,
        app_id: &str,
    ) -> Result<Vec<StoredFunction>, AppFunctionRepositoryError>;
    async fn function_config(
        &self,
        connection: &mut Self::Connection,
        id: &str,
    ) -> Result<Option<String>, AppFunctionRepositoryError>;
    async fn archive_function(
        &self,
        connection: &mut Self::Connection,
        id: &str,
    ) -> Result<(), AppFunctionRepositoryError>;
    async fn upsert_function(
        &self,
        connection: &mut Self::Connection,
        app_id: &str,
        function: &ParsedFunction,
        id: &str,
        version: i64,
    ) -> Result<(), AppFunctionRepositoryError>;
    async fn archive_functions_for_app(
        &self,
        connection: &mut Self::Connection,
        app_id: &str,
    ) -> Result<(), AppFunctionRepositoryError>;
    async fn archive_app(
        &self,
        connection: &mut Self::Connection,
        app_id: &str,
    ) -> Result<(), AppFunctionRepositoryError>;

    async fn store_functions(
        &self,
        connection: &mut Self::Connection,
        app_id: &str,
        functions: &[ParsedFunction],
    ) -> Result<usize, AppFunctionRepositoryError> {
        use std::collections::HashSet;

        let active = self.active_functions(connection, app_id).await?;
        let registered: HashSet<&str> = functions.iter().map(|f| f.slug.as_str()).collect();
        let mut archived = 0;
        for existing in &active {
            if !registered.contains(existing.slug.as_str()) {
                self.archive_function(connection, &existing.id).await?;
                archived += 1;
            }
        }
        for function in functions {
            let existing = active.iter().find(|row| row.slug == function.slug);
            let id = existing.map_or(function.id.as_str(), |row| row.id.as_str());
            let previous = self.function_config(connection, id).await?;
            let version = previous
                .and_then(|config| serde_json::from_str::<Value>(&config).ok())
                .and_then(|config| config.get("fv").and_then(Value::as_i64))
                .unwrap_or(0)
                + 1;
            self.upsert_function(connection, app_id, function, id, version)
                .await?;
        }
        Ok(archived)
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct SqliteAppFunctionRepository;

impl AppFunctionRepository for SqliteAppFunctionRepository {
    type Connection = SqliteConnection;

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
                "UPDATE apps SET name = ? WHERE id = ? AND NOT EXISTS
                 (SELECT 1 FROM apps AS other WHERE other.name = ? AND other.id <> apps.id)",
            )
            .bind(&registration.app_name)
            .bind(&id)
            .bind(&registration.app_name)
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
            "SELECT id, error FROM apps WHERE checksum = ? AND archived_at IS NULL LIMIT 1",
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
             VALUES (?, ?, ?, ?, ?, ?, '', ?, ?, ?, ?, ?, NULL)
             ON CONFLICT(name) WHERE name <> '' DO UPDATE SET
                sdk_language = excluded.sdk_language, sdk_version = excluded.sdk_version,
                framework = excluded.framework, metadata = excluded.metadata,
                status = excluded.status, error = excluded.error,
                checksum = excluded.checksum, url = excluded.url, method = excluded.method,
                app_version = excluded.app_version, archived_at = NULL
             RETURNING id",
        )
        .bind(deterministic_app_id(&registration.app_name))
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
             VALUES (?, '', '', '', '', ?, '', ?, 'serve')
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
            "SELECT id, name FROM apps WHERE url = ? AND archived_at IS NULL LIMIT 1",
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
            "SELECT id, name FROM apps WHERE url = ? AND archived_at IS NULL ORDER BY id LIMIT 1",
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
        sqlx::query("UPDATE apps SET error = ? WHERE id = ?")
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
            "SELECT COUNT(*) FROM functions WHERE app_id = ? AND archived_at IS NULL",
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
            "SELECT id, slug, config FROM functions WHERE app_id = ? AND archived_at IS NULL",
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
        sqlx::query_scalar("SELECT config FROM functions WHERE id = ? LIMIT 1")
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
        sqlx::query("UPDATE functions SET archived_at = CURRENT_TIMESTAMP WHERE id = ?")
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
             VALUES (?, ?, ?, ?, ?, NULL) ON CONFLICT(id) DO UPDATE SET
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
        sqlx::query("UPDATE functions SET archived_at = CURRENT_TIMESTAMP WHERE app_id = ?")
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
        sqlx::query("UPDATE apps SET archived_at = CURRENT_TIMESTAMP WHERE id = ?")
            .bind(app_id)
            .execute(&mut *connection)
            .await
            .map_err(|error| AppFunctionRepositoryError::new("archive app", error))?;
        Ok(())
    }
}

pub(crate) fn deterministic_app_id(name: &str) -> String {
    uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_OID, name.as_bytes()).to_string()
}

#[cfg(test)]
pub(crate) async fn exercise_contract<R>(
    repository: &R,
    connection: &mut R::Connection,
    url: &str,
) -> Result<(), AppFunctionRepositoryError>
where
    R: AppFunctionRepository + Sync,
    R::Connection: Send,
{
    use uuid::Uuid;

    let app_name = format!("repository-contract-{}", Uuid::new_v4());
    let registration = |step_url: &str, include_function: bool| {
        let functions = if include_function {
            serde_json::json!([{
                "id": "stable-function-id",
                "name": "Stable function",
                "triggers": [{"event": "app/function.test"}],
                "steps": {"step-one": {"id": "step-one", "name": "Step one", "runtime": {"url": step_url}}}
            }])
        } else {
            serde_json::json!([])
        };
        let body =
            serde_json::json!({"appName": app_name, "url": url, "v": "1", "functions": functions});
        crate::registration::parse(body.to_string().as_bytes()).expect("valid registration")
    };

    let placeholder_id = deterministic_app_id(url);
    repository
        .upsert_placeholder(connection, &placeholder_id, url, "unreachable")
        .await?;
    let placeholder = repository
        .active_app_by_url(connection, url)
        .await?
        .unwrap();
    assert_eq!(placeholder.id, placeholder_id);
    assert!(placeholder.name.is_empty());

    let first = registration("http://localhost:3000/first", true);
    repository
        .reconcile_placeholders(connection, &first)
        .await?;
    let app_id = repository.upsert_app(connection, &first, None).await?;
    assert_eq!(
        repository
            .store_functions(connection, &app_id, first.functions.as_ref().unwrap())
            .await?,
        0
    );
    let app = repository
        .active_app_by_url(connection, url)
        .await?
        .unwrap();
    assert_eq!(
        (app.id.as_str(), app.name.as_str()),
        (app_id.as_str(), app_name.as_str())
    );
    let functions = repository.active_functions(connection, &app_id).await?;
    assert_eq!(functions.len(), 1);
    let function_id = functions[0].id.clone();
    assert_eq!(
        serde_json::from_str::<Value>(&functions[0].config).unwrap()["fv"],
        1
    );

    let second = registration("http://localhost:3000/second", true);
    assert_eq!(
        repository.upsert_app(connection, &second, None).await?,
        app_id
    );
    repository
        .store_functions(connection, &app_id, second.functions.as_ref().unwrap())
        .await?;
    let functions = repository.active_functions(connection, &app_id).await?;
    assert_eq!(functions[0].id, function_id);
    assert_eq!(
        serde_json::from_str::<Value>(&functions[0].config).unwrap()["fv"],
        2
    );

    repository
        .update_app_error(connection, &app_id, Some("temporary error"))
        .await?;
    assert_eq!(
        repository
            .find_synced(connection, &second.checksum)
            .await?
            .unwrap()
            .error
            .as_deref(),
        Some("temporary error")
    );
    repository
        .update_app_error(connection, &app_id, None)
        .await?;

    let empty = registration("http://localhost:3000/unused", false);
    assert_eq!(
        repository
            .store_functions(connection, &app_id, empty.functions.as_ref().unwrap())
            .await?,
        1
    );
    assert!(
        repository
            .active_functions(connection, &app_id)
            .await?
            .is_empty()
    );
    repository.archive_app(connection, &app_id).await?;
    assert!(
        repository
            .active_app_by_url(connection, url)
            .await?
            .is_none()
    );
    let revived = registration("http://localhost:3000/first", true);
    assert_eq!(
        repository.upsert_app(connection, &revived, None).await?,
        app_id
    );
    assert_eq!(
        repository
            .active_app_by_url(connection, url)
            .await?
            .unwrap()
            .id,
        app_id
    );
    repository
        .store_functions(connection, &app_id, revived.functions.as_ref().unwrap())
        .await?;
    let functions = repository.active_functions(connection, &app_id).await?;
    assert_eq!(functions[0].id, function_id);
    assert_eq!(
        serde_json::from_str::<Value>(&functions[0].config).unwrap()["fv"],
        3
    );
    assert!(
        repository
            .active_apps(connection)
            .await?
            .iter()
            .any(|app| app.id == app_id)
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::sqlite::SqlitePoolOptions;

    #[tokio::test]
    async fn sqlite_repository_preserves_registration_and_transaction_contract() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&pool).await.unwrap();
        let mut transaction = pool.begin().await.unwrap();
        exercise_contract(
            &SqliteAppFunctionRepository,
            &mut transaction,
            "http://repository-contract.example.test/inngest",
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();

        let rollback_url = "http://rollback-contract.example.test/inngest";
        let mut transaction = pool.begin().await.unwrap();
        SqliteAppFunctionRepository
            .upsert_placeholder(
                &mut transaction,
                &deterministic_app_id(rollback_url),
                rollback_url,
                "unreachable",
            )
            .await
            .unwrap();
        transaction.rollback().await.unwrap();
        let mut connection = pool.acquire().await.unwrap();
        assert!(
            SqliteAppFunctionRepository
                .active_app_by_url(&mut connection, rollback_url)
                .await
                .unwrap()
                .is_none()
        );
        drop(connection);
        pool.close().await;
    }
}
