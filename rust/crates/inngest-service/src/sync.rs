//! App sync: Go `pkg/devserver/api.go` (`Register`, `register`, `RemoveApp`).
use std::collections::HashSet;

use axum::{
    body::Bytes,
    extract::{Query, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use semver::Version;
use serde::Serialize;
use serde_json::{Value, json};
use sqlx::{Row, SqliteConnection, SqlitePool};
use uuid::Uuid;

use crate::{
    AppState, cron,
    go_url::normalize_app_url,
    intake,
    registration::{self, ParsedFunction, ParsedRegistration, Rejection},
};

/// Go `headers.HeaderKeyExpectedServerKind`.
const EXPECTED_SERVER_KIND_HEADER: &str = "x-inngest-expected-server-kind";
/// Go `deploy.DeployErrBlockedSDKVersion` and `BlockedSDKVersionMessage`.
const BLOCKED_SDK_CODE: &str = "sdk_version_denied";
const BLOCKED_SDK_MESSAGE: &str = "App sync was blocked because this application is using an Inngest JavaScript SDK with a known security vulnerability. Please upgrade to v3.54.0 or later. See more information: https://www.inngest.com/blog/cve-2026-42047";
/// Go `sdk.ErrNoFunctions`.
const NO_FUNCTIONS: &str = "No functions registered within your app";

/// Go `cqrs/sync.Reply`.
#[derive(Serialize)]
struct Reply {
    ok: bool,
    modified: bool,
    sync_id: String,
    app_id: String,
}

impl Reply {
    fn new(app_id: String, modified: bool) -> Self {
        Self {
            ok: true,
            modified,
            sync_id: Uuid::new_v4().to_string(),
            app_id,
        }
    }
}

enum Failure {
    /// Every function failure is stored on the app; the reply names none.
    InvalidFunctions,
    BlockedSdk,
    Storage(sqlx::Error),
}

impl From<sqlx::Error> for Failure {
    fn from(error: sqlx::Error) -> Self {
        Self::Storage(error)
    }
}

/// A JSON document and newline, as Go's `json.Encoder` writes it.
fn json_line(status: StatusCode, body: String) -> Response {
    (
        status,
        [(header::CONTENT_TYPE, "application/json")],
        body + "\n",
    )
        .into_response()
}

/// Go `publicerr.WriteHTTP`.
fn public_error(status: StatusCode, code: Option<&str>, message: &str) -> Response {
    #[derive(Serialize)]
    struct PublicError<'a> {
        #[serde(skip_serializing_if = "Option::is_none")]
        code: Option<&'a str>,
        error: &'a str,
        data: (),
        status: u16,
    }
    let body = serde_json::to_string(&PublicError {
        code,
        error: message,
        data: (),
        status: status.as_u16(),
    })
    .expect("an error reply is serializable");
    json_line(status, body)
}

/// Go `devapi.err`.
fn plain_error(message: String) -> Response {
    json_line(
        StatusCode::BAD_REQUEST,
        json!({"error": message}).to_string(),
    )
}

pub(crate) async fn register(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let server_kind = state.server_kind.as_str();
    if let Some(expected) = headers.get(EXPECTED_SERVER_KIND_HEADER)
        && !expected.is_empty()
        && expected.as_bytes() != server_kind.as_bytes()
    {
        let got = String::from_utf8_lossy(expected.as_bytes());
        return plain_error(format!("Expected server kind {server_kind}, got {got}"));
    }
    let parsed = match if state.direct_keyspace.is_some() {
        registration::parse_direct(&body)
    } else {
        registration::parse(&body)
    } {
        Ok(parsed) => parsed,
        Err(Rejection::Decode(error)) => return plain_error(format!("Invalid request: {error}")),
        Err(Rejection::AppIdRequired) => {
            return public_error(StatusCode::BAD_REQUEST, None, "App ID required");
        }
    };
    match sync_app(&state.db, parsed).await {
        Ok(reply) => json_line(
            StatusCode::OK,
            serde_json::to_string(&reply).expect("a sync reply is serializable"),
        ),
        Err(Failure::InvalidFunctions) => public_error(
            StatusCode::BAD_REQUEST,
            None,
            "At least one function is invalid",
        ),
        Err(Failure::BlockedSdk) => public_error(
            StatusCode::BAD_REQUEST,
            Some(BLOCKED_SDK_CODE),
            BLOCKED_SDK_MESSAGE,
        ),
        Err(Failure::Storage(error)) => {
            eprintln!("inngest-service: error registering functions: {error}");
            public_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                None,
                "Error saving registration",
            )
        }
    }
}

/// Go `devapi.register`, in one transaction.
async fn sync_app(db: &SqlitePool, registration: ParsedRegistration) -> Result<Reply, Failure> {
    let mut transaction = db.begin().await?;
    reconcile_placeholders(&mut transaction, &registration).await?;

    if blocked_sdk_version(&registration.sdk_language, &registration.sdk_version) {
        upsert_app(&mut transaction, &registration, Some(BLOCKED_SDK_CODE)).await?;
        transaction.commit().await?;
        return Err(Failure::BlockedSdk);
    }

    // An app already synced from this exact request has nothing to change.
    let synced: Option<(String, Option<String>)> = sqlx::query_as(
        "SELECT id, error FROM apps WHERE checksum = ? AND archived_at IS NULL LIMIT 1",
    )
    .bind(&registration.checksum)
    .fetch_optional(&mut *transaction)
    .await?;
    if let Some((app_id, error)) = synced {
        if error.is_none() {
            // Observations are not part of the checksum, so store new ones.
            if registration.metadata.is_some() {
                upsert_app(&mut transaction, &registration, None).await?;
            }
            transaction.commit().await?;
            return Ok(Reply::new(app_id, false));
        }
        sqlx::query("UPDATE apps SET error = NULL WHERE id = ?")
            .bind(&app_id)
            .execute(&mut *transaction)
            .await?;
    }

    let app_id = upsert_app(&mut transaction, &registration, None).await?;
    let functions = match &registration.functions {
        Ok(functions) => functions,
        Err(errors) => {
            // Go `syscode.Error.Error` of the collected failures.
            let message = format!("{} errors occurred: * {}", errors.len(), errors.join(" * "));
            upsert_app(&mut transaction, &registration, Some(&message)).await?;
            transaction.commit().await?;
            return Err(Failure::InvalidFunctions);
        }
    };
    let archived = store_functions(&mut transaction, &app_id, functions).await?;
    // Go leaves `ErrNoFunctions` as the sync's error, which its deferred
    // upsert records, unless archiving a removed function reset it.
    if functions.is_empty() && archived == 0 {
        upsert_app(&mut transaction, &registration, Some(NO_FUNCTIONS)).await?;
    }
    // Go: registration syncs the cron schedules of the functions it changed.
    cron::sync(&mut transaction, now_millis()?).await?;
    transaction.commit().await?;
    Ok(Reply::new(app_id, true))
}

fn now_millis() -> Result<i64, sqlx::Error> {
    intake::now_millis().ok_or_else(|| sqlx::Error::Protocol("system clock".into()))
}

/// Rows without a name sharing the app's URL: a placeholder (added by URL
/// before the SDK registered) is archived; one with functions is a legacy app
/// whose name was lost, and is adopted.
async fn reconcile_placeholders(
    connection: &mut SqliteConnection,
    registration: &ParsedRegistration,
) -> Result<(), sqlx::Error> {
    let url = normalize_app_url(&registration.url);
    let unnamed: Vec<(String, String)> =
        sqlx::query_as("SELECT id, url FROM apps WHERE name = '' AND archived_at IS NULL")
            .fetch_all(&mut *connection)
            .await?;
    for (id, app_url) in unnamed {
        if normalize_app_url(&app_url) != url {
            continue;
        }
        let functions: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM functions WHERE app_id = ? AND archived_at IS NULL",
        )
        .bind(&id)
        .fetch_one(&mut *connection)
        .await?;
        if functions == 0 {
            sqlx::query("UPDATE apps SET archived_at = CURRENT_TIMESTAMP WHERE id = ?")
                .bind(&id)
                .execute(&mut *connection)
                .await?;
            continue;
        }
        // Naming the row lets the upsert by name below find and refresh it.
        // `OR IGNORE`: another row may hold the name already.
        sqlx::query("UPDATE OR IGNORE apps SET name = ? WHERE id = ?")
            .bind(&registration.app_name)
            .bind(&id)
            .execute(&mut *connection)
            .await?;
    }
    Ok(())
}

/// Go `UpsertAppByName`: the row with this name, archived or not, keeps its ID
/// and is revived.
async fn upsert_app(
    connection: &mut SqliteConnection,
    registration: &ParsedRegistration,
    error: Option<&str>,
) -> Result<String, sqlx::Error> {
    sqlx::query(
        "INSERT INTO apps (id, name, sdk_language, sdk_version, framework, metadata, status, error, checksum, url, method, app_version, archived_at)
         VALUES (?, ?, ?, ?, ?, ?, '', ?, ?, ?, ?, ?, NULL)
         ON CONFLICT(name) WHERE name <> '' DO UPDATE SET
            sdk_language = excluded.sdk_language,
            sdk_version = excluded.sdk_version,
            framework = excluded.framework,
            metadata = excluded.metadata,
            status = excluded.status,
            error = excluded.error,
            checksum = excluded.checksum,
            url = excluded.url,
            method = excluded.method,
            app_version = excluded.app_version,
            archived_at = NULL
         RETURNING id",
    )
    .bind(deterministic_go_uuid(&registration.app_name))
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
    .await?
    .try_get("id")
}

/// Archives the app's functions that are gone and writes the others, keeping
/// the ID of a function known by its slug and raising its version. Returns how
/// many were archived.
async fn store_functions(
    connection: &mut SqliteConnection,
    app_id: &str,
    functions: &[ParsedFunction],
) -> Result<usize, sqlx::Error> {
    let active: Vec<(String, String)> =
        sqlx::query_as("SELECT id, slug FROM functions WHERE app_id = ? AND archived_at IS NULL")
            .bind(app_id)
            .fetch_all(&mut *connection)
            .await?;
    let registered: HashSet<&str> = functions.iter().map(|f| f.slug.as_str()).collect();
    let mut archived = 0;
    for (id, slug) in &active {
        if !registered.contains(slug.as_str()) {
            sqlx::query("UPDATE functions SET archived_at = CURRENT_TIMESTAMP WHERE id = ?")
                .bind(id)
                .execute(&mut *connection)
                .await?;
            archived += 1;
        }
    }

    for function in functions {
        let function_id = active
            .iter()
            .find(|(_, slug)| *slug == function.slug)
            .map_or_else(|| function.id.clone(), |(id, _)| id.clone());
        let previous: Option<String> =
            sqlx::query_scalar("SELECT config FROM functions WHERE id = ? LIMIT 1")
                .bind(&function_id)
                .fetch_optional(&mut *connection)
                .await?;
        let version = previous
            .and_then(|config| serde_json::from_str::<Value>(&config).ok())
            .and_then(|config| config.get("fv").and_then(Value::as_i64))
            .unwrap_or(0)
            + 1;
        sqlx::query(
            "INSERT INTO functions (id, app_id, name, slug, config, archived_at)
             VALUES (?, ?, ?, ?, ?, NULL)
             ON CONFLICT(id) DO UPDATE SET
                app_id = excluded.app_id,
                name = excluded.name,
                slug = excluded.slug,
                config = excluded.config,
                archived_at = NULL",
        )
        .bind(&function_id)
        .bind(app_id)
        .bind(&function.name)
        .bind(&function.slug)
        .bind(function.config(&function_id, version))
        .execute(&mut *connection)
        .await?;
    }
    Ok(archived)
}

fn deterministic_go_uuid(name: &str) -> String {
    // Go's util.DeterministicUUID calls google/uuid.NewSHA1 with NameSpaceOID.
    // The Go helper comment says "V3", but NewSHA1 produces UUID v5 bits.
    Uuid::new_v5(&Uuid::NAMESPACE_OID, name.as_bytes()).to_string()
}

/// Go `deploy.HasBlockedSDKVersion`: JavaScript SDKs v3.22.0 through v3.53.1.
fn blocked_sdk_version(language: &str, version: &str) -> bool {
    let language = language.trim();
    if language.strip_prefix("inngest-").unwrap_or(language) != "js" {
        return false;
    }
    let version = version.trim();
    let mut version = version.strip_prefix('v').unwrap_or(version).to_owned();
    // Go's semver also takes `v3` and `v3.25`.
    if !version.contains(['-', '+']) {
        for _ in version.matches('.').count()..2 {
            version.push_str(".0");
        }
    }
    Version::parse(&version).is_ok_and(|version| {
        version.cmp_precedence(&Version::new(3, 22, 0)).is_ge()
            && version.cmp_precedence(&Version::new(3, 53, 1)).is_le()
    })
}

/// Go `devapi.RemoveApp` (`DELETE /fn/remove?url=`): archives the app synced
/// from this URL, compared as registration stores it, and its functions.
pub(crate) async fn remove_app(
    State(state): State<AppState>,
    Query(query): Query<Vec<(String, String)>>,
) -> Response {
    let url = query
        .into_iter()
        .find_map(|(name, value)| (name == "url").then_some(value))
        .unwrap_or_default();
    match archive_app(&state.db, &url).await {
        Ok(true) => StatusCode::OK.into_response(),
        Ok(false) => public_error(
            StatusCode::NOT_FOUND,
            None,
            &format!("App not found: {url}"),
        ),
        Err(error) => {
            eprintln!("inngest-service: error removing app: {error}");
            public_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                None,
                "Error deleting app",
            )
        }
    }
}

async fn archive_app(db: &SqlitePool, url: &str) -> Result<bool, sqlx::Error> {
    let mut transaction = db.begin().await?;
    let app: Option<String> =
        sqlx::query_scalar("SELECT id FROM apps WHERE url = ? AND archived_at IS NULL LIMIT 1")
            // Go `GetAppByURL` normalizes the URL it looks up.
            .bind(normalize_app_url(url))
            .fetch_optional(&mut *transaction)
            .await?;
    let Some(app_id) = app else {
        return Ok(false);
    };
    sqlx::query("UPDATE functions SET archived_at = CURRENT_TIMESTAMP WHERE app_id = ?")
        .bind(&app_id)
        .execute(&mut *transaction)
        .await?;
    sqlx::query("UPDATE apps SET archived_at = CURRENT_TIMESTAMP WHERE id = ?")
        .bind(&app_id)
        .execute(&mut *transaction)
        .await?;
    // Drops the removed functions' cron schedules.
    cron::sync(&mut transaction, now_millis()?).await?;
    transaction.commit().await?;
    Ok(true)
}

#[cfg(test)]
mod tests;
