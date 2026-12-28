//! App sync: Go `pkg/devserver/api.go` (`Register`, `register`, `RemoveApp`).
use axum::{
    body::Bytes,
    extract::{Query, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use semver::Version;
use serde::Serialize;
use serde_json::json;
use sqlx::SqlitePool;
use uuid::Uuid;

use crate::{
    AppState,
    app_function_store::{
        AppFunctionRepository, AppFunctionRepositoryError, SqliteAppFunctionRepository,
    },
    cron,
    go_url::normalize_app_url,
    intake,
    registration::{self, ParsedRegistration, Rejection},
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
    Storage(AppFunctionRepositoryError),
}

impl From<sqlx::Error> for Failure {
    fn from(error: sqlx::Error) -> Self {
        Self::Storage(error.into())
    }
}

impl From<AppFunctionRepositoryError> for Failure {
    fn from(error: AppFunctionRepositoryError) -> Self {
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
    let repository = SqliteAppFunctionRepository;
    let mut transaction = db.begin().await?;
    repository
        .reconcile_placeholders(&mut transaction, &registration)
        .await?;

    if blocked_sdk_version(&registration.sdk_language, &registration.sdk_version) {
        repository
            .upsert_app(&mut transaction, &registration, Some(BLOCKED_SDK_CODE))
            .await?;
        transaction.commit().await?;
        return Err(Failure::BlockedSdk);
    }

    // An app already synced from this exact request has nothing to change.
    if let Some(synced) = repository
        .find_synced(&mut transaction, &registration.checksum)
        .await?
    {
        let app_id = synced.id;
        let error = synced.error;
        if error.is_none() {
            // Observations are not part of the checksum, so store new ones.
            if registration.metadata.is_some() {
                repository
                    .upsert_app(&mut transaction, &registration, None)
                    .await?;
            }
            transaction.commit().await?;
            return Ok(Reply::new(app_id, false));
        }
        repository
            .update_app_error(&mut transaction, &app_id, None)
            .await?;
    }

    let app_id = repository
        .upsert_app(&mut transaction, &registration, None)
        .await?;
    let functions = match &registration.functions {
        Ok(functions) => functions,
        Err(errors) => {
            // Go `syscode.Error.Error` of the collected failures.
            let message = format!("{} errors occurred: * {}", errors.len(), errors.join(" * "));
            repository
                .upsert_app(&mut transaction, &registration, Some(&message))
                .await?;
            transaction.commit().await?;
            return Err(Failure::InvalidFunctions);
        }
    };
    let archived = repository
        .store_functions(&mut transaction, &app_id, functions)
        .await?;
    // Go leaves `ErrNoFunctions` as the sync's error, which its deferred
    // upsert records, unless archiving a removed function reset it.
    if functions.is_empty() && archived == 0 {
        repository
            .upsert_app(&mut transaction, &registration, Some(NO_FUNCTIONS))
            .await?;
    }
    // Go: registration syncs the cron schedules of the functions it changed.
    cron::sync(&mut transaction, now_millis()?).await?;
    transaction.commit().await?;
    Ok(Reply::new(app_id, true))
}

fn now_millis() -> Result<i64, sqlx::Error> {
    intake::now_millis().ok_or_else(|| sqlx::Error::Protocol("system clock".into()))
}

#[cfg(test)]
fn deterministic_go_uuid(name: &str) -> String {
    crate::app_function_store::deterministic_app_id(name)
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

async fn archive_app(db: &SqlitePool, url: &str) -> Result<bool, AppFunctionRepositoryError> {
    let repository = SqliteAppFunctionRepository;
    let mut transaction = db.begin().await?;
    let app = repository
        .active_app_by_url(&mut transaction, &normalize_app_url(url))
        .await?;
    let Some(app) = app else {
        return Ok(false);
    };
    repository
        .archive_functions_for_app(&mut transaction, &app.id)
        .await?;
    repository.archive_app(&mut transaction, &app.id).await?;
    // Drops the removed functions' cron schedules.
    cron::sync(&mut transaction, now_millis()?).await?;
    transaction.commit().await?;
    Ok(true)
}

#[cfg(test)]
mod tests;
