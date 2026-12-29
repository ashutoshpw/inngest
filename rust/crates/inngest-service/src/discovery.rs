//! Server-initiated app sync: Go `pkg/deploy` (`Ping`), `pkg/devserver`
//! (`service.go` `runDiscovery`, `pollSDKs`, `upsertErroredApp`) and
//! `pkg/devserver/discovery`.
//!
//! The server sends `PUT` to an SDK's serve URL; the SDK answers by registering
//! its functions through `/fn/register` (an out-of-band sync, as Go: the server
//! never asks for an in-band one).
use std::{
    collections::{BTreeSet, HashSet},
    error::Error as _,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

use reqwest::{Client, Method, Response, StatusCode, Url, header, redirect};
use serde_json::json;
use sqlx::SqlitePool;
use tokio::{net::TcpStream, task::JoinSet, time::sleep};
use uuid::Uuid;

use crate::{
    ServerKind,
    app_function_store::{
        AppFunctionRepository, AppFunctionRepositoryError, SqliteAppFunctionRepository,
    },
    go_url::normalize_app_url,
};

mod options;
pub use options::PollOptions;

/// Go `discovery.Paths`.
const PATHS: [&str; 4] = [
    "/api/inngest",
    "/x/inngest",
    "/.netlify/functions/inngest",
    "/.redwood/functions/inngest",
];
const SCAN_TIMEOUT: Duration = Duration::from_secs(2);
/// Go `deploy.Client`.
const PING_TIMEOUT: Duration = Duration::from_secs(10);
/// Go `exechttp.MaxRedirects`.
const MAX_REDIRECTS: usize = 60;
const MAX_ERROR_BODY: usize = 10 * 1024 * 1024;
/// Go `headers.HeaderKeySDK`.
const SDK_HEADER: &str = "x-inngest-sdk";

const UNREACHABLE: &str = "unreachable";
const UNSUPPORTED_PROTOCOL: &str = "unsupported_protocol";
const NO_SERVER_SIGNING_KEY: &str = "missing_server_signing_key";

/// A failed ping: what Go stores in the app's `error` column.
#[derive(Debug, PartialEq, Eq)]
struct PingError {
    message: String,
    /// The response carried the SDK header.
    is_sdk: bool,
}

impl PingError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            is_sdk: false,
        }
    }
}

struct Pinger {
    client: Client,
    server_kind: ServerKind,
    /// Without its `signkey-<env>-` prefix; empty sends no signature.
    signing_key: String,
}

impl Pinger {
    fn new(server_kind: ServerKind, signing_key: &str) -> Result<Self, String> {
        let client = Client::builder()
            .redirect(redirect::Policy::none())
            .no_proxy()
            .build()
            .map_err(|error| format!("could not build the app sync client: {error}"))?;
        Ok(Self {
            client,
            server_kind,
            signing_key: crate::auth::normalize_key(signing_key).to_owned(),
        })
    }

    /// Go `deploy.Ping`: ask the SDK at `url` to sync.
    async fn ping(&self, url: &str) -> Result<(), PingError> {
        if self.server_kind.require_keys() && self.signing_key.is_empty() {
            return Err(PingError::new(NO_SERVER_SIGNING_KEY));
        }
        tokio::time::timeout(PING_TIMEOUT, self.exchange(url))
            .await
            .unwrap_or_else(|_| Err(PingError::new(UNREACHABLE)))
    }

    async fn exchange(&self, url: &str) -> Result<(), PingError> {
        let target = Url::parse(url).map_err(|error| PingError::new(error.to_string()))?;
        // Go's `inngestgo.Sign` canonicalizes the body first, which leaves
        // this one-string object as serialized here.
        let body = json!({ "url": url }).to_string();
        let signature = match self.signing_key.as_str() {
            "" => None,
            key => Some(
                sdk_transport::sdk_http::sign(key.as_bytes(), body.as_bytes())
                    .map_err(|error| PingError::new(error.to_string()))?,
            ),
        };
        let response = self.send(target, body, signature).await?;
        let is_sdk = has_sdk_header(&response);
        match deploy_error(response).await {
            None => Ok(()),
            Some(message) => Err(PingError { message, is_sdk }),
        }
    }

    /// Follows redirects as Go's client with `exechttp.CheckRedirect` does: the
    /// body, headers and query parameters are sent again, and a 301, 302 or 303
    /// turns the request into a GET.
    async fn send(
        &self,
        original: Url,
        body: String,
        signature: Option<String>,
    ) -> Result<Response, PingError> {
        let mut method = Method::PUT;
        let mut target = original.clone();
        for _ in 0..=MAX_REDIRECTS {
            if !matches!(target.scheme(), "http" | "https") {
                return Err(PingError::new(UNSUPPORTED_PROTOCOL));
            }
            let mut request = self
                .client
                .request(method.clone(), target.clone())
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-inngest-server-kind", self.server_kind.as_str())
                .body(body.clone());
            // A redirect may point at a different server. Never forward the
            // signed request there; the key stays local and signatures stay
            // scoped to the origin that the caller selected.
            if target.origin() == original.origin()
                && let Some(signature) = &signature
            {
                request = request.header("x-inngest-signature", signature);
            }
            let response = request.send().await.map_err(|error| send_error(&error))?;
            let status = response.status();
            let location = match status.as_u16() {
                301..=303 | 307 | 308 => response
                    .headers()
                    .get(header::LOCATION)
                    .and_then(|value| value.to_str().ok()),
                _ => None,
            };
            let Some(location) = location else {
                return Ok(response);
            };
            target = target
                .join(location)
                .map_err(|_| PingError::new(UNREACHABLE))?;
            retain_query(&mut target, &original);
            if status.as_u16() <= 303 {
                method = Method::GET;
            }
        }
        Err(PingError::new(UNREACHABLE))
    }
}

/// The original request's query parameters win over the redirect's.
fn retain_query(target: &mut Url, original: &Url) {
    if original.query().is_none() {
        return;
    }
    let mut kept: Vec<(String, String)> = Vec::new();
    for (name, value) in original.query_pairs() {
        if !kept.iter().any(|(seen, _)| *seen == name) {
            kept.push((name.into_owned(), value.into_owned()));
        }
    }
    let added: Vec<(String, String)> = target
        .query_pairs()
        .filter(|(name, _)| !kept.iter().any(|(seen, _)| seen == name))
        .map(|(name, value)| (name.into_owned(), value.into_owned()))
        .collect();
    kept.extend(added);
    // Go's `url.Values.Encode` orders by name.
    kept.sort_by(|a, b| a.0.cmp(&b.0));
    target.query_pairs_mut().clear().extend_pairs(kept);
}

/// Go `deploy.handlePingError`, which also matches on the error text.
fn send_error(error: &reqwest::Error) -> PingError {
    let mut source = error.source();
    while let Some(cause) = source {
        // rustls reading a plain HTTP reply to a TLS handshake.
        if cause.to_string().contains("InvalidContentType") {
            return PingError::new(UNSUPPORTED_PROTOCOL);
        }
        source = cause.source();
    }
    PingError::new(UNREACHABLE)
}

fn has_sdk_header(response: &Response) -> bool {
    response
        .headers()
        .get(SDK_HEADER)
        .is_some_and(|value| !value.is_empty())
}

/// Go `deploy.GetDeployError`. Any other status, even a 502, is a success.
async fn deploy_error(mut response: Response) -> Option<String> {
    let code = match response.status() {
        StatusCode::BAD_REQUEST => {
            let mut body = Vec::new();
            while body.len() < MAX_ERROR_BODY {
                match response.chunk().await {
                    Ok(Some(chunk)) => body.extend_from_slice(&chunk),
                    _ => break,
                }
            }
            body.truncate(MAX_ERROR_BODY);
            return Some(sdk_error(&body));
        }
        StatusCode::UNAUTHORIZED => "unauthorized",
        StatusCode::FORBIDDEN => "forbidden",
        StatusCode::NOT_FOUND => "url_not_found",
        StatusCode::INTERNAL_SERVER_ERROR => "internal_server_error",
        _ => return None,
    };
    Some(code.to_owned())
}

/// The message of an SDK's 400, mapped to Go's codes where Go knows it.
fn sdk_error(body: &[u8]) -> String {
    #[derive(serde::Deserialize)]
    struct Reply {
        #[serde(default)]
        message: Option<String>,
    }
    let message = match serde_json::from_slice::<Reply>(body) {
        Ok(reply) => reply.message.unwrap_or_default(),
        Err(error) => return error.to_string(),
    };
    let code = if message == "Your signing key is invalid" {
        "invalid_signing_key"
    } else if message.contains("No functions registered") {
        "no_functions"
    } else if message.contains("function is invalid") {
        "invalid_function"
    } else if message.contains("You didn't specify your workspace's signing key") {
        "missing_signing_key"
    } else if message.contains("No INNGEST_ENV branch name found") {
        "missing_branch_env_name"
    } else {
        return message;
    };
    code.to_owned()
}

/// URLs where an SDK was seen. Go keeps them for the life of the process.
type Discovered = Arc<Mutex<BTreeSet<String>>>;
static DISCOVERED_URLS: OnceLock<Discovered> = OnceLock::new();

fn process_discovered_urls() -> Discovered {
    DISCOVERED_URLS
        .get_or_init(|| Arc::new(Mutex::new(BTreeSet::new())))
        .clone()
}

/// Whether process discovery has observed this normalized SDK URL. This is
/// shared with the app resolver to match Go's process-lifetime registry.
pub(crate) fn is_autodiscovered_url(url: &str) -> bool {
    let url = normalize_app_url(url);
    process_discovered_urls()
        .lock()
        .is_ok_and(|discovered| discovered.contains(&url))
}

/// Go `discovery.Autodiscover`: find open local ports, then ask each known
/// serve path there whether it is an SDK.
async fn autodiscover(client: &Client, ports: &[u16], found: &Discovered) {
    let mut scan = JoinSet::new();
    for &port in ports {
        scan.spawn(async move {
            let connect = TcpStream::connect(("127.0.0.1", port));
            matches!(tokio::time::timeout(SCAN_TIMEOUT, connect).await, Ok(Ok(_))).then_some(port)
        });
    }
    let mut open = BTreeSet::new();
    while let Some(port) = scan.join_next().await {
        open.extend(port.ok().flatten());
    }
    for port in open {
        for path in PATHS {
            let url = normalize_app_url(&format!("http://127.0.0.1:{port}{path}"));
            let request = client.get(&url).timeout(SCAN_TIMEOUT);
            if request.send().await.is_ok_and(|r| has_sdk_header(&r)) {
                found.lock().expect("discovered URLs").insert(url);
            }
        }
    }
}

/// Go `runDiscovery`: scan until any app exists.
async fn run_discovery(
    db: &SqlitePool,
    client: &Client,
    options: &PollOptions,
    found: &Discovered,
    active: &Mutex<bool>,
) {
    eprintln!("inngest-service: autodiscovering locally hosted SDKs");
    loop {
        let apps = async {
            let mut connection = db
                .acquire()
                .await
                .map_err(AppFunctionRepositoryError::from)?;
            SqliteAppFunctionRepository
                .count_active_apps(&mut connection)
                .await
        }
        .await;
        if apps.is_ok_and(|apps| apps > 0) {
            eprintln!("inngest-service: apps synced, disabling auto-discovery");
            *active.lock().expect("discovery flag") = false;
            return;
        }
        autodiscover(client, &options.ports, found).await;
        sleep(options.interval).await;
    }
}

/// The ID of an app known only by URL: Go `inngest.DeterministicAppUUID`.
fn url_app_id(url: &str) -> String {
    Uuid::new_v5(&Uuid::NAMESPACE_OID, url.as_bytes()).to_string()
}

/// Go GraphQL `CreateApp`: leave an unreachable placeholder visible before
/// pinging, then return the app registered by the SDK's discovery callback.
/// Errors are bounded by the existing ten-second ping timeout and response
/// body cap. Neither the signing key nor request URL is included in logs.
pub(crate) async fn create_app(
    db: &SqlitePool,
    input_url: &str,
    server_kind: ServerKind,
    signing_key: &str,
) -> Result<(String, String), String> {
    let url = if input_url.contains("://") {
        input_url.to_owned()
    } else {
        format!("http://{input_url}")
    };
    let url = normalize_app_url(&url);
    upsert_placeholder(db, &url, UNREACHABLE)
        .await
        .map_err(|error| format!("could not create app placeholder: {error}"))?;

    let pinger = Pinger::new(server_kind, signing_key)?;
    pinger.ping(&url).await.map_err(|error| error.message)?;
    // Go waits briefly for the ping-triggered out-of-band /fn/register call.
    sleep(Duration::from_millis(100)).await;

    let mut connection = db
        .acquire()
        .await
        .map_err(|error| format!("could not load synced app: {error}"))?;
    SqliteAppFunctionRepository
        .active_app_by_url_ordered(&mut connection, &url)
        .await
        .map_err(|error| format!("could not load synced app: {error}"))?
        .map(|app| (app.id, app.name))
        .ok_or_else(|| "There was an error creating your app".to_owned())
}

/// Go `UpsertApp` with an empty name (keyed by ID). A named, active row keeps
/// everything but its URL; an archived one is revived with no checksum, so the
/// next registration is not short-circuited.
async fn upsert_placeholder(
    db: &SqlitePool,
    url: &str,
    error: &str,
) -> Result<(), AppFunctionRepositoryError> {
    let url = normalize_app_url(url);
    let mut transaction = db.begin().await?;
    SqliteAppFunctionRepository
        .upsert_placeholder(&mut transaction, &url_app_id(&url), &url, error)
        .await?;
    transaction.commit().await?;
    Ok(())
}

async fn update_app_error(
    db: &SqlitePool,
    id: &str,
    error: &str,
) -> Result<(), AppFunctionRepositoryError> {
    let mut transaction = db.begin().await?;
    SqliteAppFunctionRepository
        .update_app_error(&mut transaction, id, Some(error))
        .await?;
    transaction.commit().await?;
    Ok(())
}

/// Go `upsertErroredApp`: keep an SDK that refused to sync visible.
async fn upsert_errored_app(
    db: &SqlitePool,
    url: &str,
    error: &str,
) -> Result<(), AppFunctionRepositoryError> {
    let normalized_url = normalize_app_url(url);
    let mut transaction = db.begin().await?;
    let repository = SqliteAppFunctionRepository;
    match repository
        .active_app_by_url(&mut transaction, &normalized_url)
        .await?
    {
        Some(app) => {
            repository
                .update_app_error(&mut transaction, &app.id, Some(error))
                .await?;
        }
        None => {
            repository
                .upsert_placeholder(
                    &mut transaction,
                    &url_app_id(&normalized_url),
                    &normalized_url,
                    error,
                )
                .await?;
        }
    }
    transaction.commit().await?;
    Ok(())
}

/// Go `shouldPollSDK`: the one startup sync of a `-u` URL, then every app when
/// polling and only apps with a stored error otherwise.
fn should_poll_sdk(poll: bool, app_error: &str, first_sync: bool) -> bool {
    first_sync || poll || !app_error.is_empty()
}

/// Go `pollSDKs`.
async fn poll_sdks(
    db: &SqlitePool,
    pinger: &Pinger,
    options: &PollOptions,
    found: &Discovered,
    discovering: &Mutex<bool>,
) {
    let mut pending_first_sync = HashSet::new();
    for url in &options.urls {
        // Few apps use https during development.
        let url = match url.contains("://") {
            true => url.clone(),
            false => format!("http://{url}"),
        };
        let url = normalize_app_url(&url);
        if let Err(error) = upsert_placeholder(db, &url, UNREACHABLE).await {
            eprintln!("inngest-service: error inserting app from scan: {error}");
        }
        pending_first_sync.insert(url);
    }

    loop {
        let apps = async {
            let mut connection = db
                .acquire()
                .await
                .map_err(AppFunctionRepositoryError::from)?;
            SqliteAppFunctionRepository
                .active_apps(&mut connection)
                .await
        }
        .await
        .unwrap_or_else(|error| {
            eprintln!("inngest-service: error listing apps to poll: {error}");
            Vec::new()
        });
        let mut seen = HashSet::new();
        for app in apps {
            let first_sync = pending_first_sync.remove(&app.url);
            let poll = should_poll_sdk(options.poll, &app.error.unwrap_or_default(), first_sync);
            seen.insert(app.url.clone());
            if !poll {
                continue;
            }
            if let Err(failure) = pinger.ping(&app.url).await
                && let Err(error) = update_app_error(db, &app.id, &failure.message).await
            {
                eprintln!("inngest-service: error updating app: {error}");
            }
        }

        // Add an app for each discovered URL that is not one already.
        if *discovering.lock().expect("discovery flag") {
            let discovered = found.lock().expect("discovered URLs").clone();
            for url in discovered.difference(&seen.into_iter().collect()) {
                if let Err(failure) = pinger.ping(url).await
                    && failure.is_sdk
                    && let Err(error) = upsert_errored_app(db, url, &failure.message).await
                {
                    eprintln!("inngest-service: error inserting app: {error}");
                }
            }
        }
        sleep(options.interval).await;
    }
}

/// Runs polling and, when enabled, autodiscovery. Never returns unless the
/// HTTP client cannot be built.
pub(crate) async fn run(
    db: SqlitePool,
    options: PollOptions,
    server_kind: ServerKind,
    signing_key: String,
) {
    let pinger = match Pinger::new(server_kind, &signing_key) {
        Ok(pinger) => pinger,
        Err(error) => {
            eprintln!("inngest-service: {error}");
            return;
        }
    };
    // Discovery follows redirects, as Go's default client.
    let scanner = match Client::builder().no_proxy().build() {
        Ok(client) => client,
        Err(error) => {
            eprintln!("inngest-service: could not build the discovery client: {error}");
            return;
        }
    };
    let found = process_discovered_urls();
    let discovering = Mutex::new(options.autodiscover);
    let discovery = async {
        if options.autodiscover {
            run_discovery(&db, &scanner, &options, &found, &discovering).await;
        }
    };
    tokio::join!(
        discovery,
        poll_sdks(&db, &pinger, &options, &found, &discovering)
    );
}

#[cfg(test)]
mod tests;
