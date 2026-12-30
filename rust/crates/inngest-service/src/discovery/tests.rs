//! Go `pkg/devserver/poll_test.go`, the placeholder `UpsertApp` cases of
//! `api_test.go` and `pkg/db/regression_test.go`, and `deploy.Ping`.
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use axum::{
    Router,
    body::Bytes,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use hmac::{Hmac, Mac};
use serde_json::{Value, json};
use sha2::Sha256;
use tempfile::TempDir;
use tokio::net::TcpListener;

use super::*;
use crate::{
    AppState, Config,
    tests::{SIGNING_KEY, TestValkey, VALKEY_PASSWORD},
};

type RedirectedRequest = (Method, String, Option<String>);

struct Database {
    state: AppState,
    _valkey: TestValkey,
    _directory: TempDir,
}

impl Database {
    async fn open() -> Self {
        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let state = AppState::open(&Config {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            server_kind: ServerKind::Dev,
            sqlite_path: directory.path().join("poll.sqlite"),
            signing_key: String::new(),
            event_keys: Vec::new(),
            valkey: valkey.config(VALKEY_PASSWORD),
        })
        .await
        .unwrap();
        Self {
            state,
            _valkey: valkey,
            _directory: directory,
        }
    }

    /// Name, URL and error of every active app.
    async fn apps(&self) -> Vec<(String, String, Option<String>)> {
        sqlx::query_as("SELECT name, url, error FROM apps WHERE archived_at IS NULL ORDER BY name")
            .fetch_all(&self.state.db)
            .await
            .unwrap()
    }
}

/// Serves `handler` for every request; returns the base URL.
async fn serve<F, Fut>(handler: F) -> String
where
    F: Fn(Method, Uri, HeaderMap, Bytes) -> Fut + Clone + Send + Sync + 'static,
    Fut: std::future::Future<Output = Response> + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    let app = Router::new().fallback(handler);
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    url
}

async fn serve_status(status: StatusCode, body: &'static str, sdk: bool) -> String {
    serve(move |_, _, _, _| async move {
        let mut response = (status, body).into_response();
        if sdk {
            response
                .headers_mut()
                .insert(SDK_HEADER, "inngest-js:v3".parse().unwrap());
        }
        response
    })
    .await
}

fn options(urls: Vec<String>) -> PollOptions {
    PollOptions {
        urls,
        poll: false,
        interval: Duration::from_millis(5),
        autodiscover: false,
        ports: Vec::new(),
    }
}

fn pinger() -> Pinger {
    Pinger::new(ServerKind::Dev, "").unwrap()
}

async fn eventually(mut done: impl AsyncFnMut() -> bool) {
    for _ in 0..500 {
        if done().await {
            return;
        }
        sleep(Duration::from_millis(10)).await;
    }
    panic!("condition not reached");
}

#[test]
fn should_poll_sdk_follows_go() {
    // no-poll: a healthy app syncs once for -u and is skipped after that.
    assert!(should_poll_sdk(false, "", true));
    assert!(!should_poll_sdk(false, "", false));
    assert!(should_poll_sdk(false, "unreachable", false));
    assert!(should_poll_sdk(true, "", false));
}

#[tokio::test]
async fn a_u_url_is_pinged_once_under_no_poll() {
    let database = Database::open().await;
    let hits = Arc::new(AtomicUsize::new(0));
    let url = {
        let (hits, db) = (hits.clone(), database.state.db.clone());
        serve(move |_, _, _, _| {
            let (hits, db) = (hits.clone(), db.clone());
            async move {
                hits.fetch_add(1, Ordering::SeqCst);
                // A real SDK registers here, which clears the placeholder error.
                sqlx::query("UPDATE apps SET error = NULL")
                    .execute(&db)
                    .await
                    .unwrap();
                StatusCode::OK.into_response()
            }
        })
        .await
    };
    let poller = tokio::spawn(run(
        database.state.db.clone(),
        options(vec![url]),
        ServerKind::Dev,
        String::new(),
    ));
    eventually(async || hits.load(Ordering::SeqCst) >= 1).await;
    sleep(Duration::from_millis(150)).await;
    poller.abort();
    assert_eq!(hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn an_app_given_by_url_syncs_and_replaces_its_placeholder() {
    let database = Database::open().await;
    let server = {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let app = database.state.router();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        url
    };
    // The SDK: not ready for the first ping, then registers when pinged.
    let hits = Arc::new(AtomicUsize::new(0));
    let sdk = {
        let hits = hits.clone();
        serve(move |method, _, headers, body: Bytes| {
            let (hits, server) = (hits.clone(), server.clone());
            async move {
                if hits.fetch_add(1, Ordering::SeqCst) == 0 {
                    return StatusCode::INTERNAL_SERVER_ERROR.into_response();
                }
                assert_eq!(method, Method::PUT);
                assert_eq!(headers["x-inngest-server-kind"], "dev");
                let url = serde_json::from_slice::<Value>(&body).unwrap()["url"].clone();
                let registration = json!({"url": url, "appName": "my-app", "v": "1", "functions": [{
                    "id": "my-app-fn", "name": "Fn",
                    "triggers": [{"event": "test/event"}],
                    "steps": {"step": {"id": "step", "name": "step", "runtime": {"url": url}}},
                }]});
                let status = Client::new()
                    .post(format!("{server}/fn/register"))
                    .body(registration.to_string())
                    .send()
                    .await
                    .unwrap()
                    .status();
                status.into_response()
            }
        })
        .await
    };
    let url = format!("{}/api/inngest", sdk.trim_start_matches("http://"));
    let poller = tokio::spawn(run(
        database.state.db.clone(),
        options(vec![url]),
        ServerKind::Dev,
        String::new(),
    ));
    let normalized = normalize_app_url(&format!("{sdk}/api/inngest"));
    let synced = vec![("my-app".to_owned(), normalized, None)];
    eventually(async || database.apps().await == synced).await;
    sleep(Duration::from_millis(50)).await;
    poller.abort();
    assert_eq!(database.apps().await, synced);
    assert_eq!(hits.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn placeholders_leave_named_apps_alone() {
    let database = Database::open().await;
    let db = &database.state.db;
    let url = "http://localhost:3000/api/inngest";
    // An app keyed by its URL, as Go up to v1.13 left it.
    sqlx::query(
        "INSERT INTO apps (id, name, sdk_language, sdk_version, status, checksum, url)
         VALUES (?, 'real-app', 'go', '1.0.0', 'active', 'real-checksum', ?)",
    )
    .bind(url_app_id(url))
    .bind(url)
    .execute(db)
    .await
    .unwrap();
    let row = async || -> (String, String, Option<String>, String) {
        sqlx::query_as("SELECT name, sdk_language, error, checksum FROM apps")
            .fetch_one(db)
            .await
            .unwrap()
    };

    upsert_placeholder(db, "http://127.0.0.1:3000/api/inngest", UNREACHABLE)
        .await
        .unwrap();
    let kept = ("real-app", "go", None, "real-checksum");
    let (name, language, error, checksum) = row().await;
    assert_eq!(
        (name.as_str(), language.as_str(), error, checksum.as_str()),
        kept
    );

    // An archived app is revived with the error and no checksum.
    sqlx::query("UPDATE apps SET archived_at = CURRENT_TIMESTAMP")
        .execute(db)
        .await
        .unwrap();
    upsert_placeholder(db, url, UNREACHABLE).await.unwrap();
    let (name, _, error, checksum) = row().await;
    assert_eq!(name, "real-app");
    assert_eq!(error.as_deref(), Some(UNREACHABLE));
    assert_eq!(checksum, "");
    assert_eq!(database.apps().await.len(), 1);
}

#[tokio::test]
async fn an_sdk_that_refuses_to_sync_stays_visible() {
    let database = Database::open().await;
    let sdk = serve_status(
        StatusCode::BAD_REQUEST,
        r#"{"message":"Your signing key is invalid"}"#,
        true,
    )
    .await;
    let other = serve_status(StatusCode::NOT_FOUND, "", false).await;
    let found = Discovered::default();
    for url in [&sdk, &other] {
        found.lock().unwrap().insert(normalize_app_url(url));
    }
    let discovering = Mutex::new(true);
    let db = &database.state.db;
    let poll_options = options(Vec::new());
    let pinger = pinger();
    let poll = poll_sdks(db, &pinger, &poll_options, &found, &discovering);
    let expected = vec![(
        String::new(),
        normalize_app_url(&sdk),
        Some("invalid_signing_key".to_owned()),
    )];
    tokio::select! {
        () = poll => unreachable!("polling does not end"),
        () = async {
            eventually(async || database.apps().await == expected).await;
            sleep(Duration::from_millis(30)).await;
        } => {}
    }
    assert_eq!(database.apps().await, expected);
    upsert_errored_app(db, &sdk, "forbidden").await.unwrap();
    assert_eq!(database.apps().await[0].2.as_deref(), Some("forbidden"));
}

#[tokio::test]
async fn discovery_finds_sdks_on_open_ports_until_an_app_exists() {
    let database = Database::open().await;
    let sdk = serve(|_, uri: Uri, _, _| async move {
        let mut response = StatusCode::OK.into_response();
        if uri.path() == "/x/inngest" {
            response
                .headers_mut()
                .insert(SDK_HEADER, "inngest-go:v0".parse().unwrap());
        }
        response
    })
    .await;
    let port = Url::parse(&sdk).unwrap().port().unwrap();
    let found = Discovered::default();
    let mut scan = options(Vec::new());
    scan.autodiscover = true;
    scan.ports = vec![port];
    let discovering = Mutex::new(true);
    let db = &database.state.db;
    let client = Client::new();
    let discovery = run_discovery(db, &client, &scan, &found, &discovering);
    tokio::join!(discovery, async {
        let url = format!("http://localhost:{port}/x/inngest");
        eventually(async || found.lock().unwrap().contains(&url)).await;
        assert_eq!(found.lock().unwrap().len(), 1);
        upsert_placeholder(db, &url, UNREACHABLE).await.unwrap();
    });
    assert!(!*discovering.lock().unwrap());
}

#[tokio::test]
async fn ping_errors_are_go_deploy_errors() {
    let cases = [
        (StatusCode::OK, "", None),
        (StatusCode::BAD_GATEWAY, "", None),
        (StatusCode::UNAUTHORIZED, "", Some("unauthorized")),
        (StatusCode::FORBIDDEN, "", Some("forbidden")),
        (StatusCode::NOT_FOUND, "", Some("url_not_found")),
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "",
            Some("internal_server_error"),
        ),
        (
            StatusCode::BAD_REQUEST,
            r#"{"message":"No functions registered within your app"}"#,
            Some("no_functions"),
        ),
        (
            StatusCode::BAD_REQUEST,
            r#"{"message":"At least one function is invalid"}"#,
            Some("invalid_function"),
        ),
        (
            StatusCode::BAD_REQUEST,
            r#"{"message":"You didn't specify your workspace's signing key"}"#,
            Some("missing_signing_key"),
        ),
        (
            StatusCode::BAD_REQUEST,
            r#"{"message":"No INNGEST_ENV branch name found"}"#,
            Some("missing_branch_env_name"),
        ),
        (
            StatusCode::BAD_REQUEST,
            r#"{"message":"anything else"}"#,
            Some("anything else"),
        ),
    ];
    for (status, body, message) in cases {
        let url = serve_status(status, body, true).await;
        let expected = message.map(|message| PingError {
            message: message.to_owned(),
            is_sdk: true,
        });
        assert_eq!(pinger().ping(&url).await.err(), expected, "{status} {body}");
    }

    let plain = serve_status(StatusCode::OK, "", false).await;
    for (url, message) in [
        (plain.replace("http://", "https://"), UNSUPPORTED_PROTOCOL),
        (
            "ftp://localhost/api/inngest".to_owned(),
            UNSUPPORTED_PROTOCOL,
        ),
        ("http://127.0.0.1:1/api/inngest".to_owned(), UNREACHABLE),
    ] {
        assert_eq!(
            pinger().ping(&url).await,
            Err(PingError::new(message)),
            "{url}"
        );
    }
    let keyless = Pinger::new(ServerKind::Cloud, "").unwrap();
    assert_eq!(
        keyless.ping(&plain).await,
        Err(PingError::new(NO_SERVER_SIGNING_KEY))
    );
}

/// A request as the SDK saw it: method, path, headers and body.
type Seen = (Method, String, HeaderMap, Bytes);

#[tokio::test]
async fn pings_are_signed_and_follow_redirects_as_go() {
    let seen: Arc<Mutex<Vec<Seen>>> = Arc::default();
    let url = {
        let seen = seen.clone();
        serve(move |method, uri: Uri, headers, body| {
            let seen = seen.clone();
            async move {
                let path = uri.to_string();
                seen.lock().unwrap().push((method, path, headers, body));
                match uri.path() {
                    "/first" => {
                        (StatusCode::PERMANENT_REDIRECT, [("location", "/second")]).into_response()
                    }
                    "/second" => {
                        (StatusCode::FOUND, [("location", "/last?a=2&z=1")]).into_response()
                    }
                    _ => StatusCode::OK.into_response(),
                }
            }
        })
        .await
    };
    let url = format!("{url}/first?fnId=x&a=1");
    Pinger::new(ServerKind::Cloud, SIGNING_KEY)
        .unwrap()
        .ping(&url)
        .await
        .unwrap();

    let seen = seen.lock().unwrap();
    let requests: Vec<_> = seen
        .iter()
        .map(|(method, path, _, _)| (method.as_str(), path.as_str()))
        .collect();
    assert_eq!(
        requests,
        [
            ("PUT", "/first?fnId=x&a=1"),
            ("PUT", "/second?a=1&fnId=x"),
            ("GET", "/last?a=1&fnId=x&z=1"),
        ]
    );
    for (_, _, headers, body) in seen.iter() {
        assert_eq!(body, &json!({ "url": url }).to_string());
        assert_eq!(headers["content-type"], "application/json");
        assert_eq!(headers["x-inngest-server-kind"], "cloud");
        let signature = headers["x-inngest-signature"].to_str().unwrap();
        let (timestamp, digest) = signature
            .strip_prefix("t=")
            .and_then(|rest| rest.split_once("&s="))
            .unwrap();
        let key = crate::auth::normalize_key(SIGNING_KEY);
        let mut mac = Hmac::<Sha256>::new_from_slice(key.as_bytes()).unwrap();
        mac.update(body);
        mac.update(timestamp.as_bytes());
        let expected: String = mac
            .finalize()
            .into_bytes()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        assert_eq!(digest, expected);
    }
}

#[tokio::test]
async fn signed_ping_does_not_forward_signature_to_another_origin() {
    let redirected: Arc<Mutex<Vec<RedirectedRequest>>> = Arc::default();
    let destination = {
        let redirected = redirected.clone();
        serve(move |method, uri: Uri, headers, _| {
            let redirected = redirected.clone();
            async move {
                redirected.lock().unwrap().push((
                    method,
                    uri.to_string(),
                    headers
                        .get("x-inngest-signature")
                        .and_then(|value| value.to_str().ok())
                        .map(str::to_owned),
                ));
                StatusCode::OK.into_response()
            }
        })
        .await
    };
    let destination_url = format!("{destination}/redirected");
    let source = {
        let destination_url = destination_url.clone();
        serve(move |_, _, _, _| {
            let destination_url = destination_url.clone();
            async move {
                (
                    StatusCode::FOUND,
                    [(axum::http::header::LOCATION, destination_url)],
                )
                    .into_response()
            }
        })
        .await
    };

    Pinger::new(ServerKind::Cloud, SIGNING_KEY)
        .unwrap()
        .ping(&source)
        .await
        .unwrap();

    let requests = redirected.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].0, Method::GET);
    assert_eq!(requests[0].1, "/redirected");
    assert_eq!(requests[0].2, None);
}
