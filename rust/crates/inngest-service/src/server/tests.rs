//! HTTP table tests of the server shell against Go's `pkg/api` responses.

use std::time::Duration;

use axum::{
    body::{Body, to_bytes},
    http::{HeaderMap, Method, Request, StatusCode, header},
};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tower::ServiceExt;

use crate::{
    AppState, Config, ServerKind,
    tests::{SIGNING_KEY, TestValkey, VALKEY_PASSWORD},
};

const AUTH_FAILED: &str = "Authentication failed\n";
const NO_KEYS: &str = concat!(
    r#"{"status":503,"message":"","error":"Event keys are required to process events securely"}"#,
    "\n"
);
const UNKNOWN_KEY: &str = concat!(
    r#"{"status":401,"message":"","error":"Event key not found"}"#,
    "\n"
);
const EVENT: &str = r#"{"name":"shell/test","data":{}}"#;

/// Server kind, event keys, sent key, status, Go's error body.
type KeyCase = (
    ServerKind,
    &'static [&'static str],
    &'static str,
    StatusCode,
    Option<&'static str>,
);

struct Server {
    state: AppState,
    _valkey: TestValkey,
    _directory: TempDir,
}

impl Server {
    async fn start(server_kind: ServerKind, signing_key: &str, event_keys: &[&str]) -> Self {
        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let state = AppState::open(&Config {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            server_kind,
            sqlite_path: directory.path().join("shell.sqlite"),
            signing_key: signing_key.to_owned(),
            event_keys: event_keys.iter().map(|key| (*key).to_owned()).collect(),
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

    async fn call(
        &self,
        method: Method,
        uri: &str,
        headers: &[(&str, &str)],
        body: &str,
    ) -> (StatusCode, HeaderMap, String) {
        let mut request = Request::builder().method(method).uri(uri);
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let request = request.body(Body::from(body.to_owned())).unwrap();
        let response = self.state.router().oneshot(request).await.unwrap();
        let (parts, body) = response.into_parts();
        let body = to_bytes(body, 1 << 20).await.unwrap();
        (
            parts.status,
            parts.headers,
            String::from_utf8(body.to_vec()).unwrap(),
        )
    }
}

#[tokio::test]
async fn health_is_gos_api_response_with_the_server_kind() {
    for (kind, header_value) in [(ServerKind::Cloud, "cloud"), (ServerKind::Dev, "dev")] {
        let server = Server::start(kind, SIGNING_KEY, &[]).await;
        let (status, headers, body) = server.call(Method::GET, "/health", &[], "").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers[header::CONTENT_TYPE], "application/json");
        assert_eq!(headers["x-inngest-server-kind"], header_value);
        assert_eq!(body, "{\"status\":200,\"message\":\"OK\"}\n");
        server.state.close().await;
    }
}

#[tokio::test]
async fn no_ui_disables_playground_graphql_and_static_routes_without_disabling_signed_api() {
    let server = Server::start(ServerKind::Dev, SIGNING_KEY, &[]).await;
    let router = server.state.clone().with_ui_enabled(false).router();
    for (method, uri) in [
        (Method::GET, "/v0"),
        (Method::GET, "/v0/"),
        (Method::GET, "/v0/gql"),
        (Method::POST, "/v0/gql"),
        (Method::GET, "/assets/not-built.js"),
        (Method::GET, "/unknown/page"),
    ] {
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(method.clone())
                    .uri(uri)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND, "{method} {uri}");
    }

    let health = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(health.status(), StatusCode::OK);

    let signed = router
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/fn/register")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(signed.status(), StatusCode::UNAUTHORIZED);
    server.state.close().await;
}

#[tokio::test]
async fn built_ui_assets_are_served_through_the_dev_router() {
    if crate::ui::UI_ASSETS.is_empty() {
        // CI and package builds build the UI before compiling the service.
        return;
    }
    let Some((asset_path, asset_bytes)) = crate::ui::UI_ASSETS
        .iter()
        .find(|(path, _)| path.starts_with("assets/") && path.ends_with(".js"))
    else {
        panic!("a built UI must include a JavaScript asset");
    };

    assert!(crate::ui::UI_ASSETS.iter().all(|(path, _)| {
        !path.starts_with("server/") && !path.ends_with("/server.js") && *path != "server.js"
    }));

    for kind in [ServerKind::Dev, ServerKind::Cloud] {
        let server = Server::start(kind.clone(), SIGNING_KEY, &[]).await;
        let (status, headers, body) = server
            .call(Method::GET, &format!("/{asset_path}"), &[], "")
            .await;
        assert_eq!(status, StatusCode::OK, "{kind:?} asset route");
        assert_eq!(
            headers[header::CACHE_CONTROL],
            "public, max-age=31536000, immutable"
        );
        assert_eq!(
            headers[header::CONTENT_TYPE],
            "application/javascript; charset=utf-8"
        );
        assert_eq!(body.as_bytes(), *asset_bytes);

        let (status, headers, body) = server
            .call(Method::HEAD, &format!("/{asset_path}"), &[], "")
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            headers[header::CONTENT_LENGTH],
            asset_bytes.len().to_string()
        );
        assert!(body.is_empty());

        let (status, headers, shell) = server.call(Method::GET, "/", &[], "").await;
        assert_eq!(status, StatusCode::OK, "{kind:?} shell route");
        assert_eq!(
            headers[header::CACHE_CONTROL],
            "no-cache, no-store, must-revalidate"
        );
        assert!(shell.starts_with("<!DOCTYPE html>"));

        let (status, _, spa) = server
            .call(Method::GET, "/runs/01ARZ3NDEKTSV4RRFFQ69G5FAV", &[], "")
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(spa, shell);

        let (status, _, _) = server
            .call(Method::GET, "/assets/not-built.js", &[], "")
            .await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        let (status, _, _) = server.call(Method::GET, "/%2e%2e/secret.js", &[], "").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        server.state.close().await;
    }
}

#[tokio::test]
async fn unknown_paths_and_methods() {
    let server = Server::start(ServerKind::Cloud, SIGNING_KEY, &[]).await;
    for (method, uri, expected, text) in [
        (
            Method::GET,
            "/nope",
            StatusCode::NOT_FOUND,
            "404 page not found\n",
        ),
        (
            Method::POST,
            "/e/",
            StatusCode::NOT_FOUND,
            "404 page not found\n",
        ),
        (Method::GET, "/e/key", StatusCode::METHOD_NOT_ALLOWED, ""),
        (Method::POST, "/health", StatusCode::METHOD_NOT_ALLOWED, ""),
    ] {
        let (status, headers, body) = server.call(method, uri, &[], "").await;
        assert_eq!((status, body.as_str()), (expected, text), "{uri}");
        assert_eq!(headers["x-inngest-server-kind"], "cloud", "{uri}");
    }
    server.state.close().await;
}

#[tokio::test]
async fn connect_routes_fail_closed_until_dependencies_are_injected() {
    let server = Server::start(ServerKind::Cloud, SIGNING_KEY, &[]).await;
    let bearer = format!("Bearer {SIGNING_KEY}");
    let (status, _, body) = server
        .call(
            Method::POST,
            "/v0/connect/start",
            &[("authorization", bearer.as_str())],
            "",
        )
        .await;
    assert_eq!(status, StatusCode::NOT_IMPLEMENTED);
    assert!(body.contains("Connect API dependencies are not configured"));
    server.state.close().await;
}

#[tokio::test]
async fn cors_mirrors_the_origin_and_answers_preflights() {
    let server = Server::start(ServerKind::Cloud, SIGNING_KEY, &["key"]).await;
    let origin = ("origin", "https://app.example.com");

    // A preflight carries no credentials and never reaches auth or a handler.
    for uri in ["/fn/register", "/e/key", "/v1/events", "/nope"] {
        let (status, headers, body) = server
            .call(
                Method::OPTIONS,
                uri,
                &[
                    origin,
                    ("access-control-request-method", "POST"),
                    ("access-control-request-headers", "authorization,x-custom"),
                ],
                "",
            )
            .await;
        assert_eq!((status, body.as_str()), (StatusCode::OK, ""), "{uri}");
        assert_eq!(headers[header::ACCESS_CONTROL_ALLOW_ORIGIN], origin.1);
        assert_eq!(
            headers[header::ACCESS_CONTROL_ALLOW_HEADERS],
            "authorization,x-custom"
        );
        assert_eq!(
            headers[header::ACCESS_CONTROL_ALLOW_METHODS],
            "GET,POST,PUT,DELETE,OPTIONS"
        );
        assert_eq!(headers[header::ACCESS_CONTROL_MAX_AGE], "3600");
        assert!(!headers.contains_key(header::ACCESS_CONTROL_ALLOW_CREDENTIALS));
        // Go's cors handler runs before the server kind middleware.
        assert!(!headers.contains_key("x-inngest-server-kind"), "{uri}");
    }

    let (status, headers, _) = server.call(Method::GET, "/health", &[origin], "").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers[header::ACCESS_CONTROL_ALLOW_ORIGIN], origin.1);
    assert_eq!(
        headers[header::ACCESS_CONTROL_EXPOSE_HEADERS],
        "link,mcp-session-id"
    );
    let (_, headers, _) = server.call(Method::GET, "/health", &[], "").await;
    assert!(!headers.contains_key(header::ACCESS_CONTROL_ALLOW_ORIGIN));
    server.state.close().await;
}

#[tokio::test]
async fn signing_key_routes_answer_gos_401() {
    let server = Server::start(ServerKind::Cloud, SIGNING_KEY, &[]).await;
    let routes = [
        (Method::POST, "/fn/register"),
        (Method::POST, "/v1/signals"),
        (Method::DELETE, "/v0/runs/x"),
        (Method::GET, "/v0/runs/x/batch"),
        (Method::GET, "/v0/runs/x/actions"),
        (Method::POST, "/v0/telemetry"),
        (Method::GET, "/v1/events"),
        (Method::GET, "/v1/events/x"),
        (Method::GET, "/v1/events/x/runs"),
        (Method::GET, "/v1/runs/x"),
        (Method::GET, "/v1/runs/x/jobs"),
        (Method::GET, "/v1/functions"),
        (Method::GET, "/v1/apps/x/functions"),
        (Method::GET, "/native/v1/runs/x"),
    ];
    for (method, uri) in routes {
        for authorization in [None, Some("Bearer signkey-test-wrong"), Some("Bearer ")] {
            let headers: Vec<_> = authorization
                .iter()
                .map(|value| ("authorization", *value))
                .collect();
            let (status, headers, body) = server.call(method.clone(), uri, &headers, "").await;
            assert_eq!(
                (status, body.as_str()),
                (StatusCode::UNAUTHORIZED, AUTH_FAILED),
                "{uri} {authorization:?}"
            );
            assert_eq!(headers[header::CONTENT_TYPE], "text/plain; charset=utf-8");
            assert_eq!(headers[header::X_CONTENT_TYPE_OPTIONS], "nosniff");
            assert_eq!(headers["x-inngest-server-kind"], "cloud");
        }
    }
    let bearer = format!("bearer {SIGNING_KEY}");
    let (status, _, _) = server
        .call(
            Method::GET,
            "/v1/functions",
            &[("authorization", &bearer)],
            "",
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    server.state.close().await;
}

#[tokio::test]
async fn run_limit_controls_are_dev_only_signed_and_keep_go_errors() {
    let dev = Server::start(ServerKind::Dev, SIGNING_KEY, &[]).await;
    let bearer = format!("Bearer {SIGNING_KEY}");
    let signed = [("authorization", bearer.as_str())];

    let (status, _, body) = dev
        .call(
            Method::POST,
            "/fn/step-limit?functionId=fn-a&limit=1",
            &[],
            "",
        )
        .await;
    assert_eq!(
        (status, body.as_str()),
        (StatusCode::UNAUTHORIZED, AUTH_FAILED)
    );

    let (status, _, body) = dev
        .call(Method::POST, "/fn/step-limit?functionId=fn-a", &signed, "")
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        body,
        "{\"error\":\"Invalid limit: \",\"data\":null,\"status\":400}\n"
    );
    let (status, _, body) = dev
        .call(
            Method::POST,
            "/fn/state-size-limit?functionId=fn-a&limit=not-an-integer",
            &signed,
            "",
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        body,
        "{\"error\":\"Invalid limit: not-an-integer\",\"data\":null,\"status\":400}\n"
    );

    for (path, remove_path, not_found) in [
        (
            "/fn/step-limit?functionId=fn-a&limit=1",
            "/fn/step-limit?functionId=fn-a",
            "{\"error\":\"No step limit set for function: fn-a\",\"data\":null,\"status\":404}\n",
        ),
        (
            "/fn/state-size-limit?functionId=fn-a&limit=17",
            "/fn/state-size-limit?functionId=fn-a",
            "{\"error\":\"No state size limit set for function: fn-a\",\"data\":null,\"status\":404}\n",
        ),
    ] {
        let (status, _, body) = dev.call(Method::POST, path, &signed, "").await;
        assert_eq!((status, body.as_str()), (StatusCode::OK, ""));
        let (status, _, body) = dev.call(Method::DELETE, remove_path, &signed, "").await;
        assert_eq!((status, body.as_str()), (StatusCode::OK, ""));
        let (status, _, body) = dev.call(Method::DELETE, remove_path, &signed, "").await;
        assert_eq!((status, body.as_str()), (StatusCode::NOT_FOUND, not_found));
    }
    dev.state.close().await;

    let cloud = Server::start(ServerKind::Cloud, SIGNING_KEY, &[]).await;
    let (status, _, body) = cloud
        .call(
            Method::POST,
            "/fn/step-limit?functionId=fn-a&limit=1",
            &signed,
            "",
        )
        .await;
    assert_eq!(
        (status, body.as_str()),
        (StatusCode::NOT_FOUND, "404 page not found\n")
    );
    cloud.state.close().await;
}

#[tokio::test]
async fn a_dev_server_without_keys_needs_no_auth_and_takes_any_event_key() {
    let server = Server::start(ServerKind::Dev, "", &[]).await;
    let (status, _, _) = server.call(Method::GET, "/v1/functions", &[], "").await;
    assert_eq!(status, StatusCode::OK);
    let (status, _, body) = server.call(Method::POST, "/e/anything", &[], EVENT).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    server.state.close().await;
}

#[tokio::test]
async fn event_key_errors_follow_require_keys() {
    let cases: [KeyCase; 6] = [
        (
            ServerKind::Cloud,
            &[],
            "key",
            StatusCode::SERVICE_UNAVAILABLE,
            Some(NO_KEYS),
        ),
        (
            ServerKind::Cloud,
            &["key"],
            "other",
            StatusCode::UNAUTHORIZED,
            Some(UNKNOWN_KEY),
        ),
        (
            ServerKind::Cloud,
            &["a", "key"],
            "key",
            StatusCode::OK,
            None,
        ),
        (ServerKind::Dev, &[], "key", StatusCode::OK, None),
        (
            ServerKind::Dev,
            &["key"],
            "other",
            StatusCode::UNAUTHORIZED,
            Some(UNKNOWN_KEY),
        ),
        (ServerKind::Dev, &["key"], "key", StatusCode::OK, None),
    ];
    for (kind, keys, key, expected, error) in cases {
        let server = Server::start(kind, SIGNING_KEY, keys).await;
        let (status, headers, body) = server
            .call(Method::POST, &format!("/e/{key}"), &[], EVENT)
            .await;
        assert_eq!(status, expected, "{kind:?} {keys:?} {key} {body}");
        if let Some(error) = error {
            assert_eq!(headers[header::CONTENT_TYPE], "application/json");
            assert_eq!(body, error);
            // Go checks the key before it reads the body.
            let (status, _, body) = server
                .call(Method::POST, &format!("/e/{key}"), &[], "not json")
                .await;
            assert_eq!((status, body.as_str()), (expected, error));
        }
        server.state.close().await;
    }
}

/// Go checks the event key before it reads the body, so an unknown sender
/// cannot make the server buffer one. No body byte is ever sent here.
#[tokio::test]
async fn an_unknown_event_key_is_refused_before_the_body() {
    let server = Server::start(ServerKind::Cloud, SIGNING_KEY, &["key"]).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let router = server.state.router();
    let task = tokio::spawn(async move { axum::serve(listener, router).await });
    let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
    stream
        .write_all(b"POST /e/wrong HTTP/1.1\r\nhost: x\r\ncontent-length: 1048576\r\n\r\n")
        .await
        .unwrap();
    let mut reply = [0_u8; 12];
    tokio::time::timeout(Duration::from_secs(5), stream.read_exact(&mut reply))
        .await
        .expect("answered without the body")
        .unwrap();
    assert_eq!(&reply, b"HTTP/1.1 401");
    task.abort();
    server.state.close().await;
}
