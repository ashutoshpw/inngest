//! Go `pkg/devserver/api_test.go`, over HTTP. Not ported here: the semaphore
//! case (function concurrency semaphores are refused), the `UpsertApp`
//! placeholder case (no URL polling yet) and the `/dev` endpoint cases.
use axum::{
    body::{Body, to_bytes},
    http::{Method, Request, StatusCode},
};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use tempfile::TempDir;
use tower::ServiceExt;

use super::{BLOCKED_SDK_CODE, blocked_sdk_version, deterministic_go_uuid};
use crate::{
    AppState, Config, ServerKind,
    tests::{SIGNING_KEY, TestValkey, VALKEY_PASSWORD},
};

const URL: &str = "http://localhost:3000/api/inngest";

struct Server {
    state: AppState,
    _valkey: TestValkey,
    _directory: TempDir,
}

impl Server {
    async fn start() -> Self {
        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let state = AppState::open(&Config {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            server_kind: ServerKind::Cloud,
            sqlite_path: directory.path().join("sync.sqlite"),
            signing_key: SIGNING_KEY.to_owned(),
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

    async fn call(
        &self,
        method: Method,
        uri: &str,
        server_kind: Option<&str>,
        body: &str,
    ) -> (StatusCode, String) {
        let mut request = Request::builder()
            .method(method)
            .uri(uri)
            .header("authorization", format!("Bearer {SIGNING_KEY}"));
        if let Some(kind) = server_kind {
            request = request.header("X-Inngest-Expected-Server-Kind", kind);
        }
        let request = request.body(Body::from(body.to_owned())).unwrap();
        let response = self.state.router().oneshot(request).await.unwrap();
        let status = response.status();
        let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
        (status, String::from_utf8(body.to_vec()).unwrap())
    }

    async fn register(&self, request: &Value) -> (StatusCode, Value) {
        let (status, body) = self
            .call(Method::POST, "/fn/register", None, &request.to_string())
            .await;
        (status, serde_json::from_str(&body).unwrap())
    }

    /// Registers and returns whether anything was modified.
    async fn synced(&self, request: &Value) -> bool {
        let (status, reply) = self.register(request).await;
        assert_eq!(status, StatusCode::OK, "{reply}");
        assert_eq!(reply["ok"], true);
        reply["modified"].as_bool().unwrap()
    }

    /// Go `GetAllApps`: ID, name and error of every active app.
    async fn apps(&self) -> Vec<(String, String, Option<String>)> {
        sqlx::query_as("SELECT id, name, error FROM apps WHERE archived_at IS NULL ORDER BY name")
            .fetch_all(&self.state.db)
            .await
            .unwrap()
    }

    /// The active functions' ID, name and version.
    async fn functions(&self) -> Vec<(String, String, i64)> {
        sqlx::query_as(
            "SELECT id, name, json_extract(config, '$.fv') FROM functions
             WHERE archived_at IS NULL ORDER BY name",
        )
        .fetch_all(&self.state.db)
        .await
        .unwrap()
    }

    async fn versions(&self) -> BTreeMap<String, i64> {
        self.functions()
            .await
            .into_iter()
            .map(|(_, name, version)| (name, version))
            .collect()
    }

    async fn metadata(&self) -> Value {
        let metadata: String = sqlx::query_scalar("SELECT metadata FROM apps WHERE name <> ''")
            .fetch_one(&self.state.db)
            .await
            .unwrap();
        let metadata: Value = serde_json::from_str(&metadata).unwrap();
        metadata["featureObservations"]
            .as_str()
            .map_or(Value::Null, |text| serde_json::from_str(text).unwrap())
    }

    /// Go `UpsertApp` of a row keyed by URL.
    async fn insert_app(&self, id: &str, name: &str, url: &str) {
        sqlx::query(
            "INSERT INTO apps (id, name, sdk_language, sdk_version, status, error, checksum, url)
             VALUES (?, ?, '', '', '', 'unreachable', '', ?)
             ON CONFLICT(id) DO UPDATE SET error = excluded.error, archived_at = NULL",
        )
        .bind(id)
        .bind(name)
        .bind(url)
        .execute(&self.state.db)
        .await
        .unwrap();
    }

    async fn insert_function(&self, id: &str, app_id: &str) {
        sqlx::query(
            "INSERT INTO functions (id, app_id, name, slug, config)
             VALUES (?, ?, 'Test Function', 'test-function', '{}')",
        )
        .bind(id)
        .bind(app_id)
        .execute(&self.state.db)
        .await
        .unwrap();
    }
}

fn function(number: u8) -> Value {
    json!({
        "id": format!("test-function-{number}"),
        "name": format!("Test Function {number}"),
        "triggers": [{"event": "test/event"}],
        "steps": {"step-1": {"id": "step-1", "name": "test step", "runtime": {"url": URL}}}
    })
}

fn request(functions: &[Value]) -> Value {
    json!({"url": URL, "appName": "my-app", "v": "1", "functions": functions})
}

fn single() -> Value {
    let mut only = function(1);
    only["id"] = json!("test-function");
    request(&[only])
}

#[tokio::test]
async fn function_versions_follow_go() {
    let server = Server::start().await;
    let (one, two) = (function(1), function(2));
    let version = |pairs: &[(u8, i64)]| -> BTreeMap<String, i64> {
        pairs
            .iter()
            .map(|(number, version)| (format!("Test Function {number}"), *version))
            .collect()
    };

    assert!(server.synced(&request(std::slice::from_ref(&one))).await);
    assert_eq!(server.versions().await, version(&[(1, 1)]));
    // The same request changes nothing.
    assert!(!server.synced(&request(std::slice::from_ref(&one))).await);
    assert_eq!(server.versions().await, version(&[(1, 1)]));
    // Unknown fields and the request's headers are not part of the checksum.
    let mut same = request(std::slice::from_ref(&one));
    same["headers"] = json!({"env": "staging"});
    same["unknown"] = json!(true);
    same["url"] = json!(format!("{URL}?deployId=abc"));
    assert!(!server.synced(&same).await);

    let mut changed = one.clone();
    for (minutes, expected) in (2..=5).zip(2..) {
        changed["timeouts"] = json!({"start": format!("{minutes}m")});
        assert!(
            server
                .synced(&request(std::slice::from_ref(&changed)))
                .await
        );
        assert_eq!(server.versions().await, version(&[(1, expected)]));
    }

    // A new function starts at 1; every other one is bumped with each sync.
    assert!(
        server
            .synced(&request(&[changed.clone(), two.clone()]))
            .await
    );
    assert_eq!(server.versions().await, version(&[(1, 6), (2, 1)]));
    assert!(server.synced(&request(&[two])).await);
    assert_eq!(server.versions().await, version(&[(2, 2)]));
    server.state.close().await;
}

#[tokio::test]
async fn feature_observations_are_stored_without_a_new_sync() {
    let server = Server::start().await;
    let observed = |reason: u8| json!({"aiMetadataExtraction": {"readinessReason": reason, "otelSetup": {"providerSource": 1}}});
    let mut registration = single();
    assert!(server.synced(&registration).await);
    assert_eq!(server.metadata().await, Value::Null);
    for reason in [3, 1] {
        registration["featureObservations"] = observed(reason);
        assert!(!server.synced(&registration).await);
        assert_eq!(server.metadata().await, observed(reason));
    }
    registration["featureObservations"] = json!({"extendedTraces": {"readinessReason": 4}});
    assert!(!server.synced(&registration).await);
    assert_eq!(
        server.metadata().await,
        json!({"extendedTraces": {"readinessReason": 4}})
    );
    assert_eq!(server.functions().await[0].2, 1);
    server.state.close().await;
}

#[tokio::test]
async fn blocked_sdk_versions_are_refused_and_recorded() {
    let server = Server::start().await;
    let mut registration = single();
    registration["sdk"] = json!("js:v3.35.0");
    let refused = concat!(
        r#"{"code":"sdk_version_denied","error":"App sync was blocked because this application is using an Inngest JavaScript SDK with a known security vulnerability. Please upgrade to v3.54.0 or later. See more information: https://www.inngest.com/blog/cve-2026-42047","data":null,"status":400}"#,
        "\n"
    );
    let reply = server
        .call(
            Method::POST,
            "/fn/register",
            None,
            &registration.to_string(),
        )
        .await;
    assert_eq!(reply, (StatusCode::BAD_REQUEST, refused.to_owned()));
    let apps = server.apps().await;
    assert_eq!(apps[0].2.as_deref(), Some(BLOCKED_SDK_CODE));
    assert!(server.functions().await.is_empty());

    // The check runs before the unchanged-checksum short circuit.
    sqlx::query("UPDATE apps SET error = NULL")
        .execute(&server.state.db)
        .await
        .unwrap();
    assert_eq!(
        server.register(&registration).await.0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(server.apps().await[0].2.as_deref(), Some(BLOCKED_SDK_CODE));

    // An upgrade clears the error.
    registration["sdk"] = json!("js:v3.54.0");
    assert!(server.synced(&registration).await);
    assert_eq!(server.apps().await[0].2, None);
    server.state.close().await;
}

#[test]
fn blocked_sdk_version_range() {
    for (language, version, blocked) in [
        ("js", "v3.22.0", true),
        ("inngest-js", "3.53.1", true),
        (" js", "v3.25", true),
        ("js", "v3.53.1-beta.1", true),
        ("js", "v3.22.0-beta.1", false),
        ("js", "v3.21.9", false),
        ("js", "v3.54.0", false),
        ("js", "v3", false),
        ("js", "vv3.30.0", false),
        ("js", "latest", false),
        ("py", "v3.30.0", false),
        ("", "", false),
    ] {
        assert_eq!(
            blocked_sdk_version(language, version),
            blocked,
            "{language}:{version}"
        );
    }
}

#[tokio::test]
async fn cron_jitter_is_synced_with_each_version() {
    let server = Server::start().await;
    let mut cron = function(1);
    for (jitter, version) in [("5m", 1), ("1m", 2)] {
        cron["triggers"] = json!([{"cron": "0 * * * *", "jitter": jitter}]);
        assert!(server.synced(&request(std::slice::from_ref(&cron))).await);
        let schedules: Vec<(String, i64)> =
            sqlx::query_as("SELECT expression, function_version FROM native_cron_schedules")
                .fetch_all(&server.state.db)
                .await
                .unwrap();
        assert_eq!(schedules, [("0 * * * *".to_owned(), version)]);
        let stored: String = sqlx::query_scalar(
            "SELECT json_extract(config, '$.triggers[0].jitter') FROM functions",
        )
        .fetch_one(&server.state.db)
        .await
        .unwrap();
        assert_eq!(stored, jitter);
    }
    server.state.close().await;
}

#[tokio::test]
async fn placeholders_are_removed_even_when_nothing_changed() {
    let server = Server::start().await;
    let placeholder = deterministic_go_uuid(URL);
    // Added by URL before the first registration (Go's `-u` polling).
    server.insert_app(&placeholder, "", URL).await;
    assert!(server.synced(&single()).await);
    assert_eq!(server.apps().await.len(), 1);
    // Added again afterwards: the unchanged checksum must not skip the cleanup.
    server.insert_app(&placeholder, "", URL).await;
    assert_eq!(server.apps().await.len(), 2);
    assert!(!server.synced(&single()).await);
    let apps = server.apps().await;
    assert_eq!(apps.len(), 1);
    assert_eq!(apps[0].1, "my-app");
    server.state.close().await;
}

#[tokio::test]
async fn default_ports_and_url_changes_keep_one_app() {
    let server = Server::start().await;
    let url = "http://myhost/api/inngest";
    server
        .insert_app(&deterministic_go_uuid(url), "", url)
        .await;
    let mut registration = single();
    registration["url"] = json!("http://myhost:80/api/inngest");
    assert!(server.synced(&registration).await);
    assert_eq!(server.apps().await.len(), 1);

    let original = server.functions().await;
    registration["url"] = json!("http://localhost:3001/api/inngest");
    registration["functions"][0]["steps"]["step-1"]["runtime"]["url"] = registration["url"].clone();
    assert!(server.synced(&registration).await);
    let apps = server.apps().await;
    assert_eq!(apps.len(), 1);
    assert_eq!(apps[0].0, deterministic_go_uuid("my-app"));
    // The function is known by its slug, not by the URL it is derived from.
    assert_eq!(server.functions().await[0].0, original[0].0);
    server.state.close().await;
}

#[tokio::test]
async fn legacy_url_keyed_apps_are_adopted() {
    // Named as v1.13 left it, and with the name blanked by a later upsert.
    for name in ["my-app", ""] {
        let server = Server::start().await;
        let legacy = deterministic_go_uuid(URL);
        server.insert_app(&legacy, name, URL).await;
        server.insert_function("legacy-function", &legacy).await;
        assert!(server.synced(&single()).await);
        let apps = server.apps().await;
        assert_eq!(apps, [(legacy, "my-app".to_owned(), None)]);
        let functions = server.functions().await;
        assert_eq!(functions.len(), 1);
        assert_eq!(functions[0].0, "legacy-function");
        server.state.close().await;
    }
}

#[tokio::test]
async fn removed_apps_are_revived_by_the_next_sync() {
    let server = Server::start().await;
    let mut registration = single();
    registration["functions"][0]["triggers"] = json!([{"cron": "0 * * * *"}]);
    assert!(server.synced(&registration).await);
    let (app, function) = (server.apps().await, server.functions().await);
    assert_eq!(app[0].0, deterministic_go_uuid("my-app"));

    let missing = server
        .call(Method::DELETE, "/fn/remove?url=http://nowhere/", None, "")
        .await;
    assert_eq!(
        missing,
        (
            StatusCode::NOT_FOUND,
            "{\"error\":\"App not found: http://nowhere/\",\"data\":null,\"status\":404}\n"
                .to_owned()
        )
    );
    let removed = server
        .call(Method::DELETE, &format!("/fn/remove?url={URL}"), None, "")
        .await;
    assert_eq!(removed, (StatusCode::OK, String::new()));
    assert!(server.apps().await.is_empty());
    assert!(server.functions().await.is_empty());
    let schedules: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM native_cron_schedules")
        .fetch_one(&server.state.db)
        .await
        .unwrap();
    assert_eq!(schedules, 0);

    assert!(server.synced(&registration).await);
    assert_eq!(server.apps().await[0].0, app[0].0);
    let revived = server.functions().await;
    assert_eq!((&revived[0].0, revived[0].2), (&function[0].0, 2));
    server.state.close().await;
}

#[tokio::test]
async fn removal_normalizes_the_url_as_registration_does() {
    let server = Server::start().await;
    let mut registration = single();
    registration["url"] = json!("http://127.0.0.1:3000/api/inngest");
    // Each spells the stored `http://localhost:3000/api/inngest` differently.
    for url in [
        "http://127.0.0.1:3000/api/inngest",
        "http://0.0.0.0:3000/api/inngest",
        "http://localhost:3000/api/inngest%3FdeployId%3Dabc%26probe%3Dtrust",
    ] {
        assert!(server.synced(&registration).await);
        let removed = server
            .call(Method::DELETE, &format!("/fn/remove?url={url}"), None, "")
            .await;
        assert_eq!(removed, (StatusCode::OK, String::new()), "{url}");
        assert!(server.apps().await.is_empty(), "{url}");
        assert!(server.functions().await.is_empty(), "{url}");
    }

    registration["url"] = json!("http://example.com/api/inngest");
    assert!(server.synced(&registration).await);
    let removed = server
        .call(
            Method::DELETE,
            "/fn/remove?url=http://example.com:80/api/inngest",
            None,
            "",
        )
        .await;
    assert_eq!(removed, (StatusCode::OK, String::new()));
    assert!(server.apps().await.is_empty());
    server.state.close().await;
}

#[tokio::test]
async fn invalid_functions_are_recorded_on_the_app() {
    let server = Server::start().await;
    assert!(server.synced(&single()).await);
    let mut invalid = single();
    invalid["functions"][0]["triggers"] = json!([]);
    invalid["functions"][0]["name"] = json!("");
    let reply = server
        .call(Method::POST, "/fn/register", None, &invalid.to_string())
        .await;
    assert_eq!(
        reply,
        (
            StatusCode::BAD_REQUEST,
            "{\"error\":\"At least one function is invalid\",\"data\":null,\"status\":400}\n"
                .to_owned()
        )
    );
    let error = server.apps().await[0].2.clone().unwrap();
    assert!(error.contains(" errors occurred: * "), "{error}");
    assert!(error.contains("A function name is required"), "{error}");
    assert_eq!(server.functions().await[0].2, 1);
    // The valid request again: its checksum is no longer the app's.
    assert!(server.synced(&single()).await);
    assert_eq!(server.apps().await[0].2, None);
    server.state.close().await;
}

#[tokio::test]
async fn an_app_without_functions_is_marked() {
    let server = Server::start().await;
    let empty = request(&[]);
    for _ in 0..2 {
        assert!(server.synced(&empty).await);
        assert_eq!(
            server.apps().await[0].2.as_deref(),
            Some("No functions registered within your app")
        );
    }
    // Removing the last function is not an error.
    assert!(server.synced(&single()).await);
    assert!(server.synced(&empty).await);
    assert_eq!(server.apps().await[0].2, None);
    server.state.close().await;
}

#[tokio::test]
async fn refusals_before_the_sync_write_nothing() {
    let server = Server::start().await;
    let body = single().to_string();
    let kind = server
        .call(Method::POST, "/fn/register", Some("dev"), &body)
        .await;
    assert_eq!(
        kind,
        (
            StatusCode::BAD_REQUEST,
            "{\"error\":\"Expected server kind cloud, got dev\"}\n".to_owned()
        )
    );
    let (status, reply) = server.call(Method::POST, "/fn/register", None, "[").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        reply.starts_with("{\"error\":\"Invalid request: "),
        "{reply}"
    );
    let nameless = server.call(Method::POST, "/fn/register", None, "{}").await;
    assert_eq!(
        nameless,
        (
            StatusCode::BAD_REQUEST,
            "{\"error\":\"App ID required\",\"data\":null,\"status\":400}\n".to_owned()
        )
    );
    assert!(server.apps().await.is_empty());
    let (status, _) = server
        .call(Method::POST, "/fn/register", Some("cloud"), &body)
        .await;
    assert_eq!(status, StatusCode::OK);
    server.state.close().await;
}
