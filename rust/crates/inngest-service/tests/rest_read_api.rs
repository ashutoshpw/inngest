//! The REST read API (Go `pkg/api/apiv1` events, runs, run jobs) over real
//! HTTP against a running service with a stub SDK: the JSON shapes are the
//! ones of Go's `cqrs.Event`, `cqrs.FunctionRun`, `queue.JobResponse` and
//! `cqrs.Function`, wrapped in `apiv1.Response`.
use axum::{Router, http::HeaderMap, routing::post};
use inngest_service::{Config, ServiceSession, ShutdownContext, ValkeyConfig};
use sdk_transport::sdk_http::AddressPolicy;
use serde_json::{Value, json};
use sqlx::sqlite::SqlitePoolOptions;
use std::{collections::BTreeSet, net::SocketAddr, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
mod support;
use support::Store;

const SIGNING_KEY: &str = "signkey-test-service";

struct Reply {
    status: u16,
    headers: String,
    body: Value,
    text: String,
}

async fn request(addr: SocketAddr, method: &str, path: &str, auth: bool, body: &Value) -> Reply {
    let body = body.to_string();
    let authorization = if auth {
        format!("Authorization: Bearer {SIGNING_KEY}\r\n")
    } else {
        String::new()
    };
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\n{authorization}Content-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    Reply {
        status: head.split(' ').nth(1).unwrap().parse().unwrap(),
        headers: head.to_ascii_lowercase(),
        body: serde_json::from_str(body).unwrap_or(Value::Null),
        text: body.to_owned(),
    }
}

async fn get(addr: SocketAddr, path: &str) -> Reply {
    request(addr, "GET", path, true, &Value::Null).await
}

fn keys(value: &Value) -> BTreeSet<&str> {
    value
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect()
}

fn set<const N: usize>(names: [&'static str; N]) -> BTreeSet<&'static str> {
    names.into_iter().collect()
}

struct Service {
    addr: SocketAddr,
    pool: sqlx::SqlitePool,
    stop: tokio::sync::oneshot::Sender<()>,
    service: tokio::task::JoinHandle<Result<(), String>>,
    store: Store,
    _dir: tempfile::TempDir,
}

impl Service {
    /// Starts the service and registers "svc-function" (app "svc") against the
    /// stub SDK, which answers every call with `status` and `reply`.
    async fn start(status: u16, reply: &'static str) -> Self {
        let stub = Router::new().route(
            "/serve",
            post(move |_headers: HeaderMap| async move {
                (
                    axum::http::StatusCode::from_u16(status).unwrap(),
                    [
                        ("x-inngest-sdk", "js:v3.0.0"),
                        ("x-inngest-req-version", "1"),
                    ],
                    reply,
                )
            }),
        );
        let sdk_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let sdk_addr = sdk_listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(sdk_listener, stub).await.unwrap() });

        let store = Store::start().await;
        let dir = tempfile::tempdir().unwrap();
        let sqlite = dir.path().join("state.sqlite");
        let config = Config {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            server_kind: inngest_service::ServerKind::Cloud,
            sqlite_path: sqlite.clone(),
            signing_key: SIGNING_KEY.into(),
            event_keys: vec!["event-key".into()],
            valkey: ValkeyConfig {
                host: "127.0.0.1".into(),
                port: store.config.address.port(),
                username: None,
                password: store.config.password.clone(),
                connect_timeout: Duration::from_millis(500),
                command_timeout: Duration::from_millis(500),
                uri: None,
            },
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut session = ServiceSession::new(ShutdownContext::new());
        assert!(
            session
                .initialize(&config, std::future::pending())
                .await
                .unwrap()
        );
        session.start_dispatcher();
        session
            .start_worker(&config, AddressPolicy::AllowLoopback)
            .unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let service = tokio::spawn(async move {
            session
                .serve(listener, async move {
                    let _ = stopped.await;
                })
                .await
                .unwrap();
            session.close().await
        });
        let url = format!("http://{sdk_addr}/serve");
        let registered = request(
            addr,
            "POST",
            "/fn/register",
            true,
            &json!({"v":"1", "url":url, "deployType":"ping", "sdk":"js:v3.0.0", "framework":"test", "appName":"svc",
                "functions":[{"id":"svc-function", "name":"Svc Function", "triggers":[{"event":"svc/event"}],
                    "steps":{"step":{"id":"step", "name":"step", "runtime":{"url":url}}}}],
                "headers":{}, "capabilities":{}}),
        )
        .await;
        assert_eq!(registered.status, 200);
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect(&format!("sqlite://{}", sqlite.display()))
            .await
            .unwrap();
        Self {
            addr,
            pool,
            stop,
            service,
            store,
            _dir: dir,
        }
    }

    async fn send(&self, event: Value) {
        let reply = request(self.addr, "POST", "/e/event-key", true, &event).await;
        assert_eq!(reply.status, 200, "{}", reply.body);
    }

    async fn wait_runs(&self, event_id: &str, status: &str) -> Value {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            let reply = get(self.addr, &format!("/v1/events/{event_id}/runs")).await;
            if reply.status == 200 && reply.body["data"][0]["status"] == status {
                return reply.body;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "run never reached {status}: {}",
                reply.body
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn shutdown(self) {
        self.stop.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), self.service)
            .await
            .expect("shutdown must stop the worker")
            .unwrap()
            .unwrap();
    }
}

fn assert_rfc3339(value: &Value) {
    chrono::DateTime::parse_from_rfc3339(value.as_str().unwrap())
        .unwrap_or_else(|error| panic!("{value} is not RFC 3339: {error}"));
}

#[tokio::test]
async fn events_runs_and_functions_are_readable() {
    let service = Service::start(200, r#"{"hello":"world"}"#).await;
    let addr = service.addr;

    // apiv1 routes sit behind Go's authn.SigningKeyMiddleware, which answers in
    // plain text before any apiv1 handler runs.
    let denied = request(addr, "GET", "/v1/events", false, &Value::Null).await;
    assert_eq!(denied.status, 401);
    assert_eq!(denied.body, Value::Null);
    assert!(
        denied
            .headers
            .contains("content-type: text/plain; charset=utf-8")
    );

    let empty = get(addr, "/v1/events").await;
    assert_eq!(empty.status, 200);
    assert_eq!(empty.body["data"], json!([]));
    assert_rfc3339(&empty.body["metadata"]["fetched_at"]);
    // Go does not cache the event list.
    assert!(empty.body["metadata"].get("cached_until").is_none());
    assert!(!empty.headers.contains("cache-control"));

    for id in ["evt-1", "evt-2", "evt-3"] {
        service
            .send(
                json!({"id": id, "name": "svc/event", "data": {"b": 2, "a": {"z": 1}},
                "user": {"x": "y"}, "v": "2024-01-01"}),
            )
            .await;
    }
    // An internal event is stored but not listed (Go: IncludeInternalEvents).
    sqlx::query(
        "INSERT INTO events (internal_id, event_id, event_name, event_data, event_user, event_ts)
         VALUES (zeroblob(16), 'internal', 'inngest/function.finished', '{}', '{}', CURRENT_TIMESTAMP)",
    )
    .execute(&service.pool)
    .await
    .unwrap();
    service
        .send(json!({"id": "other", "name": "other/event", "data": {}}))
        .await;

    let list = get(addr, "/v1/events?limit=100").await;
    assert_eq!(list.status, 200);
    let events = list.body["data"].as_array().unwrap();
    assert_eq!(events.len(), 4);
    // Newest first by internal ID.
    let ids: Vec<&str> = events
        .iter()
        .map(|event| event["internal_id"].as_str().unwrap())
        .collect();
    assert!(ids.windows(2).all(|pair| pair[0] > pair[1]), "{ids:?}");
    assert!(
        events
            .iter()
            .all(|event| event["name"] != "inngest/function.finished")
    );
    let event = events.iter().find(|e| e["id"] == "evt-1").unwrap();
    // Go cqrs.Event field set; the user and version are present here.
    assert_eq!(
        keys(event),
        set([
            "internal_id",
            "account_id",
            "environment_id",
            "source",
            "source_id",
            "received_at",
            "id",
            "name",
            "data",
            "user",
            "ts",
            "v"
        ])
    );
    assert_eq!(event["name"], "svc/event");
    assert_eq!(event["data"], json!({"a": {"z": 1}, "b": 2}));
    assert_eq!(event["user"], json!({"x": "y"}));
    assert_eq!(event["v"], "2024-01-01");
    assert_eq!(event["source"], "");
    assert_eq!(event["source_id"], Value::Null);
    assert_eq!(event["account_id"], "00000000-0000-0000-0000-000000000000");
    assert!(event["ts"].as_i64().unwrap() > 1_700_000_000_000);
    assert_rfc3339(&event["received_at"]);
    assert_eq!(event["internal_id"].as_str().unwrap().len(), 26);

    // Filter by name, then limit and cursor pagination.
    let named = get(addr, "/v1/events?name=other/event").await;
    assert_eq!(named.body["data"].as_array().unwrap().len(), 1);
    let page = get(addr, "/v1/events?limit=2").await;
    let page_events = page.body["data"].as_array().unwrap();
    assert_eq!(page_events.len(), 2);
    let cursor = page_events[1]["internal_id"].as_str().unwrap();
    let rest = get(addr, &format!("/v1/events?limit=2&cursor={cursor}")).await;
    let rest_events = rest.body["data"].as_array().unwrap();
    assert_eq!(rest_events.len(), 2);
    assert!(
        rest_events
            .iter()
            .all(|e| e["internal_id"].as_str().unwrap() < cursor)
    );
    // A time window with no events, and the Go error messages.
    let none = get(addr, "/v1/events?received_before=2000-01-01T00:00:00Z").await;
    assert_eq!(none.body["data"], json!([]));
    let bad_cursor = get(addr, "/v1/events?cursor=nope").await;
    assert_eq!(bad_cursor.status, 400);
    assert_eq!(
        bad_cursor.body,
        json!({"error": "Invalid cursor query parameter", "data": null, "status": 400})
    );
    let bad_before = get(addr, "/v1/events?received_before=yesterday").await;
    assert_eq!(bad_before.status, 400);
    assert_eq!(
        bad_before.body["error"],
        "Invalid received_after query parameter"
    );

    // GET /v1/events/{id}: cached 5s.
    let internal = event["internal_id"].as_str().unwrap();
    let single = get(addr, &format!("/v1/events/{internal}")).await;
    assert_eq!(single.status, 200);
    assert_eq!(single.body["data"], *event);
    assert!(single.headers.contains("cache-control: private, max-age=5"));
    assert_rfc3339(&single.body["metadata"]["cached_until"]);
    let missing = get(addr, "/v1/events/01ARZ3NDEKTSV4RRFFQ69G5FAV").await;
    assert_eq!(missing.status, 404);
    assert_eq!(
        missing.body,
        json!({"error": "Event not found", "data": null, "status": 404})
    );
    let invalid = get(addr, "/v1/events/not-an-id").await;
    assert_eq!(invalid.status, 400);
    assert_eq!(invalid.body["error"], "Invalid event ID: not-an-id");

    // GET /v1/events/{id}/runs: the run completed with the function output.
    let runs = service.wait_runs(internal, "Completed").await;
    let run = &runs["data"][0];
    assert_eq!(
        keys(run),
        set([
            "run_id",
            "run_started_at",
            "function_id",
            "function_version",
            "environment_id",
            "event_id",
            "status",
            "ended_at",
            "output"
        ])
    );
    assert_eq!(run["event_id"], internal);
    assert_eq!(run["output"], json!({"hello": "world"}));
    assert_eq!(run["function_version"], 1);
    assert_rfc3339(&run["run_started_at"]);
    assert_rfc3339(&run["ended_at"]);
    assert_rfc3339(&runs["metadata"]["cached_until"]);
    // An event that started no run has none.
    let no_runs = get(addr, &format!("/v1/events/{}/runs", other_event_id(events))).await;
    assert_eq!(no_runs.body["data"], json!([]));

    // GET /v1/runs/{id} is the same run, cached 3s.
    let run_id = run["run_id"].as_str().unwrap();
    let single_run = get(addr, &format!("/v1/runs/{run_id}")).await;
    assert_eq!(single_run.status, 200);
    assert_eq!(single_run.body["data"], *run);
    assert!(single_run.headers.contains("max-age=3"));
    // Go answers 500, not 404, when a run cannot be loaded.
    let unknown = get(addr, "/v1/runs/01ARZ3NDEKTSV4RRFFQ69G5FAV").await;
    assert_eq!(unknown.status, 500);
    assert_eq!(
        unknown.body["error"],
        "Unable to load function run: 01ARZ3NDEKTSV4RRFFQ69G5FAV"
    );
    assert_eq!(get(addr, "/v1/runs/zzz").await.status, 400);

    // A finished run has no queued jobs (Go: an empty list, not null).
    let jobs = get(addr, &format!("/v1/runs/{run_id}/jobs")).await;
    assert_eq!(jobs.status, 200);
    assert_eq!(jobs.body["data"], json!([]));
    assert!(jobs.headers.contains("max-age=5"));

    // GET /v1/functions: cqrs.Function with the registered config.
    let functions = get(addr, "/v1/functions").await;
    assert_eq!(functions.status, 200);
    let functions = functions.body.as_array().unwrap();
    assert_eq!(functions.len(), 1);
    let function = &functions[0];
    assert_eq!(
        keys(function),
        set([
            "internal_id",
            "env_id",
            "app_id",
            "id",
            "name",
            "config",
            "created_at",
            "archived_at"
        ])
    );
    assert_eq!(function["name"], "Svc Function");
    assert_eq!(function["id"], "svc-function");
    assert_eq!(function["archived_at"], "0001-01-01T00:00:00Z");
    assert_eq!(function["internal_id"], run["function_id"]);
    assert_rfc3339(&function["created_at"]);
    assert!(function["config"].is_object());

    service.shutdown().await;
}

fn other_event_id(events: &[Value]) -> &str {
    events
        .iter()
        .find(|event| event["name"] == "other/event")
        .unwrap()["internal_id"]
        .as_str()
        .unwrap()
}

/// `step.sleep("nap", "1h")`: the run waits with its resume edge queued.
const SLEEP_ONE_HOUR: &str = r#"[{"id":"1bf3a0f1c5e2e7d4a9c85d1b6a3e9d2f7c4b8a0e","op":"Sleep","name":"1h","displayName":"nap","userland":{"id":"nap"}}]"#;

#[tokio::test]
async fn sleeping_run_lists_its_queued_job() {
    let service = Service::start(206, SLEEP_ONE_HOUR).await;
    let addr = service.addr;
    service
        .send(json!({"id": "evt-1", "name": "svc/event", "data": {}}))
        .await;
    let event = get(addr, "/v1/events").await.body["data"][0].clone();
    let internal = event["internal_id"].as_str().unwrap();

    // The run has not ended: Running, no end time and no output.
    let runs = service.wait_runs(internal, "Running").await;
    let run = &runs["data"][0];
    assert_eq!(run["ended_at"], Value::Null);
    assert!(run.get("output").is_none());
    let run_id = run["run_id"].as_str().unwrap().to_owned();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let jobs = loop {
        let reply = get(addr, &format!("/v1/runs/{run_id}/jobs")).await;
        assert_eq!(reply.status, 200, "{}", reply.body);
        let jobs = reply.body["data"].as_array().unwrap().clone();
        // Wait until the sleep edge replaced the start job.
        if jobs.iter().any(|job| {
            job["kind"] == "sleep"
                && job["Raw"]["data"]["kind"] == "sleep"
                && job["at"].as_str().is_some_and(|at| {
                    chrono::DateTime::parse_from_rfc3339(at)
                        .unwrap()
                        .timestamp()
                        > chrono::Utc::now().timestamp() + 3_000
                })
        }) {
            break jobs;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "sleep job never queued: {jobs:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(jobs.len(), 1);
    let job = &jobs[0];
    // Go queue.JobResponse: JobID and Raw carry no JSON tag.
    assert_eq!(
        keys(job),
        set(["JobID", "at", "position", "kind", "attempt", "Raw"])
    );
    assert_eq!(job["kind"], "sleep");
    assert_eq!(job["Raw"]["data"]["kind"], "sleep");
    assert_eq!(job["attempt"], 0);
    assert_eq!(job["JobID"], job["Raw"]["id"]);
    assert_eq!(
        job["Raw"]["data"]["identifier"]["runID"], run_id,
        "the raw queue item is the run's"
    );
    assert!(job["position"].as_i64().unwrap() >= 0);

    service.shutdown().await;
}

/// Go coreapi `/v0/runs/{id}`: the state an SDK fetches for a `use_api`
/// request, and the legacy cancel.
#[tokio::test]
async fn v0_run_routes_serve_live_state() {
    let service = Service::start(206, SLEEP_ONE_HOUR).await;
    let addr = service.addr;
    service
        .send(json!({"id": "evt-1", "name": "svc/event", "data": {"n": 1.0, "html": "<a>"}}))
        .await;
    let event = get(addr, "/v1/events").await.body["data"][0].clone();
    let internal = event["internal_id"].as_str().unwrap();
    let runs = service.wait_runs(internal, "Running").await;
    let run_id = runs["data"][0]["run_id"].as_str().unwrap().to_owned();

    // The run is listed before its state exists; wait for the sleep.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let reply = get(addr, &format!("/v1/runs/{run_id}/jobs")).await;
        let job = &reply.body["data"][0];
        if job["kind"] == "sleep" {
            assert_eq!(job["Raw"]["data"]["kind"], "sleep");
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "no sleep job");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let batch = get(addr, &format!("/v0/runs/{run_id}/batch")).await;
    assert_eq!(batch.status, 200, "{}", batch.text);
    assert!(
        batch
            .headers
            .contains("content-type: text/plain; charset=utf-8"),
        "{}",
        batch.headers
    );
    assert_eq!(batch.body[0]["name"], "svc/event");
    // Go's json.Encoder: float64 numbers, HTML escaped, one trailing newline.
    assert!(
        batch
            .text
            .contains(r#""data":{"html":"\u003ca\u003e","n":1}"#),
        "{}",
        batch.text
    );
    assert!(batch.text.ends_with("}]\n"), "{}", batch.text);

    // Go state.Actions(): inputs are stored as bytes and JSON encodes those
    // input-only entries as base64; decoded outputs override their inputs.
    let store_id: String =
        sqlx::query_scalar("SELECT store_id FROM native_direct_store WHERE singleton = 1")
            .fetch_one(&service.pool)
            .await
            .unwrap();
    let state_keys = native_step_state::run_state::RunStateKeys {
        prefix: format!("rust-direct:{store_id}:estate"),
        sharded: true,
    };
    let function = runs["data"][0]["function_id"].as_str().unwrap();
    let mut connection = service.store.connection().await;
    for (kind, step, value) in [
        ("inputs", "a", "[1]"),
        ("inputs", "b", "[2]"),
        ("actions", "b", r#"{"data":2.50}"#),
    ] {
        let key = match kind {
            "inputs" => state_keys.inputs(function, &run_id),
            "actions" => state_keys.actions(function, &run_id),
            _ => unreachable!("unknown run state kind: {kind}"),
        };
        redis::cmd("HSET")
            .arg(key)
            .arg(step)
            .arg(value)
            .query_async::<i64>(&mut connection)
            .await
            .unwrap();
    }
    // The ULID is read in either case.
    let actions = get(addr, &format!("/v0/runs/{}/actions", run_id.to_lowercase())).await;
    assert_eq!(actions.status, 200, "{}", actions.text);
    // Go saves the sleep's null result only when its timer resumes the run
    // (executor.go:2140); the pending placeholder stays hidden from SDK actions.
    assert_eq!(
        actions.text,
        "{\"a\":\"eyJpbnB1dCI6WzFdfQ==\",\"b\":{\"data\":2.5}}\n"
    );
    assert_eq!(
        actions.body,
        json!({"a": "eyJpbnB1dCI6WzFdfQ==", "b": {"data": 2.5}})
    );
    assert!(
        actions
            .body
            .get("1bf3a0f1c5e2e7d4a9c85d1b6a3e9d2f7c4b8a0e")
            .is_none(),
        "pending sleep result must be absent from SDK actions: {}",
        actions.text
    );

    // Go only marks the run; cancelling twice is still a 204.
    for _ in 0..2 {
        let cancelled = request(
            addr,
            "DELETE",
            &format!("/v0/runs/{run_id}"),
            true,
            &Value::Null,
        )
        .await;
        assert_eq!(cancelled.status, 204, "{}", cancelled.text);
    }

    let unknown = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
    for part in ["batch", "actions"] {
        let reply = get(addr, &format!("/v0/runs/{unknown}/{part}")).await;
        assert_eq!(reply.status, 410);
        assert_eq!(
            reply.body["error"],
            format!("runtime state is no longer available for runID: {unknown}")
        );
        let reply = get(addr, &format!("/v0/runs/nope/{part}")).await;
        assert_eq!(reply.status, 400);
        assert_eq!(reply.body["error"], "The run ID specified is invalid");
    }
    for (run, status) in [(unknown, 404), ("nope", 400)] {
        let reply = request(
            addr,
            "DELETE",
            &format!("/v0/runs/{run}"),
            true,
            &Value::Null,
        )
        .await;
        assert_eq!(reply.status, status, "{}", reply.text);
    }
    let telemetry = request(
        addr,
        "POST",
        "/v0/telemetry",
        true,
        &json!({"eventName": "cli/dev_ui.loaded"}),
    )
    .await;
    assert_eq!((telemetry.status, telemetry.text.as_str()), (200, ""));

    service.shutdown().await;
}

#[tokio::test]
async fn invoke_api_targets_a_function_without_signing_key_or_matching_trigger() {
    let service = Service::start(200, r#"{"invoked":true}"#).await;
    let reply = request(
        service.addr,
        "POST",
        "/invoke/svc-function",
        false,
        &json!({"name":"caller/event", "data":{"n":7}, "user":{"source":"http"}}),
    )
    .await;
    assert_eq!(reply.status, 200, "{}", reply.text);
    assert_eq!(reply.body["status"], 200);
    let event_id = reply.body["id"].as_str().expect("invoke event ID");

    let event = get(service.addr, &format!("/v1/events/{event_id}")).await;
    assert_eq!(event.status, 200, "{}", event.text);
    assert_eq!(
        event.body["data"]["data"]["_inngest"]["fn_id"],
        "svc-function"
    );
    assert_eq!(event.body["data"]["name"], "inngest/function.invoked");
    assert_eq!(event.body["data"]["data"]["n"], 7.0);

    let runs = service.wait_runs(event_id, "Completed").await;
    assert_eq!(runs["data"].as_array().unwrap().len(), 1, "{runs}");
    assert_eq!(runs["data"][0]["output"]["invoked"], true);
    service.shutdown().await;
}

#[tokio::test]
async fn invoke_api_accepts_an_unknown_target_and_emits_the_go_failure_event() {
    let service = Service::start(200, r#"{"invoked":true}"#).await;
    let reply = request(
        service.addr,
        "POST",
        "/invoke/missing-function",
        false,
        &json!({"data":{"n":7}}),
    )
    .await;
    assert_eq!(reply.status, 200, "{}", reply.text);
    assert_eq!(reply.body["status"], 200);

    let (name, data): (String, String) = sqlx::query_as(
        "SELECT event_name, event_data FROM events WHERE event_name = 'inngest/function.finished'",
    )
    .fetch_one(&service.pool)
    .await
    .unwrap();
    assert_eq!(name, "inngest/function.finished");
    let data: Value = serde_json::from_str(&data).unwrap();
    assert_eq!(
        data["error"]["message"],
        "could not find function with ID: missing-function"
    );

    let invalid = request(
        service.addr,
        "POST",
        "/invoke/svc-function",
        false,
        &json!({"ts": 315_532_799_999_i64}),
    )
    .await;
    assert_eq!(invalid.status, 400, "{}", invalid.text);
    assert_eq!(invalid.body["error"], "Invalid invocation event");
    service.shutdown().await;
}
