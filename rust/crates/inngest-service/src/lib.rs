mod auth;
mod batch;
mod config;
mod cron;
mod debounce;
mod eventstream;
pub mod executor;
mod expression;
pub mod finalize;
mod flow;
pub mod gcra;
mod inbound;
mod intake;
pub mod internal_child;
mod internal_source;
mod lifecycle;
mod migrations;
pub mod operation_store;
mod pause;
mod redis_uri;
mod registration_url;
mod rest_api;
mod run_status;
pub mod schedule_dispatch;
pub mod schedule_store;
mod server;
mod signals;
mod singleton;
mod terminal_retention;
mod timeouts;
mod valkey;

pub use config::{Config, DEFAULT_QUEUE_WORKERS, ServerKind, ValkeyConfig, queue_workers_from_env};
pub use lifecycle::ShutdownContext;

use axum::{
    Json,
    body::Bytes,
    extract::{Path, State, rejection::BytesRejection},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use serde::Serialize;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use sqlx::{
    Row, SqlitePool,
    sqlite::{SqliteConnectOptions, SqlitePoolOptions, SqliteSynchronous},
};
use std::{collections::HashSet, sync::Arc, time::Duration};
use uuid::Uuid;

const REGISTRATION_BODY_LIMIT: usize = 1_048_576;
const READINESS_SQLITE_TIMEOUT: Duration = Duration::from_millis(250);
const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub struct AppState {
    db: SqlitePool,
    valkey: Arc<valkey::ValkeyProbe>,
    /// Opens the data connection of the queue reads (`/v1/runs/{id}/jobs`).
    valkey_config: ValkeyConfig,
    server_kind: ServerKind,
    signing_key: Arc<String>,
    event_keys: Arc<Vec<String>>,
}

async fn initialize_resources(
    config: &Config,
    valkey: &mut Option<Arc<valkey::ValkeyProbe>>,
    db: &mut Option<SqlitePool>,
) -> Result<AppState, String> {
    // Authenticate and PING before this process can touch SQLite.
    *valkey = Some(Arc::new(
        valkey::ValkeyProbe::connect(&config.valkey).await?,
    ));
    if let Some(parent) = config
        .sqlite_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
    {
        std::fs::create_dir_all(parent)
            .map_err(|_| "could not create SQLite database directory".to_owned())?;
    }
    let options = SqliteConnectOptions::new()
        .filename(&config.sqlite_path)
        .create_if_missing(true)
        .synchronous(SqliteSynchronous::Full)
        .busy_timeout(Duration::from_secs(5));
    // Retain the lazy pool before any connection/migration await.
    *db = Some(
        SqlitePoolOptions::new()
            .max_connections(1)
            .connect_lazy_with(options),
    );
    let pool = db.as_ref().expect("startup pool created above");
    drop(
        pool.acquire()
            .await
            .map_err(|_| "could not open configured SQLite database".to_owned())?,
    );
    migrations::migrate(pool).await?;
    let mode = sqlx::query_scalar::<_, String>("PRAGMA journal_mode = WAL")
        .fetch_one(pool)
        .await;
    if !mode.is_ok_and(|mode| mode.eq_ignore_ascii_case("wal")) {
        return Err("could not enable SQLite WAL mode after migration".to_owned());
    }
    Ok(AppState {
        db: pool.clone(),
        valkey: valkey
            .as_ref()
            .expect("startup Valkey connected above")
            .clone(),
        valkey_config: config.valkey.clone(),
        server_kind: config.server_kind,
        signing_key: Arc::new(config.signing_key.clone()),
        event_keys: Arc::new(config.event_keys.clone()),
    })
}

// The binary retains this owner outside all borrowed work and unwind boundaries.
// Private fields also keep cancellation from moving out the last cleanup handle.
type ServerFuture =
    std::pin::Pin<Box<dyn std::future::Future<Output = std::io::Result<()>> + Send>>;

pub struct ServiceSession {
    shutdown: ShutdownContext,
    db: Option<SqlitePool>,
    valkey: Option<Arc<valkey::ValkeyProbe>>,
    state: Option<AppState>,
    server: Option<ServerFuture>,
    schedule: Option<Arc<lifecycle::SharedDispatcher>>,
    dispatcher: Option<tokio::task::JoinHandle<()>>,
    worker: Option<tokio::task::JoinHandle<()>>,
    cron: Option<tokio::task::JoinHandle<()>>,
    retry_backoff_divisor: u32,
    queue_workers: usize,
    incomplete: bool,
}

impl AppState {
    pub async fn open(config: &Config) -> Result<Self, String> {
        Self::open_with_shutdown(config, std::future::pending())
            .await
            .map(|state| state.expect("a pending shutdown cannot cancel startup"))
    }

    /// Cancel initialization on shutdown, then close owned resources before returning.
    /// `None` means a clean startup shutdown; signal and cleanup errors remain failures.
    pub async fn open_with_shutdown<F>(config: &Config, shutdown: F) -> Result<Option<Self>, String>
    where
        F: std::future::Future<Output = Result<(), String>>,
    {
        #[derive(Default)]
        struct StartupResources {
            valkey: Option<Arc<valkey::ValkeyProbe>>,
            db: Option<SqlitePool>,
        }

        impl StartupResources {
            async fn close(&mut self) {
                if let Some(valkey) = self.valkey.take() {
                    valkey.close();
                }
                if let Some(db) = &self.db {
                    db.close().await;
                }
                self.db = None;
            }
        }

        impl Drop for StartupResources {
            fn drop(&mut self) {
                if let Some(valkey) = self.valkey.take() {
                    valkey.close();
                }
                if let Some(db) = self.db.take() {
                    drop(db.close());
                    tokio::spawn(async move { db.close().await });
                }
            }
        }

        let mut resources = StartupResources::default();
        let result = {
            let initialize = async {
                let state =
                    initialize_resources(config, &mut resources.valkey, &mut resources.db).await?;
                resources.valkey = None;
                resources.db = None;
                Ok(state)
            };
            tokio::select! {
                biased;
                result = shutdown => result.map(|()| None),
                result = initialize => result.map(Some),
            }
        };
        // Dropping initialize stops the sequence; SQLx queues transaction rollback
        // on cancellation. Closing the pool waits for that work and releases locks.
        let cleanup = tokio::time::timeout(SHUTDOWN_DRAIN_TIMEOUT, resources.close()).await;
        let state = result?;
        cleanup.map_err(|_| "startup resource cleanup exceeded shutdown deadline".to_owned())?;
        Ok(state)
    }

    pub async fn close(self) {
        self.valkey.close();
        self.db.close().await;
    }

    fn is_authorized(&self, headers: &HeaderMap) -> bool {
        // Go authn.SigningKeyMiddleware skips when no key is configured, which
        // only a dev server does.
        if self.signing_key.is_empty() {
            return self.server_kind == ServerKind::Dev;
        }
        auth::authorized(headers, self.signing_key.as_str())
    }
}

#[derive(Serialize)]
struct ReadinessResponse {
    status: &'static str,
    sqlite: bool,
    valkey: bool,
}

async fn readiness(State(state): State<AppState>) -> Response {
    let sqlite = tokio::time::timeout(
        READINESS_SQLITE_TIMEOUT,
        sqlx::query_scalar::<_, i64>("SELECT 1").fetch_one(&state.db),
    )
    .await
    .is_ok_and(|result| result.is_ok());
    let valkey = state.valkey.ping().await.is_ok();
    let ready = sqlite && valkey;
    let response = ReadinessResponse {
        status: if ready { "ready" } else { "not_ready" },
        sqlite,
        valkey,
    };
    let status = if ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (status, Json(response)).into_response()
}

#[derive(Debug)]
struct ParsedFunction {
    slug: String,
    name: String,
    triggers: Value,
    step: ParsedStep,
    idempotency: Option<String>,
    /// Go inngest.Function.Cancel (`cancelOn`), canonical `[{event, if?, timeout?}]`.
    cancel: Option<Value>,
    /// Go inngest.Function.Concurrency, canonical `[{limit, scope, key?, hash?}]`.
    concurrency: Option<Value>,
    /// Go inngest.Function.RateLimit, canonical `{limit, period, key?}`.
    rate_limit: Option<Value>,
    /// Go inngest.Function.Throttle, canonical `{limit, period, burst, key?}`.
    throttle: Option<Value>,
    /// Go inngest.Function.Priority, canonical `{run}`.
    priority: Option<Value>,
    /// Go inngest.Function.Timeouts, canonical `{start?, finish?}`.
    timeouts: Option<Value>,
    /// Go inngest.Function.Singleton, canonical `{key?, mode}`.
    singleton: Option<Value>,
    /// Go inngest.Function.Debounce, canonical `{key?, period, timeout?}`.
    debounce: Option<Value>,
    /// Go inngest.Function.EventBatch, canonical `{key?, maxSize, timeout, if?}`.
    batch_events: Option<Value>,
}

#[derive(Debug)]
struct ParsedStep {
    id: String,
    name: String,
    uri: String,
    retries: Option<i64>,
}

struct ParsedRegistration {
    app_name: String,
    sdk_language: String,
    sdk_version: String,
    framework: Option<String>,
    url: String,
    app_version: Option<String>,
    method: &'static str,
    metadata: Option<String>,
    checksum: String,
    functions: Vec<ParsedFunction>,
}

#[derive(Serialize)]
struct SyncReply {
    ok: bool,
    modified: bool,
    sync_id: String,
    app_id: String,
}

async fn register(State(state): State<AppState>, body: Bytes) -> Response {
    let request: Value = match serde_json::from_slice(&body) {
        Ok(value) => value,
        Err(_) => return api_error(StatusCode::BAD_REQUEST, "invalid_request", "invalid JSON"),
    };
    let parsed = match parse_registration(&request) {
        Ok(parsed) => parsed,
        Err(message) => return api_error(StatusCode::BAD_REQUEST, "invalid_request", message),
    };
    match persist_registration(&state.db, parsed).await {
        Ok(reply) => (StatusCode::OK, Json(reply)).into_response(),
        Err(_) => api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "registration_failed",
            "registration could not be persisted",
        ),
    }
}

fn parse_registration(request: &Value) -> Result<ParsedRegistration, &'static str> {
    // Go encoding/json matches field names case-insensitively and in input
    // order. Value has lost that order, so aliases (including duplicates) must
    // reject rather than silently dropping options or choosing another value.
    fn reject_aliases(object: &Map<String, Value>, fields: &[&str]) -> Result<(), &'static str> {
        if object.keys().any(|key| {
            fields.iter().any(|field| {
                // Go's foldName also maps long-s and Kelvin sign into ASCII
                // field names. General Unicode lowercase has different rules.
                let matches = key
                    .chars()
                    .map(|character| match character {
                        'ſ' => 'S',
                        'K' => 'K',
                        other => other.to_ascii_uppercase(),
                    })
                    .eq(field
                        .chars()
                        .map(|character| character.to_ascii_uppercase()));
                matches && key != field
            })
        }) {
            return Err("M1 requires canonical SDK registration field names");
        }
        Ok(())
    }

    let object = request.as_object().ok_or("request must be a JSON object")?;
    reject_aliases(
        object,
        &[
            "v",
            "appName",
            "url",
            "sdk",
            "framework",
            "appVersion",
            "functions",
            "deployType",
            "capabilities",
            "headers",
            "idempotencyKey",
            "featureObservations",
        ],
    )?;
    let app_name = required_string(object, "appName")?;
    if app_name.is_empty() {
        return Err("appName is required");
    }
    let url = match object.get("url") {
        None | Some(Value::Null) => String::new(),
        Some(Value::String(url)) if url.is_empty() => String::new(),
        Some(Value::String(url)) => normalize_app_url(url)?,
        Some(_) => return Err("app URL must be a string"),
    };
    let sdk = optional_string(object, "sdk").unwrap_or_default();
    let mut sdk_parts = sdk.split(':');
    let sdk_language = sdk_parts.next().unwrap_or_default();
    let sdk_version = sdk_parts.next().unwrap_or_default();
    let empty_functions = Vec::new();
    let function_values = match object.get("functions") {
        None | Some(Value::Null) => &empty_functions,
        Some(Value::Array(functions)) => functions,
        Some(_) => return Err("functions must be an array"),
    };
    let mut slugs = HashSet::with_capacity(function_values.len());
    let mut functions = Vec::with_capacity(function_values.len());
    for value in function_values {
        let function = value.as_object().ok_or("each function must be an object")?;
        reject_aliases(
            function,
            &[
                "name",
                "id",
                "steps",
                "triggers",
                "retries",
                "idempotency",
                "priority",
                "timeouts",
                "concurrency",
                "debounce",
                "checkpoint",
                "batchEvents",
                "rateLimit",
                "throttle",
                "cancel",
                "singleton",
            ],
        )?;
        for field in ["checkpoint"] {
            if function.get(field).is_some_and(|value| !value.is_null()) {
                return Err("M1 does not support function execution options");
            }
        }
        let name = required_string(function, "name")?;
        if name.is_empty() {
            return Err("each function requires a nonempty name");
        }
        let slug = match function.get("id") {
            None | Some(Value::Null) => slug_from_name(name)?,
            Some(Value::String(slug)) if slug.is_empty() => slug_from_name(name)?,
            Some(Value::String(slug)) => slug.to_owned(),
            Some(_) => return Err("function id must be a string"),
        };
        if !slugs.insert(slug.to_owned()) {
            return Err("function ids must be unique within an app");
        }
        let steps = function
            .get("steps")
            .and_then(Value::as_object)
            .ok_or("each function must contain the Go SDK steps object")?;
        if steps.len() != 1 {
            return Err("M1 registration supports one SDK HTTP step per function");
        }
        let (_, step_value) = steps.iter().next().expect("one SDK step was checked");
        let step = step_value
            .as_object()
            .ok_or("each SDK step must be an object")?;
        reject_aliases(step, &["id", "name", "runtime", "retries"])?;
        let step_id = optional_string(step, "id").unwrap_or_default();
        let step_name = required_string(step, "name")?;
        if step_name.is_empty() {
            return Err("each SDK step requires a nonempty name");
        }
        let runtime = step
            .get("runtime")
            .and_then(Value::as_object)
            .ok_or("each SDK step requires a runtime object")?;
        reject_aliases(runtime, &["url"])?;
        let raw_uri = runtime
            .get("url")
            .and_then(Value::as_str)
            .ok_or("each SDK step requires runtime.url")?;
        // Go normalizes both the app endpoint and SDK step URLs when it parses
        // RegisterRequest. This normalized URI also feeds Function.URI and its
        // deterministic identity.
        let uri = normalize_app_url(raw_uri)?;
        // Decode both retry fields before applying precedence, as Go would.
        let function_retries = match function.get("retries") {
            None | Some(Value::Null) => None,
            Some(value) => Some(
                value
                    .as_i64()
                    .ok_or("function retries must be an integer")?,
            ),
        };
        let retries = match step.get("retries") {
            Some(Value::Null) | None => function_retries,
            Some(value) => {
                let retries = value
                    .as_object()
                    .ok_or("SDK step retries must use the Go attempts object")?;
                reject_aliases(retries, &["attempts"])?;
                Some(match retries.get("attempts") {
                    None | Some(Value::Null) => 0,
                    Some(value) => value
                        .as_i64()
                        .ok_or("SDK retry attempts must be an integer")?,
                })
            }
        }
        .map(|attempts| attempts.min(20));

        let idempotency = match function.get("idempotency") {
            None | Some(Value::Null) => None,
            // Go SDKFunction.Idempotency is a string whose CEL expression
            // becomes the rate limit key (RateLimit.IsValid validates it).
            Some(Value::String(key)) => {
                flow::validate_key(key, "idempotency expression is not supported")?;
                Some(key.to_owned())
            }
            Some(_) => return Err("idempotency must be a string"),
        };
        let triggers = parse_event_triggers(function.get("triggers"))?;
        let cancel = parse_cancellations(function.get("cancel"))?;
        let concurrency = flow::parse_concurrency(function.get("concurrency"), |fields| {
            reject_aliases(fields, &["limit", "key", "scope"])
        })?;
        let rate_limit = flow::parse_rate_limit(function.get("rateLimit"), |fields| {
            reject_aliases(fields, &["limit", "period", "key"])
        })?;
        let throttle = flow::parse_throttle(function.get("throttle"), |fields| {
            reject_aliases(fields, &["limit", "period", "burst", "key"])
        })?;
        let priority = flow::parse_priority(function.get("priority"), |fields| {
            reject_aliases(fields, &["run"])
        })?;
        let timeouts = timeouts::parse(function.get("timeouts"), |fields| {
            reject_aliases(fields, &["start", "finish"])
        })?;
        let singleton = singleton::parse(function.get("singleton"), |fields| {
            reject_aliases(fields, &["key", "mode"])
        })?;
        let debounce = debounce::parse(function.get("debounce"), |fields| {
            reject_aliases(fields, &["key", "period", "timeout"])
        })?;
        let batch_events = batch::parse(function.get("batchEvents"), |fields| {
            reject_aliases(fields, &["key", "maxSize", "timeout", "if"])
        })?;
        // Go Function.Validate: batching excludes these options.
        if batch_events.is_some() {
            if cancel.is_some() {
                return Err("Batching and cancellation are mutually exclusive");
            }
            if debounce.is_some() {
                return Err("Batching and debouncing are mutually exclusive");
            }
            if singleton.is_some() {
                return Err("Batching and singletons are mutually exclusive");
            }
            if priority
                .as_ref()
                .is_some_and(|priority| priority.get("run").is_some())
            {
                return Err("A function cannot specify Priority.Run and Batch together");
            }
        }
        functions.push(ParsedFunction {
            slug: slug.to_owned(),
            name: name.to_owned(),
            triggers,
            step: ParsedStep {
                id: step_id,
                name: step_name.to_owned(),
                uri,
                retries,
            },
            idempotency,
            cancel,
            concurrency,
            rate_limit,
            throttle,
            priority,
            timeouts,
            singleton,
            debounce,
            batch_events,
        });
    }

    let mut checksum_request = request.clone();
    let checksum_object = checksum_request
        .as_object_mut()
        .expect("request object was checked above");
    checksum_object.remove("featureObservations");
    let checksum_bytes =
        serde_json::to_vec(&checksum_request).map_err(|_| "request JSON is invalid")?;
    let checksum = Sha256::digest(checksum_bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();

    let feature_observations = object.get("featureObservations");
    let metadata = match feature_observations.filter(|value| {
        !value.is_null() && value.as_object().is_some_and(|object| !object.is_empty())
    }) {
        Some(value) => {
            let serialized =
                serde_json::to_string(value).map_err(|_| "invalid featureObservations")?;
            Some(
                serde_json::to_string(&json!({ "featureObservations": serialized }))
                    .map_err(|_| "invalid featureObservations")?,
            )
        }
        None => None,
    };
    let method = if object.get("deployType").and_then(Value::as_str) == Some("connect")
        && object
            .get("capabilities")
            .and_then(Value::as_object)
            .and_then(|capabilities| capabilities.get("connect"))
            .and_then(Value::as_str)
            == Some("v1")
    {
        "connect"
    } else {
        "serve"
    };

    Ok(ParsedRegistration {
        app_name: app_name.to_owned(),
        sdk_language: sdk_language.to_owned(),
        sdk_version: sdk_version.to_owned(),
        framework: optional_string(object, "framework"),
        url: url.to_owned(),
        app_version: optional_string(object, "appVersion"),
        method,
        metadata,
        checksum,
        functions,
    })
}

/// Go `MultipleTriggers.Validate`: up to 10 triggers, each an event name with
/// an optional filter expression (`{event, expression?}`) or a cron schedule
/// (`{cron, jitter?}`), none repeated.
fn parse_event_triggers(value: Option<&Value>) -> Result<Value, &'static str> {
    let triggers = value
        .and_then(Value::as_array)
        .filter(|triggers| !triggers.is_empty())
        .ok_or("M1 requires one or more event or cron triggers")?;
    if triggers.len() > 10 {
        return Err("a function may have at most 10 triggers");
    }
    let mut names = HashSet::with_capacity(triggers.len());
    let mut crons = HashSet::new();
    for trigger in triggers {
        let trigger = trigger.as_object().ok_or("a trigger must be an object")?;
        if trigger.contains_key("cron") {
            if trigger.contains_key("event") {
                return Err("a trigger cannot have both an event and a cron trigger");
            }
            let cron = cron::validate_trigger(trigger)?;
            if !crons.insert(cron.expression) {
                return Err("duplicate cron expression");
            }
            continue;
        }
        if !trigger.contains_key("event")
            || trigger
                .keys()
                .any(|key| key != "event" && key != "expression")
        {
            return Err("M1 supports event (with optional expression) and cron triggers only");
        }
        // Go EventTrigger.Validate: the expression must compile.
        match trigger.get("expression") {
            None | Some(Value::Null) => {}
            Some(Value::String(expression)) => {
                expression::validate(expression, None)
                    .map_err(|_| "trigger expression is invalid or not supported")?;
            }
            Some(_) => return Err("trigger expression must be a string"),
        }
        let event = trigger
            .get("event")
            .and_then(Value::as_str)
            .filter(|event| !event.is_empty() && event.len() <= 255 && !event.contains('\0'))
            .ok_or("event trigger name is invalid")?;
        // Go hashes the whole trigger: one event may repeat with different
        // expressions.
        let expression = trigger.get("expression").and_then(Value::as_str);
        if !names.insert((event, expression)) {
            return Err("event triggers must be unique");
        }
    }
    Ok(Value::Array(triggers.clone()))
}

/// Go inngest.Function.Cancel: `[{event, if?, timeout?}]`. Function.Validate
/// allows at most consts.MaxCancellations (5) entries. Go parses the timeout
/// (strtimeout.ParseTimeout) only when a run is scheduled and then fails the
/// schedule; it is checked here instead so that no accepted event can fail.
/// Other fields are ignored, as Go's JSON decoding does.
fn parse_cancellations(value: Option<&Value>) -> Result<Option<Value>, &'static str> {
    const MAX_CANCELLATIONS: usize = 5;
    let entries = match value {
        None | Some(Value::Null) => return Ok(None),
        Some(Value::Array(entries)) => entries,
        Some(_) => return Err("function cancel must be an array"),
    };
    if entries.is_empty() {
        return Ok(None);
    }
    if entries.len() > MAX_CANCELLATIONS {
        return Err("This function exceeds the max number of cancellation events: 5");
    }
    let mut canonical = Vec::with_capacity(entries.len());
    for entry in entries {
        let entry = entry
            .as_object()
            .ok_or("each cancellation must be an object")?;
        let event = entry
            .get("event")
            .and_then(Value::as_str)
            .filter(|event| !event.is_empty() && event.len() <= 255 && !event.contains('\0'))
            .ok_or("cancellation event name is invalid")?;
        let mut cancel = Map::new();
        cancel.insert("event".to_owned(), json!(event));
        match entry.get("if") {
            None | Some(Value::Null) => {}
            Some(Value::String(expression)) if !expression.trim().is_empty() => {
                // Go Function.Validate refuses macros and non-logic calls here.
                expression::validate(expression, Some(&expression::Policy::RESTRICTIVE))
                    .map_err(|_| "Cancellation expression is invalid")?;
                cancel.insert("if".to_owned(), json!(expression));
            }
            Some(_) => return Err("Cancellation expression is invalid"),
        }
        match entry.get("timeout") {
            None | Some(Value::Null) => {}
            Some(Value::String(timeout))
                if sdk_transport::wait_for_event::parse_timeout_ms(timeout, 0).is_some() =>
            {
                cancel.insert("timeout".to_owned(), json!(timeout));
            }
            Some(_) => return Err("cancellation timeout is invalid"),
        }
        canonical.push(Value::Object(cancel));
    }
    Ok(Some(Value::Array(canonical)))
}

fn normalize_app_url(input: &str) -> Result<String, &'static str> {
    registration_url::normalize(input)
}

fn slug_from_name(name: &str) -> Result<String, &'static str> {
    if !name.is_ascii() {
        return Err("M1 requires an explicit function id for non-ASCII names");
    }
    let mut slug = String::new();
    for character in name.trim().chars() {
        match character {
            '&' => slug.push_str("and"),
            '@' => slug.push_str("at"),
            '\'' | '"' => {}
            character if character.is_ascii_alphanumeric() || matches!(character, '-' | '_') => {
                slug.push(character.to_ascii_lowercase());
            }
            _ => slug.push('-'),
        }
    }
    let mut collapsed = String::with_capacity(slug.len());
    for character in slug.chars() {
        if character != '-' || !collapsed.ends_with('-') {
            collapsed.push(character);
        }
    }
    let mut slug = collapsed;
    while slug.ends_with(['-', '_']) {
        slug.pop();
    }
    while slug.starts_with(['-', '_']) {
        slug.remove(0);
    }
    if slug.is_empty() {
        return Err("function name cannot produce a Go-compatible function id");
    }
    Ok(slug)
}

fn required_string<'a>(
    object: &'a Map<String, Value>,
    field: &str,
) -> Result<&'a str, &'static str> {
    object
        .get(field)
        .and_then(Value::as_str)
        .ok_or(match field {
            "appName" => "appName is required",
            "url" => "url is required",
            "sdk" => "sdk is required",
            "id" => "function id is required",
            "name" => "function name is required",
            _ => "required string field is missing",
        })
}

fn optional_string(object: &Map<String, Value>, field: &str) -> Option<String> {
    object
        .get(field)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
}

async fn persist_registration(
    db: &SqlitePool,
    registration: ParsedRegistration,
) -> Result<SyncReply, sqlx::Error> {
    let mut transaction = db.begin().await?;
    let existing: Option<(String, String, Option<String>)> =
        sqlx::query_as("SELECT id, checksum, error FROM apps WHERE name = ? LIMIT 1")
            .bind(&registration.app_name)
            .fetch_optional(&mut *transaction)
            .await?;
    let app_id = existing
        .as_ref()
        .map(|(id, _, _)| id.clone())
        .unwrap_or_else(|| deterministic_go_uuid(&registration.app_name));
    let modified = existing
        .as_ref()
        .is_none_or(|(_, checksum, error)| checksum != &registration.checksum || error.is_some());

    let app_row = sqlx::query(
        "INSERT INTO apps (id, name, sdk_language, sdk_version, framework, metadata, status, error, checksum, url, method, app_version, archived_at)
         VALUES (?, ?, ?, ?, ?, COALESCE(?, '{}'), '', NULL, ?, ?, ?, ?, NULL)
         ON CONFLICT(name) WHERE name <> '' DO UPDATE SET
            sdk_language = excluded.sdk_language,
            sdk_version = excluded.sdk_version,
            framework = excluded.framework,
            metadata = CASE WHEN ? IS NULL THEN apps.metadata ELSE excluded.metadata END,
            status = excluded.status,
            error = NULL,
            checksum = excluded.checksum,
            url = excluded.url,
            method = excluded.method,
            app_version = excluded.app_version,
            archived_at = NULL
         RETURNING id",
    )
    .bind(&app_id)
    .bind(&registration.app_name)
    .bind(&registration.sdk_language)
    .bind(&registration.sdk_version)
    .bind(&registration.framework)
    .bind(&registration.metadata)
    .bind(&registration.checksum)
    .bind(&registration.url)
    .bind(registration.method)
    .bind(&registration.app_version)
    .bind(&registration.metadata)
    .fetch_one(&mut *transaction)
    .await?;
    let app_id: String = app_row.try_get("id")?;

    if !modified {
        transaction.commit().await?;
        return Ok(SyncReply {
            ok: true,
            modified: false,
            sync_id: Uuid::new_v4().to_string(),
            app_id,
        });
    }

    let active =
        sqlx::query("SELECT id, slug FROM functions WHERE app_id = ? AND archived_at IS NULL")
            .bind(&app_id)
            .fetch_all(&mut *transaction)
            .await?;
    let registered_slugs: HashSet<&str> = registration
        .functions
        .iter()
        .map(|function| function.slug.as_str())
        .collect();
    for row in active {
        let id: String = row.try_get("id")?;
        let slug: String = row.try_get("slug")?;
        if !registered_slugs.contains(slug.as_str()) {
            sqlx::query("UPDATE functions SET archived_at = CURRENT_TIMESTAMP WHERE id = ?")
                .bind(id)
                .execute(&mut *transaction)
                .await?;
        }
    }

    for function in registration.functions {
        let active_row = sqlx::query(
            "SELECT id FROM functions
             WHERE app_id = ? AND slug = ? AND archived_at IS NULL LIMIT 1",
        )
        .bind(&app_id)
        .bind(&function.slug)
        .fetch_optional(&mut *transaction)
        .await?;
        let function_id = match active_row {
            Some(row) => row.try_get::<String, _>("id")?,
            None => deterministic_go_uuid(&format!("{}{}", function.name, function.step.uri)),
        };
        let previous_config: Option<String> =
            sqlx::query_scalar("SELECT config FROM functions WHERE id = ? LIMIT 1")
                .bind(&function_id)
                .fetch_optional(&mut *transaction)
                .await?;
        let function_version = previous_config
            .as_deref()
            .and_then(|config| serde_json::from_str::<Value>(config).ok())
            .and_then(|previous| previous.get("fv").and_then(Value::as_i64))
            .unwrap_or(0)
            + 1;
        let config = canonical_function(&function, &function_id, function_version);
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
        .bind(function_id)
        .bind(&app_id)
        .bind(function.name)
        .bind(function.slug)
        .bind(config)
        .execute(&mut *transaction)
        .await?;
    }

    // Go: registration syncs the cron schedules of the functions it changed.
    cron::sync(
        &mut transaction,
        intake::now_millis().ok_or_else(|| sqlx::Error::Protocol("system clock".into()))?,
    )
    .await?;
    transaction.commit().await?;
    Ok(SyncReply {
        ok: true,
        modified,
        sync_id: Uuid::new_v4().to_string(),
        app_id,
    })
}

fn canonical_function(function: &ParsedFunction, id: &str, version: i64) -> String {
    let mut config = Map::new();
    config.insert("id".to_owned(), json!(id));
    config.insert("fv".to_owned(), json!(version));
    config.insert("name".to_owned(), json!(function.name));
    config.insert("slug".to_owned(), json!(function.slug));
    config.insert("triggers".to_owned(), function.triggers.clone());
    if let Some(cancel) = &function.cancel {
        config.insert("cancel".to_owned(), cancel.clone());
    }
    if let Some(concurrency) = &function.concurrency {
        config.insert("concurrency".to_owned(), concurrency.clone());
    }
    // Go SDKFunction.Function: `idempotency` replaces the rate limit.
    if let Some(key) = &function.idempotency {
        config.insert(
            "rateLimit".to_owned(),
            json!({ "limit": 1, "period": "24h0m0s", "key": key }),
        );
    } else if let Some(rate_limit) = &function.rate_limit {
        config.insert("rateLimit".to_owned(), rate_limit.clone());
    }
    if let Some(throttle) = &function.throttle {
        config.insert("throttle".to_owned(), throttle.clone());
    }
    if let Some(priority) = &function.priority {
        config.insert("priority".to_owned(), priority.clone());
    }
    if let Some(timeouts) = &function.timeouts {
        config.insert("timeouts".to_owned(), timeouts.clone());
    }
    if let Some(singleton) = &function.singleton {
        config.insert("singleton".to_owned(), singleton.clone());
    }
    if let Some(debounce) = &function.debounce {
        config.insert("debounce".to_owned(), debounce.clone());
    }
    if let Some(batch_events) = &function.batch_events {
        config.insert("batchEvents".to_owned(), batch_events.clone());
    }
    let mut step = Map::new();
    step.insert("id".to_owned(), json!(function.step.id));
    step.insert("name".to_owned(), json!(function.step.name));
    step.insert("uri".to_owned(), json!(function.step.uri));
    if let Some(retries) = function.step.retries {
        step.insert("retries".to_owned(), json!(retries));
    }
    config.insert("steps".to_owned(), Value::Array(vec![Value::Object(step)]));
    serde_json::to_string(&Value::Object(config)).expect("function config is JSON-serializable")
}

fn deterministic_go_uuid(name: &str) -> String {
    // Go's util.DeterministicUUID calls google/uuid.NewSHA1 with NameSpaceOID.
    // The Go helper comment says "V3", but NewSHA1 produces UUID v5 bits.
    Uuid::new_v5(&Uuid::NAMESPACE_OID, name.as_bytes()).to_string()
}

#[derive(Serialize)]
struct ReadbackResponse {
    app: AppReadback,
    functions: Vec<FunctionReadback>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct AppReadback {
    id: String,
    name: String,
    sdk_language: String,
    sdk_version: String,
    framework: Option<String>,
    url: String,
    app_version: Option<String>,
}

#[derive(Serialize)]
struct FunctionReadback {
    id: String,
    slug: String,
    name: String,
    descriptor: Value,
    executable: bool,
}

async fn readback(State(state): State<AppState>, Path(app_id): Path<String>) -> Response {
    let app = match sqlx::query(
        "SELECT id, name, sdk_language, sdk_version, framework, url, app_version
         FROM apps WHERE id = ? AND archived_at IS NULL LIMIT 1",
    )
    .bind(&app_id)
    .fetch_optional(&state.db)
    .await
    {
        Ok(Some(app)) => app,
        Ok(None) => return api_error(StatusCode::NOT_FOUND, "not_found", "app not found"),
        Err(_) => {
            return api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "readback_failed",
                "readback failed",
            );
        }
    };
    let functions = match sqlx::query(
        "SELECT id, slug, name, config FROM functions
         WHERE app_id = ? AND archived_at IS NULL ORDER BY slug",
    )
    .bind(&app_id)
    .fetch_all(&state.db)
    .await
    {
        Ok(functions) => functions,
        Err(_) => {
            return api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "readback_failed",
                "readback failed",
            );
        }
    };
    let app = match (|| {
        Ok::<_, sqlx::Error>(AppReadback {
            id: app.try_get("id")?,
            name: app.try_get("name")?,
            sdk_language: app.try_get("sdk_language")?,
            sdk_version: app.try_get("sdk_version")?,
            framework: app.try_get("framework")?,
            url: app.try_get("url")?,
            app_version: app.try_get("app_version")?,
        })
    })() {
        Ok(app) => app,
        Err(_) => {
            return api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "readback_failed",
                "readback failed",
            );
        }
    };
    let mut readback_functions = Vec::with_capacity(functions.len());
    for function in functions {
        let descriptor: String = match function.try_get("config") {
            Ok(descriptor) => descriptor,
            Err(_) => {
                return api_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "readback_failed",
                    "readback failed",
                );
            }
        };
        let descriptor: Value = match serde_json::from_str(&descriptor) {
            Ok(descriptor) => descriptor,
            Err(_) => {
                return api_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "readback_failed",
                    "stored descriptor is invalid",
                );
            }
        };
        readback_functions.push(FunctionReadback {
            id: match function.try_get("id") {
                Ok(value) => value,
                Err(_) => {
                    return api_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "readback_failed",
                        "readback failed",
                    );
                }
            },
            slug: match function.try_get("slug") {
                Ok(value) => value,
                Err(_) => {
                    return api_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "readback_failed",
                        "readback failed",
                    );
                }
            },
            name: match function.try_get("name") {
                Ok(value) => value,
                Err(_) => {
                    return api_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "readback_failed",
                        "readback failed",
                    );
                }
            },
            descriptor,
            executable: false,
        });
    }
    Json(ReadbackResponse {
        app,
        functions: readback_functions,
    })
    .into_response()
}

async fn accept_event(
    _key: server::EventKey,
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    let reply = match body {
        Ok(body) => {
            let header = |name: &str| headers.get(name).and_then(|value| value.to_str().ok());
            intake::receive(
                &state.db,
                header(intake::EVENT_ID_SEED_HEADER),
                header("content-type").unwrap_or_default(),
                &body,
            )
            .await
        }
        Err(rejection) => {
            if rejection.into_response().status() == StatusCode::PAYLOAD_TOO_LARGE {
                intake::EventResponse::refused(413, "event request body is too large")
            } else {
                intake::EventResponse::refused(400, "could not read event request body")
            }
        }
    };
    let status = StatusCode::from_u16(reply.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    (status, Json(reply)).into_response()
}

#[derive(Serialize)]
struct ApiError {
    code: &'static str,
    message: &'static str,
}

fn api_error(status: StatusCode, code: &'static str, message: &'static str) -> Response {
    (status, Json(ApiError { code, message })).into_response()
}

pub async fn serve_with_shutdown<F>(
    listener: tokio::net::TcpListener,
    state: AppState,
    shutdown: F,
) -> Result<(), std::io::Error>
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    struct CloseOnDrop(Option<AppState>);

    impl CloseOnDrop {
        async fn close(&mut self) {
            if let Some(state) = &self.0 {
                state.clone().close().await;
            }
            self.0 = None;
        }
    }

    impl Drop for CloseOnDrop {
        fn drop(&mut self) {
            if let Some(state) = self.0.take() {
                state.valkey.close();
                // SQLx marks the pool closed synchronously, before its future is polled.
                // Finish closing returned connections even if serving was cancelled or timed out.
                drop(state.db.close());
                tokio::spawn(state.close());
            }
        }
    }

    let mut resources = CloseOnDrop(Some(state.clone()));
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let server = std::future::IntoFuture::into_future(
        axum::serve(listener, state.router()).with_graceful_shutdown(async move {
            let _ = shutdown_rx.await;
        }),
    );
    tokio::pin!(server);
    let completed = tokio::select! {
        result = &mut server => Some(result),
        _ = shutdown => {
            let _ = shutdown_tx.send(());
            None
        }
    };
    // Serving has no uptime limit. Only shutdown (or an early serve exit) starts this budget.
    let deadline = tokio::time::Instant::now() + SHUTDOWN_DRAIN_TIMEOUT;
    let result = match completed {
        Some(result) => result,
        None => tokio::time::timeout_at(deadline, server)
            .await
            .unwrap_or_else(|_| {
                Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "HTTP request drain exceeded shutdown deadline",
                ))
            }),
    };
    let cleanup = tokio::time::timeout_at(deadline, resources.close()).await;
    // Preserve a serving error even if resource cleanup also reaches the deadline.
    result?;
    cleanup.map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "resource cleanup exceeded shutdown deadline",
        )
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use axum::{body::to_bytes, http::Request};
    use std::{
        net::SocketAddr,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
    };
    use tempfile::TempDir;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
        sync::oneshot,
        task::JoinHandle,
    };
    use tower::ServiceExt;

    pub(crate) const SIGNING_KEY: &str = "signkey-test-0123456789abcdef";
    pub(crate) const VALKEY_PASSWORD: &str = "m1-test-valkey-password";

    pub(crate) struct TestValkey {
        address: SocketAddr,
        healthy: Arc<AtomicBool>,
        task: JoinHandle<()>,
    }

    impl TestValkey {
        pub(crate) async fn start() -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let healthy = Arc::new(AtomicBool::new(true));
            let server_health = Arc::clone(&healthy);
            let task = tokio::spawn(async move {
                loop {
                    let Ok((stream, _)) = listener.accept().await else {
                        break;
                    };
                    let connection_health = Arc::clone(&server_health);
                    tokio::spawn(async move { serve_test_valkey(stream, connection_health).await });
                }
            });
            Self {
                address,
                healthy,
                task,
            }
        }

        pub(crate) fn config(&self, password: &str) -> ValkeyConfig {
            ValkeyConfig {
                host: self.address.ip().to_string(),
                port: self.address.port(),
                username: None,
                password: password.to_owned(),
                connect_timeout: Duration::from_secs(1),
                command_timeout: Duration::from_secs(1),
                uri: None,
            }
        }
    }

    impl Drop for TestValkey {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    async fn serve_test_valkey(mut stream: TcpStream, healthy: Arc<AtomicBool>) {
        let mut authenticated = false;
        while let Some(command) = read_resp_command(&mut stream).await {
            let name = command
                .first()
                .map(|part| part.to_ascii_uppercase())
                .unwrap_or_default();
            let response = match name.as_str() {
                "AUTH"
                    if command
                        .last()
                        .is_some_and(|password| password == VALKEY_PASSWORD) =>
                {
                    authenticated = true;
                    b"+OK\r\n".as_slice()
                }
                "AUTH" => b"-WRONGPASS invalid username-password pair\r\n".as_slice(),
                "PING" if !authenticated => b"-NOAUTH Authentication required\r\n".as_slice(),
                "PING" if healthy.load(Ordering::SeqCst) => b"+PONG\r\n".as_slice(),
                "PING" => b"-LOADING dependency unavailable\r\n".as_slice(),
                "SELECT" | "CLIENT" => b"+OK\r\n".as_slice(),
                "QUIT" => {
                    let _ = stream.write_all(b"+OK\r\n").await;
                    return;
                }
                _ => b"-ERR unsupported test command\r\n".as_slice(),
            };
            if stream.write_all(response).await.is_err() {
                return;
            }
        }
    }

    async fn read_resp_command(stream: &mut TcpStream) -> Option<Vec<String>> {
        let prefix = read_byte(stream).await?;
        if prefix != b'*' {
            return None;
        }
        let count = read_resp_line(stream).await?.parse::<usize>().ok()?;
        let mut values = Vec::with_capacity(count);
        for _ in 0..count {
            if read_byte(stream).await? != b'$' {
                return None;
            }
            let len = read_resp_line(stream).await?.parse::<usize>().ok()?;
            let mut bytes = vec![0; len];
            stream.read_exact(&mut bytes).await.ok()?;
            let mut crlf = [0; 2];
            stream.read_exact(&mut crlf).await.ok()?;
            values.push(String::from_utf8(bytes).ok()?);
        }
        Some(values)
    }

    async fn read_byte(stream: &mut TcpStream) -> Option<u8> {
        let mut byte = [0; 1];
        stream.read_exact(&mut byte).await.ok()?;
        Some(byte[0])
    }

    async fn read_resp_line(stream: &mut TcpStream) -> Option<String> {
        let mut bytes = Vec::new();
        loop {
            let byte = read_byte(stream).await?;
            if byte == b'\r' {
                if read_byte(stream).await? != b'\n' {
                    return None;
                }
                break;
            }
            bytes.push(byte);
        }
        String::from_utf8(bytes).ok()
    }

    async fn open_state(test_valkey: &TestValkey, directory: &TempDir) -> AppState {
        open_state_with_keys(test_valkey, directory, Vec::new()).await
    }

    async fn open_state_with_keys(
        test_valkey: &TestValkey,
        directory: &TempDir,
        event_keys: Vec<String>,
    ) -> AppState {
        let config = Config {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            server_kind: crate::ServerKind::Cloud,
            sqlite_path: directory.path().join("m1.sqlite"),
            signing_key: SIGNING_KEY.to_owned(),
            event_keys,
            valkey: test_valkey.config(VALKEY_PASSWORD),
        };
        AppState::open(&config).await.unwrap()
    }

    fn authenticated_request(
        method: &str,
        uri: &str,
        body: Option<&str>,
    ) -> Request<axum::body::Body> {
        let mut builder = Request::builder()
            .method(method)
            .uri(uri)
            .header("authorization", format!("Bearer {SIGNING_KEY}"));
        if body.is_some() {
            builder = builder.header("content-type", "application/json");
        }
        builder
            .body(
                body.map(str::to_owned)
                    .map_or_else(axum::body::Body::empty, axum::body::Body::from),
            )
            .unwrap()
    }

    fn registration_body() -> String {
        json!({
            "v": "1",
            "url": "http://127.0.0.1:3000/api/inngest",
            "deployType": "ping",
            "sdk": "js:v3.0.0",
            "framework": "express",
            "appName": "m1-test-app",
            "appVersion": "build-1",
            "functions": [{
                "id": "hello-world",
                "name": "Hello World",
                "retries": 3,
                "idempotency": "event.data.id",
                "triggers": [{"event": "test/event"}],
                "steps": {"step-one": {
                    "id": "step-one",
                    "name": "step one",
                    "runtime": {"url": "http://127.0.0.1:3000/api/inngest?probe=1"}
                }}
            }],
            "headers": {"env": "test", "platform": "test"},
            "idempotencyKey": "",
            "capabilities": {}
        })
        .to_string()
    }

    #[tokio::test]
    async fn registration_persists_go_oracle_normalization_and_identity() {
        let fixtures: Value = serde_json::from_str(include_str!(
            "../../../scripts/registration_compat/fixtures.json"
        ))
        .unwrap();
        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let state = open_state(&valkey, &directory).await;
        let router = state.router();
        for case in fixtures.as_array().unwrap() {
            if case.get("rejection").is_some() {
                continue;
            }
            let label = case["label"].as_str().unwrap();
            let mut request = case["request"].clone();
            // Each case is a new app: updates intentionally preserve active function IDs.
            request["appName"] = json!(label);
            let response = router
                .clone()
                .oneshot(authenticated_request(
                    "POST",
                    "/fn/register",
                    Some(&request.to_string()),
                ))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK, "{label}");
            let reply = response_json(response).await;
            let app_url: String = sqlx::query_scalar("SELECT url FROM apps WHERE id = ?")
                .bind(reply["app_id"].as_str().unwrap())
                .fetch_one(&state.db)
                .await
                .unwrap();
            assert_eq!(
                app_url,
                case["app_url"].as_str().unwrap(),
                "{label}: app URL"
            );
            let (id, slug, config): (String, String, String) = sqlx::query_as(
                "SELECT id, slug, config FROM functions WHERE app_id = ? AND archived_at IS NULL",
            )
            .bind(reply["app_id"].as_str().unwrap())
            .fetch_one(&state.db)
            .await
            .unwrap();
            let expected = &case["function"];
            let config: Value = serde_json::from_str(&config).unwrap();
            assert_eq!(id, expected["id"].as_str().unwrap(), "{label}: identity");
            assert_eq!(slug, expected["slug"].as_str().unwrap(), "{label}: slug");
            assert_eq!(config["name"], expected["name"], "{label}: name");
            assert_eq!(
                config["steps"][0]["uri"], expected["uri"],
                "{label}: step URL"
            );
            assert_eq!(
                config["steps"][0]["retries"], expected["retries"],
                "{label}: retries"
            );
            assert_eq!(
                config["triggers"].as_array().unwrap().len() as u64,
                expected["triggers"].as_u64().unwrap(),
                "{label}: triggers"
            );
        }
        state.close().await;
    }

    #[tokio::test]
    async fn registration_rejects_outside_profile_without_changing_sqlite() {
        let fixtures: Value = serde_json::from_str(include_str!(
            "../../../scripts/registration_compat/fixtures.json"
        ))
        .unwrap();
        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let state = open_state(&valkey, &directory).await;
        let router = state.router();
        let response = router
            .clone()
            .oneshot(authenticated_request(
                "POST",
                "/fn/register",
                Some(&registration_body()),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let app_snapshot = "SELECT json_group_array(json_object('id', id, 'name', name, 'url', url, 'checksum', checksum, 'metadata', metadata, 'app_version', app_version, 'archived_at', archived_at)) FROM apps";
        let function_snapshot = "SELECT json_group_array(json_object('id', id, 'app_id', app_id, 'name', name, 'slug', slug, 'config', config, 'archived_at', archived_at)) FROM functions";
        let before_apps: String = sqlx::query_scalar(app_snapshot)
            .fetch_one(&state.db)
            .await
            .unwrap();
        let before_functions: String = sqlx::query_scalar(function_snapshot)
            .fetch_one(&state.db)
            .await
            .unwrap();
        for case in fixtures.as_array().unwrap() {
            if case.get("rejection").is_none() {
                continue;
            }
            let label = case["label"].as_str().unwrap();
            let mut request = case["request"].clone();
            request["appName"] = json!("m1-test-app");
            request["appVersion"] = json!("must-not-persist");
            let mut first: Value = serde_json::from_str(&registration_body()).unwrap();
            first["functions"][0]["id"] = json!("validated-first");
            first["functions"][0]["name"] = json!("A valid earlier function");
            request["functions"]
                .as_array_mut()
                .unwrap()
                .insert(0, first["functions"][0].clone());
            let response = router
                .clone()
                .oneshot(authenticated_request(
                    "POST",
                    "/fn/register",
                    Some(&request.to_string()),
                ))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{label}");
            let after_apps: String = sqlx::query_scalar(app_snapshot)
                .fetch_one(&state.db)
                .await
                .unwrap();
            let after_functions: String = sqlx::query_scalar(function_snapshot)
                .fetch_one(&state.db)
                .await
                .unwrap();
            assert_eq!(after_apps, before_apps, "{label}: apps must not change");
            assert_eq!(
                after_functions, before_functions,
                "{label}: functions must not change"
            );
        }
        state.close().await;
    }

    #[tokio::test]
    async fn cron_triggers_register_and_start_a_schedule_with_go_validation() {
        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let state = open_state(&valkey, &directory).await;
        let router = state.router();
        let register = |triggers: Value| {
            let router = router.clone();
            async move {
                let mut request: Value = serde_json::from_str(&registration_body()).unwrap();
                request["functions"][0]["triggers"] = triggers;
                router
                    .oneshot(authenticated_request(
                        "POST",
                        "/fn/register",
                        Some(&request.to_string()),
                    ))
                    .await
                    .unwrap()
                    .status()
            }
        };

        // Go CronTrigger.Validate, MultipleTriggers.Validate.
        for rejected in [
            json!([{"cron": "not a cron"}]),
            json!([{"cron": "* * * * * *"}]),
            json!([{"cron": "@hourly"}]),
            json!([{"cron": "TZ=Nowhere/Land * * * * *"}]),
            json!([{"cron": "* * * * *", "jitter": "100ms"}]),
            json!([{"cron": "* * * * *", "jitter": "10m"}]),
            json!([{"cron": "* * * * *"}, {"cron": "* * * * *", "jitter": "5s"}]),
            json!([{"cron": "* * * * *", "event": "a/b"}]),
            json!([{"cron": "x".repeat(256)}]),
            json!([{"cron": 5}]),
        ] {
            assert_eq!(
                register(rejected.clone()).await,
                StatusCode::BAD_REQUEST,
                "{rejected}"
            );
        }
        let schedules: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM native_cron_schedules")
            .fetch_one(&state.db)
            .await
            .unwrap();
        assert_eq!(schedules, 0);

        assert_eq!(
            register(json!([
                {"event": "test/event"},
                {"cron": "TZ=Europe/Paris 0 9 * * 1-5", "jitter": "30s"},
                {"cron": "*/5 * * * *"},
            ]))
            .await,
            StatusCode::OK
        );
        let rows: Vec<(String, i64)> = sqlx::query_as(
            "SELECT expression, function_version FROM native_cron_schedules ORDER BY expression",
        )
        .fetch_all(&state.db)
        .await
        .unwrap();
        assert_eq!(
            rows,
            vec![
                ("*/5 * * * *".to_owned(), 1),
                ("TZ=Europe/Paris 0 9 * * 1-5".to_owned(), 1)
            ]
        );

        // Re-registering without the cron triggers drops their schedules.
        assert_eq!(
            register(json!([{"event": "test/event"}])).await,
            StatusCode::OK
        );
        let schedules: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM native_cron_schedules")
            .fetch_one(&state.db)
            .await
            .unwrap();
        assert_eq!(schedules, 0);
        state.close().await;
    }

    #[tokio::test]
    async fn timeouts_register_as_go_inngest_timeouts() {
        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let state = open_state(&valkey, &directory).await;
        let router = state.router();
        let register = |timeouts: Value| {
            let router = router.clone();
            async move {
                let mut request: Value = serde_json::from_str(&registration_body()).unwrap();
                request["functions"][0]["timeouts"] = timeouts;
                router
                    .oneshot(authenticated_request(
                        "POST",
                        "/fn/register",
                        Some(&request.to_string()),
                    ))
                    .await
                    .unwrap()
                    .status()
            }
        };
        // Go Timeouts has string fields only; an alias of a field name is
        // not silently dropped.
        for rejected in [json!({"start": 10}), json!("10s"), json!({"Start": "10s"})] {
            assert_eq!(
                register(rejected.clone()).await,
                StatusCode::BAD_REQUEST,
                "{rejected}"
            );
        }
        // Go never validates the strings: an unparseable one is no timeout.
        let accepted = json!({"start": "10s", "finish": "1m30s"});
        assert_eq!(register(accepted.clone()).await, StatusCode::OK);
        assert_eq!(register(json!({"finish": "soon"})).await, StatusCode::OK);
        assert_eq!(register(accepted.clone()).await, StatusCode::OK);
        let config: String = sqlx::query_scalar("SELECT config FROM functions")
            .fetch_one(&state.db)
            .await
            .unwrap();
        let config: Value = serde_json::from_str(&config).unwrap();
        assert_eq!(config["timeouts"], accepted);
        state.close().await;
    }

    #[tokio::test]
    async fn singleton_registers_as_go_inngest_singleton() {
        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let state = open_state(&valkey, &directory).await;
        let router = state.router();
        let register = |singleton: Value| {
            let router = router.clone();
            async move {
                let mut request: Value = serde_json::from_str(&registration_body()).unwrap();
                request["functions"][0]["singleton"] = singleton;
                router
                    .oneshot(authenticated_request(
                        "POST",
                        "/fn/register",
                        Some(&request.to_string()),
                    ))
                    .await
                    .unwrap()
                    .status()
            }
        };
        for rejected in [
            json!({"mode": "replace"}),
            json!({"mode": 1}),
            json!({"key": 5}),
            json!({"key": "event.data."}),
            json!({"Mode": "skip"}),
            json!("skip"),
        ] {
            assert_eq!(
                register(rejected.clone()).await,
                StatusCode::BAD_REQUEST,
                "{rejected}"
            );
        }
        // Go's mode defaults to skip; the canonical config is stored.
        assert_eq!(register(json!({})).await, StatusCode::OK);
        let config = |state: &AppState| {
            let db = state.db.clone();
            async move {
                let config: String = sqlx::query_scalar("SELECT config FROM functions")
                    .fetch_one(&db)
                    .await
                    .unwrap();
                serde_json::from_str::<Value>(&config).unwrap()
            }
        };
        assert_eq!(config(&state).await["singleton"], json!({"mode": "skip"}));
        let keyed = json!({"key": "event.data.user", "mode": "cancel"});
        assert_eq!(register(keyed.clone()).await, StatusCode::OK);
        assert_eq!(config(&state).await["singleton"], keyed);
        state.close().await;
    }

    #[tokio::test]
    async fn debounce_registers_as_go_inngest_debounce() {
        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let state = open_state(&valkey, &directory).await;
        let router = state.router();
        let register = |debounce: Value| {
            let router = router.clone();
            async move {
                let mut request: Value = serde_json::from_str(&registration_body()).unwrap();
                request["functions"][0]["debounce"] = debounce;
                router
                    .oneshot(authenticated_request(
                        "POST",
                        "/fn/register",
                        Some(&request.to_string()),
                    ))
                    .await
                    .unwrap()
                    .status()
            }
        };
        for rejected in [
            json!({}),
            json!({"period": "500ms"}),
            json!({"period": "169h"}),
            json!({"period": "soon"}),
            json!({"period": 5}),
            json!({"period": "5s", "key": 1}),
            json!({"period": "5s", "key": "event.data."}),
            json!({"period": "5s", "timeout": 3}),
            json!({"Period": "5s"}),
            json!("5s"),
        ] {
            assert_eq!(
                register(rejected.clone()).await,
                StatusCode::BAD_REQUEST,
                "{rejected}"
            );
        }
        let accepted = json!({"key": "event.data.user", "period": "5s", "timeout": "1m"});
        assert_eq!(register(accepted.clone()).await, StatusCode::OK);
        let config: String = sqlx::query_scalar("SELECT config FROM functions")
            .fetch_one(&state.db)
            .await
            .unwrap();
        let config: Value = serde_json::from_str(&config).unwrap();
        assert_eq!(config["debounce"], accepted);
        state.close().await;
    }

    #[tokio::test]
    async fn batch_events_register_as_go_event_batch_config() {
        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let state = open_state(&valkey, &directory).await;
        let router = state.router();
        let register = |changes: Value| {
            let router = router.clone();
            async move {
                let mut request: Value = serde_json::from_str(&registration_body()).unwrap();
                for (field, value) in changes.as_object().unwrap() {
                    request["functions"][0][field] = value.clone();
                }
                router
                    .oneshot(authenticated_request(
                        "POST",
                        "/fn/register",
                        Some(&request.to_string()),
                    ))
                    .await
                    .unwrap()
                    .status()
            }
        };
        let batch = json!({"maxSize": 5, "timeout": "10s"});
        for rejected in [
            json!({"batchEvents": {}}),
            json!({"batchEvents": {"maxSize": 1, "timeout": "10s"}}),
            json!({"batchEvents": {"maxSize": 5, "timeout": "500ms"}}),
            json!({"batchEvents": {"maxSize": 5, "timeout": "soon"}}),
            json!({"batchEvents": {"maxSize": 5, "timeout": "10s", "key": "event.data."}}),
            json!({"batchEvents": {"MaxSize": 5, "timeout": "10s"}}),
            json!({"batchEvents": "10s"}),
            // Batching excludes cancellation, debounce, singleton and priority.run.
            json!({"batchEvents": batch, "cancel": [{"event": "x/cancel"}]}),
            json!({"batchEvents": batch, "debounce": {"period": "5s"}}),
            json!({"batchEvents": batch, "singleton": {}}),
            json!({"batchEvents": batch, "priority": {"run": "event.data.priority"}}),
        ] {
            assert_eq!(
                register(rejected.clone()).await,
                StatusCode::BAD_REQUEST,
                "{rejected}"
            );
        }
        let accepted = json!({"key": "event.data.user", "maxSize": 5, "timeout": "10s", "if": "event.data.n > 1"});
        assert_eq!(
            register(json!({"batchEvents": accepted})).await,
            StatusCode::OK
        );
        let config: String = sqlx::query_scalar("SELECT config FROM functions")
            .fetch_one(&state.db)
            .await
            .unwrap();
        let config: Value = serde_json::from_str(&config).unwrap();
        assert_eq!(config["batchEvents"], accepted);
        // Options batching does not exclude stay compatible with it.
        assert_eq!(
            register(json!({"batchEvents": batch, "timeouts": {"finish": "1m"}, "retries": 1}))
                .await,
            StatusCode::OK
        );
        state.close().await;
    }

    #[tokio::test]
    async fn event_trigger_expressions_register_with_go_validation() {
        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let state = open_state(&valkey, &directory).await;
        let router = state.router();
        let register = |triggers: Value| {
            let router = router.clone();
            async move {
                let mut request: Value = serde_json::from_str(&registration_body()).unwrap();
                request["functions"][0]["triggers"] = triggers;
                router
                    .oneshot(authenticated_request(
                        "POST",
                        "/fn/register",
                        Some(&request.to_string()),
                    ))
                    .await
                    .unwrap()
                    .status()
            }
        };
        // Go EventTrigger.Validate: the expression must compile; unknown
        // trigger fields and an identical repeated trigger are refused.
        for rejected in [
            json!([{"event": "a/b", "expression": "event.data.x =="}]),
            json!([{"event": "a/b", "expression": 5}]),
            json!([{"event": "a/b", "unknown": 1}]),
            json!([
                {"event": "a/b", "expression": "event.data.x == 1"},
                {"event": "a/b", "expression": "event.data.x == 1"}
            ]),
        ] {
            assert_eq!(
                register(rejected.clone()).await,
                StatusCode::BAD_REQUEST,
                "{rejected}"
            );
        }
        // The same event may repeat with different expressions.
        let accepted = json!([
            {"event": "a/b", "expression": "event.data.x == 1"},
            {"event": "a/b", "expression": "event.data.x == 2"},
            {"event": "c/d"}
        ]);
        assert_eq!(register(accepted.clone()).await, StatusCode::OK);
        let config: String = sqlx::query_scalar("SELECT config FROM functions")
            .fetch_one(&state.db)
            .await
            .unwrap();
        let config: Value = serde_json::from_str(&config).unwrap();
        assert_eq!(config["triggers"], accepted);
        state.close().await;
    }

    fn m2_registration_body() -> String {
        let mut request: Value = serde_json::from_str(&registration_body()).unwrap();
        request["functions"][0]
            .as_object_mut()
            .unwrap()
            .remove("idempotency");
        serde_json::to_string(&request).unwrap()
    }

    fn event_request(uri: &str, body: &str, seed: Option<&str>) -> Request<axum::body::Body> {
        let mut builder = Request::builder()
            .method("POST")
            .uri(uri)
            .header("content-type", "application/json");
        if let Some(seed) = seed {
            builder = builder.header(intake::EVENT_ID_SEED_HEADER, seed);
        }
        builder
            .body(axum::body::Body::from(body.to_owned()))
            .unwrap()
    }

    fn registration_body_with_function(body: &str, name: &str, slug: &str, uri: &str) -> String {
        let mut request: Value = serde_json::from_str(body).unwrap();
        request["functions"][0]["name"] = json!(name);
        request["functions"][0]["id"] = json!(slug);
        request["functions"][0]["steps"]["step-one"]["runtime"]["url"] = json!(uri);
        request.to_string()
    }

    async fn response_json(response: Response) -> Value {
        let bytes = to_bytes(response.into_body(), REGISTRATION_BODY_LIMIT)
            .await
            .unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    #[tokio::test]
    async fn authenticated_registration_round_trips_after_restart() {
        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let state = open_state(&valkey, &directory).await;
        let router = state.router();
        let body = registration_body();

        let unauthorized = router
            .clone()
            .oneshot(
                Request::post("/fn/register")
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from(body.clone()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);

        let response = router
            .clone()
            .oneshot(authenticated_request("POST", "/fn/register", Some(&body)))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let reply = response_json(response).await;
        assert_eq!(reply["ok"], true);
        assert_eq!(reply["modified"], true);
        let app_id = reply["app_id"].as_str().unwrap().to_owned();
        assert_eq!(app_id, "febd8d46-4216-5f3d-8d38-edb6c0fb5d5e");
        let config: String = sqlx::query_scalar(
            "SELECT config FROM functions WHERE app_id = ? AND slug = 'hello-world'",
        )
        .bind(&app_id)
        .fetch_one(&state.db)
        .await
        .unwrap();
        let config: Value = serde_json::from_str(&config).unwrap();
        let function_id: String = sqlx::query_scalar(
            "SELECT id FROM functions WHERE app_id = ? AND slug = 'hello-world'",
        )
        .bind(&app_id)
        .fetch_one(&state.db)
        .await
        .unwrap();
        assert_eq!(config["id"], function_id);
        assert_eq!(function_id, "1717c08e-8f84-5587-b94b-8d26bda4bf3c");
        assert_eq!(config["fv"], 1);
        assert_eq!(config["slug"], "hello-world");
        assert_eq!(config["triggers"][0]["event"], "test/event");
        assert_eq!(
            config["steps"][0]["uri"],
            "http://localhost:3000/api/inngest"
        );
        assert_eq!(config["steps"][0]["retries"], 3);
        assert_eq!(config["rateLimit"]["limit"], 1);
        assert_eq!(config["rateLimit"]["period"], "24h0m0s");
        assert_eq!(config["rateLimit"]["key"], "event.data.id");
        assert!(config["steps"][0].get("runtime").is_none());

        let repeated = router
            .clone()
            .oneshot(authenticated_request("POST", "/fn/register", Some(&body)))
            .await
            .unwrap();
        let repeated = response_json(repeated).await;
        assert_eq!(repeated["modified"], false);
        assert_eq!(repeated["app_id"], app_id);

        let changed_body = body.replace("build-1", "build-2").replace(
            "http://127.0.0.1:3000/api/inngest?probe=1",
            "http://127.0.0.1:3000/api/inngest?b=2&a=1&probe=x",
        );
        let changed = router
            .clone()
            .oneshot(authenticated_request(
                "POST",
                "/fn/register",
                Some(&changed_body),
            ))
            .await
            .unwrap();
        assert_eq!(changed.status(), StatusCode::OK);
        let changed = response_json(changed).await;
        assert_eq!(changed["modified"], true);
        let active_config: String = sqlx::query_scalar(
            "SELECT config FROM functions
             WHERE app_id = ? AND slug = 'hello-world' AND archived_at IS NULL",
        )
        .bind(&app_id)
        .fetch_one(&state.db)
        .await
        .unwrap();
        let active_config: Value = serde_json::from_str(&active_config).unwrap();
        assert_eq!(active_config["id"], function_id);
        assert_eq!(
            active_config["steps"][0]["uri"],
            "http://localhost:3000/api/inngest?a=1&b=2"
        );
        let function_version: i64 = sqlx::query_scalar(
            "SELECT json_extract(config, '$.fv') FROM functions WHERE app_id = ? AND slug = 'hello-world'",
        )
        .bind(&app_id)
        .fetch_one(&state.db)
        .await
        .unwrap();
        assert_eq!(function_version, 2);

        state.close().await;
        let restarted = open_state(&valkey, &directory).await;
        let restarted_router = restarted.router();
        let unauthorized_readback = restarted_router
            .clone()
            .oneshot(
                Request::get(format!("/v1/apps/{app_id}/functions"))
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(unauthorized_readback.status(), StatusCode::UNAUTHORIZED);
        let readback = restarted
            .router()
            .oneshot(authenticated_request(
                "GET",
                &format!("/v1/apps/{app_id}/functions"),
                None,
            ))
            .await
            .unwrap();
        assert_eq!(readback.status(), StatusCode::OK);
        let stored = response_json(readback).await;
        assert_eq!(stored["app"]["name"], "m1-test-app");
        assert_eq!(stored["app"]["sdkLanguage"], "js");
        assert_eq!(stored["functions"][0]["slug"], "hello-world");
        assert_eq!(
            stored["functions"][0]["descriptor"]["triggers"][0]["event"],
            "test/event"
        );
        assert_eq!(stored["functions"][0]["executable"], false);
        assert_eq!(
            stored["functions"][0]["descriptor"]["steps"][0]["uri"],
            "http://localhost:3000/api/inngest?a=1&b=2"
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM goose_db_version")
                .fetch_one(&restarted.db)
                .await
                .unwrap(),
            6 // Goose's applied version-0 sentinel plus schema versions 1–5.
        );
        restarted.close().await;
    }

    #[tokio::test]
    async fn archived_slug_with_rotated_uri_uses_the_go_deterministic_identity() {
        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let state = open_state(&valkey, &directory).await;
        let router = state.router();
        let original_uri = "http://127.0.0.1:3000/api/inngest?probe=1";
        let original_body = registration_body();

        let first = router
            .clone()
            .oneshot(authenticated_request(
                "POST",
                "/fn/register",
                Some(&original_body),
            ))
            .await
            .unwrap();
        assert_eq!(first.status(), StatusCode::OK);
        let first = response_json(first).await;
        let app_id = first["app_id"].as_str().unwrap().to_owned();
        let original_id: String = sqlx::query_scalar(
            "SELECT id FROM functions
             WHERE app_id = ? AND slug = 'hello-world' AND archived_at IS NULL",
        )
        .bind(&app_id)
        .fetch_one(&state.db)
        .await
        .unwrap();
        assert_eq!(original_id, "1717c08e-8f84-5587-b94b-8d26bda4bf3c");

        let replacement = registration_body_with_function(
            &original_body,
            "Other Function",
            "other-function",
            original_uri,
        );
        let replaced = router
            .clone()
            .oneshot(authenticated_request(
                "POST",
                "/fn/register",
                Some(&replacement),
            ))
            .await
            .unwrap();
        assert_eq!(replaced.status(), StatusCode::OK);
        let archived_at: Option<String> =
            sqlx::query_scalar("SELECT archived_at FROM functions WHERE id = ?")
                .bind(&original_id)
                .fetch_one(&state.db)
                .await
                .unwrap();
        assert!(archived_at.is_some());

        let rotated_uri = "http://127.0.0.1:3000/api/inngest?b=2&a=1&probe=x";
        let rotated = registration_body_with_function(
            &original_body,
            "Hello World",
            "hello-world",
            rotated_uri,
        );
        let response = router
            .oneshot(authenticated_request(
                "POST",
                "/fn/register",
                Some(&rotated),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let response = response_json(response).await;
        assert_eq!(response["modified"], true);

        let active: (String, String) = sqlx::query_as(
            "SELECT id, config FROM functions
             WHERE app_id = ? AND slug = 'hello-world' AND archived_at IS NULL",
        )
        .bind(&app_id)
        .fetch_one(&state.db)
        .await
        .unwrap();
        assert_eq!(active.0, "78a8b588-5b57-5d3a-bd1e-2ab57594bf8f");
        assert_ne!(active.0, original_id);
        let descriptor: Value = serde_json::from_str(&active.1).unwrap();
        assert_eq!(descriptor["fv"], 1);
        assert_eq!(
            descriptor["steps"][0]["uri"],
            "http://localhost:3000/api/inngest?a=1&b=2"
        );
        state.close().await;
    }

    #[tokio::test]
    async fn health_is_liveness_and_readiness_tracks_authenticated_dependencies() {
        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let state = open_state(&valkey, &directory).await;
        let router = state.router();

        let response = router
            .clone()
            .oneshot(
                Request::get("/health")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);

        let response = router
            .clone()
            .oneshot(
                Request::get("/ready")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);

        valkey.healthy.store(false, Ordering::SeqCst);
        let response = router
            .clone()
            .oneshot(
                Request::get("/ready")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let response = router
            .oneshot(
                Request::get("/health")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        state.close().await;
    }

    #[tokio::test]
    async fn readiness_bounds_sqlite_pool_waits() {
        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let state = open_state(&valkey, &directory).await;
        let held_connection = state.db.acquire().await.unwrap();
        let response = tokio::time::timeout(
            Duration::from_secs(2),
            state.router().oneshot(
                Request::get("/ready")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = response_json(response).await;
        assert_eq!(body["sqlite"], false);
        assert_eq!(body["valkey"], true);
        drop(held_connection);
        state.close().await;
    }

    #[tokio::test]
    async fn bad_valkey_password_fails_startup_without_echoing_secret() {
        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let database_path = directory.path().join("must-not-be-created.sqlite");
        let config = Config {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            server_kind: crate::ServerKind::Cloud,
            sqlite_path: database_path.clone(),
            signing_key: SIGNING_KEY.to_owned(),
            event_keys: Vec::new(),
            valkey: valkey.config("wrong-secret"),
        };
        let error = AppState::open(&config).await.err().unwrap();
        assert!(error.contains("authentication failed"));
        assert!(!error.contains("wrong-secret"));
        assert!(!database_path.exists());
    }

    #[tokio::test]
    async fn event_ingress_requires_separate_event_key_and_rejects_before_mutation() {
        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let state = open_state(&valkey, &directory).await;
        let router = state.router();
        let before: (i64, i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT COUNT(*) FROM apps), (SELECT COUNT(*) FROM functions),
                    (SELECT COUNT(*) FROM events), (SELECT COUNT(*) FROM function_runs)",
        )
        .fetch_one(&state.db)
        .await
        .unwrap();

        let response = router
            .clone()
            .oneshot(authenticated_request(
                "POST",
                "/e/signkey-test-key",
                Some("{}"),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = response_json(response).await;
        assert_eq!(body["status"], 503);
        assert_eq!(
            body["error"],
            "Event keys are required to process events securely"
        );
        let after: (i64, i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT COUNT(*) FROM apps), (SELECT COUNT(*) FROM functions),
                    (SELECT COUNT(*) FROM events), (SELECT COUNT(*) FROM function_runs)",
        )
        .fetch_one(&state.db)
        .await
        .unwrap();
        assert_eq!(after, before);
        state.close().await;
    }

    #[tokio::test]
    async fn seeded_ulid_retries_reprocess_events_with_go_function_dedupe() {
        type StoredEvent = (
            Vec<u8>,
            String,
            String,
            Option<String>,
            String,
            String,
            String,
        );

        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let state = open_state_with_keys(&valkey, &directory, vec!["evt-key".to_owned()]).await;
        let router = state.router();
        let registration = router
            .clone()
            .oneshot(authenticated_request(
                "POST",
                "/fn/register",
                Some(&m2_registration_body()),
            ))
            .await
            .unwrap();
        assert_eq!(registration.status(), StatusCode::OK);

        let seed = "1743130137367,eii2YKXRVTJPuA==";
        let first = router
            .clone()
            .oneshot(event_request(
                "/e/evt-key",
                r#"{"name":"test/event","data":{"id":"source","n":1,"_inngest":{"internal":true}}}"#,
                Some(seed),
            ))
            .await
            .unwrap();
        assert_eq!(first.status(), StatusCode::OK);
        let first_body = response_json(first).await;
        let internal_id = first_body["ids"][0].as_str().unwrap().to_owned();

        // A retry still stores/processes the event. A function registered
        // since the first request gets its own run for the stable caller ID.
        let mut second_app: Value = serde_json::from_str(&m2_registration_body()).unwrap();
        second_app["appName"] = json!("seeded-retry-second-app");
        second_app["functions"][0]["id"] = json!("seeded-second-function");
        second_app["functions"][0]["name"] = json!("Seeded Second Function");
        let registration = router
            .clone()
            .oneshot(authenticated_request(
                "POST",
                "/fn/register",
                Some(&second_app.to_string()),
            ))
            .await
            .unwrap();
        assert_eq!(registration.status(), StatusCode::OK);

        let retry = router
            .clone()
            .oneshot(event_request(
                "/e/evt-key",
                r#"{"data":{"_inngest":{"ignored":true},"n":1.0,"id":"source"},"user":null,"name":"test/event"}"#,
                Some(seed),
            ))
            .await
            .unwrap();
        assert_eq!(retry.status(), StatusCode::OK);
        assert_eq!(response_json(retry).await, first_body);

        let retry_noncanonical_seed = router
            .clone()
            .oneshot(event_request(
                "/e/evt-key",
                r#"{"name":"test/event","data":{"id":"source","n":1.0}}"#,
                Some("1743130137367,eii2YKXRVTJPuB=="),
            ))
            .await
            .unwrap();
        assert_eq!(retry_noncanonical_seed.status(), StatusCode::OK);
        assert_eq!(response_json(retry_noncanonical_seed).await, first_body);

        // Go has no global payload conflict for a reused seed. It stores the
        // accepted event and applies ordinary per-function run idempotency.
        let changed_payload = router
            .clone()
            .oneshot(event_request(
                "/e/evt-key",
                r#"{"name":"test/event","data":{"id":"different"}}"#,
                Some(seed),
            ))
            .await
            .unwrap();
        assert_eq!(changed_payload.status(), StatusCode::OK);
        assert_eq!(response_json(changed_payload).await, first_body);

        let events: Vec<StoredEvent> = sqlx::query_as(
            "SELECT internal_id, event_id, event_name, event_v, event_ts, event_data, event_user
                 FROM events ORDER BY rowid",
        )
        .fetch_all(&state.db)
        .await
        .unwrap();
        assert_eq!(events.len(), 4);
        assert!(events.iter().all(|event| {
            let internal_bytes: [u8; 16] = event.0.as_slice().try_into().unwrap();
            intake::ulid_string(&internal_bytes) == internal_id
        }));
        assert!(events.iter().all(|event| event.1 == internal_id));
        assert!(events.iter().all(|event| event.2 == "test/event"));
        assert!(events.iter().all(|event| event.3.is_none()));
        assert!(events.iter().all(|event| event.4.contains(' ')));
        assert!(!events[0].5.contains("_inngest"));
        assert_eq!(
            serde_json::from_str::<Value>(&events[3].5).unwrap(),
            json!({"id": "different"})
        );
        assert_eq!(events[0].6, "{}");
        let event_types: (String, String) =
            sqlx::query_as("SELECT typeof(internal_id), typeof(event_ts) FROM events")
                .fetch_one(&state.db)
                .await
                .unwrap();
        assert_eq!(event_types, ("blob".to_owned(), "text".to_owned()));
        let counts: (i64, i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT COUNT(*) FROM events), (SELECT COUNT(*) FROM function_runs),
                    (SELECT COUNT(*) FROM native_function_event_dedupe),
                    (SELECT COUNT(*) FROM native_outbox)",
        )
        .fetch_one(&state.db)
        .await
        .unwrap();
        assert_eq!(counts, (4, 2, 2, 2));
        let runs: Vec<(Vec<u8>, Vec<u8>, Option<String>)> =
            sqlx::query_as("SELECT run_id, event_id, workspace_id FROM function_runs")
                .fetch_all(&state.db)
                .await
                .unwrap();
        assert_eq!(runs.len(), 2);
        assert!(runs.iter().all(|run| run.0.len() == 16));
        assert!(runs.iter().all(|run| run.1 == events[0].0));
        assert!(
            runs.iter()
                .all(|run| { run.2.as_deref() == Some("00000000-0000-4000-b000-000000000000") })
        );
        let outboxes: Vec<String> =
            sqlx::query_scalar("SELECT payload FROM native_outbox ORDER BY id")
                .fetch_all(&state.db)
                .await
                .unwrap();
        assert_eq!(outboxes.len(), 2);
        assert!(outboxes.iter().all(|outbox| {
            let source: Value = serde_json::from_str(outbox).unwrap();
            source["v"] == 1 && source["identity"]["appId"].as_str().is_some()
        }));
        assert!(
            outboxes
                .iter()
                .all(|outbox| outbox.contains("\"test/event\""))
        );
        let legacy_tenant: (Option<String>, Option<String>) =
            sqlx::query_as("SELECT account_id, workspace_id FROM events")
                .fetch_one(&state.db)
                .await
                .unwrap();
        assert_eq!(legacy_tenant, (None, None));
        state.close().await;
    }

    #[tokio::test]
    async fn go_event_field_aliases_preserve_http_storage_and_dedupe_contracts() {
        async fn post(address: SocketAddr, body: &str) -> (u16, Value) {
            let mut stream = TcpStream::connect(address).await.unwrap();
            let request = format!(
                "POST /e/evt-key HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(request.as_bytes()).await.unwrap();
            let mut response = String::new();
            tokio::time::timeout(Duration::from_secs(2), stream.read_to_string(&mut response))
                .await
                .unwrap()
                .unwrap();
            let (headers, body) = response.split_once("\r\n\r\n").unwrap();
            let status = headers.split_whitespace().nth(1).unwrap().parse().unwrap();
            (status, serde_json::from_str(body).unwrap())
        }

        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let state = open_state_with_keys(&valkey, &directory, vec!["evt-key".to_owned()]).await;
        let registration = state
            .router()
            .oneshot(authenticated_request(
                "POST",
                "/fn/register",
                Some(&m2_registration_body()),
            ))
            .await
            .unwrap();
        assert_eq!(registration.status(), StatusCode::OK);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop_tx, stop_rx) = oneshot::channel::<()>();
        let router = state.router();
        let server = tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(async {
                    let _ = stop_rx.await;
                })
                .await
                .unwrap();
        });

        // Each spelling is decoded as Go's id field. Every request persists,
        // while every spelling still shares the caller's function run key.
        for id_alias in ["ID", "Id", "iD"] {
            for _ in 0..2 {
                let fields = if id_alias == "ID" {
                    r#""name":"test/event","data":{"n":9007199254740993,"_inngest":{"internal":true}},"ts":4102444800000,"v":"v1","user":{"n":9007199254740993}"#
                } else {
                    r#""NAME":"test/event","DATA":{"n":9007199254740993,"_inngest":{"internal":true}},"Tſ":4102444800000,"V":"v1","UſER":{"n":9007199254740993}"#
                };
                let body = format!(r#"{{"{id_alias}":"x",{fields}}}"#);
                let (status, response) = post(address, &body).await;
                assert_eq!(status, 200, "{response}");
            }
            let counts: (i64, i64, i64) = sqlx::query_as(
                "SELECT (SELECT COUNT(*) FROM events), (SELECT COUNT(*) FROM function_runs),
                        (SELECT COUNT(*) FROM native_outbox)",
            )
            .fetch_one(&state.db)
            .await
            .unwrap();
            let expected_events = match id_alias {
                "ID" => 2,
                "Id" => 4,
                _ => 6,
            };
            assert_eq!(counts, (expected_events, 1, 1));
        }
        let stored: Vec<(String, String, String, String, String, String)> = sqlx::query_as(
            "SELECT event_id, event_name, event_data, event_user, event_v, event_ts
             FROM events ORDER BY rowid",
        )
        .fetch_all(&state.db)
        .await
        .unwrap();
        for (id, name, data, user, version, timestamp) in stored {
            assert_eq!(id, "x");
            assert_eq!(name, "test/event");
            assert_eq!(
                serde_json::from_str::<Value>(&data).unwrap(),
                json!({"n": 9007199254740992.0})
            );
            assert_eq!(
                serde_json::from_str::<Value>(&user).unwrap(),
                json!({"n": 9007199254740992.0})
            );
            assert_eq!(version, "v1");
            assert_eq!(timestamp, "2100-01-01 00:00:00.000");
        }
        let payload: Value = serde_json::from_str(
            &sqlx::query_scalar::<_, String>("SELECT payload FROM native_outbox")
                .fetch_one(&state.db)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            payload["event"],
            json!({
                "id": "x", "name": "test/event", "data": {"n": 9007199254740992.0},
                "user": {"n": 9007199254740992.0}, "v": "v1", "ts": 4102444800000_i64
            })
        );
        assert_eq!(payload["scheduled_at_ms"], 4102444800000_i64);

        // Go decodes repeated and aliased fields in order: the last one wins,
        // null leaves a string alone and maps merge.
        for (body, stored) in [
            (r#""id":"a","ID":"b","data":{}"#, ("b", r#"{}"#)),
            (
                r#""id":"stable","\u0069d":null,"data":{}"#,
                ("stable", r#"{}"#),
            ),
            (
                r#""id":"m","data":{"first":1},"DATA":{"second":2}"#,
                ("m", r#"{"first":1.0,"second":2.0}"#),
            ),
        ] {
            let body = format!(r#"{{"name":"test/event",{body}}}"#);
            let (status, response) = post(address, &body).await;
            assert_eq!(status, 200, "{body}: {response}");
            let row: (String, String) = sqlx::query_as(
                "SELECT event_id, event_data FROM events ORDER BY rowid DESC LIMIT 1",
            )
            .fetch_one(&state.db)
            .await
            .unwrap();
            assert_eq!((row.0.as_str(), row.1.as_str()), stored, "{body}");
        }

        // Dotless-i is not in Go's ASCII-I fold set. General Unicode
        // uppercasing would incorrectly turn this unknown field into an alias.
        let (status, response) = post(
            address,
            r#"{"ıd":"wrong","id":"x","name":"test/event","data":{}}"#,
        )
        .await;
        assert_eq!(status, 200, "{response}");
        let unknown_alias_id: String =
            sqlx::query_scalar("SELECT event_id FROM events ORDER BY rowid DESC LIMIT 1")
                .fetch_one(&state.db)
                .await
                .unwrap();
        assert_eq!(unknown_alias_id, "x");

        // Go simple lowercasing of event names differs from field-key folding.
        let events: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM events")
            .fetch_one(&state.db)
            .await
            .unwrap();
        for name in [
            "İNNGEST/internal",
            r"\u0130nngest/internal",
            "InNgEsT/internal",
        ] {
            let (status, response) =
                post(address, &format!(r#"{{"name":"{name}","data":{{}}}}"#)).await;
            assert_eq!(status, 400, "{name}: {response}");
            let error = response["error"].as_str().unwrap();
            assert!(error.starts_with("event name is reserved for internal use: "));
        }
        // An earlier value of the wrong type is still an error.
        let (status, response) =
            post(address, r#"{"id":42,"id":"stable","name":"test/event"}"#).await;
        assert_eq!(status, 400, "{response}");
        let after: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM events")
            .fetch_one(&state.db)
            .await
            .unwrap();
        assert_eq!(after, events);

        // Arbitrary nested data remains ordinary map[string]any JSON. Dotted-I
        // is not an id alias, and long-s does not lowercase to ASCII s in names.
        let (status, response) = post(address, r#"{"İD":"wrong","id":"x","name":"test/event","data":{"nested":{"value":1,"value":2}},"user":{"value":1,"value":2}}"#).await;
        assert_eq!(status, 200, "{response}");
        let (id, data, user): (String, String, String) = sqlx::query_as(
            "SELECT event_id, event_data, event_user FROM events ORDER BY rowid DESC LIMIT 1",
        )
        .fetch_one(&state.db)
        .await
        .unwrap();
        assert_eq!(id, "x");
        assert_eq!(
            serde_json::from_str::<Value>(&data).unwrap(),
            json!({"nested":{"value":2.0}})
        );
        assert_eq!(
            serde_json::from_str::<Value>(&user).unwrap(),
            json!({"value":2.0})
        );
        let (status, response) = post(address, r#"{"name":"inngeſt/internal","data":{}}"#).await;
        assert_eq!(status, 200, "{response}");
        stop_tx.send(()).unwrap();
        server.await.unwrap();
        state.close().await;
    }

    #[tokio::test]
    async fn caller_event_id_deduplicates_runs_per_function_for_twenty_four_hours() {
        const IDEMPOTENCY_WINDOW_MS: i64 = 24 * 60 * 60 * 1_000;

        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let state = open_state_with_keys(&valkey, &directory, vec!["evt-key".to_owned()]).await;
        let router = state.router();

        let first_registration = router
            .clone()
            .oneshot(authenticated_request(
                "POST",
                "/fn/register",
                Some(&m2_registration_body()),
            ))
            .await
            .unwrap();
        assert_eq!(first_registration.status(), StatusCode::OK);
        let first_function_id: String =
            sqlx::query_scalar("SELECT id FROM functions WHERE archived_at IS NULL")
                .fetch_one(&state.db)
                .await
                .unwrap();

        let first = router
            .clone()
            .oneshot(event_request(
                "/e/evt-key",
                r#"{"id":"order-42","name":"test/event","data":{"n":1}}"#,
                None,
            ))
            .await
            .unwrap();
        assert_eq!(first.status(), StatusCode::OK);
        let first_id = response_json(first).await["ids"][0]
            .as_str()
            .unwrap()
            .to_owned();

        // A newly registered function has its own 24-hour idempotency key for
        // this caller event ID, even though the first function already ran it.
        let mut second_app: Value = serde_json::from_str(&m2_registration_body()).unwrap();
        second_app["appName"] = json!("m2-second-app");
        second_app["functions"][0]["id"] = json!("second-function");
        second_app["functions"][0]["name"] = json!("Second Function");
        let registration = router
            .clone()
            .oneshot(authenticated_request(
                "POST",
                "/fn/register",
                Some(&second_app.to_string()),
            ))
            .await
            .unwrap();
        assert_eq!(registration.status(), StatusCode::OK);
        let second_function_id: String = sqlx::query_scalar(
            "SELECT id FROM functions WHERE name = 'Second Function' AND archived_at IS NULL",
        )
        .fetch_one(&state.db)
        .await
        .unwrap();
        assert_ne!(first_function_id, second_function_id);

        let second = router
            .clone()
            .oneshot(event_request(
                "/e/evt-key",
                r#"{"id":"order-42","name":"test/event","data":{"n":2}}"#,
                Some("1743130137369,eii2YKXRVTJPuA=="),
            ))
            .await
            .unwrap();
        assert_eq!(second.status(), StatusCode::OK);
        let second_id = response_json(second).await["ids"][0]
            .as_str()
            .unwrap()
            .to_owned();
        assert_ne!(first_id, second_id);

        // The caller's event ID deduplicates independently for each function.
        // A different payload does not conflict: Go stores each event and only
        // suppresses the duplicate function run.
        let third = router
            .clone()
            .oneshot(event_request(
                "/e/evt-key",
                r#"{"id":"order-42","name":"test/event","data":{"n":3}}"#,
                None,
            ))
            .await
            .unwrap();
        assert_eq!(third.status(), StatusCode::OK);
        let third_id = response_json(third).await["ids"][0]
            .as_str()
            .unwrap()
            .to_owned();
        assert_ne!(second_id, third_id);

        let counts: (i64, i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT COUNT(*) FROM events), (SELECT COUNT(*) FROM function_runs),
                    (SELECT COUNT(*) FROM native_function_event_dedupe),
                    (SELECT COUNT(*) FROM native_outbox)",
        )
        .fetch_one(&state.db)
        .await
        .unwrap();
        assert_eq!(counts, (3, 2, 2, 2));
        let scheduled_functions: Vec<String> = sqlx::query_scalar(
            "SELECT function_id FROM function_runs ORDER BY run_started_at, run_id",
        )
        .fetch_all(&state.db)
        .await
        .unwrap();
        assert_eq!(scheduled_functions.len(), 2);
        assert!(scheduled_functions.contains(&first_function_id));
        assert!(scheduled_functions.contains(&second_function_id));

        let (created_at_ms, expires_at_ms): (i64, i64) = sqlx::query_as(
            "SELECT created_at_ms, expires_at_ms FROM native_function_event_dedupe
             WHERE function_id = ? AND event_id = 'order-42'",
        )
        .bind(&first_function_id)
        .fetch_one(&state.db)
        .await
        .unwrap();
        assert_eq!(expires_at_ms - created_at_ms, IDEMPOTENCY_WINDOW_MS);

        let original_run: Vec<u8> = sqlx::query_scalar(
            "SELECT run_id FROM native_function_event_dedupe
             WHERE function_id = ? AND event_id = 'order-42'",
        )
        .bind(&first_function_id)
        .fetch_one(&state.db)
        .await
        .unwrap();
        // Put more expired keys ahead of the caller's key than bounded pruning
        // can remove. Intake must renew the surviving key, while
        // still suppressing the other function's live key.
        sqlx::query(
            "WITH RECURSIVE backlog(n) AS (
                 SELECT 1 UNION ALL SELECT n + 1 FROM backlog WHERE n < 257
             )
             INSERT INTO native_function_event_dedupe
                 (account_id, workspace_id, function_id, event_id, run_id, created_at_ms, expires_at_ms)
             SELECT account_id, workspace_id, function_id, 'expired-backlog-' || n, run_id, 0, 1
             FROM native_function_event_dedupe CROSS JOIN backlog
             WHERE function_id = ? AND event_id = 'order-42'",
        ).bind(&first_function_id).execute(&state.db).await.unwrap();
        sqlx::query(
            "UPDATE native_function_event_dedupe
             SET created_at_ms = 0, expires_at_ms = 2
             WHERE function_id = ? AND event_id = 'order-42'",
        )
        .bind(&first_function_id)
        .execute(&state.db)
        .await
        .unwrap();
        let after_expiry = router
            .clone()
            .oneshot(event_request(
                "/e/evt-key",
                r#"{"id":"order-42","name":"test/event","data":{"n":4}}"#,
                None,
            ))
            .await
            .unwrap();
        assert_eq!(after_expiry.status(), StatusCode::OK);
        let counts: (i64, i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT COUNT(*) FROM events), (SELECT COUNT(*) FROM function_runs),
                    (SELECT COUNT(*) FROM native_function_event_dedupe),
                    (SELECT COUNT(*) FROM native_outbox)",
        )
        .fetch_one(&state.db)
        .await
        .unwrap();
        assert_eq!(counts, (4, 3, 3, 3));
        let remaining_backlog: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM native_function_event_dedupe WHERE event_id LIKE 'expired-backlog-%'",
        ).fetch_one(&state.db).await.unwrap();
        assert_eq!(remaining_backlog, 1);
        let replaced_run: Vec<u8> = sqlx::query_scalar(
            "SELECT run_id FROM native_function_event_dedupe
             WHERE function_id = ? AND event_id = 'order-42'",
        )
        .bind(&first_function_id)
        .fetch_one(&state.db)
        .await
        .unwrap();
        assert_ne!(replaced_run, original_run);
        let newest_run: Vec<u8> = sqlx::query_scalar(
            "SELECT run_id FROM function_runs WHERE event_id = (SELECT internal_id FROM events ORDER BY rowid DESC LIMIT 1)",
        ).fetch_one(&state.db).await.unwrap();
        assert_eq!(replaced_run, newest_run);
        let expired_replaced: (i64, i64) = sqlx::query_as(
            "SELECT created_at_ms, expires_at_ms FROM native_function_event_dedupe
             WHERE function_id = ? AND event_id = 'order-42'",
        )
        .bind(&first_function_id)
        .fetch_one(&state.db)
        .await
        .unwrap();
        assert!(expired_replaced.0 > created_at_ms);
        assert_eq!(
            expired_replaced.1 - expired_replaced.0,
            IDEMPOTENCY_WINDOW_MS
        );

        let event_ids: Vec<Vec<u8>> =
            sqlx::query_scalar("SELECT internal_id FROM events ORDER BY rowid")
                .fetch_all(&state.db)
                .await
                .unwrap();
        assert_eq!(event_ids.len(), 4);
        let run_events: Vec<(String, Vec<u8>)> =
            sqlx::query_as("SELECT function_id, event_id FROM function_runs")
                .fetch_all(&state.db)
                .await
                .unwrap();
        assert!(run_events.contains(&(first_function_id.clone(), event_ids[0].clone())));
        assert!(run_events.contains(&(second_function_id.clone(), event_ids[1].clone())));
        assert!(run_events.contains(&(first_function_id.clone(), event_ids[3].clone())));
        assert!(!run_events.contains(&(first_function_id.clone(), event_ids[2].clone())));
        let payloads: Vec<String> =
            sqlx::query_scalar("SELECT payload FROM native_outbox ORDER BY id")
                .fetch_all(&state.db)
                .await
                .unwrap();
        let values: Vec<f64> = payloads
            .iter()
            .map(|payload| {
                let parsed: Value = serde_json::from_str(payload).unwrap();
                parsed["event"]["data"]["n"]
                    .as_f64()
                    .unwrap_or_else(|| panic!("missing numeric event field in {parsed}"))
            })
            .collect();
        assert_eq!(values, vec![1.0, 2.0, 4.0]);

        sqlx::query(
            "UPDATE native_function_event_dedupe
             SET created_at_ms = 0, expires_at_ms = 1
             WHERE function_id = ? AND event_id = 'order-42'",
        )
        .bind(&second_function_id)
        .execute(&state.db)
        .await
        .unwrap();
        let unmatched = router
            .oneshot(event_request(
                "/e/evt-key",
                r#"{"name":"no/matching/function","data":{}}"#,
                None,
            ))
            .await
            .unwrap();
        assert_eq!(unmatched.status(), StatusCode::OK);
        let counts: (i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT COUNT(*) FROM events), (SELECT COUNT(*) FROM function_runs),
                    (SELECT COUNT(*) FROM native_function_event_dedupe)",
        )
        .fetch_one(&state.db)
        .await
        .unwrap();
        assert_eq!(counts, (5, 3, 1));
        state.close().await;
    }

    #[tokio::test]
    async fn distinct_seeds_do_not_override_caller_event_id_deduplication() {
        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let state = open_state_with_keys(&valkey, &directory, vec!["evt-key".to_owned()]).await;
        let router = state.router();
        let registered = router
            .clone()
            .oneshot(authenticated_request(
                "POST",
                "/fn/register",
                Some(&m2_registration_body()),
            ))
            .await
            .unwrap();
        assert_eq!(registered.status(), StatusCode::OK);

        let first = router
            .clone()
            .oneshot(event_request(
                "/e/evt-key",
                r#"{"id":"seed-independent","name":"test/event","data":{"n":1}}"#,
                Some("1743130137367,eii2YKXRVTJPuA=="),
            ))
            .await
            .unwrap();
        assert_eq!(first.status(), StatusCode::OK);
        let first_id = response_json(first).await["ids"][0]
            .as_str()
            .unwrap()
            .to_owned();

        let second = router
            .oneshot(event_request(
                "/e/evt-key",
                r#"{"id":"seed-independent","name":"test/event","data":{"n":2}}"#,
                Some("1743130137369,eii2YKXRVTJPuA=="),
            ))
            .await
            .unwrap();
        assert_eq!(second.status(), StatusCode::OK);
        let second_id = response_json(second).await["ids"][0]
            .as_str()
            .unwrap()
            .to_owned();
        assert_ne!(first_id, second_id);

        let counts: (i64, i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT COUNT(*) FROM events), (SELECT COUNT(*) FROM function_runs),
                    (SELECT COUNT(*) FROM native_function_event_dedupe),
                    (SELECT COUNT(*) FROM native_outbox)",
        )
        .fetch_one(&state.db)
        .await
        .unwrap();
        assert_eq!(counts, (2, 1, 1, 1));
        state.close().await;
    }

    #[tokio::test]
    async fn concurrent_requests_with_one_caller_event_id_create_one_function_run() {
        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let first_state =
            open_state_with_keys(&valkey, &directory, vec!["evt-key".to_owned()]).await;
        let second_state =
            open_state_with_keys(&valkey, &directory, vec!["evt-key".to_owned()]).await;
        let registered = first_state
            .router()
            .oneshot(authenticated_request(
                "POST",
                "/fn/register",
                Some(&m2_registration_body()),
            ))
            .await
            .unwrap();
        assert_eq!(registered.status(), StatusCode::OK);

        let first_request = event_request(
            "/e/evt-key",
            r#"{"id":"concurrent-order","name":"test/event","data":{"n":1}}"#,
            None,
        );
        let second_request = event_request(
            "/e/evt-key",
            r#"{"id":"concurrent-order","name":"test/event","data":{"n":2}}"#,
            None,
        );
        let (first, second) = tokio::join!(
            first_state.router().oneshot(first_request),
            second_state.router().oneshot(second_request),
        );
        assert_eq!(first.unwrap().status(), StatusCode::OK);
        assert_eq!(second.unwrap().status(), StatusCode::OK);

        let counts: (i64, i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT COUNT(*) FROM events), (SELECT COUNT(*) FROM function_runs),
                    (SELECT COUNT(*) FROM native_function_event_dedupe),
                    (SELECT COUNT(*) FROM native_outbox)",
        )
        .fetch_one(&first_state.db)
        .await
        .unwrap();
        assert_eq!(counts, (2, 1, 1, 1));

        first_state.close().await;
        second_state.close().await;
    }

    #[tokio::test]
    async fn missing_caller_event_id_uses_distinct_internal_run_keys() {
        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let state = open_state_with_keys(&valkey, &directory, vec!["evt-key".to_owned()]).await;
        let router = state.router();
        let registered = router
            .clone()
            .oneshot(authenticated_request(
                "POST",
                "/fn/register",
                Some(&m2_registration_body()),
            ))
            .await
            .unwrap();
        assert_eq!(registered.status(), StatusCode::OK);

        let first = router
            .clone()
            .oneshot(event_request(
                "/e/evt-key",
                r#"{"name":"test/event","data":{}}"#,
                None,
            ))
            .await
            .unwrap();
        let first_id = response_json(first).await["ids"][0]
            .as_str()
            .unwrap()
            .to_owned();
        let second = router
            .clone()
            .oneshot(event_request(
                "/e/evt-key",
                r#"{"name":"test/event","data":{}}"#,
                None,
            ))
            .await
            .unwrap();
        let second_id = response_json(second).await["ids"][0]
            .as_str()
            .unwrap()
            .to_owned();
        assert_ne!(first_id, second_id);

        let keys: Vec<String> = sqlx::query_scalar(
            "SELECT event_id FROM native_function_event_dedupe ORDER BY event_id",
        )
        .fetch_all(&state.db)
        .await
        .unwrap();
        let mut expected_keys = vec![first_id.clone(), second_id.clone()];
        expected_keys.sort();
        assert_eq!(keys, expected_keys);
        let events: Vec<(String, Vec<u8>)> =
            sqlx::query_as("SELECT event_id, internal_id FROM events ORDER BY rowid")
                .fetch_all(&state.db)
                .await
                .unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].0, first_id);
        assert_eq!(events[1].0, second_id);
        let mut event_internal_ids: Vec<Vec<u8>> = events
            .into_iter()
            .map(|(_, internal_id)| internal_id)
            .collect();
        let mut run_event_ids: Vec<Vec<u8>> =
            sqlx::query_scalar("SELECT event_id FROM function_runs")
                .fetch_all(&state.db)
                .await
                .unwrap();
        event_internal_ids.sort();
        run_event_ids.sort();
        assert_eq!(run_event_ids, event_internal_ids);
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM function_runs")
                .fetch_one(&state.db)
                .await
                .unwrap(),
            2
        );
        let payloads: Vec<String> =
            sqlx::query_scalar("SELECT payload FROM native_outbox ORDER BY id")
                .fetch_all(&state.db)
                .await
                .unwrap();
        let tracked_ids: Vec<String> = payloads
            .iter()
            .map(|payload| {
                let payload: Value = serde_json::from_str(payload).unwrap();
                payload["event"]["id"].as_str().unwrap().to_owned()
            })
            .collect();
        assert_eq!(tracked_ids, vec![first_id, second_id]);
        state.close().await;
    }

    #[tokio::test]
    async fn unmatched_event_is_durable_and_unsupported_match_is_rejected_without_writes() {
        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let state = open_state_with_keys(&valkey, &directory, vec!["evt-key".to_owned()]).await;
        let router = state.router();
        let accepted = router
            .clone()
            .oneshot(event_request(
                "/e/evt-key",
                r#"{"name":"no/matching/function","data":{}}"#,
                None,
            ))
            .await
            .unwrap();
        assert_eq!(accepted.status(), StatusCode::OK);
        let counts: (i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT COUNT(*) FROM events), (SELECT COUNT(*) FROM function_runs),
                    (SELECT COUNT(*) FROM native_outbox)",
        )
        .fetch_one(&state.db)
        .await
        .unwrap();
        assert_eq!(counts, (1, 0, 0));
        let second_external_duplicate = router
            .clone()
            .oneshot(event_request(
                "/e/evt-key",
                r#"{"id":"caller-id","name":"no/matching/function","data":{}}"#,
                None,
            ))
            .await
            .unwrap();
        assert_eq!(second_external_duplicate.status(), StatusCode::OK);
        let second_external_duplicate = router
            .clone()
            .oneshot(event_request(
                "/e/evt-key",
                r#"{"id":"caller-id","name":"no/matching/function","data":{}}"#,
                None,
            ))
            .await
            .unwrap();
        assert_eq!(second_external_duplicate.status(), StatusCode::OK);
        let after_unseeded_retry: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM events")
            .fetch_one(&state.db)
            .await
            .unwrap();
        assert_eq!(after_unseeded_retry, 3);

        let registered = router
            .clone()
            .oneshot(authenticated_request(
                "POST",
                "/fn/register",
                Some(&m2_registration_body()),
            ))
            .await
            .unwrap();
        assert_eq!(registered.status(), StatusCode::OK);
        let function_id: String =
            sqlx::query_scalar("SELECT id FROM functions WHERE archived_at IS NULL")
                .fetch_one(&state.db)
                .await
                .unwrap();
        let config: String = sqlx::query_scalar("SELECT config FROM functions WHERE id = ?")
            .bind(&function_id)
            .fetch_one(&state.db)
            .await
            .unwrap();
        let mut config: Value = serde_json::from_str(&config).unwrap();
        config["triggers"] = json!([{"event": "test/event", "unsupported": true}]);
        sqlx::query("UPDATE functions SET config = ? WHERE id = ?")
            .bind(serde_json::to_string(&config).unwrap())
            .bind(function_id)
            .execute(&state.db)
            .await
            .unwrap();
        let rejected = router
            .clone()
            .oneshot(event_request(
                "/e/evt-key",
                r#"{"name":"test/event","data":{}}"#,
                None,
            ))
            .await
            .unwrap();
        assert_eq!(rejected.status(), StatusCode::NOT_IMPLEMENTED);
        let after: (i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT COUNT(*) FROM events), (SELECT COUNT(*) FROM function_runs),
                    (SELECT COUNT(*) FROM native_outbox)",
        )
        .fetch_one(&state.db)
        .await
        .unwrap();
        assert_eq!(after, (3, 0, 0));
        state.close().await;
    }

    #[tokio::test]
    async fn seeded_decimal_retry_uses_go_float64_rounding_at_the_http_boundary() {
        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let state = open_state_with_keys(&valkey, &directory, vec!["evt-key".to_owned()]).await;
        let router = state.router();
        let registered = router
            .clone()
            .oneshot(authenticated_request(
                "POST",
                "/fn/register",
                Some(&m2_registration_body()),
            ))
            .await
            .unwrap();
        assert_eq!(registered.status(), StatusCode::OK);

        let seed = "1743130137368,eii2YKXRVTJPuA==";
        let integer = router
            .clone()
            .oneshot(event_request(
                "/e/evt-key",
                r#"{"id":"rounding","name":"test/event","data":{"n":9007199254740993}}"#,
                Some(seed),
            ))
            .await
            .unwrap();
        assert_eq!(integer.status(), StatusCode::OK);
        let accepted = response_json(integer).await;
        let decimal = router
            .clone()
            .oneshot(event_request(
                "/e/evt-key",
                r#"{"id":"rounding","name":"test/event","data":{"n":9007199254740993.0}}"#,
                Some(seed),
            ))
            .await
            .unwrap();
        assert_eq!(decimal.status(), StatusCode::OK);
        assert_eq!(response_json(decimal).await, accepted);

        let counts: (i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT COUNT(*) FROM events), (SELECT COUNT(*) FROM function_runs),
                    (SELECT COUNT(*) FROM native_outbox)",
        )
        .fetch_one(&state.db)
        .await
        .unwrap();
        assert_eq!(counts, (2, 1, 1));
        let stored: Vec<String> =
            sqlx::query_scalar("SELECT event_data FROM events ORDER BY rowid")
                .fetch_all(&state.db)
                .await
                .unwrap();
        assert_eq!(stored.len(), 2);
        for data in stored {
            assert_eq!(
                serde_json::from_str::<Value>(&data).unwrap(),
                json!({"n": 9007199254740992.0})
            );
        }
        state.close().await;
    }

    #[tokio::test]
    async fn event_body_cap_and_future_timestamp_are_enforced_before_execution() {
        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let state = open_state_with_keys(&valkey, &directory, vec!["evt-key".to_owned()]).await;
        let router = state.router();
        let oversized = format!(
            "{{\"name\":\"x\",\"data\":{{\"v\":\"{}\"}}}}",
            "a".repeat(eventstream::MAX_EVENT_SIZE)
        );
        let response = router
            .clone()
            .oneshot(event_request("/e/evt-key", &oversized, None))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            response_json(response).await,
            json!({
                "ids": [""],
                "status": 400,
                "error": format!(
                    "Event is over the max size: Max 3145728 bytes / Size {} bytes",
                    oversized.len()
                ),
            })
        );
        let stored: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM events")
            .fetch_one(&state.db)
            .await
            .unwrap();
        assert_eq!(stored, 0);

        let registered = router
            .clone()
            .oneshot(authenticated_request(
                "POST",
                "/fn/register",
                Some(&m2_registration_body()),
            ))
            .await
            .unwrap();
        assert_eq!(registered.status(), StatusCode::OK);
        let future = router
            .clone()
            .oneshot(event_request(
                "/e/evt-key",
                r#"{"name":"test/event","data":{},"ts":4102444800000}"#,
                None,
            ))
            .await
            .unwrap();
        assert_eq!(future.status(), StatusCode::OK);
        let available_at: String = sqlx::query_scalar("SELECT available_at FROM native_outbox")
            .fetch_one(&state.db)
            .await
            .unwrap();
        // Prepare durable state promptly; only the queue score delays a future
        // event. A future outbox availability would postpone state creation too.
        assert!(available_at.as_str() < "2100-01-01 00:00:00.000");
        let payload: Value = serde_json::from_str(
            &sqlx::query_scalar::<_, String>("SELECT payload FROM native_outbox")
                .fetch_one(&state.db)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(payload["v"], 1);
        assert_eq!(payload["event"]["ts"], 4102444800000_i64);
        assert_eq!(payload["scheduled_at_ms"], 4102444800000_i64);
        assert!(payload["received_at_ms"].as_i64().unwrap() < 4102444800000_i64);
        assert!(payload.get("queueId").is_none());
        assert!(payload.get("groupId").is_none());
        for timestamp in [315_532_799_999_i64, 4_102_444_800_001_i64] {
            let response = router
                .clone()
                .oneshot(event_request(
                    "/e/evt-key",
                    &json!({"name": "test/event", "data": {}, "ts": timestamp}).to_string(),
                    None,
                ))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::NOT_ACCEPTABLE);
        }
        let rejected_counts: (i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT COUNT(*) FROM events), (SELECT COUNT(*) FROM function_runs),
                    (SELECT COUNT(*) FROM native_outbox)",
        )
        .fetch_one(&state.db)
        .await
        .unwrap();
        assert_eq!(rejected_counts, (1, 1, 1));
        let lower_boundary = router
            .oneshot(event_request(
                "/e/evt-key",
                r#"{"name":"test/event","data":{},"ts":315532800000}"#,
                None,
            ))
            .await
            .unwrap();
        assert_eq!(lower_boundary.status(), StatusCode::OK);
        let lower: Value = serde_json::from_str(
            &sqlx::query_scalar::<_, String>(
                "SELECT payload FROM native_outbox ORDER BY id DESC LIMIT 1",
            )
            .fetch_one(&state.db)
            .await
            .unwrap(),
        )
        .unwrap();
        assert_eq!(lower["event"]["ts"], 315_532_800_000_i64);
        assert_eq!(lower["scheduled_at_ms"], lower["received_at_ms"]);
        state.close().await;
    }

    #[tokio::test]
    async fn wildcard_and_non_http_step_admission_stop_before_event_writes() {
        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let state = open_state_with_keys(&valkey, &directory, vec!["evt-key".to_owned()]).await;
        let router = state.router();

        let mut wildcard: Value = serde_json::from_str(&m2_registration_body()).unwrap();
        wildcard["functions"][0]["triggers"] = json!([{"event": "orders/*"}]);
        let registered = router
            .clone()
            .oneshot(authenticated_request(
                "POST",
                "/fn/register",
                Some(&serde_json::to_string(&wildcard).unwrap()),
            ))
            .await
            .unwrap();
        assert_eq!(registered.status(), StatusCode::OK);
        let wildcard_event = router
            .clone()
            .oneshot(event_request(
                "/e/evt-key",
                r#"{"name":"orders/created","data":{}}"#,
                None,
            ))
            .await
            .unwrap();
        assert_eq!(wildcard_event.status(), StatusCode::NOT_IMPLEMENTED);
        let after_wildcard: (i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT COUNT(*) FROM events), (SELECT COUNT(*) FROM function_runs),
                    (SELECT COUNT(*) FROM native_outbox)",
        )
        .fetch_one(&state.db)
        .await
        .unwrap();
        assert_eq!(after_wildcard, (0, 0, 0));

        let mut websocket: Value = serde_json::from_str(&m2_registration_body()).unwrap();
        websocket["functions"][0]["steps"]["step-one"]["runtime"]["url"] =
            json!("wss://runner.example/sdk");
        let registered = router
            .clone()
            .oneshot(authenticated_request(
                "POST",
                "/fn/register",
                Some(&serde_json::to_string(&websocket).unwrap()),
            ))
            .await
            .unwrap();
        assert_eq!(registered.status(), StatusCode::OK);
        let websocket_event = router
            .clone()
            .oneshot(event_request(
                "/e/evt-key",
                r#"{"name":"test/event","data":{}}"#,
                None,
            ))
            .await
            .unwrap();
        assert_eq!(websocket_event.status(), StatusCode::NOT_IMPLEMENTED);
        let after_websocket: (i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT COUNT(*) FROM events), (SELECT COUNT(*) FROM function_runs),
                    (SELECT COUNT(*) FROM native_outbox)",
        )
        .fetch_one(&state.db)
        .await
        .unwrap();
        assert_eq!(after_websocket, (0, 0, 0));

        let mut connect: Value = serde_json::from_str(&m2_registration_body()).unwrap();
        connect["deployType"] = json!("connect");
        connect["capabilities"]["connect"] = json!("v1");
        let registered = router
            .clone()
            .oneshot(authenticated_request(
                "POST",
                "/fn/register",
                Some(&serde_json::to_string(&connect).unwrap()),
            ))
            .await
            .unwrap();
        assert_eq!(registered.status(), StatusCode::OK);
        let connect_event = router
            .clone()
            .oneshot(event_request(
                "/e/evt-key",
                r#"{"name":"test/event","data":{}}"#,
                None,
            ))
            .await
            .unwrap();
        assert_eq!(connect_event.status(), StatusCode::NOT_IMPLEMENTED);
        let after_connect: (i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT COUNT(*) FROM events), (SELECT COUNT(*) FROM function_runs),
                    (SELECT COUNT(*) FROM native_outbox)",
        )
        .fetch_one(&state.db)
        .await
        .unwrap();
        assert_eq!(after_connect, (0, 0, 0));
        state.close().await;
    }

    /// Every way an accepted event is consumed later must refuse one it could
    /// not take then, or the event is acknowledged and silently lost.
    #[tokio::test]
    async fn an_event_no_run_can_take_is_refused_rather_than_held() {
        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let state = open_state_with_keys(&valkey, &directory, vec!["evt-key".to_owned()]).await;
        let router = state.router();
        let register = async |flow: Value| {
            let mut request: Value = serde_json::from_str(&m2_registration_body()).unwrap();
            for (name, value) in flow.as_object().unwrap() {
                request["functions"][0][name] = value.clone();
            }
            let response = router
                .clone()
                .oneshot(authenticated_request(
                    "POST",
                    "/fn/register",
                    Some(&request.to_string()),
                ))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK, "{flow}");
        };
        let send = async |name: &str, value: &str| {
            let body = json!({"name": name, "data": {"v": value}}).to_string();
            let response = router
                .clone()
                .oneshot(event_request("/e/evt-key", &body, None))
                .await
                .unwrap();
            let status = response.status().as_u16();
            (status, response_json(response).await)
        };
        let count = async |table: &str| -> i64 {
            sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT COUNT(*) FROM {table}")))
                .fetch_one(&state.db)
                .await
                .unwrap()
        };
        let big = "a".repeat(70 * 1024);

        for flow in [
            json!({}),
            json!({"debounce": {"period": "1s"}}),
            json!({"batchEvents": {"maxSize": 3, "timeout": "10s"}}),
        ] {
            register(flow.clone()).await;
            let (status, reply) = send("test/event", &big).await;
            assert_eq!((status, &reply["ids"]), (501, &json!([""])), "{flow}");
            for table in ["events", "native_debounces", "native_batch_items"] {
                assert_eq!(count(table).await, 0, "{flow} {table}");
            }
        }

        // Still the batching function. Go's encoding of these is six times as
        // long, so the second one starts the first's batch instead of joining
        // it and making a run no schedule source can hold.
        let angles = "<".repeat(30 * 1024);
        for _ in 0..2 {
            let (status, reply) = send("test/event", &angles).await;
            assert_eq!(status, 200, "{reply}");
        }
        assert_eq!(count("function_runs").await, 1);
        assert_eq!(count("native_batch_items").await, 1);
        let later = intake::now_millis().unwrap() + 20_000;
        assert_eq!(batch::fire_due(&state.db, later).await.unwrap(), 1);
        assert_eq!(count("function_runs").await, 2);

        // A run waiting for the event: refused, and the wait stays open.
        pause::create(
            &state.db,
            &pause::NewPause {
                run_id: "01J00000000000000000000000",
                step_id: "wait",
                function_id: "fn",
                account_id: "acct",
                event_name: Some("wait/for"),
                expression: None,
                trigger_event: "{}",
                expires_at_ms: i64::MAX,
                opcode: pause::PauseOpcode::WaitForEvent,
                signal_id: None,
            },
        )
        .await
        .unwrap();
        let events = count("events").await;
        let (status, reply) = send("wait/for", &big).await;
        assert_eq!(status, 501, "{reply}");
        assert_eq!(
            reply["error"],
            "event is too large to resume a run that is waiting for it"
        );
        assert_eq!(count("events").await, events);
        let pending = "native_pauses WHERE state = 'pending'";
        assert_eq!(count(pending).await, 1);
        // With nothing to consume it, a large event is still stored.
        assert_eq!(send("other/name", &big).await.0, 200);
        assert_eq!(send("wait/for", "small").await.0, 200);
        assert_eq!(count(pending).await, 0);
        state.close().await;
    }

    #[tokio::test]
    async fn sessions_are_merged_and_reach_the_run() {
        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let state = open_state_with_keys(&valkey, &directory, vec!["evt-key".to_owned()]).await;
        let router = state.router();
        let registered = router
            .clone()
            .oneshot(authenticated_request(
                "POST",
                "/fn/register",
                Some(&m2_registration_body()),
            ))
            .await
            .unwrap();
        assert_eq!(registered.status(), StatusCode::OK);
        let response = router
            .clone()
            .oneshot(event_request(
                "/e/evt-key",
                r#"{"name":"test/event","Meta":{"ſessions":{"c":"manual","gone":null},"PROPAGATED_SESSIONS":{"c":"x","gone":"x","org":42}}}"#,
                None,
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let payload: Value = serde_json::from_str(
            &sqlx::query_scalar::<_, String>("SELECT payload FROM native_outbox")
                .fetch_one(&state.db)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            payload["event"]["meta"],
            json!({"sessions": {"c": "manual", "org": "42"}})
        );
        state.close().await;
    }

    #[tokio::test]
    async fn a_batch_handles_every_event_and_reports_the_first_failure() {
        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let state = open_state_with_keys(&valkey, &directory, vec!["evt-key".to_owned()]).await;
        let router = state.router();
        let post = async |content_type: &str, body: &str, seed: Option<&str>| {
            let mut request = event_request("/e/evt-key", body, seed);
            request
                .headers_mut()
                .insert("content-type", content_type.parse().unwrap());
            let response = router.clone().oneshot(request).await.unwrap();
            let status = response.status().as_u16();
            let body = response_json(response).await;
            assert_eq!(body["status"], status);
            (status, body)
        };
        let ids = |body: &Value| -> Vec<bool> {
            body["ids"]
                .as_array()
                .unwrap()
                .iter()
                .map(|id| !id.as_str().unwrap().is_empty())
                .collect()
        };
        let stored = async || -> i64 {
            sqlx::query_scalar("SELECT COUNT(*) FROM events")
                .fetch_one(&state.db)
                .await
                .unwrap()
        };

        // A rejected event does not stop the ones after it; the first failure
        // sets the status.
        let (status, body) = post(
            "application/json",
            r#"[{"name":"a"},{"name":"inngest/x"},{"name":""},{"name":"b"}]"#,
            Some("1743130137367,eii2YKXRVTJPuA=="),
        )
        .await;
        assert_eq!(status, 400, "{body}");
        assert_eq!(ids(&body), [true, false, false, true]);
        assert_eq!(
            body["error"],
            "event name is reserved for internal use: inngest/x"
        );
        // The seed names the first event of a request 1.
        assert_eq!(body["ids"][0], "01JQDAE4RQF8MBCR55T5AK4KXS");
        assert_ne!(body["ids"][3], body["ids"][0]);
        assert_eq!(stored().await, 2);

        // An event that does not decode, or a broken body, ends the request.
        let (status, body) = post(
            "application/json",
            r#"[{"name":"a"},{"name":1},{"name":"b"}]"#,
            None,
        )
        .await;
        assert_eq!(status, 400, "{body}");
        assert_eq!(ids(&body), [true, false]);
        let (status, body) = post("application/json", r#"[{"name":"a"},{bad"#, None).await;
        assert_eq!(status, 400, "{body}");
        assert_eq!(ids(&body), [true]);
        assert_eq!(stored().await, 4);

        for (content_type, body, expected) in [
            ("application/json", "", (200, None)),
            ("application/json", "[]", (200, None)),
            (
                "application/json",
                "name=a",
                (
                    400,
                    Some("Request body must contain an event object or an array of event objects"),
                ),
            ),
            // A form becomes one event of string arrays, which names no event.
            (
                "application/x-www-form-urlencoded",
                "other=a",
                (406, Some("event name is empty")),
            ),
        ] {
            let (status, reply) = post(content_type, body, None).await;
            assert_eq!(
                (status, reply["error"].as_str()),
                expected,
                "{content_type} {body}"
            );
            assert_eq!(reply["ids"], json!([""]));
        }
        // curl sends JSON as a form by default.
        let (status, body) =
            post("application/x-www-form-urlencoded", r#"{"name":"a"}"#, None).await;
        assert_eq!((status, ids(&body)), (200, vec![true]));

        let events = format!("[{}]", vec![r#"{"name":"a"}"#; 5_001].join(","));
        let (status, body) = post("application/json", &events, None).await;
        assert_eq!(status, 400);
        assert_eq!(
            body["error"],
            "Cannot have more than 5000 events in a batch"
        );
        let ids = ids(&body);
        assert_eq!((ids.len(), ids.iter().all(|sent| *sent)), (5_000, true));
        assert_eq!(stored().await, 5_005);
        state.close().await;
    }

    #[tokio::test]
    async fn omitted_step_retry_count_uses_go_default() {
        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let state = open_state_with_keys(&valkey, &directory, vec!["evt-key".to_owned()]).await;
        let router = state.router();
        let mut registration: Value = serde_json::from_str(&m2_registration_body()).unwrap();
        registration["functions"][0]
            .as_object_mut()
            .unwrap()
            .remove("retries");
        let registered = router
            .clone()
            .oneshot(authenticated_request(
                "POST",
                "/fn/register",
                Some(&serde_json::to_string(&registration).unwrap()),
            ))
            .await
            .unwrap();
        assert_eq!(registered.status(), StatusCode::OK);
        let accepted = router
            .clone()
            .oneshot(event_request(
                "/e/evt-key",
                r#"{"name":"test/event","data":{}}"#,
                None,
            ))
            .await
            .unwrap();
        assert_eq!(accepted.status(), StatusCode::OK);
        let payload: Value = serde_json::from_str(
            &sqlx::query_scalar::<_, String>("SELECT payload FROM native_outbox")
                .fetch_one(&state.db)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(payload["function"]["retries"], 4);
        state.close().await;
    }

    async fn pending_registration(address: SocketAddr, body: &str) -> TcpStream {
        let mut stream = TcpStream::connect(address).await.unwrap();
        let headers = format!(
            "POST /fn/register HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {SIGNING_KEY}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n",
            body.len()
        );
        stream.write_all(headers.as_bytes()).await.unwrap();
        // The interim response proves the real route is reading this request's body.
        let mut interim = [0; b"HTTP/1.1 100 Continue\r\n\r\n".len()];
        tokio::time::timeout(Duration::from_secs(2), stream.read_exact(&mut interim))
            .await
            .expect("registration must reach body extraction")
            .unwrap();
        assert_eq!(&interim, b"HTTP/1.1 100 Continue\r\n\r\n");
        stream
    }

    async fn health_over_http(address: SocketAddr) {
        let mut stream = TcpStream::connect(address).await.unwrap();
        stream
            .write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut response = String::new();
        tokio::time::timeout(Duration::from_secs(2), stream.read_to_string(&mut response))
            .await
            .unwrap()
            .unwrap();
        assert!(response.starts_with("HTTP/1.1 200 OK"), "{response}");
        assert!(
            response.contains(r#"{"status":200,"message":"OK"}"#),
            "{response}"
        );
    }

    #[tokio::test]
    async fn shutdown_waits_for_signal_then_drains_request_and_closes_owned_resources() {
        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let state = open_state(&valkey, &directory).await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let server = tokio::spawn(serve_with_shutdown(listener, state.clone(), async move {
            let _ = shutdown_rx.await;
        }));

        health_over_http(address).await;
        tokio::time::sleep(SHUTDOWN_DRAIN_TIMEOUT + Duration::from_secs(1)).await;
        assert!(
            !server.is_finished(),
            "the drain deadline must not limit uptime before a shutdown signal"
        );
        health_over_http(address).await;
        assert!(!state.db.is_closed());
        assert!(!state.valkey.is_closed());

        let body = registration_body();
        let mut request = pending_registration(address, &body).await;
        shutdown_tx.send(()).unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            !server.is_finished(),
            "shutdown must drain the accepted request"
        );
        assert!(
            !state.db.is_closed(),
            "SQLite must remain open during drain"
        );
        request.write_all(body.as_bytes()).await.unwrap();
        let mut response = String::new();
        tokio::time::timeout(
            Duration::from_secs(2),
            request.read_to_string(&mut response),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(response.starts_with("HTTP/1.1 200 OK"), "{response}");
        assert!(response.contains(r#""ok":true"#), "{response}");
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(state.db.is_closed());
        assert!(state.valkey.is_closed());
        assert!(TcpStream::connect(address).await.is_err());
    }

    #[tokio::test]
    async fn shutdown_deadline_bounds_inflight_request_and_resource_cleanup() {
        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let state = open_state(&valkey, &directory).await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let server = tokio::spawn(serve_with_shutdown(listener, state.clone(), async move {
            let _ = shutdown_rx.await;
        }));
        let request = pending_registration(address, &registration_body()).await;
        // A checked-out connection must not extend the shutdown deadline during cleanup.
        let connection = state.db.acquire().await.unwrap();
        tokio::time::sleep(Duration::from_secs(2)).await;
        shutdown_tx.send(()).unwrap();
        let signalled_at = tokio::time::Instant::now();
        tokio::time::sleep(SHUTDOWN_DRAIN_TIMEOUT - Duration::from_secs(1)).await;
        assert!(
            !server.is_finished(),
            "an in-flight request gets the full drain interval after the signal"
        );
        let error = tokio::time::timeout(Duration::from_secs(3), server)
            .await
            .expect("shutdown and resource cleanup must stay bounded")
            .unwrap()
            .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
        assert!(signalled_at.elapsed() >= SHUTDOWN_DRAIN_TIMEOUT);
        assert!(state.db.is_closed());
        assert!(state.valkey.is_closed());
        assert!(TcpStream::connect(address).await.is_err());
        drop(request);
        drop(connection);
        tokio::time::timeout(Duration::from_secs(2), state.db.close())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn shutdown_helper_cancellation_closes_owned_resources_and_listener() {
        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let state = open_state(&valkey, &directory).await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(serve_with_shutdown(
            listener,
            state.clone(),
            std::future::pending(),
        ));
        health_over_http(address).await;
        server.abort();
        assert!(server.await.unwrap_err().is_cancelled());
        assert!(state.db.is_closed());
        assert!(state.valkey.is_closed());
        assert!(TcpStream::connect(address).await.is_err());
        tokio::time::timeout(Duration::from_secs(2), state.db.close())
            .await
            .unwrap();
    }

    // This peer never replies to the selected command. EOF must come from the
    // adapter, not a fixture timeout or a reply that releases the blocked read.
    struct StalledValkey {
        address: SocketAddr,
        stalled: oneshot::Receiver<()>,
        release: Option<oneshot::Sender<()>>,
        task: JoinHandle<bool>,
    }

    impl StalledValkey {
        async fn start(stall_command: &'static str, successful_pings: usize) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let (stalled_tx, stalled) = oneshot::channel();
            let (release, release_rx) = oneshot::channel();
            let task = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut pings = 0;
                let mut authenticated = false;
                loop {
                    let command = read_resp_command(&mut stream).await.unwrap();
                    let name = command.first().unwrap().as_str();
                    if name == stall_command && (name != "PING" || pings == successful_pings) {
                        if name == "PING" {
                            assert!(authenticated, "stalled PING must follow successful AUTH");
                        }
                        stalled_tx.send(()).unwrap();
                        let mut byte = [0];
                        let eof = tokio::select! {
                            result = stream.read(&mut byte) => matches!(result, Ok(0)),
                            _ = release_rx => false,
                        };
                        // Keep listening after EOF so a future probe reopening the
                        // connection is observable, even if its AUTH subsequently fails.
                        return eof
                            && tokio::time::timeout(Duration::from_millis(100), listener.accept())
                                .await
                                .is_err();
                    }
                    let response = match name {
                        "AUTH" => {
                            assert_eq!(command, ["AUTH", "default", VALKEY_PASSWORD]);
                            authenticated = true;
                            b"+OK\r\n".as_slice()
                        }
                        "PING" => {
                            assert!(authenticated);
                            pings += 1;
                            b"+PONG\r\n".as_slice()
                        }
                        "CLIENT" | "SELECT" => b"+OK\r\n".as_slice(),
                        _ => panic!("unexpected RESP command: {name}"),
                    };
                    stream.write_all(response).await.unwrap();
                }
            });
            Self {
                address,
                stalled,
                release: Some(release),
                task,
            }
        }

        fn config(&self) -> ValkeyConfig {
            ValkeyConfig {
                host: self.address.ip().to_string(),
                port: self.address.port(),
                username: Some("default".to_owned()),
                password: VALKEY_PASSWORD.to_owned(),
                connect_timeout: Duration::from_secs(60),
                command_timeout: Duration::from_secs(60),
                uri: None,
            }
        }

        fn release(&mut self) {
            if let Some(release) = self.release.take() {
                let _ = release.send(());
            }
        }
    }

    impl Drop for StalledValkey {
        fn drop(&mut self) {
            self.release();
            self.task.abort();
        }
    }

    async fn stalled_readiness_shutdown(abort: bool) {
        let mut peer = StalledValkey::start("PING", 1).await;
        let directory = TempDir::new().unwrap();
        let state = AppState::open(&Config {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            server_kind: crate::ServerKind::Cloud,
            sqlite_path: directory.path().join("stalled.sqlite"),
            signing_key: SIGNING_KEY.to_owned(),
            event_keys: Vec::new(),
            valkey: peer.config(),
        })
        .await
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let mut server = tokio::spawn(serve_with_shutdown(listener, state.clone(), async move {
            let _ = shutdown_rx.await;
        }));
        let mut request = TcpStream::connect(address).await.unwrap();
        request
            .write_all(b"GET /ready HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), &mut peer.stalled)
            .await
            .expect("real HTTP readiness must reach the stalled PING")
            .unwrap();
        let concurrent = tokio::time::timeout(Duration::from_millis(250), state.valkey.ping())
            .await
            .expect("concurrent readiness must fail fast");
        assert!(concurrent.is_err());

        let started = tokio::time::Instant::now();
        if abort {
            server.abort();
        } else {
            shutdown_tx.send(()).unwrap();
        }
        let budget = if abort {
            Duration::from_secs(2)
        } else {
            SHUTDOWN_DRAIN_TIMEOUT + Duration::from_secs(2)
        };
        let completion = tokio::time::timeout(budget, &mut server).await;
        // Always release the peer on failure before asserting: the old sync
        // implementation otherwise leaves a blocking thread alive for 60s.
        if completion.is_err() {
            peer.release();
            let _ = tokio::time::timeout(Duration::from_secs(2), &mut server).await;
        }
        assert!(
            completion.is_ok(),
            "shutdown must cancel stalled Valkey I/O within {budget:?} (elapsed {:?})",
            started.elapsed()
        );
        if abort {
            assert!(completion.unwrap().unwrap_err().is_cancelled());
        } else {
            assert_eq!(
                completion.unwrap().unwrap().unwrap_err().kind(),
                std::io::ErrorKind::TimedOut
            );
        }
        assert!(state.db.is_closed());
        assert!(state.valkey.is_closed());
        assert!(
            tokio::time::timeout(Duration::from_millis(250), state.valkey.ping())
                .await
                .expect("a closed probe must fail immediately")
                .is_err()
        );
        let mut response = String::new();
        tokio::time::timeout(
            Duration::from_secs(2),
            request.read_to_string(&mut response),
        )
        .await
        .expect("pending HTTP readiness must finish after close")
        .unwrap();
        assert!(
            response.starts_with("HTTP/1.1 503 Service Unavailable"),
            "{response}"
        );
        assert!(response.contains(r#""valkey":false"#), "{response}");
        assert!(
            tokio::time::timeout(Duration::from_secs(2), &mut peer.task)
                .await
                .expect("Redis driver must release its socket after close")
                .unwrap(),
            "peer must observe EOF without a reply, release, or reopened connection"
        );
        assert!(TcpStream::connect(address).await.is_err());
        tokio::time::timeout(Duration::from_secs(2), state.db.close())
            .await
            .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn shutdown_abort_cancels_stalled_valkey_io() {
        stalled_readiness_shutdown(true).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn shutdown_deadline_cancels_stalled_valkey_io() {
        stalled_readiness_shutdown(false).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn valkey_startup_deadlines_close_stalled_auth_and_ping_sockets() {
        for command in ["AUTH", "PING"] {
            let mut peer = StalledValkey::start(command, 0).await;
            let mut config = peer.config();
            if command == "AUTH" {
                config.connect_timeout = Duration::from_millis(100);
            } else {
                config.command_timeout = Duration::from_millis(100);
            }
            let mut startup =
                tokio::spawn(async move { valkey::ValkeyProbe::connect(&config).await });
            tokio::time::timeout(Duration::from_secs(2), &mut peer.stalled)
                .await
                .expect("startup must reach the scripted command")
                .unwrap();
            let result = tokio::time::timeout(Duration::from_secs(1), &mut startup).await;
            if result.is_err() {
                peer.release();
                let _ = tokio::time::timeout(Duration::from_secs(2), &mut startup).await;
            }
            assert!(
                result.is_ok(),
                "stalled startup {command} must honor its configured deadline"
            );
            let error = result.unwrap().unwrap().err().expect("startup must fail");
            assert!(!error.contains(VALKEY_PASSWORD), "errors must be sanitized");
            assert!(
                tokio::time::timeout(Duration::from_secs(1), &mut peer.task)
                    .await
                    .expect("timed-out startup must release the socket")
                    .unwrap()
            );
        }
    }

    #[tokio::test]
    async fn migration_does_not_adopt_schema_without_goose_history() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("legacy.sqlite");
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(&path)
                    .create_if_missing(true),
            )
            .await
            .unwrap();
        sqlx::query("CREATE TABLE apps (id TEXT)")
            .execute(&pool)
            .await
            .unwrap();
        assert!(
            migrations::migrate(&pool)
                .await
                .unwrap_err()
                .contains("without its Goose migration ledger")
        );
        let journal_mode: String = sqlx::query_scalar("PRAGMA journal_mode")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(journal_mode, "delete");
        pool.close().await;
    }

    #[tokio::test]
    async fn failed_startup_migration_does_not_change_existing_journal_mode() {
        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("legacy.sqlite");
        let legacy = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(&path)
                    .create_if_missing(true),
            )
            .await
            .unwrap();
        sqlx::query("CREATE TABLE apps (id TEXT)")
            .execute(&legacy)
            .await
            .unwrap();
        legacy.close().await;

        let config = Config {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            server_kind: crate::ServerKind::Cloud,
            sqlite_path: path.clone(),
            signing_key: SIGNING_KEY.to_owned(),
            event_keys: Vec::new(),
            valkey: valkey.config(VALKEY_PASSWORD),
        };
        let error = AppState::open(&config).await.err().unwrap();
        assert!(error.contains("without its Goose migration ledger"));

        let check = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(SqliteConnectOptions::new().filename(&path))
            .await
            .unwrap();
        let journal_mode: String = sqlx::query_scalar("PRAGMA journal_mode")
            .fetch_one(&check)
            .await
            .unwrap();
        assert_eq!(journal_mode, "delete");
        check.close().await;
    }
    #[tokio::test]
    async fn session_pre_cutoff_drains_resource_dependent_registration() {
        let valkey = TestValkey::start().await;
        let directory = TempDir::new().unwrap();
        let config = Config {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            server_kind: crate::ServerKind::Cloud,
            sqlite_path: directory.path().join("session.sqlite"),
            signing_key: SIGNING_KEY.to_owned(),
            event_keys: Vec::new(),
            valkey: ValkeyConfig {
                host: valkey.address.ip().to_string(),
                port: valkey.address.port(),
                username: Some("default".to_owned()),
                password: VALKEY_PASSWORD.to_owned(),
                connect_timeout: Duration::from_secs(2),
                command_timeout: Duration::from_secs(2),
                uri: None,
            },
        };
        let stop = ShutdownContext::new();
        let mut session = ServiceSession::new(stop.clone());
        assert!(
            session
                .initialize(&config, std::future::pending())
                .await
                .unwrap()
        );
        let state = session.state.as_ref().unwrap().clone();
        let listener = TcpListener::bind(config.listen_addr).await.unwrap();
        let address = listener.local_addr().unwrap();
        let (tx, rx) = oneshot::channel();
        let mut serving = Box::pin(session.serve(listener, async {
            rx.await.unwrap();
        }));
        let body = registration_body();
        let mut request = tokio::select! {
            request = pending_registration(address, &body) => request,
            result = &mut serving => panic!("early service return: {result:?}"),
        };
        tx.send(()).unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut serving)
                .await
                .is_err()
        );
        // A real accepted body still needs SQLite; success below detects early close.
        request.write_all(body.as_bytes()).await.unwrap();
        let mut response = String::new();
        let (served, response_read) = tokio::join!(
            tokio::time::timeout(Duration::from_secs(2), &mut serving),
            tokio::time::timeout(
                Duration::from_secs(2),
                request.read_to_string(&mut response)
            )
        );
        served.unwrap().unwrap();
        response_read.unwrap().unwrap();
        drop(serving);
        assert!(response.starts_with("HTTP/1.1 200 OK"), "{response}");
        assert!(response.contains(r#""ok":true"#), "{response}");
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM functions")
            .fetch_one(&state.db)
            .await
            .unwrap();
        assert!(
            count > 0,
            "registration must persist using the real still-open pool"
        );
        assert!(!state.db.is_closed());
        session.close().await.unwrap();
        assert!(state.db.is_closed());
        assert!(state.valkey.is_closed());
        assert!(stop.until().unwrap() > std::time::Instant::now());
    }

    #[tokio::test]
    async fn session_cutoff_cancels_readiness_and_retains_same_server() {
        let mut peer = StalledValkey::start("PING", 1).await;
        let directory = TempDir::new().unwrap();
        let stop = ShutdownContext::new();
        let mut session = ServiceSession::new(stop.clone());
        let config = Config {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            server_kind: crate::ServerKind::Cloud,
            sqlite_path: directory.path().join("session-cutoff.sqlite"),
            signing_key: SIGNING_KEY.to_owned(),
            event_keys: Vec::new(),
            valkey: peer.config(),
        };
        assert!(
            session
                .initialize(&config, std::future::pending())
                .await
                .unwrap()
        );
        let state = session.state.as_ref().unwrap().clone();
        let listener = TcpListener::bind(config.listen_addr).await.unwrap();
        let address = listener.local_addr().unwrap();
        let (tx, rx) = oneshot::channel();
        let mut serving = Box::pin(session.serve(listener, async {
            rx.await.unwrap();
        }));
        // This second accepted request holds the actual server pending after /ready
        // returns. It lets the test observe the same stored frame without racing EOF.
        let held_body = registration_body();
        let request = tokio::select! {
            request = pending_registration(address, &held_body) => request,
            result = &mut serving => panic!("early service return: {result:?}"),
        };
        let mut ready = TcpStream::connect(address).await.unwrap();
        let command_origin_before = std::time::Instant::now();
        ready
            .write_all(b"GET /ready HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        tokio::select! {
            result = tokio::time::timeout(Duration::from_secs(2), &mut peer.stalled) => result.unwrap().unwrap(),
            result = &mut serving => panic!("early service return: {result:?}"),
        }
        let peer_received = std::time::Instant::now();
        tx.send(()).unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut serving)
                .await
                .is_err()
        );
        drop(serving); // cancellation drops only a BORROW of the stored actual server.
        let until = stop.until().expect("real serving stop latched");
        let stop_at = until - SHUTDOWN_DRAIN_TIMEOUT;
        assert!(stop_at >= peer_received);
        assert!(stop_at.duration_since(command_origin_before) < Duration::from_secs(2));
        let natural_timeout_lower_bound = command_origin_before + Duration::from_secs(60);
        assert!(natural_timeout_lower_bound.duration_since(until) > Duration::from_secs(28));
        let identity = std::ptr::from_ref(
            session
                .server
                .as_ref()
                .expect("stored real server")
                .as_ref()
                .get_ref(),
        ) as *const () as usize;
        eprintln!(
            "SERVING REACHED second PING: command-origin bracket {:?}..{:?}, peer {:?}, stop {:?}, U {:?}, natural-timeout >= {:?}, server {identity:#x}",
            command_origin_before,
            peer_received,
            peer_received,
            stop_at,
            until,
            natural_timeout_lower_bound
        );
        let completion = tokio::time::timeout_at(
            tokio::time::Instant::from_std(until + Duration::from_millis(250)),
            session.close(),
        )
        .await;
        eprintln!(
            "SERVING REACHED cutoff before fixture cleanup: now {:?}, pool_closed {}, probe_closed {}, peer_finished {}, close_returned {}",
            std::time::Instant::now(),
            state.db.is_closed(),
            state.valkey.is_closed(),
            peer.task.is_finished(),
            completion.is_ok()
        );
        let retained = session
            .server
            .as_ref()
            .map(|s| std::ptr::from_ref(s.as_ref().get_ref()) as *const () as usize);
        assert_eq!(
            retained,
            Some(identity),
            "stored-server custody after cutoff timeout-borrow destruction"
        );
        assert!(
            completion.is_err(),
            "held accepted request must keep SAME server pending"
        );
        let mut response = String::new();
        tokio::time::timeout(Duration::from_secs(2), ready.read_to_string(&mut response)).await
            .expect("cutoff cancellation/503 must precede natural 60s command timeout and harness cleanup").unwrap();
        assert!(
            response.starts_with("HTTP/1.1 503 Service Unavailable"),
            "{response}"
        );
        assert!(response.contains(r#""valkey":false"#), "{response}");
        assert!(state.db.is_closed());
        assert!(state.valkey.is_closed());
        assert!(
            tokio::time::timeout(Duration::from_secs(2), &mut peer.task)
                .await
                .expect("real peer socket must retire before harness cleanup")
                .unwrap()
        );
        assert!(std::time::Instant::now() < natural_timeout_lower_bound);
        eprintln!(
            "SERVING OBSERVED 503 + real peer EOF, original session/runtime alive, no PING reply/release"
        );
        // Subsequent production cleanup polling still waits for the same real server.
        assert!(
            tokio::time::timeout(Duration::from_millis(100), session.close())
                .await
                .is_err()
        );
        let repolled = session
            .server
            .as_ref()
            .map(|s| std::ptr::from_ref(s.as_ref().get_ref()) as *const () as usize);
        assert_eq!(
            repolled,
            Some(identity),
            "same server retained after subsequent cleanup poll"
        );
        eprintln!("SERVING SAME server after subsequent production cleanup poll: {identity:#x}");
        drop(request);
        let error = tokio::time::timeout(Duration::from_secs(2), session.close())
            .await
            .unwrap()
            .unwrap_err();
        assert!(error.contains("ShutdownIncomplete"), "{error}");
        assert!(session.server.is_none());
        assert!(session.db.is_none());
        assert_eq!(stop.until(), Some(until));
        eprintln!(
            "SERVING RETIRED same server under original live runtime; late/incomplete: {error}"
        );
    }
}
