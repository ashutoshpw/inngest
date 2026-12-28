//! Connect worker HTTP start/flush boundary.
//!
//! This module mirrors the Go `connect.v1` protobuf wire contract for the two
//! worker API calls mounted at `/v0/connect/start` and `/v0/connect/flush`.
//! It is deliberately dependency-injected: request authentication, gateway
//! selection, response persistence, and executor notification are supplied by
//! the service composition root. The Redis response-store implementation below
//! uses the same durable, idempotent key contract as Go.

use std::{
    future::Future,
    pin::Pin,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, Query, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use jsonwebtoken::{Algorithm, DecodingKey, EncodingKey, Header, Validation, decode, encode};
use prost::{Enumeration, Message};
use sdk_transport::sdk_http::SdkHttpResponse;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::time::Instant;
use url::Url;
use uuid::Uuid;

const START_BODY_LIMIT: usize = 1024 * 1024;
const FLUSH_BODY_LIMIT: usize = 8 * 1024 * 1024;
const RESPONSE_TTL_SECONDS: u64 = 60;
const SESSION_TTL_SECONDS: u64 = 5 * 60;
const SESSION_ISSUER: &str = "connect.inngest.com";
const SESSION_AUDIENCE: &str = "gateway.connect.inngest.com";
pub(crate) const DEV_CONNECT_JWT_SECRET: &[u8] = b"this-does-not-need-to-be-secret";

pub type ConnectFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, String>> + Send + 'a>>;

/// A direct executor request forwarded to a ready Connect worker.
///
/// The request body is intentionally not exposed through `Debug`; it contains
/// the same signed SDK payload that would otherwise be sent to a function URL.
pub(crate) struct ConnectDispatchRequest {
    pub account_id: Uuid,
    pub env_id: Uuid,
    pub app_id: Uuid,
    pub app_name: String,
    pub function_id: Uuid,
    pub function_slug: String,
    pub step_id: Option<String>,
    pub run_id: String,
    pub lease_id: String,
    pub job_id: String,
    pub request_id: String,
    pub request_payload: Vec<u8>,
    pub system_trace_ctx: Vec<u8>,
    pub user_trace_ctx: Vec<u8>,
    pub deadline: Instant,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ConnectDispatchError {
    Unavailable,
    DeadlineExceeded,
    Protocol,
    ResponseTooLarge,
}

pub(crate) type ConnectDispatchFuture =
    Pin<Box<dyn Future<Output = Result<SdkHttpResponse, ConnectDispatchError>> + Send>>;

/// Dispatches one fully-formed SDK request to an eligible Connect worker.
/// Callers may drop the future when queue ownership or cancellation is lost;
/// implementations must remove pending state and release worker capacity.
pub(crate) trait ConnectDispatcher: Send + Sync {
    fn dispatch(&self, request: ConnectDispatchRequest) -> ConnectDispatchFuture;
}

/// Go `connect.v1.StartRequest`.
#[derive(Clone, PartialEq, Message)]
pub struct StartRequest {
    #[prost(string, repeated, tag = "1")]
    pub exclude_gateways: Vec<String>,
}

/// Go `connect.v1.StartResponse`.
#[derive(Clone, PartialEq, Message)]
pub struct StartResponse {
    #[prost(string, tag = "1")]
    pub connection_id: String,
    #[prost(string, tag = "2")]
    pub gateway_endpoint: String,
    #[prost(string, tag = "3")]
    pub gateway_group: String,
    #[prost(string, tag = "4")]
    pub session_token: String,
    #[prost(string, tag = "5")]
    pub sync_token: String,
}

/// Go `connect.v1.SDKResponseStatus`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enumeration)]
#[repr(i32)]
pub enum SdkResponseStatus {
    NotCompleted = 0,
    Done = 1,
    Error = 2,
}

/// Go `connect.v1.SDKResponse`. Field numbers and wire kinds are copied from
/// `proto/connect/v1/connect.proto`; keeping the complete message here makes
/// flush validation forward-compatible with the current SDK payload.
#[derive(Clone, PartialEq, Message)]
pub struct SdkResponse {
    #[prost(string, tag = "1")]
    pub request_id: String,
    #[prost(string, tag = "2")]
    pub account_id: String,
    #[prost(string, tag = "3")]
    pub env_id: String,
    #[prost(string, tag = "4")]
    pub app_id: String,
    #[prost(enumeration = "SdkResponseStatus", tag = "5")]
    pub status: i32,
    #[prost(bytes = "vec", tag = "6")]
    pub body: Vec<u8>,
    #[prost(bool, tag = "7")]
    pub no_retry: bool,
    #[prost(string, optional, tag = "8")]
    pub retry_after: Option<String>,
    #[prost(string, tag = "9")]
    pub sdk_version: String,
    #[prost(uint32, tag = "10")]
    pub request_version: u32,
    #[prost(bytes = "vec", tag = "11")]
    pub system_trace_ctx: Vec<u8>,
    #[prost(bytes = "vec", tag = "12")]
    pub user_trace_ctx: Vec<u8>,
    #[prost(string, tag = "13")]
    pub run_id: String,
}

/// Go `connect.v1.FlushResponse`.
#[derive(Clone, PartialEq, Message)]
pub struct FlushResponse {
    #[prost(string, tag = "1")]
    pub request_id: String,
}

#[derive(Clone, Debug)]
pub struct ConnectIdentity {
    pub account_id: Uuid,
    pub env_id: Uuid,
    pub connection_allowed: bool,
    pub apps_per_connection: i32,
}

#[derive(Clone, Debug)]
pub struct GatewaySelection {
    pub group: String,
    pub endpoint: String,
}

/// Resolves the API signing key and optional environment override to the
/// authenticated account/environment and Connect entitlements.
pub trait ConnectRequestAuthenticator: Send + Sync {
    fn authenticate<'a>(
        &'a self,
        signing_key: &'a str,
        environment: Option<&'a str>,
    ) -> ConnectFuture<'a, Option<ConnectIdentity>>;
}

pub trait ConnectGatewayRegistry: Send + Sync {
    fn set_history_pool(&self, _pool: sqlx::SqlitePool) {}

    fn select<'a>(
        &'a self,
        account_id: Uuid,
        env_id: Uuid,
        excluded_groups: &'a [String],
        request_host: &'a str,
    ) -> ConnectFuture<'a, GatewaySelection>;

    fn connections<'a>(
        &'a self,
        _account_id: Uuid,
        _env_id: Uuid,
        _app_id: Option<Uuid>,
    ) -> ConnectFuture<'a, Vec<Value>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn worker_connections<'a>(
        &'a self,
        _account_id: Uuid,
        _env_id: Uuid,
        _app_ids: &'a [Uuid],
    ) -> ConnectFuture<'a, Vec<WorkerConnectionSnapshot>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn worker_group<'a>(
        &'a self,
        _account_id: Uuid,
        _env_id: Uuid,
        _group_id: &'a str,
    ) -> ConnectFuture<'a, Option<Value>> {
        Box::pin(async { Ok(None) })
    }
}

/// A read-only view of one app's participation in a live worker connection.
/// Connect workers can sync more than one app on a socket, and Go persists one
/// worker connection history row per app group.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkerConnectionSnapshot {
    pub id: String,
    pub gateway_id: String,
    pub instance_id: String,
    pub worker_ip: String,
    pub status: i32,
    pub max_worker_concurrency: i64,
    pub connected_at_ms: i64,
    pub last_heartbeat_at_ms: Option<i64>,
    pub disconnected_at_ms: Option<i64>,
    pub app_id: Option<Uuid>,
    pub app_name: String,
    pub group_hash: String,
    pub sdk_lang: String,
    pub sdk_version: String,
    pub sdk_platform: String,
    pub sync_id: Option<Uuid>,
    pub app_version: Option<String>,
    pub function_count: i32,
    pub cpu_cores: i32,
    pub mem_bytes: i64,
    pub os: String,
    pub disconnect_reason: Option<String>,
}

/// Saves the protobuf SDK response once. `Ok(false)` means the request ID was
/// already buffered; Go treats that duplicate as a successful flush.
pub trait ConnectResponseStore: Send + Sync {
    fn save_once<'a>(
        &'a self,
        env_id: Uuid,
        request_id: &'a str,
        protobuf_response: &'a [u8],
    ) -> ConnectFuture<'a, bool>;

    fn get<'a>(&'a self, env_id: Uuid, request_id: &'a str) -> ConnectFuture<'a, Option<Vec<u8>>>;

    fn delete<'a>(&'a self, env_id: Uuid, request_id: &'a str) -> ConnectFuture<'a, ()>;
}

/// Best-effort notification after the durable response write. Failures must
/// not make an SDK retry an already-buffered response.
pub trait ConnectExecutorNotifier: Send + Sync {
    fn notify<'a>(&'a self, env_id: Uuid, response: &'a SdkResponse) -> ConnectFuture<'a, ()>;
}

pub trait ConnectClock: Send + Sync {
    fn unix_seconds(&self) -> Result<u64, String>;
}

pub trait ConnectIdGenerator: Send + Sync {
    fn new_ulid(&self) -> Result<String, String>;
}

pub trait ConnectSessionTokenSigner: Send + Sync {
    fn sign(
        &self,
        identity: &ConnectIdentity,
        issued_at: u64,
        token_id: &str,
    ) -> Result<String, String>;
}

#[derive(Clone)]
pub struct ConnectApi {
    auth: Arc<dyn ConnectRequestAuthenticator>,
    gateways: Arc<dyn ConnectGatewayRegistry>,
    responses: Arc<dyn ConnectResponseStore>,
    notifier: Arc<dyn ConnectExecutorNotifier>,
    signer: Arc<dyn ConnectSessionTokenSigner>,
    clock: Arc<dyn ConnectClock>,
    ids: Arc<dyn ConnectIdGenerator>,
}

impl ConnectApi {
    pub fn new(
        auth: Arc<dyn ConnectRequestAuthenticator>,
        gateways: Arc<dyn ConnectGatewayRegistry>,
        responses: Arc<dyn ConnectResponseStore>,
        notifier: Arc<dyn ConnectExecutorNotifier>,
        signer: Arc<dyn ConnectSessionTokenSigner>,
        clock: Arc<dyn ConnectClock>,
        ids: Arc<dyn ConnectIdGenerator>,
    ) -> Self {
        Self {
            auth,
            gateways,
            responses,
            notifier,
            signer,
            clock,
            ids,
        }
    }

    pub(crate) async fn worker_connections(
        &self,
        account_id: Uuid,
        env_id: Uuid,
        app_ids: &[Uuid],
    ) -> Result<Vec<WorkerConnectionSnapshot>, String> {
        self.gateways
            .worker_connections(account_id, env_id, app_ids)
            .await
    }

    pub(crate) fn set_history_pool(&self, pool: sqlx::SqlitePool) {
        self.gateways.set_history_pool(pool)
    }
}

/// Routes to merge under the existing signing-key middleware.
pub fn routes() -> Router<crate::AppState> {
    Router::new()
        .route(
            "/v0/connect/start",
            post(start_from_app).layer(DefaultBodyLimit::max(START_BODY_LIMIT + 1)),
        )
        .route(
            "/v0/connect/flush",
            post(flush_from_app).layer(DefaultBodyLimit::max(FLUSH_BODY_LIMIT + 1)),
        )
        .route("/v0/connect/envs/{env_id}/conns", get(connections_from_app))
        .route(
            "/v0/connect/envs/{env_id}/groups/{group_id}",
            get(worker_group_from_app),
        )
}

async fn not_configured() -> Response {
    public_error(
        StatusCode::NOT_IMPLEMENTED,
        "Connect API dependencies are not configured",
    )
}

async fn start_from_app(
    State(state): State<crate::AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    match state.connect_api.as_ref() {
        Some(api) => start_with_api(api, headers, body).await,
        None => not_configured().await,
    }
}

async fn flush_from_app(
    State(state): State<crate::AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    match state.connect_api.as_ref() {
        Some(api) => flush_with_api(api, headers, body).await,
        None => not_configured().await,
    }
}

#[derive(Deserialize)]
struct ConnectionsQuery {
    app_id: Option<String>,
}

async fn connections_from_app(
    State(state): State<crate::AppState>,
    Path(_env_id): Path<String>,
    Query(query): Query<ConnectionsQuery>,
    headers: HeaderMap,
) -> Response {
    let Some(api) = state.connect_api.as_ref() else {
        return not_configured().await;
    };
    connections_with_api(api, query, headers).await
}

async fn connections_with_api(
    api: &ConnectApi,
    query: ConnectionsQuery,
    headers: HeaderMap,
) -> Response {
    let key = authorization_key(&headers);
    let identity = match api
        .auth
        .authenticate(&key, header_text(&headers, "x-inngest-env"))
        .await
    {
        Ok(Some(identity)) => identity,
        Ok(None) => return public_error(StatusCode::UNAUTHORIZED, "authentication failed"),
        Err(error) => {
            eprintln!("inngest-service: Connect connections authentication: {error}");
            return public_error(StatusCode::UNAUTHORIZED, "authentication failed");
        }
    };
    let app_id = match query.app_id.filter(|value| !value.is_empty()) {
        Some(value) => match Uuid::parse_str(&value) {
            Ok(id) => Some(id),
            Err(_) => {
                return public_error(StatusCode::BAD_REQUEST, "app_id is invalid UUID");
            }
        },
        None => None,
    };
    match api
        .gateways
        .connections(identity.account_id, identity.env_id, app_id)
        .await
    {
        Ok(connections) => Json(serde_json::json!({"data": connections})).into_response(),
        Err(error) => {
            eprintln!("inngest-service: Connect connections lookup: {error}");
            public_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "could not retrieve connections",
            )
        }
    }
}

async fn worker_group_from_app(
    State(state): State<crate::AppState>,
    Path((_env_id, group_id)): Path<(String, String)>,
    headers: HeaderMap,
) -> Response {
    let Some(api) = state.connect_api.as_ref() else {
        return not_configured().await;
    };
    worker_group_with_api(api, group_id, headers).await
}

async fn worker_group_with_api(api: &ConnectApi, group_id: String, headers: HeaderMap) -> Response {
    let key = authorization_key(&headers);
    let identity = match api
        .auth
        .authenticate(&key, header_text(&headers, "x-inngest-env"))
        .await
    {
        Ok(Some(identity)) => identity,
        Ok(None) => return public_error(StatusCode::UNAUTHORIZED, "authentication failed"),
        Err(error) => {
            eprintln!("inngest-service: Connect worker group authentication: {error}");
            return public_error(StatusCode::UNAUTHORIZED, "authentication failed");
        }
    };
    match api
        .gateways
        .worker_group(identity.account_id, identity.env_id, &group_id)
        .await
    {
        Ok(Some(group)) => Json(serde_json::json!({"data": group})).into_response(),
        Ok(None) => public_error(StatusCode::NOT_FOUND, "error retrieving worker group"),
        Err(error) => {
            eprintln!("inngest-service: Connect worker group lookup: {error}");
            public_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "error retrieving worker group",
            )
        }
    }
}

async fn start_with_api(api: &ConnectApi, headers: HeaderMap, body: Bytes) -> Response {
    let key = authorization_key(&headers);
    let identity = match api
        .auth
        .authenticate(&key, header_text(&headers, "x-inngest-env"))
        .await
    {
        Ok(Some(identity)) => identity,
        Ok(None) => return public_error(StatusCode::UNAUTHORIZED, "authentication failed"),
        Err(error) => {
            eprintln!("inngest-service: Connect start authentication: {error}");
            return public_error(StatusCode::UNAUTHORIZED, "authentication failed");
        }
    };
    if !identity.connection_allowed {
        return public_error(
            StatusCode::TOO_MANY_REQUESTS,
            "reached max allowed connections",
        );
    }
    if body.len() > START_BODY_LIMIT {
        return public_error(StatusCode::PAYLOAD_TOO_LARGE, "request body is too large");
    }
    let request = match StartRequest::decode(body.as_ref()) {
        Ok(request) => request,
        Err(_) => return public_error(StatusCode::BAD_REQUEST, "could not unmarshal request"),
    };

    let now = match api.clock.unix_seconds() {
        Ok(now) => now,
        Err(error) => {
            eprintln!("inngest-service: Connect session clock: {error}");
            return public_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "could not sign session token",
            );
        }
    };
    let connection_id = match api.ids.new_ulid() {
        Ok(id) if ulid::Ulid::from_string(&id).is_ok() => id,
        Ok(_) => {
            eprintln!("inngest-service: Connect ID generator returned a malformed ULID");
            return public_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "could not generate connection ID",
            );
        }
        Err(error) => {
            eprintln!("inngest-service: Connect ID generation: {error}");
            return public_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "could not generate connection ID",
            );
        }
    };
    let session_id = match api.ids.new_ulid() {
        Ok(id) if ulid::Ulid::from_string(&id).is_ok() => id,
        Ok(_) | Err(_) => {
            return public_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "could not sign session token",
            );
        }
    };
    let token = match api.signer.sign(&identity, now, &session_id) {
        Ok(token) => token,
        Err(error) => {
            eprintln!("inngest-service: Connect session token signing: {error}");
            return public_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "could not sign session token",
            );
        }
    };
    let host = header_text(&headers, "host").unwrap_or_default();
    let gateway = match api
        .gateways
        .select(
            identity.account_id,
            identity.env_id,
            &request.exclude_gateways,
            host,
        )
        .await
    {
        Ok(gateway) if usable_gateway(&gateway) => gateway,
        Ok(_) => {
            eprintln!("inngest-service: Connect gateway registry returned an unusable endpoint");
            return public_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "could not retrieve gateway",
            );
        }
        Err(error) => {
            eprintln!("inngest-service: Connect gateway selection: {error}");
            return public_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "could not retrieve gateway",
            );
        }
    };
    let response = StartResponse {
        connection_id,
        gateway_endpoint: gateway.endpoint,
        gateway_group: gateway.group,
        session_token: token,
        sync_token: authorization_key(&headers),
    };
    let mut encoded = Vec::with_capacity(response.encoded_len());
    if response.encode(&mut encoded).is_err() {
        return public_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "could not marshal response",
        );
    }
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/octet-stream")],
        encoded,
    )
        .into_response()
}

async fn flush_with_api(api: &ConnectApi, headers: HeaderMap, body: Bytes) -> Response {
    let key = authorization_key(&headers);
    let identity = match api
        .auth
        .authenticate(&key, header_text(&headers, "x-inngest-env"))
        .await
    {
        Ok(Some(identity)) => identity,
        Ok(None) => return public_error(StatusCode::UNAUTHORIZED, "authentication failed"),
        Err(error) => {
            eprintln!("inngest-service: Connect flush authentication: {error}");
            return public_error(StatusCode::UNAUTHORIZED, "authentication failed");
        }
    };
    if body.is_empty() {
        return public_error(StatusCode::BAD_REQUEST, "missing request body");
    }
    if body.len() > FLUSH_BODY_LIMIT {
        return public_error(StatusCode::PAYLOAD_TOO_LARGE, "request body is too large");
    }
    let request = match SdkResponse::decode(body.as_ref()) {
        Ok(request) => request,
        Err(_) => return public_error(StatusCode::BAD_REQUEST, "could not unmarshal request"),
    };
    if !valid_system_trace_context(&request.system_trace_ctx) {
        return public_error(
            StatusCode::BAD_REQUEST,
            "could not unmarshal system trace ctx",
        );
    }

    match api
        .responses
        .save_once(identity.env_id, &request.request_id, body.as_ref())
        .await
    {
        Ok(_) => {}
        Err(error) => {
            eprintln!("inngest-service: Connect response buffering: {error}");
            return public_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "could not buffer response",
            );
        }
    }
    // The durable buffer is authoritative. The executor can poll it if this
    // best-effort notification is unavailable, as in the Go implementation.
    if let Err(error) = api.notifier.notify(identity.env_id, &request).await {
        eprintln!("inngest-service: Connect executor notification: {error}");
    }
    let response = FlushResponse {
        request_id: request.request_id,
    };
    let mut encoded = Vec::with_capacity(response.encoded_len());
    if response.encode(&mut encoded).is_err() {
        return public_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "could not marshal response",
        );
    }
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/octet-stream")],
        encoded,
    )
        .into_response()
}

fn authorization_key(headers: &HeaderMap) -> String {
    let value = header_text(headers, "authorization").unwrap_or_default();
    // Go strips the first seven bytes when the value is longer than "Bearer ".
    // The outer signing-key middleware has already authenticated this header.
    if value.len() > 7 {
        value[7..].to_owned()
    } else {
        value.to_owned()
    }
}

fn header_text<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name)?.to_str().ok()
}

fn usable_gateway(gateway: &GatewaySelection) -> bool {
    if gateway.group.is_empty() {
        return false;
    }
    Url::parse(&gateway.endpoint).is_ok_and(|url| {
        matches!(url.scheme(), "ws" | "wss") && url.host_str().is_some() && !url.path().is_empty()
    })
}

fn valid_system_trace_context(bytes: &[u8]) -> bool {
    match serde_json::from_slice::<Value>(bytes) {
        Ok(Value::Null) => true,
        Ok(Value::Object(map)) => map
            .values()
            .all(|value| value.is_string() || value.is_null()),
        _ => false,
    }
}

fn public_error(status: StatusCode, message: &str) -> Response {
    crate::signals::public_error(status, message)
}

#[derive(Clone)]
enum RedisConnectResponseConnector {
    Client(redis::Client),
    Target {
        target: native_step_state::redis_connection::RedisConnectionTarget,
        connect_timeout: std::time::Duration,
        response_timeout: std::time::Duration,
    },
}

#[derive(Clone)]
pub struct RedisConnectResponseStore {
    connector: RedisConnectResponseConnector,
}

impl RedisConnectResponseStore {
    pub fn new(client: redis::Client) -> Self {
        Self {
            connector: RedisConnectResponseConnector::Client(client),
        }
    }

    pub fn new_with_target(
        target: native_step_state::redis_connection::RedisConnectionTarget,
        connect_timeout: std::time::Duration,
        response_timeout: std::time::Duration,
    ) -> Self {
        Self {
            connector: RedisConnectResponseConnector::Target {
                target,
                connect_timeout,
                response_timeout,
            },
        }
    }

    async fn connection(&self) -> Result<redis::aio::MultiplexedConnection, String> {
        match &self.connector {
            RedisConnectResponseConnector::Client(client) => client
                .get_multiplexed_async_connection()
                .await
                .map_err(|error| format!("Redis connection: {error}")),
            RedisConnectResponseConnector::Target {
                target,
                connect_timeout,
                response_timeout,
            } => target
                .connect(*connect_timeout, *response_timeout)
                .await
                .map_err(|error| format!("Redis connection: {error}")),
        }
    }
}

impl ConnectResponseStore for RedisConnectResponseStore {
    fn save_once<'a>(
        &'a self,
        env_id: Uuid,
        request_id: &'a str,
        protobuf_response: &'a [u8],
    ) -> ConnectFuture<'a, bool> {
        Box::pin(async move {
            let key = format!("{{{env_id}}}:buffered-response:{request_id}");
            let mut connection = self.connection().await?;
            let stored: Option<String> = redis::cmd("SET")
                .arg(key)
                .arg(protobuf_response)
                .arg("NX")
                .arg("EX")
                .arg(RESPONSE_TTL_SECONDS)
                .query_async(&mut connection)
                .await
                .map_err(|error| format!("Redis response buffer: {error}"))?;
            Ok(stored.is_some())
        })
    }

    fn get<'a>(&'a self, env_id: Uuid, request_id: &'a str) -> ConnectFuture<'a, Option<Vec<u8>>> {
        Box::pin(async move {
            let key = format!("{{{env_id}}}:buffered-response:{request_id}");
            let mut connection = self.connection().await?;
            redis::cmd("GET")
                .arg(key)
                .query_async(&mut connection)
                .await
                .map_err(|error| format!("Redis response buffer read: {error}"))
        })
    }

    fn delete<'a>(&'a self, env_id: Uuid, request_id: &'a str) -> ConnectFuture<'a, ()> {
        Box::pin(async move {
            let key = format!("{{{env_id}}}:buffered-response:{request_id}");
            let mut connection = self.connection().await?;
            redis::cmd("DEL")
                .arg(key)
                .query_async::<i64>(&mut connection)
                .await
                .map_err(|error| format!("Redis response buffer delete: {error}"))?;
            Ok(())
        })
    }
}

#[derive(Clone)]
pub struct SystemConnectClock;

impl ConnectClock for SystemConnectClock {
    fn unix_seconds(&self) -> Result<u64, String> {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_secs())
            .map_err(|error| format!("system clock precedes Unix epoch: {error}"))
    }
}

#[derive(Clone)]
pub struct UlidConnectIdGenerator;

impl ConnectIdGenerator for UlidConnectIdGenerator {
    fn new_ulid(&self) -> Result<String, String> {
        Ok(ulid::Ulid::new().to_string())
    }
}

/// HS256 session token signer matching `pkg/connect/auth/jwt.go`.
pub struct JwtConnectSessionTokenSigner {
    key: EncodingKey,
}

impl JwtConnectSessionTokenSigner {
    pub fn new(secret: &[u8]) -> Self {
        Self {
            key: EncodingKey::from_secret(secret),
        }
    }
}

#[derive(Deserialize, Serialize)]
struct SessionClaims {
    iss: String,
    sub: String,
    aud: Vec<String>,
    exp: u64,
    iat: u64,
    jti: String,
    env: String,
    entitlements: SessionEntitlements,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct SessionEntitlements {
    apps_per_connection: i32,
}

/// Verify a Connect worker's short-lived Go-compatible session token.
pub(crate) fn verify_session_token(secret: &[u8], token: &str) -> Result<ConnectIdentity, String> {
    let mut validation = Validation::new(Algorithm::HS256);
    validation.set_issuer(&[SESSION_ISSUER]);
    validation.set_audience(&[SESSION_AUDIENCE]);
    validation.leeway = 0;
    let token = decode::<SessionClaims>(token, &DecodingKey::from_secret(secret), &validation)
        .map_err(|error| format!("invalid Connect session token: {error}"))?;
    let claims = token.claims;
    if claims.iat
        > SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs()
    {
        return Err("Connect session token was issued in the future".to_owned());
    }
    if ulid::Ulid::from_string(&claims.jti).is_err() {
        return Err("Connect session token ID is invalid".to_owned());
    }
    let account_id = Uuid::parse_str(&claims.sub)
        .map_err(|_| "Connect session token account ID is invalid".to_owned())?;
    let env_id = Uuid::parse_str(&claims.env)
        .map_err(|_| "Connect session token environment ID is invalid".to_owned())?;
    if env_id.is_nil() {
        return Err("Connect session token environment ID is invalid".to_owned());
    }
    Ok(ConnectIdentity {
        account_id,
        env_id,
        connection_allowed: true,
        apps_per_connection: claims.entitlements.apps_per_connection,
    })
}

impl ConnectSessionTokenSigner for JwtConnectSessionTokenSigner {
    fn sign(
        &self,
        identity: &ConnectIdentity,
        issued_at: u64,
        token_id: &str,
    ) -> Result<String, String> {
        let claims = SessionClaims {
            iss: SESSION_ISSUER.to_owned(),
            sub: identity.account_id.to_string(),
            aud: vec![SESSION_AUDIENCE.to_owned()],
            exp: issued_at.saturating_add(SESSION_TTL_SECONDS),
            iat: issued_at,
            jti: token_id.to_owned(),
            env: identity.env_id.to_string(),
            entitlements: SessionEntitlements {
                apps_per_connection: identity.apps_per_connection,
            },
        };
        encode(&Header::new(Algorithm::HS256), &claims, &self.key)
            .map_err(|error| format!("JWT encoding: {error}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{body::Body, http::Request};
    use std::{
        collections::{HashMap, VecDeque},
        net::TcpListener,
        path::PathBuf,
        process::{Child, Command, Stdio},
        sync::Mutex,
        time::{Duration, Instant},
    };
    use tower::ServiceExt;

    const ACCOUNT: &str = "018f7a30-2345-7abc-8def-0123456789ab";
    const ENV: &str = "018f7a30-2345-7abc-8def-0123456789ac";
    const CONNECTION_ID: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
    const SESSION_ID: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAW";

    type AuthCalls = Arc<Mutex<Vec<(String, Option<String>)>>>;
    type GatewayCalls = Arc<Mutex<Vec<(Uuid, Uuid, Vec<String>, String)>>>;
    type ConnectionQueries = Arc<Mutex<Vec<(Uuid, Uuid, Option<Uuid>)>>>;

    #[derive(Clone)]
    struct TestAuth {
        calls: AuthCalls,
        identity: Option<ConnectIdentity>,
    }

    impl ConnectRequestAuthenticator for TestAuth {
        fn authenticate<'a>(
            &'a self,
            signing_key: &'a str,
            environment: Option<&'a str>,
        ) -> ConnectFuture<'a, Option<ConnectIdentity>> {
            let calls = self.calls.clone();
            let signing_key = signing_key.to_owned();
            let environment = environment.map(str::to_owned);
            let identity = self.identity.clone();
            Box::pin(async move {
                calls.lock().unwrap().push((signing_key, environment));
                Ok(identity)
            })
        }
    }

    #[derive(Clone)]
    struct TestGateways {
        calls: GatewayCalls,
        gateway: GatewaySelection,
        admin_connections: Arc<Mutex<Vec<Value>>>,
        admin_groups: Arc<Mutex<HashMap<String, Value>>>,
        connection_queries: ConnectionQueries,
        group_queries: Arc<Mutex<Vec<(Uuid, Uuid, String)>>>,
    }

    impl ConnectGatewayRegistry for TestGateways {
        fn select<'a>(
            &'a self,
            account_id: Uuid,
            env_id: Uuid,
            excluded_groups: &'a [String],
            request_host: &'a str,
        ) -> ConnectFuture<'a, GatewaySelection> {
            let calls = self.calls.clone();
            let excluded_groups = excluded_groups.to_vec();
            let request_host = request_host.to_owned();
            let gateway = self.gateway.clone();
            Box::pin(async move {
                calls
                    .lock()
                    .unwrap()
                    .push((account_id, env_id, excluded_groups, request_host));
                Ok(gateway)
            })
        }

        fn connections<'a>(
            &'a self,
            account_id: Uuid,
            env_id: Uuid,
            app_id: Option<Uuid>,
        ) -> ConnectFuture<'a, Vec<Value>> {
            let values = self.admin_connections.clone();
            let queries = self.connection_queries.clone();
            Box::pin(async move {
                queries.lock().unwrap().push((account_id, env_id, app_id));
                Ok(values.lock().unwrap().clone())
            })
        }

        fn worker_group<'a>(
            &'a self,
            account_id: Uuid,
            env_id: Uuid,
            group_id: &'a str,
        ) -> ConnectFuture<'a, Option<Value>> {
            let values = self.admin_groups.clone();
            let queries = self.group_queries.clone();
            let group_id = group_id.to_owned();
            Box::pin(async move {
                queries
                    .lock()
                    .unwrap()
                    .push((account_id, env_id, group_id.clone()));
                Ok(values.lock().unwrap().get(&group_id).cloned())
            })
        }
    }

    #[derive(Default)]
    struct MemoryResponseStore {
        values: Mutex<HashMap<(Uuid, String), Vec<u8>>>,
    }

    impl ConnectResponseStore for MemoryResponseStore {
        fn save_once<'a>(
            &'a self,
            env_id: Uuid,
            request_id: &'a str,
            protobuf_response: &'a [u8],
        ) -> ConnectFuture<'a, bool> {
            let request_id = request_id.to_owned();
            let protobuf_response = protobuf_response.to_vec();
            Box::pin(async move {
                let mut values = self.values.lock().unwrap();
                let key = (env_id, request_id);
                if values.contains_key(&key) {
                    return Ok(false);
                }
                values.insert(key, protobuf_response);
                Ok(true)
            })
        }

        fn get<'a>(
            &'a self,
            env_id: Uuid,
            request_id: &'a str,
        ) -> ConnectFuture<'a, Option<Vec<u8>>> {
            let request_id = request_id.to_owned();
            Box::pin(async move {
                Ok(self
                    .values
                    .lock()
                    .unwrap()
                    .get(&(env_id, request_id))
                    .cloned())
            })
        }

        fn delete<'a>(&'a self, env_id: Uuid, request_id: &'a str) -> ConnectFuture<'a, ()> {
            let request_id = request_id.to_owned();
            Box::pin(async move {
                self.values.lock().unwrap().remove(&(env_id, request_id));
                Ok(())
            })
        }
    }

    #[derive(Clone, Default)]
    struct TestNotifier {
        calls: Arc<Mutex<Vec<(Uuid, String)>>>,
        fail: bool,
    }

    impl ConnectExecutorNotifier for TestNotifier {
        fn notify<'a>(&'a self, env_id: Uuid, response: &'a SdkResponse) -> ConnectFuture<'a, ()> {
            let calls = self.calls.clone();
            let request_id = response.request_id.clone();
            let fail = self.fail;
            Box::pin(async move {
                calls.lock().unwrap().push((env_id, request_id));
                if fail {
                    Err("injected notification failure".to_owned())
                } else {
                    Ok(())
                }
            })
        }
    }

    struct TestClock;

    impl ConnectClock for TestClock {
        fn unix_seconds(&self) -> Result<u64, String> {
            Ok(1_800_000_000)
        }
    }

    struct TestIds(Mutex<VecDeque<String>>);

    impl ConnectIdGenerator for TestIds {
        fn new_ulid(&self) -> Result<String, String> {
            self.0
                .lock()
                .unwrap()
                .pop_front()
                .ok_or_else(|| "test IDs exhausted".to_owned())
        }
    }

    fn identity() -> ConnectIdentity {
        ConnectIdentity {
            account_id: Uuid::parse_str(ACCOUNT).unwrap(),
            env_id: Uuid::parse_str(ENV).unwrap(),
            connection_allowed: true,
            apps_per_connection: 17,
        }
    }

    fn test_api(
        store: Arc<MemoryResponseStore>,
        auth_calls: AuthCalls,
        gateway_calls: GatewayCalls,
        notifier: TestNotifier,
        gateway: GatewaySelection,
    ) -> ConnectApi {
        test_api_with_gateways(
            store,
            auth_calls,
            notifier,
            TestGateways {
                calls: gateway_calls,
                gateway,
                admin_connections: Arc::new(Mutex::new(Vec::new())),
                admin_groups: Arc::new(Mutex::new(HashMap::new())),
                connection_queries: Arc::new(Mutex::new(Vec::new())),
                group_queries: Arc::new(Mutex::new(Vec::new())),
            },
        )
    }

    fn test_api_with_gateways(
        store: Arc<MemoryResponseStore>,
        auth_calls: AuthCalls,
        notifier: TestNotifier,
        gateways: TestGateways,
    ) -> ConnectApi {
        ConnectApi::new(
            Arc::new(TestAuth {
                calls: auth_calls,
                identity: Some(identity()),
            }),
            Arc::new(gateways),
            store,
            Arc::new(notifier),
            Arc::new(JwtConnectSessionTokenSigner::new(b"test-secret")),
            Arc::new(TestClock),
            Arc::new(TestIds(Mutex::new(VecDeque::from([
                CONNECTION_ID.to_owned(),
                SESSION_ID.to_owned(),
            ])))),
        )
    }

    fn signed_request(uri: &str, body: Vec<u8>) -> Request<Body> {
        Request::builder()
            .method("POST")
            .uri(uri)
            .header("authorization", "Bearer signing-secret")
            .header("x-inngest-env", "test-env")
            .header("host", "api.example.test")
            .body(Body::from(body))
            .unwrap()
    }

    fn signed_get_request(uri: &str) -> Request<Body> {
        Request::builder()
            .method("GET")
            .uri(uri)
            .header("authorization", "Bearer signing-secret")
            .header("x-inngest-env", "test-env")
            .header("host", "api.example.test")
            .body(Body::empty())
            .unwrap()
    }

    fn test_routes(api: ConnectApi) -> Router {
        Router::new()
            .route(
                "/v0/connect/start",
                post(start_for_test).layer(DefaultBodyLimit::max(START_BODY_LIMIT + 1)),
            )
            .route(
                "/v0/connect/flush",
                post(flush_for_test).layer(DefaultBodyLimit::max(FLUSH_BODY_LIMIT + 1)),
            )
            .route("/v0/connect/envs/{env_id}/conns", get(connections_for_test))
            .route(
                "/v0/connect/envs/{env_id}/groups/{group_id}",
                get(worker_group_for_test),
            )
            .with_state(api)
    }

    async fn start_for_test(
        State(api): State<ConnectApi>,
        headers: HeaderMap,
        body: Bytes,
    ) -> Response {
        start_with_api(&api, headers, body).await
    }

    async fn flush_for_test(
        State(api): State<ConnectApi>,
        headers: HeaderMap,
        body: Bytes,
    ) -> Response {
        flush_with_api(&api, headers, body).await
    }

    async fn connections_for_test(
        State(api): State<ConnectApi>,
        Path(_env_id): Path<String>,
        Query(query): Query<ConnectionsQuery>,
        headers: HeaderMap,
    ) -> Response {
        connections_with_api(&api, query, headers).await
    }

    async fn worker_group_for_test(
        State(api): State<ConnectApi>,
        Path((_env_id, group_id)): Path<(String, String)>,
        headers: HeaderMap,
    ) -> Response {
        worker_group_with_api(&api, group_id, headers).await
    }

    async fn response_bytes(response: Response) -> Vec<u8> {
        axum::body::to_bytes(response.into_body(), 9 * 1024 * 1024)
            .await
            .unwrap()
            .to_vec()
    }

    struct TestValkey {
        address: std::net::SocketAddr,
        password: String,
        _dir: tempfile::TempDir,
        child: Child,
    }

    impl Drop for TestValkey {
        fn drop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }

    impl TestValkey {
        async fn start() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap();
            drop(listener);
            let password = Uuid::new_v4().to_string();
            let binary = std::env::var_os("NATIVE_SCHEDULE_VALKEY")
                .map(PathBuf::from)
                .unwrap_or_else(|| {
                    PathBuf::from("/home/ashutosh/.cache/valkey-8.0.11/source/src/valkey-server")
                });
            let child = Command::new(binary)
                .args([
                    "--bind",
                    "127.0.0.1",
                    "--port",
                    &address.port().to_string(),
                    "--requirepass",
                    &password,
                    "--appendonly",
                    "yes",
                    "--appendfsync",
                    "always",
                    "--save",
                    "",
                    "--dir",
                    dir.path().to_str().unwrap(),
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap();
            let server = Self {
                address,
                password,
                _dir: dir,
                child,
            };
            let client = server.client();
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                if client.get_multiplexed_async_connection().await.is_ok() {
                    return server;
                }
                assert!(Instant::now() < deadline, "Valkey did not start");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }

        fn client(&self) -> redis::Client {
            redis::Client::open(format!("redis://:{}@{}/", self.password, self.address)).unwrap()
        }
    }

    #[test]
    fn connect_wire_types_match_go_field_numbers() {
        let request = StartRequest {
            exclude_gateways: vec!["gw-a".to_owned(), "gw-b".to_owned()],
        };
        let mut bytes = Vec::new();
        request.encode(&mut bytes).unwrap();
        assert_eq!(bytes, b"\x0a\x04gw-a\x0a\x04gw-b");
        assert_eq!(StartRequest::decode(bytes.as_slice()).unwrap(), request);

        let response = FlushResponse {
            request_id: "req-1".to_owned(),
        };
        let mut bytes = Vec::new();
        response.encode(&mut bytes).unwrap();
        assert_eq!(bytes, b"\x0a\x05req-1");
    }

    #[test]
    fn system_trace_context_matches_go_map_carrier_json_rules() {
        assert!(!valid_system_trace_context(b""));
        assert!(valid_system_trace_context(b"null"));
        assert!(valid_system_trace_context(
            br#"{"traceparent":"00-ab-cd-01"}"#
        ));
        assert!(valid_system_trace_context(br#"{"traceparent":null}"#));
        assert!(!valid_system_trace_context(br#"{"sampled":true}"#));
        assert!(!valid_system_trace_context(b"[]"));
    }

    #[test]
    fn gateway_requires_a_usable_websocket_endpoint_and_group() {
        assert!(usable_gateway(&GatewaySelection {
            group: "group-a".to_owned(),
            endpoint: "wss://gateway.example/connect".to_owned(),
        }));
        assert!(!usable_gateway(&GatewaySelection {
            group: "group-a".to_owned(),
            endpoint: "https://gateway.example/connect".to_owned(),
        }));
        assert!(!usable_gateway(&GatewaySelection {
            group: String::new(),
            endpoint: "wss://gateway.example/connect".to_owned(),
        }));
    }

    #[test]
    fn session_token_claim_names_and_clock_values_match_go() {
        let signer = JwtConnectSessionTokenSigner::new(b"test-secret");
        let identity = ConnectIdentity {
            account_id: Uuid::parse_str("018f7a30-2345-7abc-8def-0123456789ab").unwrap(),
            env_id: Uuid::parse_str("018f7a30-2345-7abc-8def-0123456789ac").unwrap(),
            connection_allowed: true,
            apps_per_connection: 17,
        };
        let token = signer
            .sign(&identity, 1_800_000_000, "01JGFJJZ000000000000000000")
            .unwrap();
        use base64::Engine as _;
        let claims_segment = token.split('.').nth(1).unwrap();
        let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(claims_segment)
            .unwrap();
        let claims: Value = serde_json::from_slice(&decoded).unwrap();
        assert_eq!(claims["iss"], SESSION_ISSUER);
        assert_eq!(claims["sub"], identity.account_id.to_string());
        assert_eq!(claims["aud"][0], SESSION_AUDIENCE);
        assert_eq!(claims["iat"], 1_800_000_000u64);
        assert_eq!(claims["exp"], 1_800_000_300u64);
        assert_eq!(claims["jti"], "01JGFJJZ000000000000000000");
        assert_eq!(claims["env"], identity.env_id.to_string());
        assert_eq!(claims["entitlements"]["appsPerConnection"], 17);
        assert!(claims["entitlements"].get("connectionAllowed").is_none());
    }

    #[tokio::test]
    async fn start_uses_authenticated_identity_gateway_registry_and_binary_contract() {
        let auth_calls = Arc::new(Mutex::new(Vec::new()));
        let gateway_calls = Arc::new(Mutex::new(Vec::new()));
        let store = Arc::new(MemoryResponseStore::default());
        let notifier = TestNotifier::default();
        let gateway = GatewaySelection {
            group: "gateway-group-a".to_owned(),
            endpoint: "wss://gateway.example.test/connect".to_owned(),
        };
        let api = test_api(
            store,
            auth_calls.clone(),
            gateway_calls.clone(),
            notifier,
            gateway.clone(),
        );
        let request = StartRequest {
            exclude_gateways: vec!["gateway-group-old".to_owned()],
        };
        let mut body = Vec::new();
        request.encode(&mut body).unwrap();
        let response = test_routes(api)
            .oneshot(signed_request("/v0/connect/start", body))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "application/octet-stream"
        );
        let response = StartResponse::decode(response_bytes(response).await.as_slice()).unwrap();
        assert_eq!(response.connection_id, CONNECTION_ID);
        assert_eq!(response.gateway_endpoint, gateway.endpoint);
        assert_eq!(response.gateway_group, gateway.group);
        assert_eq!(response.sync_token, "signing-secret");
        assert!(!response.session_token.is_empty());
        assert_eq!(
            auth_calls.lock().unwrap().as_slice(),
            [("signing-secret".to_owned(), Some("test-env".to_owned()))]
        );
        assert_eq!(
            gateway_calls.lock().unwrap().as_slice(),
            [(
                identity().account_id,
                identity().env_id,
                vec!["gateway-group-old".to_owned()],
                "api.example.test".to_owned(),
            )]
        );
    }

    #[tokio::test]
    async fn dev_admin_routes_read_connections_and_worker_groups_from_the_registry() {
        let connection_queries = Arc::new(Mutex::new(Vec::new()));
        let group_queries = Arc::new(Mutex::new(Vec::new()));
        let group_id = "group-hash-123";
        let connection = serde_json::json!({
            "id": CONNECTION_ID,
            "status": 1,
            "all_worker_groups": {"demo-app": group_id},
        });
        let group = serde_json::json!({
            "acct_id": identity().account_id,
            "env_id": identity().env_id,
            "app_id": "00000000-0000-4000-d000-000000000001",
            "app_name": "demo-app",
            "sdk_lang": "ts",
            "sdk_version": "1.2.3",
            "sdk_platform": "linux",
            "fns": ["demo-fn"],
            "sync_id": "00000000-0000-4000-c000-000000000001",
            "hash": group_id,
            "created_at": "2026-12-28T00:00:00Z",
            "synced": true,
            "conns": [CONNECTION_ID],
        });
        let gateways = TestGateways {
            calls: Arc::new(Mutex::new(Vec::new())),
            gateway: GatewaySelection {
                group: "gateway-group-a".to_owned(),
                endpoint: "wss://gateway.example.test/connect".to_owned(),
            },
            admin_connections: Arc::new(Mutex::new(vec![connection.clone()])),
            admin_groups: Arc::new(Mutex::new(HashMap::from([(
                group_id.to_owned(),
                group.clone(),
            )]))),
            connection_queries: connection_queries.clone(),
            group_queries: group_queries.clone(),
        };
        let api = test_api_with_gateways(
            Arc::new(MemoryResponseStore::default()),
            Arc::new(Mutex::new(Vec::new())),
            TestNotifier::default(),
            gateways,
        );
        let routes = test_routes(api);

        let response = routes
            .clone()
            .oneshot(signed_get_request("/v0/connect/envs/dev/conns"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body: Value = serde_json::from_slice(&response_bytes(response).await).unwrap();
        assert_eq!(body, serde_json::json!({"data": [connection]}));

        let app_id = "00000000-0000-4000-d000-000000000001";
        let response = routes
            .clone()
            .oneshot(signed_get_request(&format!(
                "/v0/connect/envs/dev/conns?app_id={app_id}"
            )))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            connection_queries.lock().unwrap().as_slice(),
            [
                (identity().account_id, identity().env_id, None),
                (
                    identity().account_id,
                    identity().env_id,
                    Some(Uuid::parse_str(app_id).unwrap())
                )
            ]
        );

        let invalid = routes
            .clone()
            .oneshot(signed_get_request(
                "/v0/connect/envs/dev/conns?app_id=not-a-uuid",
            ))
            .await
            .unwrap();
        assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
        assert_eq!(connection_queries.lock().unwrap().len(), 2);

        let response = routes
            .clone()
            .oneshot(signed_get_request(&format!(
                "/v0/connect/envs/dev/groups/{group_id}"
            )))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body: Value = serde_json::from_slice(&response_bytes(response).await).unwrap();
        assert_eq!(body, serde_json::json!({"data": group}));
        assert_eq!(
            group_queries.lock().unwrap().as_slice(),
            [(
                identity().account_id,
                identity().env_id,
                group_id.to_owned()
            )]
        );

        let missing = routes
            .oneshot(signed_get_request(
                "/v0/connect/envs/dev/groups/missing-group",
            ))
            .await
            .unwrap();
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn flush_buffers_once_and_notification_failure_does_not_retry_sdk_response() {
        let auth_calls = Arc::new(Mutex::new(Vec::new()));
        let gateway_calls = Arc::new(Mutex::new(Vec::new()));
        let store = Arc::new(MemoryResponseStore::default());
        let notifier = TestNotifier {
            calls: Arc::new(Mutex::new(Vec::new())),
            fail: true,
        };
        let notifier_calls = notifier.calls.clone();
        let api = test_api(
            store.clone(),
            auth_calls,
            gateway_calls,
            notifier,
            GatewaySelection {
                group: "gateway-group-a".to_owned(),
                endpoint: "wss://gateway.example.test/connect".to_owned(),
            },
        );
        let request = SdkResponse {
            request_id: "request-123".to_owned(),
            account_id: identity().account_id.to_string(),
            env_id: identity().env_id.to_string(),
            app_id: "app-1".to_owned(),
            status: SdkResponseStatus::Done as i32,
            body: br#"{"data":{"ok":true}}"#.to_vec(),
            no_retry: false,
            retry_after: None,
            sdk_version: "1.2.3".to_owned(),
            request_version: 1,
            system_trace_ctx: br#"{"traceparent":"00-ab-cd-01"}"#.to_vec(),
            user_trace_ctx: Vec::new(),
            run_id: "01ARZ3NDEKTSV4RRFFQ69G5FAV".to_owned(),
        };
        let mut body = Vec::new();
        request.encode(&mut body).unwrap();
        let route = test_routes(api);
        for _ in 0..2 {
            let response = route
                .clone()
                .oneshot(signed_request("/v0/connect/flush", body.clone()))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let response =
                FlushResponse::decode(response_bytes(response).await.as_slice()).unwrap();
            assert_eq!(response.request_id, "request-123");
        }
        let values = store.values.lock().unwrap();
        assert_eq!(values.len(), 1);
        assert_eq!(
            values.get(&(identity().env_id, "request-123".to_owned())),
            Some(&body)
        );
        assert_eq!(notifier_calls.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn start_and_flush_reject_oversized_or_invalid_bodies_before_effects() {
        let store = Arc::new(MemoryResponseStore::default());
        let auth_calls = Arc::new(Mutex::new(Vec::new()));
        let gateway_calls = Arc::new(Mutex::new(Vec::new()));
        let notifier = TestNotifier::default();
        let notifier_calls = notifier.calls.clone();
        let api = test_api(
            store.clone(),
            auth_calls,
            gateway_calls.clone(),
            notifier,
            GatewaySelection {
                group: "gateway-group-a".to_owned(),
                endpoint: "wss://gateway.example.test/connect".to_owned(),
            },
        );
        let start = test_routes(api.clone())
            .oneshot(signed_request(
                "/v0/connect/start",
                vec![0; START_BODY_LIMIT + 1],
            ))
            .await
            .unwrap();
        assert_eq!(start.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert!(gateway_calls.lock().unwrap().is_empty());

        let invalid_trace = SdkResponse {
            request_id: "request-123".to_owned(),
            system_trace_ctx: br#"{"sampled":true}"#.to_vec(),
            ..SdkResponse::default()
        };
        let mut body = Vec::new();
        invalid_trace.encode(&mut body).unwrap();
        let flush = test_routes(api)
            .oneshot(signed_request("/v0/connect/flush", body))
            .await
            .unwrap();
        assert_eq!(flush.status(), StatusCode::BAD_REQUEST);
        assert!(store.values.lock().unwrap().is_empty());
        assert!(notifier_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn start_does_not_return_success_for_an_unusable_gateway_endpoint() {
        let api = test_api(
            Arc::new(MemoryResponseStore::default()),
            Arc::new(Mutex::new(Vec::new())),
            Arc::new(Mutex::new(Vec::new())),
            TestNotifier::default(),
            GatewaySelection {
                group: "gateway-group-a".to_owned(),
                endpoint: "https://gateway.example.test/connect".to_owned(),
            },
        );
        let response = test_routes(api)
            .oneshot(signed_request("/v0/connect/start", Vec::new()))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[tokio::test]
    async fn redis_response_store_uses_durable_go_key_and_sixty_second_nx_ttl() {
        let valkey = TestValkey::start().await;
        let client = valkey.client();
        let config = crate::ValkeyConfig {
            host: valkey.address.ip().to_string(),
            port: valkey.address.port(),
            username: None,
            password: valkey.password.clone(),
            connect_timeout: std::time::Duration::from_secs(2),
            command_timeout: std::time::Duration::from_secs(1),
            uri: None,
        };
        let target = config.connection_target().unwrap();
        let store = RedisConnectResponseStore::new_with_target(
            target,
            config.connect_timeout,
            config.command_timeout,
        );
        let env_id = identity().env_id;
        let payload = b"protobuf response bytes";
        assert!(
            store
                .save_once(env_id, "request-redis", payload)
                .await
                .unwrap()
        );
        assert!(
            !store
                .save_once(env_id, "request-redis", b"different duplicate")
                .await
                .unwrap()
        );

        let key = format!("{{{env_id}}}:buffered-response:request-redis");
        let mut connection = client.get_multiplexed_async_connection().await.unwrap();
        let stored: Vec<u8> = redis::cmd("GET")
            .arg(&key)
            .query_async(&mut connection)
            .await
            .unwrap();
        let ttl: i64 = redis::cmd("TTL")
            .arg(&key)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(stored, payload);
        assert!((1..=RESPONSE_TTL_SECONDS as i64).contains(&ttl));
    }
}
