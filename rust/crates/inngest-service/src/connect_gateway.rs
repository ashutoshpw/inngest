//! Development Connect gateway listener and the first worker handshake.
//!
//! The gateway is deliberately scoped to `ServerKind::Dev`. It owns the real
//! WebSocket upgrade, signed worker handshake, app sync, request forwarding,
//! readiness, drain, and persisted connection lifecycle snapshots.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    convert::Infallible,
    future::Future,
    net::{IpAddr, SocketAddr},
    str::FromStr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, UNIX_EPOCH},
};

use axum::{
    Router,
    extract::{
        ConnectInfo, FromRequestParts, State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::{HeaderMap, StatusCode, header, request::Parts, uri::Authority},
    response::{IntoResponse, Response},
    routing::get,
};
use chrono::{DateTime, SecondsFormat, Utc};
use prost::Message as ProstMessage;
use serde::Deserialize;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use sqlx::Row;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot, watch},
    time::Instant,
};
use url::Url;
use uuid::Uuid;

use crate::{
    ServerKind, ValkeyConfig,
    connect_api::{
        ConnectApi, ConnectDispatchError, ConnectDispatchFuture, ConnectDispatchRequest,
        ConnectDispatcher, ConnectExecutorNotifier, ConnectFuture, ConnectGatewayRegistry,
        ConnectIdentity, ConnectRequestAuthenticator, ConnectResponseStore, DEV_CONNECT_JWT_SECRET,
        GatewaySelection, JwtConnectSessionTokenSigner, RedisConnectResponseStore, SdkResponse,
        SdkResponseStatus, SystemConnectClock, UlidConnectIdGenerator,
    },
};
use sdk_transport::sdk_http::SdkHttpResponse;

const GATEWAY_GROUP: &str = "gw-dev";
const GATEWAY_SUBPROTOCOL: &str = "v0.connect.inngest.com";
const DEFAULT_GATEWAY_ADDR: &str = "127.0.0.1:8289";
const MAX_WORKER_APPS: usize = 100;
const DEFAULT_WORKER_APPS: usize = 10;
const DEFAULT_WORKER_CONCURRENCY: i64 = 1_000;
const MAX_GATEWAY_MESSAGE_BYTES: usize = 8 * 1024 * 1024;
const HELLO_TIMEOUT: Duration = Duration::from_secs(5);
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(5);
const WORKER_HEARTBEAT_INTERVAL: &str = "10s";
const REQUEST_EXTEND_INTERVAL: &str = "30s";
const WORKER_STATUS_INTERVAL: &str = "0s";

#[derive(Clone, Debug)]
pub struct DevConnectGatewayOptions {
    pub listen_addr: SocketAddr,
    /// Optional dev-server host override for SDKs running in another network
    /// namespace. This must be a hostname or IP without a port/path.
    pub public_host: Option<String>,
}

impl DevConnectGatewayOptions {
    pub fn from_env(server_kind: ServerKind) -> Result<Option<Self>, String> {
        if server_kind != ServerKind::Dev {
            return Ok(None);
        }
        let listen = std::env::var("INGEST_CONNECT_GATEWAY_LISTEN_ADDR")
            .unwrap_or_else(|_| DEFAULT_GATEWAY_ADDR.to_owned());
        let public_host = std::env::var("INGEST_CONNECT_GATEWAY_PUBLIC_HOST")
            .ok()
            .filter(|value| !value.trim().is_empty());
        Self::from_values(Some(&listen), public_host.as_deref()).map(Some)
    }

    pub fn from_values(
        listen_addr: Option<&str>,
        public_host: Option<&str>,
    ) -> Result<Self, String> {
        let listen_addr = listen_addr
            .unwrap_or(DEFAULT_GATEWAY_ADDR)
            .parse::<SocketAddr>()
            .map_err(|_| {
                "INGEST_CONNECT_GATEWAY_LISTEN_ADDR must be an IP:port address".to_owned()
            })?;
        let public_host = public_host
            .filter(|value| !value.trim().is_empty())
            .map(parse_public_host)
            .transpose()?;
        Ok(Self {
            listen_addr,
            public_host,
        })
    }
}

#[derive(Clone)]
struct GatewayShared {
    gateway_id: String,
    address: SocketAddr,
    public_host: Option<String>,
    api_base_url: String,
    ready: Arc<AtomicBool>,
    draining: Arc<AtomicBool>,
    drain: watch::Sender<bool>,
    workers: ConnectWorkerPool,
}

#[derive(Clone)]
struct GatewayState {
    shared: GatewayShared,
    api_client: reqwest::Client,
}

#[derive(Clone, Default)]
struct ConnectWorkerPool {
    state: Arc<Mutex<ConnectWorkerPoolState>>,
}

#[derive(Default)]
struct ConnectWorkerPoolState {
    workers: BTreeMap<String, WorkerConnection>,
    pending: HashMap<String, PendingWorkerRequest>,
    selection_cursor: u64,
    response_store: Option<Arc<dyn ConnectResponseStore>>,
    history_pool: Option<sqlx::SqlitePool>,
}

struct WorkerConnection {
    account_id: Uuid,
    env_id: Uuid,
    connection_id: String,
    gateway_id: String,
    instance_id: String,
    worker_ip: String,
    apps: HashMap<Uuid, SyncedWorkerApp>,
    sdk_language: String,
    sdk_version: String,
    sdk_platform: String,
    attributes: Option<SystemAttributesData>,
    max_worker_concurrency: i64,
    ready: bool,
    draining: bool,
    last_heartbeat: Instant,
    last_heartbeat_at: std::time::SystemTime,
    local_in_flight: HashSet<String>,
    reported_in_flight: HashSet<String>,
    outgoing: mpsc::UnboundedSender<Vec<u8>>,
}

#[derive(Clone)]
struct SyncedWorkerApp {
    name: String,
    function_slugs: HashSet<String>,
    function_ids: Vec<String>,
    group_hash: String,
    app_version: Option<String>,
    sync_id: String,
    feature_observations_hash: Option<String>,
    created_at: std::time::SystemTime,
}

struct PendingWorkerRequest {
    connection_id: String,
    account_id: Uuid,
    env_id: Uuid,
    app_id: Uuid,
    function_slug: String,
    step_id: Option<String>,
    run_id: String,
    lease_id: String,
    ack: Option<oneshot::Sender<Result<(), ConnectDispatchError>>>,
    response: oneshot::Sender<Result<SdkHttpResponse, ConnectDispatchError>>,
}

struct PersistedWorkerConnection {
    account_id: Uuid,
    env_id: Uuid,
    app_name: String,
    app_id: Option<Uuid>,
    connection_id: String,
    gateway_id: String,
    instance_id: String,
    status: i32,
    worker_ip: String,
    max_worker_concurrency: i64,
    connected_at_ms: i64,
    last_heartbeat_at_ms: Option<i64>,
    disconnected_at_ms: Option<i64>,
    recorded_at_ms: i64,
    inserted_at_ms: i64,
    disconnect_reason: Option<String>,
    group_hash: String,
    sdk_lang: String,
    sdk_version: String,
    sdk_platform: String,
    sync_id: Option<String>,
    app_version: Option<String>,
    function_count: i32,
    cpu_cores: i32,
    mem_bytes: i64,
    os: String,
}

fn unix_time_ms() -> Result<i64, String> {
    std::time::SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| "system clock is before the Unix epoch".to_owned())
        .and_then(|time| {
            i64::try_from(time.as_millis())
                .map_err(|_| "system timestamp is out of range".to_owned())
        })
}

fn history_decode_error(column: &'static str) -> impl Fn(sqlx::Error) -> String {
    move |error| format!("could not decode Connect worker history {column}: {error}")
}

async fn persist_connection_history(
    pool: &ConnectWorkerPool,
    connection_id: &str,
    status: Option<i32>,
    disconnect_reason: Option<&str>,
) {
    if let Err(error) = pool
        .persist_history(connection_id, status, disconnect_reason)
        .await
    {
        eprintln!("inngest-service: Connect history write failed: {error}");
    }
}

async fn persist_disconnect_history(pool: &ConnectWorkerPool, connection_id: &str, reason: &str) {
    persist_connection_history(pool, connection_id, Some(3), Some(reason)).await;
    persist_connection_history(pool, connection_id, Some(4), Some(reason)).await;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReplyDisposition {
    Accepted,
    Stale,
    Invalid,
}

impl ConnectWorkerPool {
    fn set_history_pool(&self, pool: sqlx::SqlitePool) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.history_pool = Some(pool);
    }

    async fn persist_history(
        &self,
        connection_id: &str,
        status: Option<i32>,
        disconnect_reason: Option<&str>,
    ) -> Result<(), String> {
        let (pool, rows) =
            (|| -> Result<(Option<sqlx::SqlitePool>, Vec<PersistedWorkerConnection>), String> {
                let state = self
                    .state
                    .lock()
                    .map_err(|_| "worker registry is unavailable".to_owned())?;
                let Some(pool) = state.history_pool.clone() else {
                    return Ok((None, Vec::new()));
                };
                let Some(worker) = state.workers.get(connection_id) else {
                    return Ok((Some(pool), Vec::new()));
                };
                let status = status.unwrap_or_else(|| {
                    if worker.draining {
                        2
                    } else if worker.ready {
                        1
                    } else {
                        0
                    }
                });
                let id = ulid::Ulid::from_string(connection_id)
                    .map_err(|_| "worker registry contains an invalid connection ID".to_owned())?;
                let connected_at_ms = i64::try_from(id.timestamp_ms())
                    .map_err(|_| "worker connection timestamp is out of range".to_owned())?;
                let now_ms = unix_time_ms()?;
                let last_heartbeat_at_ms = if status >= 3 {
                    Some(now_ms)
                } else {
                    worker
                        .last_heartbeat_at
                        .duration_since(UNIX_EPOCH)
                        .ok()
                        .and_then(|time| i64::try_from(time.as_millis()).ok())
                };
                let disconnected_at_ms = (status == 4).then_some(now_ms);
                let (cpu_cores, mem_bytes, os) =
                    worker
                        .attributes
                        .as_ref()
                        .map_or((0, 0, String::new()), |attributes| {
                            (
                                attributes.cpu_cores,
                                attributes.mem_bytes,
                                attributes.os.clone(),
                            )
                        });
                let rows = worker
                    .apps
                    .iter()
                    .map(|(app_id, app)| PersistedWorkerConnection {
                        account_id: worker.account_id,
                        env_id: worker.env_id,
                        app_name: app.name.clone(),
                        app_id: Some(*app_id),
                        connection_id: worker.connection_id.clone(),
                        gateway_id: worker.gateway_id.clone(),
                        instance_id: worker.instance_id.clone(),
                        status,
                        worker_ip: worker.worker_ip.clone(),
                        max_worker_concurrency: worker.max_worker_concurrency,
                        connected_at_ms,
                        last_heartbeat_at_ms,
                        disconnected_at_ms,
                        recorded_at_ms: now_ms,
                        inserted_at_ms: now_ms,
                        disconnect_reason: disconnect_reason.map(str::to_owned),
                        group_hash: app.group_hash.clone(),
                        sdk_lang: worker.sdk_language.clone(),
                        sdk_version: worker.sdk_version.clone(),
                        sdk_platform: worker.sdk_platform.clone(),
                        sync_id: Some(app.sync_id.clone()),
                        app_version: app.app_version.clone(),
                        function_count: i32::try_from(app.function_ids.len()).unwrap_or(i32::MAX),
                        cpu_cores,
                        mem_bytes,
                        os: os.clone(),
                    })
                    .collect::<Vec<_>>();
                Ok((Some(pool), rows))
            })()?;
        let Some(pool) = pool else {
            return Ok(());
        };
        if rows.is_empty() {
            return Ok(());
        }
        let mut transaction = pool
            .begin()
            .await
            .map_err(|error| format!("could not begin Connect worker history write: {error}"))?;

        for row in rows {
            sqlx::query(
                "INSERT INTO worker_connections (
                    account_id, workspace_id, app_name, app_id, id, gateway_id, instance_id,
                    status, worker_ip, max_worker_concurrency, connected_at, last_heartbeat_at,
                    disconnected_at, recorded_at, inserted_at, disconnect_reason, group_hash,
                    sdk_lang, sdk_version, sdk_platform, sync_id, app_version, function_count,
                    cpu_cores, mem_bytes, os
                 ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                 ON CONFLICT(id, app_name) DO UPDATE SET
                    account_id = excluded.account_id,
                    workspace_id = excluded.workspace_id,
                    app_id = excluded.app_id,
                    gateway_id = excluded.gateway_id,
                    instance_id = excluded.instance_id,
                    status = excluded.status,
                    worker_ip = excluded.worker_ip,
                    max_worker_concurrency = excluded.max_worker_concurrency,
                    connected_at = excluded.connected_at,
                    last_heartbeat_at = excluded.last_heartbeat_at,
                    disconnected_at = excluded.disconnected_at,
                    recorded_at = excluded.recorded_at,
                    inserted_at = excluded.inserted_at,
                    disconnect_reason = excluded.disconnect_reason,
                    group_hash = excluded.group_hash,
                    sdk_lang = excluded.sdk_lang,
                    sdk_version = excluded.sdk_version,
                    sdk_platform = excluded.sdk_platform,
                    sync_id = excluded.sync_id,
                    app_version = excluded.app_version,
                    function_count = excluded.function_count,
                    cpu_cores = excluded.cpu_cores,
                    mem_bytes = excluded.mem_bytes,
                    os = excluded.os",
            )
            .bind(row.account_id.to_string())
            .bind(row.env_id.to_string())
            .bind(row.app_name)
            .bind(row.app_id.map(|id| id.to_string()))
            .bind(row.connection_id)
            .bind(row.gateway_id)
            .bind(row.instance_id)
            .bind(row.status)
            .bind(row.worker_ip)
            .bind(row.max_worker_concurrency)
            .bind(row.connected_at_ms)
            .bind(row.last_heartbeat_at_ms)
            .bind(row.disconnected_at_ms)
            .bind(row.recorded_at_ms)
            .bind(row.inserted_at_ms)
            .bind(row.disconnect_reason)
            .bind(row.group_hash.into_bytes())
            .bind(row.sdk_lang)
            .bind(row.sdk_version)
            .bind(row.sdk_platform)
            .bind(row.sync_id)
            .bind(row.app_version)
            .bind(row.function_count)
            .bind(row.cpu_cores)
            .bind(row.mem_bytes)
            .bind(row.os)
            .execute(&mut *transaction)
            .await
            .map_err(|error| format!("could not persist Connect worker history: {error}"))?;
        }
        transaction
            .commit()
            .await
            .map_err(|error| format!("could not commit Connect worker history: {error}"))?;
        Ok(())
    }

    async fn history_rows(
        &self,
        account_id: Uuid,
        env_id: Uuid,
        app_ids: &[Uuid],
    ) -> Result<Option<Vec<crate::connect_api::WorkerConnectionSnapshot>>, String> {
        let pool = self
            .state
            .lock()
            .map_err(|_| "worker registry is unavailable".to_owned())?
            .history_pool
            .clone();
        let Some(pool) = pool else {
            return Ok(None);
        };
        let rows = sqlx::query(
            "SELECT id, gateway_id, instance_id, worker_ip, status, max_worker_concurrency,
                    connected_at, last_heartbeat_at, disconnected_at, app_id, app_name,
                    group_hash, sdk_lang, sdk_version, sdk_platform, sync_id, app_version,
                    function_count, cpu_cores, mem_bytes, os, disconnect_reason
             FROM worker_connections WHERE account_id = ? AND workspace_id = ?
             ORDER BY id, app_name",
        )
        .bind(account_id.to_string())
        .bind(env_id.to_string())
        .fetch_all(&pool)
        .await
        .map_err(|error| format!("could not read Connect worker history: {error}"))?;
        let mut snapshots = Vec::with_capacity(rows.len());
        for row in rows {
            let app_id = row
                .try_get::<Option<String>, _>("app_id")
                .map_err(|error| format!("could not decode Connect worker app ID: {error}"))?
                .map(|id| {
                    Uuid::parse_str(&id)
                        .map_err(|error| format!("could not decode Connect worker app ID: {error}"))
                })
                .transpose()?;
            if !app_ids.is_empty() && !app_id.is_some_and(|id| app_ids.contains(&id)) {
                continue;
            }
            let sync_id = row
                .try_get::<Option<String>, _>("sync_id")
                .map_err(|error| format!("could not decode Connect worker sync ID: {error}"))?
                .and_then(|id| Uuid::parse_str(&id).ok());
            snapshots.push(crate::connect_api::WorkerConnectionSnapshot {
                id: row.try_get("id").map_err(history_decode_error("id"))?,
                gateway_id: row
                    .try_get("gateway_id")
                    .map_err(history_decode_error("gateway_id"))?,
                instance_id: row
                    .try_get("instance_id")
                    .map_err(history_decode_error("instance_id"))?,
                worker_ip: row
                    .try_get("worker_ip")
                    .map_err(history_decode_error("worker_ip"))?,
                status: row
                    .try_get("status")
                    .map_err(history_decode_error("status"))?,
                max_worker_concurrency: row
                    .try_get("max_worker_concurrency")
                    .map_err(history_decode_error("max_worker_concurrency"))?,
                connected_at_ms: row
                    .try_get("connected_at")
                    .map_err(history_decode_error("connected_at"))?,
                last_heartbeat_at_ms: row
                    .try_get("last_heartbeat_at")
                    .map_err(history_decode_error("last_heartbeat_at"))?,
                disconnected_at_ms: row
                    .try_get("disconnected_at")
                    .map_err(history_decode_error("disconnected_at"))?,
                app_id,
                app_name: row
                    .try_get("app_name")
                    .map_err(history_decode_error("app_name"))?,
                group_hash: String::from_utf8_lossy(
                    &row.try_get::<Vec<u8>, _>("group_hash")
                        .map_err(history_decode_error("group_hash"))?,
                )
                .into_owned(),
                sdk_lang: row
                    .try_get("sdk_lang")
                    .map_err(history_decode_error("sdk_lang"))?,
                sdk_version: row
                    .try_get("sdk_version")
                    .map_err(history_decode_error("sdk_version"))?,
                sdk_platform: row
                    .try_get("sdk_platform")
                    .map_err(history_decode_error("sdk_platform"))?,
                sync_id,
                app_version: row
                    .try_get("app_version")
                    .map_err(history_decode_error("app_version"))?,
                function_count: row
                    .try_get("function_count")
                    .map_err(history_decode_error("function_count"))?,
                cpu_cores: row
                    .try_get("cpu_cores")
                    .map_err(history_decode_error("cpu_cores"))?,
                mem_bytes: row
                    .try_get("mem_bytes")
                    .map_err(history_decode_error("mem_bytes"))?,
                os: row.try_get("os").map_err(history_decode_error("os"))?,
                disconnect_reason: row
                    .try_get("disconnect_reason")
                    .map_err(history_decode_error("disconnect_reason"))?,
            });
        }
        Ok(Some(snapshots))
    }

    fn app_semaphore_level(&self, account_id: Uuid, app_id: Uuid) -> Result<(i64, i64), String> {
        let state = self
            .state
            .lock()
            .map_err(|_| "worker registry is unavailable".to_owned())?;
        let mut capacity = 0i64;
        let mut usage = 0i64;
        for worker in state.workers.values() {
            if worker.account_id != account_id || !worker.apps.contains_key(&app_id) {
                continue;
            }
            let worker_capacity = if worker.max_worker_concurrency <= 0 {
                DEFAULT_WORKER_CONCURRENCY
            } else {
                worker.max_worker_concurrency
            };
            capacity = capacity.saturating_add(worker_capacity);
            for request_id in worker.local_in_flight.union(&worker.reported_in_flight) {
                if state.pending.get(request_id).is_some_and(|pending| {
                    pending.connection_id == worker.connection_id
                        && pending.account_id == account_id
                        && pending.app_id == app_id
                }) {
                    usage = usage.saturating_add(1);
                }
            }
        }
        Ok((capacity, usage))
    }

    fn set_response_store(&self, store: Arc<dyn ConnectResponseStore>) -> Result<(), String> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| "worker registry is unavailable".to_owned())?;
        state.response_store = Some(store);
        Ok(())
    }

    fn register(&self, worker: WorkerConnection) -> Result<(), String> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| "worker registry is unavailable".to_owned())?;
        if state.workers.contains_key(&worker.connection_id) {
            return Err("Connect connection ID is already registered".to_owned());
        }
        state.workers.insert(worker.connection_id.clone(), worker);
        Ok(())
    }

    fn set_ready(&self, connection_id: &str, ready: bool) {
        if let Ok(mut state) = self.state.lock()
            && let Some(worker) = state.workers.get_mut(connection_id)
            && !worker.draining
        {
            worker.ready = ready;
            worker.last_heartbeat = Instant::now();
            worker.last_heartbeat_at = std::time::SystemTime::now();
        }
    }

    fn heartbeat(&self, connection_id: &str) {
        if let Ok(mut state) = self.state.lock()
            && let Some(worker) = state.workers.get_mut(connection_id)
        {
            worker.last_heartbeat = Instant::now();
            worker.last_heartbeat_at = std::time::SystemTime::now();
        }
    }

    fn mark_draining(&self, connection_id: &str) {
        if let Ok(mut state) = self.state.lock()
            && let Some(worker) = state.workers.get_mut(connection_id)
        {
            worker.ready = false;
            worker.draining = true;
            worker.last_heartbeat_at = std::time::SystemTime::now();
        }
    }

    fn extend_lease(&self, connection_id: &str, data: &WorkerRequestExtendLeaseData) -> bool {
        self.state.lock().ok().is_some_and(|state| {
            state.pending.get(&data.request_id).is_some_and(|pending| {
                pending.connection_id == connection_id && pending.matches_extend_lease(data)
            })
        })
    }

    fn status(&self, connection_id: &str, status: WorkerStatusData) {
        if let Ok(mut state) = self.state.lock()
            && let Some(worker) = state.workers.get_mut(connection_id)
        {
            worker.last_heartbeat = Instant::now();
            worker.last_heartbeat_at = std::time::SystemTime::now();
            worker.reported_in_flight = status.in_flight_request_ids.into_iter().collect();
            if status.shutdown_requested {
                worker.ready = false;
                worker.draining = true;
            }
        }
    }

    fn remove(&self, connection_id: &str) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        state.workers.remove(connection_id);
        let request_ids = state
            .pending
            .iter()
            .filter(|(_, pending)| pending.connection_id == connection_id)
            .map(|(request_id, _)| request_id.clone())
            .collect::<Vec<_>>();
        for request_id in request_ids {
            if let Some(pending) = state.pending.remove(&request_id) {
                let _ = pending
                    .ack
                    .map(|ack| ack.send(Err(ConnectDispatchError::Unavailable)));
                let _ = pending
                    .response
                    .send(Err(ConnectDispatchError::Unavailable));
            }
        }
    }

    fn acknowledge(&self, connection_id: &str, ack: WorkerRequestAckData) {
        if let Ok(mut state) = self.state.lock()
            && let Some(pending) = state.pending.get_mut(&ack.request_id)
            && pending.connection_id == connection_id
            && pending.matches_ack(&ack)
            && let Some(sender) = pending.ack.take()
        {
            let _ = sender.send(Ok(()));
        }
    }

    async fn reply(
        &self,
        connection_id: &str,
        response: SdkResponse,
        protobuf_response: Vec<u8>,
    ) -> ReplyDisposition {
        let request_id = response.request_id.clone();
        let (env_id, response_store) = {
            let Ok(state) = self.state.lock() else {
                return ReplyDisposition::Invalid;
            };
            let Some(worker) = state.workers.get(connection_id) else {
                return ReplyDisposition::Invalid;
            };
            if request_id.is_empty()
                || !optional_response_identity_matches(
                    &response.account_id,
                    &worker.account_id.to_string(),
                )
                || response.env_id != worker.env_id.to_string()
            {
                return ReplyDisposition::Invalid;
            }
            if let Some(pending) = state.pending.get(&request_id)
                && (pending.connection_id != connection_id || !pending.matches_response(&response))
            {
                return ReplyDisposition::Invalid;
            }
            let Some(response_store) = state.response_store.clone() else {
                eprintln!(
                    "inngest-service: Connect response {request_id} was not ACKed because response storage is unavailable"
                );
                return ReplyDisposition::Invalid;
            };
            (worker.env_id, response_store)
        };

        if let Err(error) = response_store
            .save_once(env_id, &request_id, protobuf_response.as_slice())
            .await
        {
            eprintln!(
                "inngest-service: Connect response {request_id} was not ACKed because buffering failed: {error}"
            );
            return ReplyDisposition::Invalid;
        }

        self.deliver_buffered_response(env_id, &response);
        let Ok(state) = self.state.lock() else {
            return ReplyDisposition::Accepted;
        };
        if state
            .pending
            .get(&request_id)
            .is_some_and(|pending| pending.connection_id == connection_id)
        {
            // The durable write succeeded, but a concurrent flush/reply may
            // still be completing the same direct dispatch. ACK the durable
            // response and leave cleanup to the winner.
            ReplyDisposition::Stale
        } else {
            ReplyDisposition::Accepted
        }
    }

    fn deliver_buffered_response(&self, env_id: Uuid, response: &SdkResponse) {
        let request_id = &response.request_id;
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        let Some(pending) = state.pending.get(request_id) else {
            return;
        };
        if pending.env_id != env_id || !pending.matches_response(response) {
            return;
        }
        let Some(pending) = state.pending.remove(request_id) else {
            return;
        };
        if let Some(worker) = state.workers.get_mut(&pending.connection_id) {
            worker.local_in_flight.remove(request_id);
            worker.reported_in_flight.remove(request_id);
        }
        if let Some(ack) = pending.ack {
            let _ = ack.send(Ok(()));
        }
        let _ = pending
            .response
            .send(sdk_response_to_http(response.clone()));
    }

    fn response_store(&self) -> Result<Arc<dyn ConnectResponseStore>, ConnectDispatchError> {
        self.state
            .lock()
            .map_err(|_| ConnectDispatchError::Unavailable)?
            .response_store
            .clone()
            .ok_or(ConnectDispatchError::Unavailable)
    }

    fn dispatch(&self, request: ConnectDispatchRequest) -> ConnectDispatchFuture {
        let pool = self.clone();
        Box::pin(async move { pool.dispatch_inner(request).await })
    }

    async fn dispatch_inner(
        &self,
        request: ConnectDispatchRequest,
    ) -> Result<SdkHttpResponse, ConnectDispatchError> {
        if Instant::now() >= request.deadline {
            return Err(ConnectDispatchError::DeadlineExceeded);
        }
        let response_store = self.response_store()?;
        if let Some(response) = load_buffered_response(response_store.as_ref(), &request).await? {
            let result = sdk_response_to_http(response);
            if let Err(error) = response_store
                .delete(request.env_id, &request.request_id)
                .await
            {
                eprintln!(
                    "inngest-service: Connect buffered response {} could not be deleted: {error}",
                    request.request_id
                );
            }
            return result;
        }
        let (connection_id, outgoing, ack_rx, response_rx) = {
            let mut state = self
                .state
                .lock()
                .map_err(|_| ConnectDispatchError::Unavailable)?;
            if state.pending.contains_key(&request.request_id) {
                return Err(ConnectDispatchError::Protocol);
            }
            let instance_in_flight = |instance_id: &str, state: &ConnectWorkerPoolState| {
                state
                    .workers
                    .values()
                    .filter(|worker| worker.instance_id == instance_id)
                    .map(|worker| {
                        worker
                            .local_in_flight
                            .union(&worker.reported_in_flight)
                            .count()
                    })
                    .sum::<usize>()
            };
            let mut candidates = state
                .workers
                .values()
                .filter(|worker| {
                    worker.account_id == request.account_id
                        && worker.env_id == request.env_id
                        && worker.ready
                        && !worker.draining
                        && Instant::now().saturating_duration_since(worker.last_heartbeat)
                            <= WORKER_HEARTBEAT_INTERVAL_DURATION * 2
                        && worker.apps.get(&request.app_id).is_some_and(|app| {
                            app.name == request.app_name
                                && app.function_slugs.contains(&request.function_slug)
                        })
                        && (worker.max_worker_concurrency <= 0
                            || instance_in_flight(&worker.instance_id, &state)
                                < worker.max_worker_concurrency as usize)
                })
                .map(|worker| {
                    (
                        instance_in_flight(&worker.instance_id, &state),
                        worker.connection_id.clone(),
                        worker.outgoing.clone(),
                    )
                })
                .collect::<Vec<_>>();
            candidates.sort_by(|left, right| left.0.cmp(&right.0).then(left.1.cmp(&right.1)));
            if candidates.is_empty() {
                return Err(ConnectDispatchError::Unavailable);
            }
            let cursor = state.selection_cursor;
            state.selection_cursor = state.selection_cursor.wrapping_add(1);
            let selected = usize::try_from(cursor % candidates.len() as u64)
                .map_err(|_| ConnectDispatchError::Unavailable)?;
            let (_, connection_id, outgoing) = candidates.swap_remove(selected);
            let worker = state
                .workers
                .get_mut(&connection_id)
                .ok_or(ConnectDispatchError::Unavailable)?;
            worker.local_in_flight.insert(request.request_id.clone());
            let (ack_tx, ack_rx) = oneshot::channel();
            let (response_tx, response_rx) = oneshot::channel();
            state.pending.insert(
                request.request_id.clone(),
                PendingWorkerRequest {
                    connection_id: connection_id.clone(),
                    account_id: request.account_id,
                    env_id: request.env_id,
                    app_id: request.app_id,
                    function_slug: request.function_slug.clone(),
                    step_id: request.step_id.clone(),
                    run_id: request.run_id.clone(),
                    lease_id: request.lease_id.clone(),
                    ack: Some(ack_tx),
                    response: response_tx,
                },
            );
            (connection_id, outgoing, ack_rx, response_rx)
        };

        let _guard = PendingWorkerRequestGuard {
            pool: self.clone(),
            request_id: request.request_id.clone(),
            connection_id: connection_id.clone(),
        };
        if let Some(response) = load_buffered_response(response_store.as_ref(), &request).await? {
            self.deliver_buffered_response(request.env_id, &response);
        } else {
            let payload = GatewayExecutorRequestData {
                request_id: request.request_id.clone(),
                account_id: request.account_id.to_string(),
                env_id: request.env_id.to_string(),
                app_id: request.app_id.to_string(),
                app_name: request.app_name,
                function_id: request.function_id.to_string(),
                function_slug: request.function_slug,
                step_id: request.step_id,
                request_payload: request.request_payload,
                system_trace_ctx: request.system_trace_ctx,
                user_trace_ctx: request.user_trace_ctx,
                run_id: request.run_id,
                lease_id: request.lease_id,
                job_id: request.job_id,
            };
            let envelope = ConnectMessage {
                kind: GatewayMessageType::GatewayExecutorRequest as i32,
                payload: payload.encode_to_vec(),
            }
            .encode_to_vec();
            if outgoing.send(envelope).is_err() {
                self.remove(&connection_id);
                return Err(ConnectDispatchError::Unavailable);
            }
        }
        let ack_deadline = request.deadline.min(Instant::now() + REQUEST_ACK_TIMEOUT);
        tokio::time::timeout_at(ack_deadline, ack_rx)
            .await
            .map_err(|_| ConnectDispatchError::DeadlineExceeded)?
            .map_err(|_| ConnectDispatchError::Unavailable)??;
        let result = tokio::time::timeout_at(request.deadline, response_rx)
            .await
            .map_err(|_| ConnectDispatchError::DeadlineExceeded)?
            .map_err(|_| ConnectDispatchError::Unavailable)?;
        if let Err(error) = response_store
            .delete(request.env_id, &request.request_id)
            .await
        {
            eprintln!(
                "inngest-service: Connect buffered response {} could not be deleted: {error}",
                request.request_id
            );
        }
        result
    }

    fn cancel_pending(&self, request_id: &str, connection_id: &str) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        if state
            .pending
            .get(request_id)
            .is_some_and(|pending| pending.connection_id == connection_id)
        {
            state.pending.remove(request_id);
            if let Some(worker) = state.workers.get_mut(connection_id) {
                worker.local_in_flight.remove(request_id);
                worker.reported_in_flight.remove(request_id);
            }
        }
    }
}

struct PendingWorkerRequestGuard {
    pool: ConnectWorkerPool,
    request_id: String,
    connection_id: String,
}

impl Drop for PendingWorkerRequestGuard {
    fn drop(&mut self) {
        self.pool
            .cancel_pending(&self.request_id, &self.connection_id);
    }
}

struct RegisteredConnectionGuard {
    pool: ConnectWorkerPool,
    connection_id: String,
}

impl Drop for RegisteredConnectionGuard {
    fn drop(&mut self) {
        self.pool.remove(&self.connection_id);
    }
}

impl PendingWorkerRequest {
    fn matches_ack(&self, ack: &WorkerRequestAckData) -> bool {
        !ack.request_id.is_empty()
            && ack.account_id == self.account_id.to_string()
            && ack.env_id == self.env_id.to_string()
            && ack.app_id == self.app_id.to_string()
            && ack.function_slug == self.function_slug
            && ack.step_id == self.step_id
            && ack.run_id == self.run_id
    }

    fn matches_response(&self, response: &SdkResponse) -> bool {
        optional_response_identity_matches(&response.account_id, &self.account_id.to_string())
            && response.env_id == self.env_id.to_string()
            && response.app_id == self.app_id.to_string()
            && optional_response_identity_matches(&response.run_id, &self.run_id)
    }

    fn matches_extend_lease(&self, request: &WorkerRequestExtendLeaseData) -> bool {
        request.account_id == self.account_id.to_string()
            && request.env_id == self.env_id.to_string()
            && request.app_id == self.app_id.to_string()
            && request.function_slug == self.function_slug
            && request.step_id == self.step_id
            && request.run_id == self.run_id
            && request.lease_id == self.lease_id
    }
}

fn optional_response_identity_matches(value: &str, expected: &str) -> bool {
    value.is_empty() || value == expected
}

fn sdk_response_to_http(response: SdkResponse) -> Result<SdkHttpResponse, ConnectDispatchError> {
    if response.body.len() > sdk_transport::sdk_http::MAX_SDK_RESPONSE_BODY_SIZE {
        return Err(ConnectDispatchError::ResponseTooLarge);
    }
    let status = match SdkResponseStatus::try_from(response.status) {
        Ok(SdkResponseStatus::Done) => 200,
        Ok(SdkResponseStatus::Error) => 500,
        Ok(SdkResponseStatus::NotCompleted) => 206,
        Err(_) => return Err(ConnectDispatchError::Protocol),
    };
    let now_ms = i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| ConnectDispatchError::Protocol)?
            .as_millis(),
    )
    .map_err(|_| ConnectDispatchError::Protocol)?;
    let retry_at_ms = response
        .retry_after
        .as_deref()
        .and_then(|value| sdk_transport::retry::parse_retry_after_ms(value, now_ms));
    Ok(SdkHttpResponse {
        status,
        body: response.body,
        sdk_version: (!response.sdk_version.is_empty()).then_some(response.sdk_version),
        request_version: i64::from(response.request_version),
        is_sdk: true,
        no_retry: response.no_retry,
        retry_after: response.retry_after,
        retry_at_ms,
        content_type: None,
    })
}

async fn load_buffered_response(
    store: &dyn ConnectResponseStore,
    request: &ConnectDispatchRequest,
) -> Result<Option<SdkResponse>, ConnectDispatchError> {
    let Some(bytes) = store
        .get(request.env_id, &request.request_id)
        .await
        .map_err(|error| {
            eprintln!(
                "inngest-service: Connect buffered response {} could not be read: {error}",
                request.request_id
            );
            ConnectDispatchError::Unavailable
        })?
    else {
        return Ok(None);
    };
    let response =
        SdkResponse::decode(bytes.as_slice()).map_err(|_| ConnectDispatchError::Protocol)?;
    if response.request_id != request.request_id
        || response.account_id != request.account_id.to_string()
        || response.env_id != request.env_id.to_string()
        || response.app_id != request.app_id.to_string()
        || response.run_id != request.run_id
    {
        return Err(ConnectDispatchError::Protocol);
    }
    Ok(Some(response))
}

const WORKER_HEARTBEAT_INTERVAL_DURATION: Duration = Duration::from_secs(10);
const REQUEST_ACK_TIMEOUT: Duration = Duration::from_secs(10);

pub struct DevConnectGateway {
    listener: TcpListener,
    state: GatewayState,
}

impl DevConnectGateway {
    pub async fn bind(
        options: DevConnectGatewayOptions,
        api_base_url: String,
    ) -> Result<Self, String> {
        let listener = TcpListener::bind(options.listen_addr)
            .await
            .map_err(|_| "could not bind configured Connect gateway listener".to_owned())?;
        let address = listener
            .local_addr()
            .map_err(|_| "could not inspect Connect gateway listener".to_owned())?;
        let (drain, _) = watch::channel(false);
        Ok(Self {
            listener,
            state: GatewayState {
                shared: GatewayShared {
                    gateway_id: ulid::Ulid::new().to_string(),
                    address,
                    public_host: options.public_host,
                    api_base_url,
                    ready: Arc::new(AtomicBool::new(false)),
                    draining: Arc::new(AtomicBool::new(false)),
                    drain,
                    workers: ConnectWorkerPool::default(),
                },
                api_client: reqwest::Client::builder()
                    .timeout(Duration::from_secs(60))
                    .build()
                    .map_err(|_| "could not create Connect API client".to_owned())?,
            },
        })
    }

    pub fn address(&self) -> SocketAddr {
        self.state.shared.address
    }

    /// Returns the dispatcher backed by this listener's authenticated worker
    /// registry. Requests are routed only after app sync and readiness.
    pub(crate) fn dispatcher(&self) -> Arc<dyn ConnectDispatcher> {
        Arc::new(DevConnectDispatcher {
            pool: self.state.shared.workers.clone(),
        })
    }

    pub fn app_semaphore_reader(&self) -> crate::debug_api::AppSemaphoreReader {
        let workers = self.state.shared.workers.clone();
        Arc::new(move |account_id, app_id| workers.app_semaphore_level(account_id, app_id))
    }

    /// Construct the dev-only `/v0/connect/start` and `/flush` dependencies.
    /// The HTTP router still enforces the configured signing key before this
    /// authenticator maps requests to the fixed dev account and environment.
    pub fn connect_api(
        &self,
        signing_key: &str,
        valkey: &ValkeyConfig,
    ) -> Result<ConnectApi, String> {
        let target = valkey.connection_target()?;
        let response_store: Arc<dyn ConnectResponseStore> =
            Arc::new(RedisConnectResponseStore::new_with_target(
                target,
                valkey.connect_timeout,
                valkey.command_timeout,
            ));
        self.state
            .shared
            .workers
            .set_response_store(response_store.clone())?;
        let registry = Arc::new(DevConnectGatewayRegistry {
            shared: self.state.shared.clone(),
        });
        Ok(ConnectApi::new(
            Arc::new(DevConnectRequestAuthenticator {
                signing_key: signing_key.to_owned(),
            }),
            registry,
            response_store,
            Arc::new(DevConnectExecutorNotifier {
                workers: self.state.shared.workers.clone(),
            }),
            Arc::new(JwtConnectSessionTokenSigner::new(DEV_CONNECT_JWT_SECRET)),
            Arc::new(SystemConnectClock),
            Arc::new(UlidConnectIdGenerator),
        ))
    }

    /// Serve only after a real WebSocket handshake has completed locally. The
    /// `/ready` endpoint and registry remain unavailable until the probe has
    /// observed a 101 upgrade and a binary `GATEWAY_HELLO` frame.
    pub async fn serve<F>(
        self,
        shutdown: F,
        started: oneshot::Sender<SocketAddr>,
    ) -> std::io::Result<()>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let state = self.state.clone();
        let router = Router::new()
            .route("/ready", get(gateway_readiness))
            .route("/v0/", get(gateway_root))
            .route("/v0/connect", get(websocket_upgrade))
            .with_state(state.clone());
        let (stop, stop_rx) = oneshot::channel::<()>();
        let shutdown_state = state.clone();
        let server = tokio::spawn(async move {
            axum::serve(
                self.listener,
                router.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .with_graceful_shutdown(async move {
                tokio::select! {
                    () = shutdown => {}
                    _ = stop_rx => {}
                }
                shutdown_state.begin_drain();
            })
            .await
        });

        if let Err(error) = probe_gateway_websocket(state.shared.address).await {
            state.begin_drain();
            let _ = stop.send(());
            let _ = server.await;
            return Err(std::io::Error::other(format!(
                "Connect gateway WebSocket self-check failed: {error}"
            )));
        }
        state.shared.ready.store(true, Ordering::Release);
        let _ = started.send(state.shared.address);
        let result = server.await.map_err(std::io::Error::other)?;
        state.shared.ready.store(false, Ordering::Release);
        result
    }
}

impl GatewayState {
    fn begin_drain(&self) {
        self.shared.ready.store(false, Ordering::Release);
        self.shared.draining.store(true, Ordering::Release);
        let _ = self.shared.drain.send(true);
    }
}

#[derive(Clone)]
struct DevConnectGatewayRegistry {
    shared: GatewayShared,
}

impl ConnectGatewayRegistry for DevConnectGatewayRegistry {
    fn set_history_pool(&self, pool: sqlx::SqlitePool) {
        self.shared.workers.set_history_pool(pool);
    }

    fn select<'a>(
        &'a self,
        _account_id: Uuid,
        _env_id: Uuid,
        excluded_groups: &'a [String],
        request_host: &'a str,
    ) -> ConnectFuture<'a, GatewaySelection> {
        Box::pin(async move {
            if !self.shared.ready.load(Ordering::Acquire)
                || self.shared.draining.load(Ordering::Acquire)
            {
                return Err("Connect gateway is not ready".to_owned());
            }
            if excluded_groups.iter().any(|group| group == GATEWAY_GROUP) {
                return Err("no Connect gateway is available".to_owned());
            }
            let host = match &self.shared.public_host {
                Some(host) => host.clone(),
                None if request_host.trim().is_empty() => {
                    usable_listener_host(self.shared.address.ip())?
                }
                None => parse_request_host(request_host)?,
            };
            let mut url = Url::parse("ws://localhost/").expect("static URL is valid");
            url.set_host(Some(&host))
                .map_err(|_| "request Host is not usable for a Connect gateway".to_owned())?;
            url.set_port(Some(self.shared.address.port()))
                .map_err(|_| "Connect gateway port is not usable".to_owned())?;
            url.set_path("/v0/connect");
            Ok(GatewaySelection {
                group: GATEWAY_GROUP.to_owned(),
                endpoint: url.to_string(),
            })
        })
    }

    fn connections<'a>(
        &'a self,
        account_id: Uuid,
        env_id: Uuid,
        app_id: Option<Uuid>,
    ) -> ConnectFuture<'a, Vec<Value>> {
        Box::pin(async move {
            let state = self
                .shared
                .workers
                .state
                .lock()
                .map_err(|_| "worker registry is unavailable".to_owned())?;
            let mut connections = Vec::new();
            for worker in state
                .workers
                .values()
                .filter(|worker| worker.account_id == account_id && worker.env_id == env_id)
            {
                if app_id.is_some_and(|id| !worker.apps.contains_key(&id)) {
                    continue;
                }
                let mut all_worker_groups = BTreeMap::new();
                let mut synced_worker_groups = BTreeMap::new();
                for (id, app) in &worker.apps {
                    all_worker_groups.insert(app.name.clone(), app.group_hash.clone());
                    synced_worker_groups.insert(id.to_string(), app.group_hash.clone());
                }
                let status = if worker.draining {
                    2
                } else if worker.ready {
                    1
                } else {
                    0
                };
                let mut connection = json!({
                    "id": worker.connection_id,
                    "gateway_id": worker.gateway_id,
                    "instance_id": worker.instance_id,
                    "last_heartbeat_at": protobuf_timestamp_json(worker.last_heartbeat_at),
                    "sdk_language": worker.sdk_language,
                    "sdk_version": worker.sdk_version,
                });
                if status != 0 {
                    connection["status"] = json!(status);
                }
                if !all_worker_groups.is_empty() {
                    connection["all_worker_groups"] = json!(all_worker_groups);
                }
                if !synced_worker_groups.is_empty() {
                    connection["synced_worker_groups"] = json!(synced_worker_groups);
                }
                if let Some(attributes) = worker.attributes.as_ref() {
                    connection["attributes"] = json!({
                        "cpu_cores": attributes.cpu_cores,
                        "mem_bytes": attributes.mem_bytes,
                        "os": attributes.os,
                    });
                }
                connections.push(connection);
            }
            connections.sort_by(|left, right| left["id"].as_str().cmp(&right["id"].as_str()));
            Ok(connections)
        })
    }

    fn worker_connections<'a>(
        &'a self,
        account_id: Uuid,
        env_id: Uuid,
        app_ids: &'a [Uuid],
    ) -> ConnectFuture<'a, Vec<crate::connect_api::WorkerConnectionSnapshot>> {
        Box::pin(async move {
            if let Some(snapshots) = self
                .shared
                .workers
                .history_rows(account_id, env_id, app_ids)
                .await?
            {
                return Ok(snapshots);
            }
            let state = self
                .shared
                .workers
                .state
                .lock()
                .map_err(|_| "worker registry is unavailable".to_owned())?;
            let mut connections = Vec::new();
            for worker in state
                .workers
                .values()
                .filter(|worker| worker.account_id == account_id && worker.env_id == env_id)
            {
                let id = ulid::Ulid::from_string(&worker.connection_id)
                    .map_err(|_| "worker registry contains an invalid connection ID".to_owned())?;
                let connected_at_ms = i64::try_from(id.timestamp_ms())
                    .map_err(|_| "worker connection timestamp is out of range".to_owned())?;
                let last_heartbeat_at_ms = worker
                    .last_heartbeat_at
                    .duration_since(UNIX_EPOCH)
                    .ok()
                    .and_then(|time| i64::try_from(time.as_millis()).ok());
                let status = if worker.draining {
                    2
                } else if worker.ready {
                    1
                } else {
                    0
                };
                let (cpu_cores, mem_bytes, os) =
                    worker
                        .attributes
                        .as_ref()
                        .map_or((0, 0, String::new()), |attributes| {
                            (
                                attributes.cpu_cores,
                                attributes.mem_bytes,
                                attributes.os.clone(),
                            )
                        });
                for (app_id, app) in &worker.apps {
                    if !app_ids.is_empty() && !app_ids.contains(app_id) {
                        continue;
                    }
                    connections.push(crate::connect_api::WorkerConnectionSnapshot {
                        id: worker.connection_id.clone(),
                        gateway_id: worker.gateway_id.clone(),
                        instance_id: worker.instance_id.clone(),
                        worker_ip: worker.worker_ip.clone(),
                        status,
                        max_worker_concurrency: worker.max_worker_concurrency,
                        connected_at_ms,
                        last_heartbeat_at_ms,
                        disconnected_at_ms: None,
                        app_id: Some(*app_id),
                        app_name: app.name.clone(),
                        group_hash: app.group_hash.clone(),
                        sdk_lang: worker.sdk_language.clone(),
                        sdk_version: worker.sdk_version.clone(),
                        sdk_platform: worker.sdk_platform.clone(),
                        sync_id: Uuid::parse_str(&app.sync_id).ok(),
                        app_version: app.app_version.clone(),
                        function_count: i32::try_from(app.function_ids.len()).unwrap_or(i32::MAX),
                        cpu_cores,
                        mem_bytes,
                        os: os.clone(),
                        disconnect_reason: None,
                    });
                }
            }
            connections.sort_by(|left, right| {
                left.id
                    .cmp(&right.id)
                    .then_with(|| left.app_id.cmp(&right.app_id))
            });
            Ok(connections)
        })
    }

    fn worker_group<'a>(
        &'a self,
        account_id: Uuid,
        env_id: Uuid,
        group_id: &'a str,
    ) -> ConnectFuture<'a, Option<Value>> {
        Box::pin(async move {
            let state = self
                .shared
                .workers
                .state
                .lock()
                .map_err(|_| "worker registry is unavailable".to_owned())?;
            let mut group = None;
            let mut connection_ids = Vec::new();
            for worker in state
                .workers
                .values()
                .filter(|worker| worker.account_id == account_id && worker.env_id == env_id)
            {
                for (app_id, app) in &worker.apps {
                    if app.group_hash != group_id {
                        continue;
                    }
                    if group.is_none() {
                        let mut value = json!({
                            "acct_id": worker.account_id,
                            "env_id": worker.env_id,
                            "app_name": app.name,
                            "sdk_lang": worker.sdk_language,
                            "sdk_version": worker.sdk_version,
                            "sdk_platform": worker.sdk_platform,
                            "fns": app.function_ids,
                            "hash": app.group_hash,
                            "created_at": format_timestamp(app.created_at),
                            "synced": true,
                        });
                        value["app_id"] = json!(app_id);
                        value["sync_id"] = json!(app.sync_id);
                        if let Some(version) = app.app_version.as_ref() {
                            value["app_version"] = json!(version);
                        }
                        if let Some(hash) = app.feature_observations_hash.as_ref() {
                            value["feature_observations_hash"] = json!(hash);
                        }
                        group = Some(value);
                    }
                    connection_ids.push(worker.connection_id.clone());
                }
            }
            let Some(mut group) = group else {
                return Ok(None);
            };
            connection_ids.sort();
            connection_ids.dedup();
            group["conns"] = json!(connection_ids);
            Ok(Some(group))
        })
    }
}

fn protobuf_timestamp_json(time: std::time::SystemTime) -> Value {
    let elapsed = time
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    json!({
        "seconds": elapsed.as_secs(),
        "nanos": elapsed.subsec_nanos(),
    })
}

fn format_timestamp(time: std::time::SystemTime) -> String {
    DateTime::<Utc>::from(time).to_rfc3339_opts(SecondsFormat::AutoSi, true)
}

struct DevConnectDispatcher {
    pool: ConnectWorkerPool,
}

impl ConnectDispatcher for DevConnectDispatcher {
    fn dispatch(&self, request: ConnectDispatchRequest) -> ConnectDispatchFuture {
        self.pool.dispatch(request)
    }
}

struct DevConnectRequestAuthenticator {
    signing_key: String,
}

impl ConnectRequestAuthenticator for DevConnectRequestAuthenticator {
    fn authenticate<'a>(
        &'a self,
        signing_key: &'a str,
        _environment: Option<&'a str>,
    ) -> ConnectFuture<'a, Option<ConnectIdentity>> {
        Box::pin(async move {
            if !self.signing_key.is_empty() {
                let mut headers = HeaderMap::new();
                let value = format!("Bearer {signing_key}");
                let value = value
                    .parse()
                    .map_err(|_| "invalid Connect signing key header".to_owned())?;
                headers.insert(header::AUTHORIZATION, value);
                if !crate::auth::authorized(&headers, &self.signing_key) {
                    return Ok(None);
                }
            }
            Ok(Some(ConnectIdentity {
                account_id: Uuid::parse_str("00000000-0000-4000-a000-000000000000")
                    .expect("Go dev account ID is a UUID"),
                env_id: Uuid::parse_str("00000000-0000-4000-b000-000000000000")
                    .expect("Go dev environment ID is a UUID"),
                connection_allowed: true,
                apps_per_connection: DEFAULT_WORKER_APPS as i32,
            }))
        })
    }
}

struct DevConnectExecutorNotifier {
    workers: ConnectWorkerPool,
}

impl ConnectExecutorNotifier for DevConnectExecutorNotifier {
    fn notify<'a>(&'a self, env_id: Uuid, response: &'a SdkResponse) -> ConnectFuture<'a, ()> {
        self.workers.deliver_buffered_response(env_id, response);
        Box::pin(async { Ok(()) })
    }
}

async fn gateway_readiness(State(state): State<GatewayState>) -> Response {
    if state.shared.ready.load(Ordering::Acquire) && !state.shared.draining.load(Ordering::Acquire)
    {
        StatusCode::OK.into_response()
    } else {
        StatusCode::SERVICE_UNAVAILABLE.into_response()
    }
}

async fn gateway_root() -> &'static str {
    "."
}

struct OptionalConnectPeer(Option<SocketAddr>);

impl<S> FromRequestParts<S> for OptionalConnectPeer
where
    S: Send + Sync,
{
    type Rejection = Infallible;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        Ok(Self(
            parts
                .extensions
                .get::<ConnectInfo<SocketAddr>>()
                .map(|ConnectInfo(address)| *address),
        ))
    }
}

async fn websocket_upgrade(
    State(state): State<GatewayState>,
    headers: HeaderMap,
    peer: OptionalConnectPeer,
    upgrade: WebSocketUpgrade,
) -> Response {
    if state.shared.draining.load(Ordering::Acquire) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let supports_protocol = headers
        .get(header::SEC_WEBSOCKET_PROTOCOL)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            value
                .split(',')
                .any(|protocol| protocol.trim() == GATEWAY_SUBPROTOCOL)
        });
    if !supports_protocol {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let worker_ip = peer
        .0
        .map(|address| address.ip().to_string())
        .unwrap_or_default();
    upgrade
        .protocols([GATEWAY_SUBPROTOCOL])
        .max_message_size(MAX_GATEWAY_MESSAGE_BYTES)
        .max_frame_size(MAX_GATEWAY_MESSAGE_BYTES)
        .on_upgrade(move |socket| handle_worker_connection(socket, state, worker_ip))
}

async fn handle_worker_connection(mut socket: WebSocket, state: GatewayState, worker_ip: String) {
    let mut draining = state.shared.drain.subscribe();
    // A receiver created after the drain notification gets the current value
    // but no pending `changed` event, so check both before the first write.
    if *draining.borrow() {
        send_gateway_closing(&mut socket).await;
        return;
    }
    if send_gateway_message(&mut socket, GatewayMessageType::GatewayHello, Vec::new())
        .await
        .is_err()
    {
        return;
    }
    let first = tokio::select! {
        biased;
        changed = draining.changed() => {
            let _ = changed;
            send_gateway_closing(&mut socket).await;
            return;
        }
        result = tokio::time::timeout(HELLO_TIMEOUT, socket.recv()) => result,
    };
    let Some(Ok(Message::Binary(bytes))) = first.ok().flatten() else {
        let _ = socket.send(Message::Close(None)).await;
        return;
    };
    if bytes.len() > MAX_GATEWAY_MESSAGE_BYTES {
        let _ = socket.send(Message::Close(None)).await;
        return;
    }
    let message = match ConnectMessage::decode(bytes) {
        Ok(message) if message.kind == GatewayMessageType::WorkerConnect as i32 => message,
        _ => {
            let _ = socket.send(Message::Close(None)).await;
            return;
        }
    };
    let request = match WorkerConnectRequestData::decode(message.payload.as_slice()) {
        Ok(request) => request,
        Err(_) => {
            let _ = socket.send(Message::Close(None)).await;
            return;
        }
    };
    let identity = match validate_worker_connect(&request) {
        Ok(identity) => identity,
        Err(_) => {
            let _ = socket.send(Message::Close(None)).await;
            return;
        }
    };
    let synced_apps = match sync_worker_apps(&state, &request, &identity).await {
        Ok(apps) => apps,
        Err(_) => {
            let failure = SystemError {
                code: "connect_sync_failed".to_owned(),
                data: None,
                message: "Could not sync Connect worker apps".to_owned(),
            };
            let _ = send_gateway_message(
                &mut socket,
                GatewayMessageType::SyncFailed,
                failure.encode_to_vec(),
            )
            .await;
            let _ = socket.send(Message::Close(None)).await;
            return;
        }
    };
    if *draining.borrow() {
        send_gateway_closing(&mut socket).await;
        return;
    }
    let connection_id = request.connection_id.clone();
    let (outgoing, mut outgoing_messages) = mpsc::unbounded_channel();
    if state
        .shared
        .workers
        .register(WorkerConnection {
            account_id: identity.account_id,
            env_id: identity.env_id,
            connection_id: connection_id.clone(),
            gateway_id: state.shared.gateway_id.clone(),
            instance_id: request.instance_id.clone(),
            worker_ip,
            apps: synced_apps,
            sdk_language: request.sdk_language.clone(),
            sdk_version: request.sdk_version.clone(),
            sdk_platform: request.platform.clone().unwrap_or_default(),
            attributes: request.system_attributes.clone(),
            max_worker_concurrency: request.max_worker_concurrency.unwrap_or(0),
            ready: false,
            draining: false,
            last_heartbeat: Instant::now(),
            last_heartbeat_at: std::time::SystemTime::now(),
            local_in_flight: HashSet::new(),
            reported_in_flight: HashSet::new(),
            outgoing,
        })
        .is_err()
    {
        let _ = socket.send(Message::Close(None)).await;
        return;
    }
    let _registration = RegisteredConnectionGuard {
        pool: state.shared.workers.clone(),
        connection_id: connection_id.clone(),
    };
    persist_connection_history(&state.shared.workers, &connection_id, None, None).await;
    let ready = GatewayConnectionReadyData {
        heartbeat_interval: WORKER_HEARTBEAT_INTERVAL.to_owned(),
        extend_lease_interval: REQUEST_EXTEND_INTERVAL.to_owned(),
        status_interval: WORKER_STATUS_INTERVAL.to_owned(),
    };
    if send_gateway_message(
        &mut socket,
        GatewayMessageType::GatewayConnectionReady,
        ready.encode_to_vec(),
    )
    .await
    .is_err()
    {
        persist_disconnect_history(
            &state.shared.workers,
            &connection_id,
            "gateway_connection_ready_failed",
        )
        .await;
        return;
    }
    if !request.worker_manual_readiness_ack {
        state.shared.workers.set_ready(&connection_id, true);
        persist_connection_history(&state.shared.workers, &connection_id, None, None).await;
    }

    let mut heartbeat = tokio::time::interval(HEARTBEAT_INTERVAL);
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let disconnect_reason = 'connection: loop {
        tokio::select! {
            biased;
            changed = draining.changed() => {
                if changed.is_ok() || *draining.borrow() {
                    state.shared.workers.mark_draining(&connection_id);
                    persist_connection_history(&state.shared.workers, &connection_id, None, None).await;
                    send_gateway_closing(&mut socket).await;
                    break 'connection "gateway_shutdown".to_owned();
                }
            }
            _ = heartbeat.tick() => {
                if send_gateway_message(&mut socket, GatewayMessageType::GatewayHeartbeat, Vec::new()).await.is_err() {
                    break 'connection "gateway_heartbeat_write_failed".to_owned();
                }
            }
            outgoing = outgoing_messages.recv() => {
                let Some(bytes) = outgoing else { break 'connection "worker_queue_closed".to_owned() };
                if socket.send(Message::Binary(bytes.into())).await.is_err() {
                    break 'connection "worker_message_write_failed".to_owned();
                }
            }
            incoming = socket.recv() => {
                match incoming {
                    Some(Ok(Message::Binary(bytes))) if bytes.len() <= MAX_GATEWAY_MESSAGE_BYTES => {
                        let Ok(message) = ConnectMessage::decode(bytes) else { continue };
                        match GatewayMessageType::try_from(message.kind) {
                            Ok(GatewayMessageType::WorkerHeartbeat) => {
                                state.shared.workers.heartbeat(&connection_id);
                                persist_connection_history(&state.shared.workers, &connection_id, None, None).await;
                            }
                            Ok(GatewayMessageType::WorkerReady) => {
                                state.shared.workers.set_ready(&connection_id, true);
                                persist_connection_history(&state.shared.workers, &connection_id, None, None).await;
                            }
                            Ok(GatewayMessageType::WorkerStatus) => {
                                if let Ok(status) = WorkerStatusData::decode(message.payload.as_slice()) {
                                    let draining = status.shutdown_requested;
                                    state.shared.workers.status(&connection_id, status);
                                    if draining {
                                        persist_connection_history(&state.shared.workers, &connection_id, None, None).await;
                                    }
                                }
                            }
                            Ok(GatewayMessageType::WorkerRequestAck) => {
                                if let Ok(ack) = WorkerRequestAckData::decode(message.payload.as_slice()) {
                                    state.shared.workers.acknowledge(&connection_id, ack);
                                }
                            }
                            Ok(GatewayMessageType::WorkerRequestExtendLease) => {
                                if let Ok(request) = WorkerRequestExtendLeaseData::decode(message.payload.as_slice()) {
                                    // Direct queue ownership renews its own lease. There is no
                                    // separate Connect request lease to extend, so the protocol's
                                    // nil lease ACK tells the worker to stop its Connect lease
                                    // extension ticker without cancelling an already-running call.
                                    let _pending = state.shared.workers.extend_lease(&connection_id, &request);
                                    let ack = WorkerRequestExtendLeaseAckData {
                                        request_id: request.request_id,
                                        account_id: request.account_id,
                                        env_id: request.env_id,
                                        app_id: request.app_id,
                                        function_slug: request.function_slug,
                                        new_lease_id: None,
                                    };
                                    let _ = send_gateway_message(&mut socket, GatewayMessageType::WorkerRequestExtendLeaseAck, ack.encode_to_vec()).await;
                                }
                            }
                            Ok(GatewayMessageType::WorkerReply) => {
                                if let Ok(response) = SdkResponse::decode(message.payload.as_slice()) {
                                    let request_id = response.request_id.clone();
                                    if state.shared.workers.reply(&connection_id, response, message.payload).await
                                        != ReplyDisposition::Invalid
                                    {
                                        let ack = WorkerReplyAckData { request_id };
                                        let _ = send_gateway_message(&mut socket, GatewayMessageType::WorkerReplyAck, ack.encode_to_vec()).await;
                                    }
                                }
                            }
                            Ok(GatewayMessageType::WorkerPause) => {
                                state.shared.workers.mark_draining(&connection_id);
                                persist_connection_history(&state.shared.workers, &connection_id, None, Some("worker_pause")).await;
                                send_gateway_closing(&mut socket).await;
                                break 'connection "worker_pause".to_owned();
                            }
                            _ => {}
                        }
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        if socket.send(Message::Pong(payload)).await.is_err() { break 'connection "websocket_pong_write_failed".to_owned(); }
                    }
                    Some(Ok(Message::Close(frame))) => {
                        let reason = frame
                            .map(|frame| frame.reason.to_string())
                            .filter(|reason| !reason.is_empty())
                            .unwrap_or_else(|| "worker_disconnected".to_owned());
                        break 'connection reason;
                    }
                    None => break 'connection "worker_disconnected".to_owned(),
                    Some(Err(_)) => break 'connection "websocket_read_failed".to_owned(),
                    _ => {}
                }
            }
        }
    };
    persist_disconnect_history(&state.shared.workers, &connection_id, &disconnect_reason).await;
}

fn validate_worker_connect(request: &WorkerConnectRequestData) -> Result<ConnectIdentity, String> {
    if ulid::Ulid::from_string(&request.connection_id).is_err() {
        return Err("invalid connection ID".to_owned());
    }
    if request.instance_id.trim().is_empty() {
        return Err("missing worker instance ID".to_owned());
    }
    let auth = request
        .auth_data
        .as_ref()
        .ok_or_else(|| "missing worker auth data".to_owned())?;
    if auth.session_token.is_empty() {
        return Err("missing worker session token".to_owned());
    }
    let identity =
        crate::connect_api::verify_session_token(DEV_CONNECT_JWT_SECRET, &auth.session_token)?;
    let app_limit = if identity.apps_per_connection == 0 {
        DEFAULT_WORKER_APPS
    } else {
        usize::try_from(identity.apps_per_connection)
            .map_err(|_| "invalid app entitlement".to_owned())?
    }
    .min(MAX_WORKER_APPS);
    if request.apps.is_empty() || request.apps.len() > app_limit {
        return Err("invalid number of Connect apps".to_owned());
    }
    for app in &request.apps {
        if app.app_name.trim().is_empty() {
            return Err("Connect app name is required".to_owned());
        }
        let functions: Value = serde_json::from_slice(&app.functions)
            .map_err(|_| "Connect function config is invalid".to_owned())?;
        if !functions.is_array() {
            return Err("Connect function config must be an array".to_owned());
        }
    }
    Ok(identity)
}

fn feature_observations_value(observations: &FeatureObservationsData) -> Result<Value, String> {
    let mut root = Map::new();
    if let Some(ai) = observations.ai_metadata_extraction.as_ref() {
        let mut value = Map::new();
        insert_nonzero(&mut value, "readinessReason", ai.readiness_reason);
        if let Some(setup) = ai.otel_setup.as_ref() {
            value.insert("otelSetup".to_owned(), otel_setup_value(setup));
        }
        root.insert("aiMetadataExtraction".to_owned(), Value::Object(value));
    }
    if let Some(traces) = observations.extended_traces.as_ref() {
        let mut value = Map::new();
        insert_nonzero(&mut value, "readinessReason", traces.readiness_reason);
        if let Some(config) = traces.config.as_ref() {
            let mut config_value = Map::new();
            insert_nonzero(&mut config_value, "behavior", config.behavior);
            value.insert("config".to_owned(), Value::Object(config_value));
        }
        if let Some(setup) = traces.otel_setup.as_ref() {
            value.insert("otelSetup".to_owned(), otel_setup_value(setup));
        }
        root.insert("extendedTraces".to_owned(), Value::Object(value));
    }
    if let Some(events) = observations.send_events.as_ref() {
        let mut value = Map::new();
        insert_nonzero(&mut value, "readinessReason", events.readiness_reason);
        if let Some(config) = events.config.as_ref() {
            let mut config_value = Map::new();
            if config.event_key_configured {
                config_value.insert("eventKeyConfigured".to_owned(), Value::Bool(true));
            }
            if config.event_api_origin_override_configured {
                config_value.insert(
                    "eventApiOriginOverrideConfigured".to_owned(),
                    Value::Bool(true),
                );
            }
            value.insert("config".to_owned(), Value::Object(config_value));
        }
        root.insert("sendEvents".to_owned(), Value::Object(value));
    }
    Ok(Value::Object(root))
}

fn feature_observations_json(observations: &FeatureObservationsData) -> String {
    let mut fields = Vec::new();
    if let Some(ai) = observations.ai_metadata_extraction.as_ref() {
        let mut values = Vec::new();
        if ai.readiness_reason != 0 {
            values.push(("readinessReason", ai.readiness_reason.to_string()));
        }
        if let Some(setup) = ai.otel_setup.as_ref() {
            values.push(("otelSetup", otel_setup_json(setup)));
        }
        fields.push(("aiMetadataExtraction", ordered_json_object(values)));
    }
    if let Some(traces) = observations.extended_traces.as_ref() {
        let mut values = Vec::new();
        if traces.readiness_reason != 0 {
            values.push(("readinessReason", traces.readiness_reason.to_string()));
        }
        if let Some(config) = traces.config.as_ref() {
            let config_values = if config.behavior == 0 {
                Vec::new()
            } else {
                vec![("behavior", config.behavior.to_string())]
            };
            values.push(("config", ordered_json_object(config_values)));
        }
        if let Some(setup) = traces.otel_setup.as_ref() {
            values.push(("otelSetup", otel_setup_json(setup)));
        }
        fields.push(("extendedTraces", ordered_json_object(values)));
    }
    if let Some(events) = observations.send_events.as_ref() {
        let mut values = Vec::new();
        if events.readiness_reason != 0 {
            values.push(("readinessReason", events.readiness_reason.to_string()));
        }
        if let Some(config) = events.config.as_ref() {
            let mut config_values = Vec::new();
            if config.event_key_configured {
                config_values.push(("eventKeyConfigured", "true".to_owned()));
            }
            if config.event_api_origin_override_configured {
                config_values.push(("eventApiOriginOverrideConfigured", "true".to_owned()));
            }
            values.push(("config", ordered_json_object(config_values)));
        }
        fields.push(("sendEvents", ordered_json_object(values)));
    }
    ordered_json_object(fields)
}

fn otel_setup_json(setup: &OTelSetupData) -> String {
    let mut fields = Vec::new();
    if setup.path != 0 {
        fields.push(("path", setup.path.to_string()));
    }
    if setup.provider_found {
        fields.push(("providerFound", "true".to_owned()));
    }
    if setup.provider_source != 0 {
        fields.push(("providerSource", setup.provider_source.to_string()));
    }
    if setup.add_span_processor_attempted {
        fields.push(("addSpanProcessorAttempted", "true".to_owned()));
    }
    if setup.span_processor_added {
        fields.push(("spanProcessorAdded", "true".to_owned()));
    }
    if setup.failure != 0 {
        fields.push(("failure", setup.failure.to_string()));
    }
    ordered_json_object(fields)
}

fn ordered_json_object(fields: Vec<(&str, String)>) -> String {
    let fields = fields
        .into_iter()
        .map(|(name, value)| format!("\"{name}\":{value}"))
        .collect::<Vec<_>>()
        .join(",");
    format!("{{{fields}}}")
}

fn otel_setup_value(setup: &OTelSetupData) -> Value {
    let mut value = Map::new();
    insert_nonzero(&mut value, "path", setup.path);
    if setup.provider_found {
        value.insert("providerFound".to_owned(), Value::Bool(true));
    }
    insert_nonzero(&mut value, "providerSource", setup.provider_source);
    if setup.add_span_processor_attempted {
        value.insert("addSpanProcessorAttempted".to_owned(), Value::Bool(true));
    }
    if setup.span_processor_added {
        value.insert("spanProcessorAdded".to_owned(), Value::Bool(true));
    }
    insert_nonzero(&mut value, "failure", setup.failure);
    Value::Object(value)
}

fn insert_nonzero(value: &mut Map<String, Value>, key: &str, number: i32) {
    if number != 0 {
        value.insert(key.to_owned(), Value::from(number));
    }
}

async fn sync_worker_apps(
    state: &GatewayState,
    request: &WorkerConnectRequestData,
    identity: &ConnectIdentity,
) -> Result<HashMap<Uuid, SyncedWorkerApp>, String> {
    let auth = request
        .auth_data
        .as_ref()
        .ok_or_else(|| "missing worker auth data".to_owned())?;
    let sdk = format!("{}:{}", request.sdk_language, request.sdk_version);
    let platform = request.platform.as_deref().unwrap_or_default();
    let platform_for_hash = request.platform.as_deref().unwrap_or("-");
    let environment = request.environment.as_deref().unwrap_or_default();
    let capabilities: Value = if request.capabilities.is_empty() {
        return Err("Connect capabilities are invalid".to_owned());
    } else {
        let value: Value = serde_json::from_slice(&request.capabilities)
            .map_err(|_| "Connect capabilities are invalid".to_owned())?;
        let capabilities = if value.is_null() {
            WorkerCapabilities::default()
        } else {
            serde_json::from_value(value)
                .map_err(|_| "Connect capabilities are invalid".to_owned())?
        };
        json!({
            "in_band_sync": capabilities.in_band_sync,
            "trust_probe": capabilities.trust_probe,
            "connect": capabilities.connect,
        })
    };
    let mut synced_apps = HashMap::with_capacity(request.apps.len());
    for app in &request.apps {
        let functions: Value = serde_json::from_slice(&app.functions)
            .map_err(|_| "Connect function config is invalid".to_owned())?;
        let app_version = app.app_version.as_deref().unwrap_or_default();
        let canonical_functions = serde_jcs::to_vec(&functions)
            .map_err(|_| "could not canonicalize Connect functions".to_owned())?;
        let function_digest = Sha256::digest(&canonical_functions);
        let mut group = format!(
            "{}:{}:{}:{}:{}:",
            identity.account_id,
            identity.env_id,
            request.sdk_language,
            request.sdk_version,
            platform_for_hash,
        )
        .into_bytes();
        group.extend_from_slice(&function_digest);
        group.push(b':');
        group.extend_from_slice(app_version.as_bytes());
        let idempotency_key = hex_digest(&Sha256::digest(group));
        let app_query =
            url::form_urlencoded::byte_serialize(app.app_name.as_bytes()).collect::<String>();
        let mut registration = json!({
            "v": "1",
            "url": format!("ws://connect?app_name={app_query}"),
            "deployType": "connect",
            "sdk": sdk,
            "framework": request.framework,
            "appName": app.app_name,
            "functions": functions,
            "headers": {"env": environment, "platform": platform},
            "idempotencyKey": idempotency_key.clone(),
            "capabilities": capabilities,
        });
        if let Some(observations) = app.feature_observations.as_ref() {
            registration["featureObservations"] = feature_observations_value(observations)?;
        }
        if !app_version.is_empty() {
            registration["appVersion"] = Value::String(app_version.to_owned());
        }
        let body = serde_json::to_vec(&registration)
            .map_err(|_| "could not encode Connect app registration".to_owned())?;
        let mut builder = state
            .api_client
            .post(format!(
                "{}/fn/register",
                state.shared.api_base_url.trim_end_matches('/')
            ))
            .header(header::CONTENT_TYPE, "application/json")
            .header("x-inngest-sdk", &sdk)
            .header(header::USER_AGENT, &sdk)
            .body(body);
        if !auth.sync_token.is_empty() {
            builder = builder.bearer_auth(&auth.sync_token);
        }
        if !environment.is_empty() {
            builder = builder.header("x-inngest-env", environment);
        }
        let response = builder
            .send()
            .await
            .map_err(|_| "Connect app sync request failed".to_owned())?;
        if response.status() != StatusCode::OK {
            return Err(format!("Connect app sync returned {}", response.status()));
        }
        let response_bytes = response
            .bytes()
            .await
            .map_err(|_| "Connect app sync response was invalid".to_owned())?;
        let sync: DevSyncReply = serde_json::from_slice(&response_bytes)
            .map_err(|_| "Connect app sync response was invalid".to_owned())?;
        let app_id = sync
            .app_id
            .filter(|_| sync.ok && sync.sync_id.is_some())
            .ok_or_else(|| "Connect app sync did not return an app and sync ID".to_owned())?;
        let sync_id = sync
            .sync_id
            .filter(|_| sync.ok)
            .ok_or_else(|| "Connect app sync did not return an app and sync ID".to_owned())?;
        let functions = functions
            .as_array()
            .ok_or_else(|| "Connect function config must be an array".to_owned())?;
        let mut function_slugs = HashSet::with_capacity(functions.len());
        let mut function_ids = Vec::with_capacity(functions.len());
        for function in functions {
            let slug = function
                .get("id")
                .and_then(Value::as_str)
                .filter(|slug| !slug.is_empty())
                .ok_or_else(|| "Connect function config has a function without an ID".to_owned())?;
            function_slugs.insert(slug.to_owned());
            function_ids.push(slug.to_owned());
        }
        if synced_apps
            .insert(
                app_id,
                SyncedWorkerApp {
                    name: app.app_name.clone(),
                    function_slugs,
                    function_ids,
                    group_hash: idempotency_key,
                    app_version: app.app_version.clone(),
                    sync_id: sync_id.to_string(),
                    feature_observations_hash: app
                        .feature_observations
                        .as_ref()
                        .filter(|observations| {
                            observations.ai_metadata_extraction.is_some()
                                || observations.extended_traces.is_some()
                                || observations.send_events.is_some()
                        })
                        .map(feature_observations_json)
                        .map(|json| hex_digest(&Sha256::digest(json.as_bytes()))),
                    created_at: std::time::SystemTime::now(),
                },
            )
            .is_some()
        {
            return Err("Connect worker app sync returned a duplicate app ID".to_owned());
        }
    }
    Ok(synced_apps)
}

#[derive(Deserialize)]
struct DevSyncReply {
    ok: bool,
    app_id: Option<Uuid>,
    sync_id: Option<Uuid>,
}

fn hex_digest(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut result = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        result.push(HEX[(byte >> 4) as usize] as char);
        result.push(HEX[(byte & 0x0f) as usize] as char);
    }
    result
}

async fn send_gateway_message(
    socket: &mut WebSocket,
    kind: GatewayMessageType,
    payload: Vec<u8>,
) -> Result<(), axum::Error> {
    let bytes = ConnectMessage {
        kind: kind as i32,
        payload,
    }
    .encode_to_vec();
    socket.send(Message::Binary(bytes.into())).await
}

async fn send_gateway_closing(socket: &mut WebSocket) {
    let _ = tokio::time::timeout(
        Duration::from_secs(2),
        send_gateway_message(socket, GatewayMessageType::GatewayClosing, Vec::new()),
    )
    .await;
    let _ = tokio::time::timeout(Duration::from_secs(2), socket.send(Message::Close(None))).await;
}

fn parse_request_host(request_host: &str) -> Result<String, String> {
    if request_host.len() > 255
        || request_host
            .bytes()
            .any(|byte| byte.is_ascii_control() || byte.is_ascii_whitespace())
        || request_host.contains(['/', '\\', '@', '?', '#'])
    {
        return Err("request Host is not a valid authority".to_owned());
    }
    let authority = Authority::from_str(request_host)
        .map_err(|_| "request Host is not a valid authority".to_owned())?;
    if authority.port().is_some() && authority.port_u16().is_none() {
        return Err("request Host contains an invalid port".to_owned());
    }
    parse_hostname(authority.host())
}

fn parse_public_host(host: &str) -> Result<String, String> {
    if host.contains(['/', '\\', '@', '?', '#']) {
        return Err(
            "INGEST_CONNECT_GATEWAY_PUBLIC_HOST must be a hostname or IP without a port".to_owned(),
        );
    }
    parse_hostname(host)
}

fn parse_hostname(host: &str) -> Result<String, String> {
    let host = host.trim_matches(['[', ']']);
    match url::Host::parse(host) {
        Ok(url::Host::Ipv4(ip)) if !ip.is_unspecified() => Ok(ip.to_string()),
        Ok(url::Host::Ipv6(ip)) if !ip.is_unspecified() => Ok(ip.to_string()),
        Ok(url::Host::Domain(domain)) if !domain.is_empty() => Ok(domain),
        _ => Err("request Host is not a usable hostname or IP".to_owned()),
    }
}

fn usable_listener_host(ip: IpAddr) -> Result<String, String> {
    if ip.is_unspecified() {
        return Err(
            "Connect gateway needs a public host when bound to an unspecified IP".to_owned(),
        );
    }
    Ok(ip.to_string())
}

async fn probe_gateway_websocket(address: SocketAddr) -> Result<(), String> {
    tokio::time::timeout(Duration::from_secs(2), async move {
        let stream = TcpStream::connect(address)
            .await
            .map_err(|_| "could not connect to bound gateway listener".to_owned())?;
        let mut stream = BufReader::new(stream);
        let request = format!(
            "GET /v0/connect HTTP/1.1\r\nHost: {address}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Protocol: {GATEWAY_SUBPROTOCOL}\r\n\r\n"
        );
        stream
            .get_mut()
            .write_all(request.as_bytes())
            .await
            .map_err(|_| "could not send gateway WebSocket probe".to_owned())?;
        let mut status = String::new();
        stream
            .read_line(&mut status)
            .await
            .map_err(|_| "gateway WebSocket probe returned no status".to_owned())?;
        if !status.starts_with("HTTP/1.1 101 ") {
            return Err("gateway did not complete the WebSocket upgrade".to_owned());
        }
        let mut protocol = false;
        loop {
            let mut line = String::new();
            stream
                .read_line(&mut line)
                .await
                .map_err(|_| "gateway WebSocket upgrade headers were incomplete".to_owned())?;
            if line == "\r\n" {
                break;
            }
            if line
                .split_once(':')
                .is_some_and(|(name, value)| {
                    name.eq_ignore_ascii_case("sec-websocket-protocol")
                        && value.trim().eq(GATEWAY_SUBPROTOCOL)
                })
            {
                protocol = true;
            }
        }
        if !protocol {
            return Err("gateway did not negotiate the Connect WebSocket subprotocol".to_owned());
        }
        let frame = read_unmasked_websocket_frame(&mut stream).await?;
        if frame.0 != 0x2 {
            return Err("gateway did not send a binary hello frame".to_owned());
        }
        let hello = ConnectMessage::decode(frame.1.as_slice())
            .map_err(|_| "gateway hello frame was not Connect protobuf".to_owned())?;
        if hello.kind != GatewayMessageType::GatewayHello as i32 {
            return Err("gateway first frame was not GATEWAY_HELLO".to_owned());
        }
        // Close cleanly so the self-check does not occupy a worker connection.
        let mask = [0x12, 0x34, 0x56, 0x78];
        let mut close = vec![0x88, 0x82, mask[0], mask[1], mask[2], mask[3]];
        close.push(0x03 ^ mask[0]);
        close.push(0xe8 ^ mask[1]);
        stream
            .get_mut()
            .write_all(&close)
            .await
            .map_err(|_| "could not close gateway WebSocket probe".to_owned())?;
        Ok(())
    })
    .await
    .map_err(|_| "gateway WebSocket self-check timed out".to_owned())?
}

async fn read_unmasked_websocket_frame(
    stream: &mut BufReader<TcpStream>,
) -> Result<(u8, Vec<u8>), String> {
    let mut header = [0; 2];
    stream
        .read_exact(&mut header)
        .await
        .map_err(|_| "gateway WebSocket frame header was incomplete".to_owned())?;
    let opcode = header[0] & 0x0f;
    if header[1] & 0x80 != 0 {
        return Err("server WebSocket frame was masked".to_owned());
    }
    let mut length = usize::from(header[1] & 0x7f);
    if length == 126 {
        let mut bytes = [0; 2];
        stream
            .read_exact(&mut bytes)
            .await
            .map_err(|_| "gateway frame length was incomplete".to_owned())?;
        length = usize::from(u16::from_be_bytes(bytes));
    } else if length == 127 {
        let mut bytes = [0; 8];
        stream
            .read_exact(&mut bytes)
            .await
            .map_err(|_| "gateway frame length was incomplete".to_owned())?;
        length = usize::try_from(u64::from_be_bytes(bytes))
            .map_err(|_| "gateway frame is too large".to_owned())?;
    }
    if length > MAX_GATEWAY_MESSAGE_BYTES {
        return Err("gateway frame exceeds the configured limit".to_owned());
    }
    let mut payload = vec![0; length];
    stream
        .read_exact(&mut payload)
        .await
        .map_err(|_| "gateway frame payload was incomplete".to_owned())?;
    Ok((opcode, payload))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, prost::Enumeration)]
#[repr(i32)]
enum GatewayMessageType {
    GatewayHello = 0,
    WorkerConnect = 1,
    GatewayConnectionReady = 2,
    GatewayExecutorRequest = 3,
    WorkerReady = 4,
    WorkerRequestAck = 5,
    WorkerReply = 6,
    WorkerReplyAck = 7,
    WorkerPause = 8,
    WorkerHeartbeat = 9,
    GatewayHeartbeat = 10,
    GatewayClosing = 11,
    WorkerRequestExtendLease = 12,
    WorkerRequestExtendLeaseAck = 13,
    SyncFailed = 14,
    WorkerStatus = 15,
}

#[derive(Clone, PartialEq, ProstMessage)]
struct ConnectMessage {
    #[prost(enumeration = "GatewayMessageType", tag = "1")]
    kind: i32,
    #[prost(bytes = "vec", tag = "2")]
    payload: Vec<u8>,
}

#[derive(Clone, PartialEq, ProstMessage)]
struct AuthData {
    #[prost(string, tag = "1")]
    session_token: String,
    #[prost(string, tag = "2")]
    sync_token: String,
}

#[derive(Default, Deserialize)]
struct WorkerCapabilities {
    #[serde(default)]
    in_band_sync: String,
    #[serde(default)]
    trust_probe: String,
    #[serde(default)]
    connect: String,
}

#[derive(Clone, PartialEq, ProstMessage)]
struct AppConfiguration {
    #[prost(string, tag = "1")]
    app_name: String,
    #[prost(string, optional, tag = "2")]
    app_version: Option<String>,
    #[prost(bytes = "vec", tag = "4")]
    functions: Vec<u8>,
    #[prost(message, optional, tag = "5")]
    feature_observations: Option<FeatureObservationsData>,
}

#[derive(Clone, PartialEq, ProstMessage)]
struct FeatureObservationsData {
    #[prost(message, optional, tag = "1")]
    ai_metadata_extraction: Option<AIMetadataExtractionData>,
    #[prost(message, optional, tag = "2")]
    extended_traces: Option<ExtendedTracesData>,
    #[prost(message, optional, tag = "3")]
    send_events: Option<SendEventsData>,
}

#[derive(Clone, PartialEq, ProstMessage)]
struct AIMetadataExtractionData {
    #[prost(int32, tag = "1")]
    readiness_reason: i32,
    #[prost(message, optional, tag = "2")]
    otel_setup: Option<OTelSetupData>,
}

#[derive(Clone, PartialEq, ProstMessage)]
struct OTelSetupData {
    #[prost(int32, tag = "1")]
    path: i32,
    #[prost(bool, tag = "2")]
    provider_found: bool,
    #[prost(int32, tag = "3")]
    provider_source: i32,
    #[prost(bool, tag = "4")]
    add_span_processor_attempted: bool,
    #[prost(bool, tag = "5")]
    span_processor_added: bool,
    #[prost(int32, tag = "6")]
    failure: i32,
}

#[derive(Clone, PartialEq, ProstMessage)]
struct ExtendedTracesData {
    #[prost(int32, tag = "1")]
    readiness_reason: i32,
    #[prost(message, optional, tag = "2")]
    config: Option<ExtendedTracesConfigData>,
    #[prost(message, optional, tag = "3")]
    otel_setup: Option<OTelSetupData>,
}

#[derive(Clone, PartialEq, ProstMessage)]
struct ExtendedTracesConfigData {
    #[prost(int32, tag = "1")]
    behavior: i32,
}

#[derive(Clone, PartialEq, ProstMessage)]
struct SendEventsData {
    #[prost(int32, tag = "1")]
    readiness_reason: i32,
    #[prost(message, optional, tag = "2")]
    config: Option<SendEventsConfigData>,
}

#[derive(Clone, PartialEq, ProstMessage)]
struct SendEventsConfigData {
    #[prost(bool, tag = "1")]
    event_key_configured: bool,
    #[prost(bool, tag = "2")]
    event_api_origin_override_configured: bool,
}

#[derive(Clone, PartialEq, ProstMessage)]
struct SystemAttributesData {
    #[prost(int32, tag = "1")]
    cpu_cores: i32,
    #[prost(int64, tag = "2")]
    mem_bytes: i64,
    #[prost(string, tag = "3")]
    os: String,
}

#[derive(Clone, PartialEq, ProstMessage)]
struct WorkerConnectRequestData {
    #[prost(string, tag = "1")]
    connection_id: String,
    #[prost(string, tag = "2")]
    instance_id: String,
    #[prost(message, optional, tag = "3")]
    auth_data: Option<AuthData>,
    #[prost(bytes = "vec", tag = "4")]
    capabilities: Vec<u8>,
    #[prost(message, repeated, tag = "5")]
    apps: Vec<AppConfiguration>,
    #[prost(bool, tag = "6")]
    worker_manual_readiness_ack: bool,
    #[prost(message, optional, tag = "7")]
    system_attributes: Option<SystemAttributesData>,
    #[prost(string, optional, tag = "8")]
    environment: Option<String>,
    #[prost(string, tag = "9")]
    framework: String,
    #[prost(string, optional, tag = "10")]
    platform: Option<String>,
    #[prost(string, tag = "11")]
    sdk_version: String,
    #[prost(string, tag = "12")]
    sdk_language: String,
    #[prost(int64, optional, tag = "14")]
    max_worker_concurrency: Option<i64>,
}

#[derive(Clone, PartialEq, ProstMessage)]
struct GatewayConnectionReadyData {
    #[prost(string, tag = "1")]
    heartbeat_interval: String,
    #[prost(string, tag = "2")]
    extend_lease_interval: String,
    #[prost(string, tag = "3")]
    status_interval: String,
}

#[derive(Clone, PartialEq, ProstMessage)]
struct WorkerStatusData {
    #[prost(string, repeated, tag = "1")]
    in_flight_request_ids: Vec<String>,
    #[prost(bool, tag = "2")]
    shutdown_requested: bool,
}

#[derive(Clone, PartialEq, ProstMessage)]
struct GatewayExecutorRequestData {
    #[prost(string, tag = "1")]
    request_id: String,
    #[prost(string, tag = "2")]
    account_id: String,
    #[prost(string, tag = "3")]
    env_id: String,
    #[prost(string, tag = "4")]
    app_id: String,
    #[prost(string, tag = "5")]
    app_name: String,
    #[prost(string, tag = "6")]
    function_id: String,
    #[prost(string, tag = "7")]
    function_slug: String,
    #[prost(string, optional, tag = "8")]
    step_id: Option<String>,
    #[prost(bytes = "vec", tag = "9")]
    request_payload: Vec<u8>,
    #[prost(bytes = "vec", tag = "10")]
    system_trace_ctx: Vec<u8>,
    #[prost(bytes = "vec", tag = "11")]
    user_trace_ctx: Vec<u8>,
    #[prost(string, tag = "12")]
    run_id: String,
    #[prost(string, tag = "13")]
    lease_id: String,
    #[prost(string, tag = "14")]
    job_id: String,
}

#[derive(Clone, PartialEq, ProstMessage)]
struct WorkerRequestAckData {
    #[prost(string, tag = "1")]
    request_id: String,
    #[prost(string, tag = "2")]
    account_id: String,
    #[prost(string, tag = "3")]
    env_id: String,
    #[prost(string, tag = "4")]
    app_id: String,
    #[prost(string, tag = "5")]
    function_slug: String,
    #[prost(string, optional, tag = "6")]
    step_id: Option<String>,
    #[prost(bytes = "vec", tag = "7")]
    system_trace_ctx: Vec<u8>,
    #[prost(bytes = "vec", tag = "8")]
    user_trace_ctx: Vec<u8>,
    #[prost(string, tag = "9")]
    run_id: String,
}

#[derive(Clone, PartialEq, ProstMessage)]
struct WorkerRequestExtendLeaseData {
    #[prost(string, tag = "1")]
    request_id: String,
    #[prost(string, tag = "2")]
    account_id: String,
    #[prost(string, tag = "3")]
    env_id: String,
    #[prost(string, tag = "4")]
    app_id: String,
    #[prost(string, tag = "5")]
    function_slug: String,
    #[prost(string, optional, tag = "6")]
    step_id: Option<String>,
    #[prost(bytes = "vec", tag = "7")]
    system_trace_ctx: Vec<u8>,
    #[prost(bytes = "vec", tag = "8")]
    user_trace_ctx: Vec<u8>,
    #[prost(string, tag = "9")]
    run_id: String,
    #[prost(string, tag = "10")]
    lease_id: String,
}

#[derive(Clone, PartialEq, ProstMessage)]
struct WorkerRequestExtendLeaseAckData {
    #[prost(string, tag = "1")]
    request_id: String,
    #[prost(string, tag = "2")]
    account_id: String,
    #[prost(string, tag = "3")]
    env_id: String,
    #[prost(string, tag = "4")]
    app_id: String,
    #[prost(string, tag = "5")]
    function_slug: String,
    #[prost(string, optional, tag = "6")]
    new_lease_id: Option<String>,
}

#[derive(Clone, PartialEq, ProstMessage)]
struct WorkerReplyAckData {
    #[prost(string, tag = "1")]
    request_id: String,
}

#[derive(Clone, PartialEq, ProstMessage)]
struct SystemError {
    #[prost(string, tag = "1")]
    code: String,
    #[prost(bytes = "vec", optional, tag = "2")]
    data: Option<Vec<u8>>,
    #[prost(string, tag = "3")]
    message: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connect_api::{ConnectSessionTokenSigner, SdkResponseStatus};
    use axum::{Json, body::Bytes, http::HeaderMap, routing::post};
    use std::{
        collections::HashMap,
        time::{SystemTime, UNIX_EPOCH},
    };
    use tokio::{sync::mpsc, time::timeout};

    fn test_worker(
        account_id: Uuid,
        env_id: Uuid,
        app_id: Uuid,
        connection_id: String,
    ) -> WorkerConnection {
        let (outgoing, _outgoing_rx) = mpsc::unbounded_channel();
        WorkerConnection {
            account_id,
            env_id,
            connection_id,
            gateway_id: ulid::Ulid::new().to_string(),
            instance_id: "instance-history-test".to_owned(),
            worker_ip: "127.0.0.1".to_owned(),
            apps: HashMap::from([(
                app_id,
                SyncedWorkerApp {
                    name: "history-app".to_owned(),
                    function_slugs: HashSet::from(["history-function".to_owned()]),
                    function_ids: vec!["history-function".to_owned()],
                    group_hash: "history-group".to_owned(),
                    app_version: Some("release-1".to_owned()),
                    sync_id: "00000000-0000-4000-c000-000000000001".to_owned(),
                    feature_observations_hash: None,
                    created_at: SystemTime::now(),
                },
            )]),
            sdk_language: "ts".to_owned(),
            sdk_version: "1.2.3".to_owned(),
            sdk_platform: "linux".to_owned(),
            attributes: Some(SystemAttributesData {
                cpu_cores: 4,
                mem_bytes: 4096,
                os: "linux".to_owned(),
            }),
            max_worker_concurrency: 4,
            ready: false,
            draining: false,
            last_heartbeat: Instant::now(),
            last_heartbeat_at: SystemTime::now(),
            local_in_flight: HashSet::new(),
            reported_in_flight: HashSet::new(),
            outgoing,
        }
    }

    #[tokio::test]
    async fn worker_connection_history_is_durable_and_account_scoped() {
        let db = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&db).await.unwrap();
        let account_id = Uuid::parse_str("00000000-0000-4000-a000-000000000001").unwrap();
        let other_account_id = Uuid::parse_str("00000000-0000-4000-a000-000000000002").unwrap();
        let env_id = Uuid::parse_str("00000000-0000-4000-b000-000000000001").unwrap();
        let app_id = Uuid::parse_str("00000000-0000-4000-d000-000000000001").unwrap();
        let first_id = ulid::Ulid::new().to_string();
        let second_id = ulid::Ulid::new().to_string();
        let workers = ConnectWorkerPool::default();
        workers.set_history_pool(db.clone());
        workers
            .register(test_worker(account_id, env_id, app_id, first_id.clone()))
            .unwrap();
        workers
            .register(test_worker(
                other_account_id,
                env_id,
                app_id,
                second_id.clone(),
            ))
            .unwrap();
        workers
            .persist_history(&first_id, None, None)
            .await
            .unwrap();
        workers
            .persist_history(&second_id, None, None)
            .await
            .unwrap();
        workers
            .persist_history(&first_id, Some(1), None)
            .await
            .unwrap();
        workers
            .persist_history(&first_id, Some(3), Some("client_disconnect"))
            .await
            .unwrap();
        workers
            .persist_history(&first_id, Some(4), Some("client_disconnect"))
            .await
            .unwrap();
        workers.remove(&first_id);

        // A newly-created registry has no in-memory worker, so these rows can
        // only come from the durable SQLite history table.
        let restored_workers = ConnectWorkerPool::default();
        restored_workers.set_history_pool(db.clone());
        let snapshots = restored_workers
            .history_rows(account_id, env_id, &[])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(snapshots.len(), 1);
        assert_eq!(snapshots[0].id, first_id);
        assert_eq!(snapshots[0].status, 4);
        assert!(snapshots[0].disconnected_at_ms.is_some());
        assert_eq!(
            snapshots[0].disconnect_reason.as_deref(),
            Some("client_disconnect")
        );

        let other_snapshots = restored_workers
            .history_rows(other_account_id, env_id, &[])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(other_snapshots.len(), 1);
        assert_eq!(other_snapshots[0].id, second_id);
        assert_eq!(other_snapshots[0].status, 0);
        assert_eq!(other_snapshots[0].disconnected_at_ms, None);
    }

    struct TestResponseStore {
        values: Mutex<HashMap<(Uuid, String), Vec<u8>>>,
        writes: Mutex<Vec<(Uuid, String, Vec<u8>)>>,
        fail_writes: bool,
    }

    impl TestResponseStore {
        fn new(fail_writes: bool) -> Self {
            Self {
                values: Mutex::new(HashMap::new()),
                writes: Mutex::new(Vec::new()),
                fail_writes,
            }
        }
    }

    impl ConnectResponseStore for TestResponseStore {
        fn save_once<'a>(
            &'a self,
            env_id: Uuid,
            request_id: &'a str,
            protobuf_response: &'a [u8],
        ) -> ConnectFuture<'a, bool> {
            let request_id = request_id.to_owned();
            let protobuf_response = protobuf_response.to_vec();
            Box::pin(async move {
                if self.fail_writes {
                    return Err("injected response buffer failure".to_owned());
                }
                let mut values = self
                    .values
                    .lock()
                    .map_err(|_| "response store is unavailable".to_owned())?;
                let key = (env_id, request_id);
                if values.contains_key(&key) {
                    return Ok(false);
                }
                values.insert(key.clone(), protobuf_response.clone());
                self.writes
                    .lock()
                    .map_err(|_| "response store write log is unavailable".to_owned())?
                    .push((env_id, key.1, protobuf_response));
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

    type PendingDispatch = (
        ConnectWorkerPool,
        String,
        oneshot::Receiver<Result<(), ConnectDispatchError>>,
        oneshot::Receiver<Result<SdkHttpResponse, ConnectDispatchError>>,
        SdkResponse,
    );

    fn pending_dispatch(store: Arc<dyn ConnectResponseStore>) -> PendingDispatch {
        let pool = ConnectWorkerPool::default();
        pool.set_response_store(store).unwrap();
        let account_id = Uuid::parse_str("00000000-0000-4000-a000-000000000001").unwrap();
        let env_id = Uuid::parse_str("00000000-0000-4000-b000-000000000001").unwrap();
        let app_id = Uuid::parse_str("00000000-0000-4000-d000-000000000001").unwrap();
        let connection_id = ulid::Ulid::new().to_string();
        let request_id = ulid::Ulid::new().to_string();
        let run_id = ulid::Ulid::new().to_string();
        let (outgoing, _outgoing_rx) = mpsc::unbounded_channel();
        let (ack_tx, ack_rx) = oneshot::channel();
        let (response_tx, response_rx) = oneshot::channel();
        pool.register(WorkerConnection {
            account_id,
            env_id,
            connection_id: connection_id.clone(),
            gateway_id: ulid::Ulid::new().to_string(),
            instance_id: "instance-test".to_owned(),
            worker_ip: "127.0.0.1".to_owned(),
            apps: HashMap::new(),
            sdk_language: "ts".to_owned(),
            sdk_version: "1.2.3".to_owned(),
            sdk_platform: String::new(),
            attributes: None,
            max_worker_concurrency: 1,
            ready: true,
            draining: false,
            last_heartbeat: Instant::now(),
            last_heartbeat_at: std::time::SystemTime::now(),
            local_in_flight: HashSet::from([request_id.clone()]),
            reported_in_flight: HashSet::new(),
            outgoing,
        })
        .unwrap();
        pool.state.lock().unwrap().pending.insert(
            request_id.clone(),
            PendingWorkerRequest {
                connection_id: connection_id.clone(),
                account_id,
                env_id,
                app_id,
                function_slug: "test-function".to_owned(),
                step_id: Some("step-a".to_owned()),
                run_id: run_id.clone(),
                lease_id: ulid::Ulid::new().to_string(),
                ack: Some(ack_tx),
                response: response_tx,
            },
        );
        let response = SdkResponse {
            request_id,
            // Go's successful SDK responses omit these optional fields; only
            // error responses populate account_id and run_id.
            account_id: String::new(),
            env_id: env_id.to_string(),
            app_id: app_id.to_string(),
            status: SdkResponseStatus::Done as i32,
            body: br#"{"data":{"ok":true}}"#.to_vec(),
            no_retry: false,
            retry_after: None,
            sdk_version: "ts:1.2.3".to_owned(),
            request_version: 1,
            system_trace_ctx: Vec::new(),
            user_trace_ctx: Vec::new(),
            run_id: String::new(),
        };
        (pool, connection_id, ack_rx, response_rx, response)
    }

    #[tokio::test]
    async fn dispatch_recovers_a_buffered_response_without_routing_to_a_worker() {
        let store = Arc::new(TestResponseStore::new(false));
        let pool = ConnectWorkerPool::default();
        pool.set_response_store(store.clone()).unwrap();
        let account_id = Uuid::parse_str("00000000-0000-4000-a000-000000000001").unwrap();
        let env_id = Uuid::parse_str("00000000-0000-4000-b000-000000000001").unwrap();
        let app_id = Uuid::parse_str("00000000-0000-4000-d000-000000000001").unwrap();
        let run_id = ulid::Ulid::new().to_string();
        let request_id = ulid::Ulid::new().to_string();
        let response = SdkResponse {
            request_id: request_id.clone(),
            account_id: account_id.to_string(),
            env_id: env_id.to_string(),
            app_id: app_id.to_string(),
            status: SdkResponseStatus::Done as i32,
            body: br#"{"data":{"recovered":true}}"#.to_vec(),
            no_retry: false,
            retry_after: None,
            sdk_version: "ts:1.2.3".to_owned(),
            request_version: 1,
            system_trace_ctx: Vec::new(),
            user_trace_ctx: Vec::new(),
            run_id: run_id.clone(),
        };
        let encoded = response.encode_to_vec();
        assert!(
            store
                .save_once(env_id, &request_id, &encoded)
                .await
                .unwrap()
        );

        let result = pool
            .dispatch(ConnectDispatchRequest {
                account_id,
                env_id,
                app_id,
                app_name: "test-app".to_owned(),
                function_id: Uuid::parse_str("00000000-0000-4000-e000-000000000001").unwrap(),
                function_slug: "test-function".to_owned(),
                step_id: None,
                run_id,
                lease_id: ulid::Ulid::new().to_string(),
                job_id: ulid::Ulid::new().to_string(),
                request_id: request_id.clone(),
                request_payload: Vec::new(),
                system_trace_ctx: Vec::new(),
                user_trace_ctx: Vec::new(),
                deadline: Instant::now() + Duration::from_secs(2),
            })
            .await
            .unwrap();

        assert_eq!(result.body, response.body);
        assert_eq!(result.status, 200);
        assert!(store.get(env_id, &request_id).await.unwrap().is_none());
        assert!(pool.state.lock().unwrap().pending.is_empty());
    }

    #[tokio::test]
    async fn worker_reply_is_durably_buffered_before_dispatch_completion() {
        let store = Arc::new(TestResponseStore::new(false));
        let (pool, connection_id, ack_rx, response_rx, response) = pending_dispatch(store.clone());
        let encoded = response.encode_to_vec();
        assert_eq!(
            pool.reply(&connection_id, response.clone(), encoded.clone())
                .await,
            ReplyDisposition::Accepted
        );
        assert_eq!(
            store.values.lock().unwrap().get(&(
                Uuid::parse_str(&response.env_id).unwrap(),
                response.request_id.clone(),
            )),
            Some(&encoded)
        );
        ack_rx.await.unwrap().unwrap();
        let http = response_rx.await.unwrap().unwrap();
        assert_eq!(http.status, 200);
        assert_eq!(http.body, response.body);
    }

    #[tokio::test]
    async fn worker_reply_is_not_acked_when_durable_buffer_write_fails() {
        let store = Arc::new(TestResponseStore::new(true));
        let (pool, connection_id, mut ack_rx, mut response_rx, response) = pending_dispatch(store);
        assert_eq!(
            pool.reply(&connection_id, response.clone(), response.encode_to_vec(),)
                .await,
            ReplyDisposition::Invalid
        );
        assert!(matches!(
            ack_rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert!(matches!(
            response_rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
    }

    #[tokio::test]
    async fn worker_reply_rejects_nonempty_mismatched_optional_identity() {
        let store = Arc::new(TestResponseStore::new(false));
        let (pool, connection_id, mut ack_rx, mut response_rx, mut response) =
            pending_dispatch(store);
        response.account_id = Uuid::parse_str("00000000-0000-4000-a000-000000000099")
            .unwrap()
            .to_string();
        assert_eq!(
            pool.reply(&connection_id, response.clone(), response.encode_to_vec())
                .await,
            ReplyDisposition::Invalid
        );
        assert!(matches!(
            ack_rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert!(matches!(
            response_rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
    }

    #[tokio::test]
    async fn flush_notifier_delivers_the_already_buffered_response_to_dispatch() {
        let store = Arc::new(TestResponseStore::new(false));
        let (pool, _connection_id, ack_rx, response_rx, response) = pending_dispatch(store.clone());
        let encoded = response.encode_to_vec();
        let env_id = Uuid::parse_str(&response.env_id).unwrap();
        assert!(
            store
                .save_once(env_id, &response.request_id, &encoded)
                .await
                .unwrap()
        );

        DevConnectExecutorNotifier { workers: pool }
            .notify(env_id, &response)
            .await
            .unwrap();

        ack_rx.await.unwrap().unwrap();
        let http = response_rx.await.unwrap().unwrap();
        assert_eq!(http.status, 200);
        assert_eq!(http.body, response.body);
    }

    #[tokio::test]
    async fn dev_gateway_routes_only_ready_synced_functions_and_returns_worker_reply() {
        let api_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let api_address = api_listener.local_addr().unwrap();
        let api = Router::new().route(
            "/fn/register",
            post(|| async {
                (
                    StatusCode::OK,
                    Json(json!({
                        "ok": true,
                        "sync_id": "00000000-0000-4000-c000-000000000001",
                        "app_id": "00000000-0000-4000-d000-000000000001"
                    })),
                )
            }),
        );
        let api_task = tokio::spawn(async move { axum::serve(api_listener, api).await });
        let gateway = DevConnectGateway::bind(
            DevConnectGatewayOptions::from_values(Some("127.0.0.1:0"), None).unwrap(),
            format!("http://{api_address}"),
        )
        .await
        .unwrap();
        let history_pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&history_pool).await.unwrap();
        gateway.state.shared.workers.set_history_pool(history_pool);
        let address = gateway.address();
        let response_store = Arc::new(TestResponseStore::new(false));
        gateway
            .state
            .shared
            .workers
            .set_response_store(response_store.clone())
            .unwrap();
        let dispatcher = gateway.dispatcher();
        let worker_pool = gateway.state.shared.workers.clone();
        let (started_tx, started_rx) = oneshot::channel();
        let (stop_tx, stop_rx) = oneshot::channel();
        let task = tokio::spawn(gateway.serve(
            async move {
                let _ = stop_rx.await;
            },
            started_tx,
        ));
        timeout(Duration::from_secs(3), started_rx)
            .await
            .unwrap()
            .unwrap();

        let mut socket = open_test_websocket(address).await;
        let (_, hello) = timeout(
            Duration::from_secs(3),
            read_unmasked_websocket_frame(&mut socket),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(ConnectMessage::decode(hello.as_slice()).unwrap().kind, 0);

        let identity = ConnectIdentity {
            account_id: Uuid::parse_str("00000000-0000-4000-a000-000000000000").unwrap(),
            env_id: Uuid::parse_str("00000000-0000-4000-b000-000000000000").unwrap(),
            connection_allowed: true,
            apps_per_connection: DEFAULT_WORKER_APPS as i32,
        };
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let worker = WorkerConnectRequestData {
            connection_id: ulid::Ulid::new().to_string(),
            instance_id: "instance-route-test".to_owned(),
            auth_data: Some(AuthData {
                session_token: JwtConnectSessionTokenSigner::new(DEV_CONNECT_JWT_SECRET)
                    .sign(&identity, now, &ulid::Ulid::new().to_string())
                    .unwrap(),
                sync_token: String::new(),
            }),
            capabilities: br#"{"connect":"v1"}"#.to_vec(),
            apps: vec![AppConfiguration {
                app_name: "route-app".to_owned(),
                app_version: None,
                functions: br#"[{"id":"route-fn","name":"Route function"}]"#.to_vec(),
                feature_observations: None,
            }],
            worker_manual_readiness_ack: true,
            system_attributes: Some(SystemAttributesData {
                cpu_cores: 4,
                mem_bytes: 4096,
                os: "linux".to_owned(),
            }),
            environment: Some("dev".to_owned()),
            framework: String::new(),
            platform: None,
            sdk_version: "1.2.3".to_owned(),
            sdk_language: "ts".to_owned(),
            max_worker_concurrency: Some(1),
        };
        let worker_connection_id = worker.connection_id.clone();
        write_masked_binary_frame(
            &mut socket,
            &ConnectMessage {
                kind: GatewayMessageType::WorkerConnect as i32,
                payload: worker.clone().encode_to_vec(),
            }
            .encode_to_vec(),
        )
        .await
        .unwrap();
        let ready = loop {
            let (_, frame) = timeout(
                Duration::from_secs(3),
                read_unmasked_websocket_frame(&mut socket),
            )
            .await
            .unwrap()
            .unwrap();
            let message = ConnectMessage::decode(frame.as_slice()).unwrap();
            if message.kind == GatewayMessageType::GatewayConnectionReady as i32 {
                break message;
            }
        };
        assert_eq!(
            ready.kind,
            GatewayMessageType::GatewayConnectionReady as i32
        );
        let app_id = Uuid::parse_str("00000000-0000-4000-d000-000000000001").unwrap();
        let request = ConnectDispatchRequest {
            account_id: identity.account_id,
            env_id: identity.env_id,
            app_id,
            app_name: "route-app".to_owned(),
            function_id: Uuid::parse_str("00000000-0000-4000-e000-000000000001").unwrap(),
            function_slug: "route-fn".to_owned(),
            step_id: Some("step-a".to_owned()),
            run_id: ulid::Ulid::new().to_string(),
            lease_id: ulid::Ulid::new().to_string(),
            job_id: ulid::Ulid::new().to_string(),
            request_id: ulid::Ulid::new().to_string(),
            request_payload: b"sensitive sdk request".to_vec(),
            system_trace_ctx: br#"{"traceparent":"sys"}"#.to_vec(),
            user_trace_ctx: br#"{"traceparent":"user"}"#.to_vec(),
            deadline: Instant::now() + Duration::from_secs(3),
        };
        let no_ready = dispatcher.dispatch(ConnectDispatchRequest {
            account_id: request.account_id,
            env_id: request.env_id,
            app_id: request.app_id,
            app_name: request.app_name.clone(),
            function_id: request.function_id,
            function_slug: request.function_slug.clone(),
            step_id: request.step_id.clone(),
            run_id: request.run_id.clone(),
            lease_id: request.lease_id.clone(),
            job_id: request.job_id.clone(),
            request_id: ulid::Ulid::new().to_string(),
            request_payload: Vec::new(),
            system_trace_ctx: Vec::new(),
            user_trace_ctx: Vec::new(),
            deadline: Instant::now() + Duration::from_secs(1),
        });
        assert_eq!(
            no_ready.await.unwrap_err(),
            ConnectDispatchError::Unavailable
        );

        let worker_ready = ConnectMessage {
            kind: GatewayMessageType::WorkerReady as i32,
            payload: Vec::new(),
        };
        write_masked_binary_frame(&mut socket, &worker_ready.encode_to_vec())
            .await
            .unwrap();
        timeout(Duration::from_secs(2), async {
            loop {
                if worker_pool
                    .state
                    .lock()
                    .ok()
                    .and_then(|state| {
                        state
                            .workers
                            .get(&worker_connection_id)
                            .map(|worker| worker.ready)
                    })
                    .unwrap_or(false)
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let dispatch = tokio::spawn(dispatcher.dispatch(request));
        let executor_request = loop {
            let (_, frame) = timeout(
                Duration::from_secs(3),
                read_unmasked_websocket_frame(&mut socket),
            )
            .await
            .unwrap()
            .unwrap();
            let message = ConnectMessage::decode(frame.as_slice()).unwrap();
            if message.kind == GatewayMessageType::GatewayExecutorRequest as i32 {
                break GatewayExecutorRequestData::decode(message.payload.as_slice()).unwrap();
            }
        };
        assert_eq!(executor_request.app_id, app_id.to_string());
        assert_eq!(executor_request.function_slug, "route-fn");
        assert_eq!(executor_request.step_id.as_deref(), Some("step-a"));
        assert_eq!(executor_request.request_payload, b"sensitive sdk request");
        assert_eq!(
            executor_request.system_trace_ctx,
            br#"{"traceparent":"sys"}"#
        );
        assert_eq!(
            executor_request.user_trace_ctx,
            br#"{"traceparent":"user"}"#
        );
        let request_ack = WorkerRequestAckData {
            request_id: executor_request.request_id.clone(),
            account_id: executor_request.account_id.clone(),
            env_id: executor_request.env_id.clone(),
            app_id: executor_request.app_id.clone(),
            function_slug: executor_request.function_slug.clone(),
            step_id: executor_request.step_id.clone(),
            system_trace_ctx: executor_request.system_trace_ctx.clone(),
            user_trace_ctx: executor_request.user_trace_ctx.clone(),
            run_id: executor_request.run_id.clone(),
        };
        write_masked_binary_frame(
            &mut socket,
            &ConnectMessage {
                kind: GatewayMessageType::WorkerRequestAck as i32,
                payload: request_ack.encode_to_vec(),
            }
            .encode_to_vec(),
        )
        .await
        .unwrap();
        let response = SdkResponse {
            request_id: executor_request.request_id.clone(),
            // Mirrors the Go SDK's successful response shape: account_id and
            // run_id are left at their protobuf zero values.
            account_id: String::new(),
            env_id: executor_request.env_id,
            app_id: executor_request.app_id,
            status: SdkResponseStatus::NotCompleted as i32,
            body: b"[]".to_vec(),
            no_retry: false,
            retry_after: None,
            sdk_version: "ts:1.2.3".to_owned(),
            request_version: 2,
            system_trace_ctx: executor_request.system_trace_ctx,
            user_trace_ctx: executor_request.user_trace_ctx,
            run_id: String::new(),
        };
        let response_bytes = response.encode_to_vec();
        write_masked_binary_frame(
            &mut socket,
            &ConnectMessage {
                kind: GatewayMessageType::WorkerReply as i32,
                payload: response_bytes.clone(),
            }
            .encode_to_vec(),
        )
        .await
        .unwrap();
        let reply_ack = loop {
            let (_, frame) = timeout(
                Duration::from_secs(3),
                read_unmasked_websocket_frame(&mut socket),
            )
            .await
            .unwrap()
            .unwrap();
            let message = ConnectMessage::decode(frame.as_slice()).unwrap();
            if message.kind == GatewayMessageType::WorkerReplyAck as i32 {
                break WorkerReplyAckData::decode(message.payload.as_slice()).unwrap();
            }
        };
        assert_eq!(reply_ack.request_id, executor_request.request_id);
        let response = timeout(Duration::from_secs(3), dispatch)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(response.status, 206);
        assert_eq!(response.body, b"[]");
        assert_eq!(response.request_version, 2);
        assert!(response.is_sdk);
        assert_eq!(
            response_store.writes.lock().unwrap().as_slice(),
            [(
                identity.env_id,
                executor_request.request_id.clone(),
                response_bytes,
            )]
        );
        assert_eq!(worker_connection_id, worker.connection_id);

        let _ = stop_tx.send(());
        timeout(Duration::from_secs(3), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        api_task.abort();
    }

    #[tokio::test]
    async fn dev_gateway_completes_worker_handshake_sync_and_drain() {
        let (sync_tx, mut sync_rx) = mpsc::unbounded_channel::<(HeaderMap, Vec<u8>)>();
        let api_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let api_address = api_listener.local_addr().unwrap();
        let api = Router::new().route(
            "/fn/register",
            post(move |headers: HeaderMap, body: Bytes| {
                let sync_tx = sync_tx.clone();
                async move {
                    let _ = sync_tx.send((headers, body.to_vec()));
                    (
                        StatusCode::OK,
                        Json(json!({
                            "ok": true,
                            "sync_id": "00000000-0000-4000-c000-000000000001",
                            "app_id": "00000000-0000-4000-d000-000000000001"
                        })),
                    )
                }
            }),
        );
        let api_task = tokio::spawn(async move { axum::serve(api_listener, api).await });
        let gateway = DevConnectGateway::bind(
            DevConnectGatewayOptions::from_values(Some("127.0.0.1:0"), None).unwrap(),
            format!("http://{api_address}"),
        )
        .await
        .unwrap();
        let address = gateway.address();
        let state = gateway.state.clone();
        let registry = DevConnectGatewayRegistry {
            shared: state.shared.clone(),
        };
        let history_pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&history_pool).await.unwrap();
        state.shared.workers.set_history_pool(history_pool.clone());
        assert!(
            registry
                .select(Uuid::nil(), Uuid::nil(), &[], "dev.test:1234")
                .await
                .is_err()
        );

        let (started_tx, started_rx) = oneshot::channel();
        let (stop_tx, stop_rx) = oneshot::channel();
        let task = tokio::spawn(gateway.serve(
            async move {
                let _ = stop_rx.await;
            },
            started_tx,
        ));
        assert_eq!(
            timeout(Duration::from_secs(3), started_rx)
                .await
                .unwrap()
                .unwrap(),
            address
        );
        assert_eq!(
            gateway_readiness(State(state.clone())).await.status(),
            StatusCode::OK
        );
        let selection = registry
            .select(Uuid::nil(), Uuid::nil(), &[], "dev.test:1234")
            .await
            .unwrap();
        assert_eq!(selection.group, GATEWAY_GROUP);
        assert_eq!(
            selection.endpoint,
            format!("ws://dev.test:{}/v0/connect", address.port())
        );
        assert!(
            registry
                .select(
                    Uuid::nil(),
                    Uuid::nil(),
                    &[GATEWAY_GROUP.to_owned()],
                    "dev.test:1234",
                )
                .await
                .is_err()
        );

        let mut socket = open_test_websocket(address).await;
        let (opcode, payload) = timeout(
            Duration::from_secs(3),
            read_unmasked_websocket_frame(&mut socket),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(opcode, 0x2);
        let hello = ConnectMessage::decode(payload.as_slice()).unwrap();
        assert_eq!(hello.kind, GatewayMessageType::GatewayHello as i32);

        let identity = ConnectIdentity {
            account_id: Uuid::parse_str("00000000-0000-4000-a000-000000000000").unwrap(),
            env_id: Uuid::parse_str("00000000-0000-4000-b000-000000000000").unwrap(),
            connection_allowed: true,
            apps_per_connection: DEFAULT_WORKER_APPS as i32,
        };
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let session_token = JwtConnectSessionTokenSigner::new(DEV_CONNECT_JWT_SECRET)
            .sign(&identity, now, &ulid::Ulid::new().to_string())
            .unwrap();
        let worker = WorkerConnectRequestData {
            connection_id: ulid::Ulid::new().to_string(),
            instance_id: "instance-test".to_owned(),
            auth_data: Some(AuthData {
                session_token,
                sync_token: "dev-sync-token".to_owned(),
            }),
            capabilities: br#"{"connect":"v1"}"#.to_vec(),
            apps: vec![AppConfiguration {
                app_name: "test-app".to_owned(),
                app_version: None,
                functions: b"[]".to_vec(),
                feature_observations: Some(FeatureObservationsData {
                    ai_metadata_extraction: Some(AIMetadataExtractionData {
                        readiness_reason: 3,
                        otel_setup: Some(OTelSetupData {
                            path: 0,
                            provider_found: true,
                            provider_source: 1,
                            add_span_processor_attempted: true,
                            span_processor_added: true,
                            failure: 0,
                        }),
                    }),
                    extended_traces: Some(ExtendedTracesData {
                        readiness_reason: 2,
                        config: Some(ExtendedTracesConfigData { behavior: 3 }),
                        otel_setup: None,
                    }),
                    send_events: None,
                }),
            }],
            worker_manual_readiness_ack: false,
            system_attributes: None,
            environment: Some("dev".to_owned()),
            framework: "test".to_owned(),
            platform: Some("linux".to_owned()),
            sdk_version: "1.2.3".to_owned(),
            sdk_language: "ts".to_owned(),
            max_worker_concurrency: Some(4),
        };
        let message = ConnectMessage {
            kind: GatewayMessageType::WorkerConnect as i32,
            payload: worker.encode_to_vec(),
        };
        write_masked_binary_frame(&mut socket, &message.encode_to_vec())
            .await
            .unwrap();

        let (headers, body) = timeout(Duration::from_secs(3), sync_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(headers[header::AUTHORIZATION], "Bearer dev-sync-token");
        assert_eq!(headers["x-inngest-env"], "dev");
        let registration: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(registration["url"], "ws://connect?app_name=test-app");
        assert_eq!(registration["deployType"], "connect");
        assert_eq!(registration["sdk"], "ts:1.2.3");
        assert_eq!(registration["functions"], json!([]));
        assert_eq!(
            registration["capabilities"],
            json!({"in_band_sync":"", "trust_probe":"", "connect":"v1"})
        );
        assert_eq!(
            registration["idempotencyKey"],
            "81b4d7bc460a461b16ad123c438d5a52d9104f71fd03a40c56bbf61548e71a96"
        );
        assert_eq!(
            registration["featureObservations"],
            json!({
                "aiMetadataExtraction": {
                    "readinessReason": 3,
                    "otelSetup": {
                        "providerFound": true,
                        "providerSource": 1,
                        "addSpanProcessorAttempted": true,
                        "spanProcessorAdded": true
                    }
                },
                "extendedTraces": {
                    "readinessReason": 2,
                    "config": {"behavior": 3}
                }
            })
        );

        let (opcode, payload) = timeout(
            Duration::from_secs(3),
            read_unmasked_websocket_frame(&mut socket),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(opcode, 0x2);
        let ready = ConnectMessage::decode(payload.as_slice()).unwrap();
        assert_eq!(
            ready.kind,
            GatewayMessageType::GatewayConnectionReady as i32
        );
        let ready = GatewayConnectionReadyData::decode(ready.payload.as_slice()).unwrap();
        assert_eq!(ready.heartbeat_interval, WORKER_HEARTBEAT_INTERVAL);
        assert_eq!(ready.extend_lease_interval, REQUEST_EXTEND_INTERVAL);
        assert_eq!(ready.status_interval, WORKER_STATUS_INTERVAL);
        let connected = registry
            .worker_connections(identity.account_id, identity.env_id, &[])
            .await
            .unwrap();
        assert_eq!(connected.len(), 1);
        assert_eq!(connected[0].status, 1);

        stop_tx.send(()).unwrap();
        let closing = timeout(Duration::from_secs(3), async {
            loop {
                let (opcode, payload) = read_unmasked_websocket_frame(&mut socket).await.unwrap();
                if opcode != 0x2 {
                    continue;
                }
                let message = ConnectMessage::decode(payload.as_slice()).unwrap();
                if message.kind == GatewayMessageType::GatewayClosing as i32 {
                    break message;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(closing.kind, GatewayMessageType::GatewayClosing as i32);
        timeout(Duration::from_secs(3), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let history = registry
            .worker_connections(identity.account_id, identity.env_id, &[])
            .await
            .unwrap();
        assert_eq!(history.len(), 1);
        assert_eq!(history[0].id, worker.connection_id);
        assert_eq!(history[0].status, 4);
        assert!(history[0].disconnected_at_ms.is_some());
        assert_eq!(
            history[0].disconnect_reason.as_deref(),
            Some("gateway_shutdown")
        );
        assert_eq!(
            gateway_readiness(State(state)).await.status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        api_task.abort();
    }

    #[tokio::test]
    async fn gateway_registry_rejects_bad_hosts_exclusions_and_drain() {
        let (drain, _) = watch::channel(false);
        let shared = GatewayShared {
            gateway_id: ulid::Ulid::new().to_string(),
            address: "127.0.0.1:8289".parse().unwrap(),
            public_host: None,
            api_base_url: "http://127.0.0.1".to_owned(),
            ready: Arc::new(AtomicBool::new(true)),
            draining: Arc::new(AtomicBool::new(false)),
            drain,
            workers: ConnectWorkerPool::default(),
        };
        let registry = DevConnectGatewayRegistry {
            shared: shared.clone(),
        };
        for invalid_host in ["user@host.test", "host.test/path", "0.0.0.0:8289"] {
            assert!(
                registry
                    .select(Uuid::nil(), Uuid::nil(), &[], invalid_host)
                    .await
                    .is_err()
            );
        }
        assert!(
            registry
                .select(
                    Uuid::nil(),
                    Uuid::nil(),
                    &[GATEWAY_GROUP.to_owned()],
                    "dev.test",
                )
                .await
                .is_err()
        );
        shared.draining.store(true, Ordering::Release);
        let draining_registry = DevConnectGatewayRegistry { shared };
        assert!(
            draining_registry
                .select(Uuid::nil(), Uuid::nil(), &[], "dev.test")
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn gateway_registry_admin_reads_reflect_synced_workers_and_status() {
        let account_id = Uuid::parse_str("00000000-0000-4000-a000-000000000001").unwrap();
        let env_id = Uuid::parse_str("00000000-0000-4000-b000-000000000001").unwrap();
        let app_id = Uuid::parse_str("00000000-0000-4000-d000-000000000001").unwrap();
        let connection_id = ulid::Ulid::new().to_string();
        let group_hash = "group-hash-abc".to_owned();
        let (outgoing, _outgoing_rx) = mpsc::unbounded_channel();
        let pool = ConnectWorkerPool::default();
        pool.register(WorkerConnection {
            account_id,
            env_id,
            connection_id: connection_id.clone(),
            gateway_id: ulid::Ulid::new().to_string(),
            instance_id: "instance-admin-test".to_owned(),
            worker_ip: "127.0.0.1".to_owned(),
            apps: HashMap::from([(
                app_id,
                SyncedWorkerApp {
                    name: "demo-app".to_owned(),
                    function_slugs: HashSet::from(["demo-fn".to_owned()]),
                    function_ids: vec!["demo-fn".to_owned()],
                    group_hash: group_hash.clone(),
                    app_version: Some("release-1".to_owned()),
                    sync_id: "00000000-0000-4000-c000-000000000001".to_owned(),
                    feature_observations_hash: None,
                    created_at: std::time::SystemTime::UNIX_EPOCH
                        + Duration::from_secs(1_800_000_000),
                },
            )]),
            sdk_language: "ts".to_owned(),
            sdk_version: "1.2.3".to_owned(),
            sdk_platform: "linux".to_owned(),
            attributes: Some(SystemAttributesData {
                cpu_cores: 4,
                mem_bytes: 4096,
                os: "linux".to_owned(),
            }),
            max_worker_concurrency: 4,
            ready: true,
            draining: false,
            last_heartbeat: Instant::now(),
            last_heartbeat_at: std::time::SystemTime::now(),
            local_in_flight: HashSet::new(),
            reported_in_flight: HashSet::new(),
            outgoing,
        })
        .unwrap();
        let (drain, _) = watch::channel(false);
        let registry = DevConnectGatewayRegistry {
            shared: GatewayShared {
                gateway_id: ulid::Ulid::new().to_string(),
                address: "127.0.0.1:8289".parse().unwrap(),
                public_host: None,
                api_base_url: "http://127.0.0.1".to_owned(),
                ready: Arc::new(AtomicBool::new(true)),
                draining: Arc::new(AtomicBool::new(false)),
                drain,
                workers: pool,
            },
        };

        let connections = registry
            .connections(account_id, env_id, None)
            .await
            .unwrap();
        assert_eq!(connections.len(), 1);
        assert_eq!(connections[0]["id"], connection_id);
        assert_eq!(connections[0]["status"], 1);
        assert_eq!(connections[0]["all_worker_groups"]["demo-app"], group_hash);
        assert_eq!(connections[0]["attributes"]["cpu_cores"], 4);
        let worker_connections = registry
            .worker_connections(account_id, env_id, &[])
            .await
            .unwrap();
        assert_eq!(worker_connections.len(), 1);
        assert_eq!(worker_connections[0].id, connection_id);
        assert_eq!(worker_connections[0].status, 1);
        assert_eq!(worker_connections[0].app_id, Some(app_id));
        assert_eq!(worker_connections[0].app_name, "demo-app");
        assert_eq!(worker_connections[0].group_hash, group_hash);
        assert_eq!(worker_connections[0].function_count, 1);
        assert_eq!(worker_connections[0].cpu_cores, 4);
        assert_eq!(
            registry
                .connections(account_id, env_id, Some(app_id))
                .await
                .unwrap()
                .len(),
            1
        );
        assert!(
            registry
                .connections(account_id, env_id, Some(Uuid::nil()))
                .await
                .unwrap()
                .is_empty()
        );
        registry.shared.workers.mark_draining(&connection_id);
        let draining = registry
            .connections(account_id, env_id, Some(app_id))
            .await
            .unwrap();
        assert_eq!(draining[0]["status"], 2);
        assert_eq!(
            registry
                .worker_connections(account_id, env_id, &[Uuid::nil()])
                .await
                .unwrap()
                .len(),
            0
        );
        assert_eq!(
            registry
                .worker_connections(account_id, env_id, &[])
                .await
                .unwrap()[0]
                .status,
            2
        );

        let group = registry
            .worker_group(account_id, env_id, "group-hash-abc")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(group["acct_id"], account_id.to_string());
        assert_eq!(group["env_id"], env_id.to_string());
        assert_eq!(group["app_id"], app_id.to_string());
        assert_eq!(group["hash"], "group-hash-abc");
        assert_eq!(group["fns"], json!(["demo-fn"]));
        assert_eq!(group["conns"], json!([connection_id]));
        assert!(
            registry
                .worker_group(account_id, env_id, "missing")
                .await
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn feature_observation_hash_input_keeps_go_protojson_field_order() {
        let observations = FeatureObservationsData {
            ai_metadata_extraction: Some(AIMetadataExtractionData {
                readiness_reason: 3,
                otel_setup: Some(OTelSetupData {
                    path: 0,
                    provider_found: true,
                    provider_source: 1,
                    add_span_processor_attempted: true,
                    span_processor_added: false,
                    failure: 1,
                }),
            }),
            extended_traces: Some(ExtendedTracesData {
                readiness_reason: 2,
                config: Some(ExtendedTracesConfigData { behavior: 3 }),
                otel_setup: None,
            }),
            send_events: Some(SendEventsData {
                readiness_reason: 1,
                config: Some(SendEventsConfigData {
                    event_key_configured: true,
                    event_api_origin_override_configured: true,
                }),
            }),
        };
        assert_eq!(
            feature_observations_json(&observations),
            concat!(
                "{\"aiMetadataExtraction\":{\"readinessReason\":3,",
                "\"otelSetup\":{\"providerFound\":true,\"providerSource\":1,",
                "\"addSpanProcessorAttempted\":true,\"failure\":1}},",
                "\"extendedTraces\":{\"readinessReason\":2,\"config\":{\"behavior\":3}},",
                "\"sendEvents\":{\"readinessReason\":1,\"config\":{",
                "\"eventKeyConfigured\":true,\"eventApiOriginOverrideConfigured\":true}}}"
            )
        );
    }

    async fn open_test_websocket(address: SocketAddr) -> BufReader<TcpStream> {
        let stream = TcpStream::connect(address).await.unwrap();
        let mut socket = BufReader::new(stream);
        let request = format!(
            "GET /v0/connect HTTP/1.1\r\nHost: {address}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Protocol: {GATEWAY_SUBPROTOCOL}\r\n\r\n"
        );
        socket
            .get_mut()
            .write_all(request.as_bytes())
            .await
            .unwrap();
        let mut status = String::new();
        socket.read_line(&mut status).await.unwrap();
        assert!(status.starts_with("HTTP/1.1 101 "), "{status}");
        let mut selected_protocol = false;
        loop {
            let mut line = String::new();
            socket.read_line(&mut line).await.unwrap();
            if line == "\r\n" {
                break;
            }
            if line.split_once(':').is_some_and(|(name, value)| {
                name.eq_ignore_ascii_case("sec-websocket-protocol")
                    && value.trim() == GATEWAY_SUBPROTOCOL
            }) {
                selected_protocol = true;
            }
        }
        assert!(selected_protocol);
        socket
    }

    async fn write_masked_binary_frame(
        socket: &mut BufReader<TcpStream>,
        payload: &[u8],
    ) -> std::io::Result<()> {
        let mut frame = vec![0x82];
        if payload.len() < 126 {
            frame.push(0x80 | payload.len() as u8);
        } else if payload.len() <= usize::from(u16::MAX) {
            frame.push(0x80 | 126);
            frame.extend_from_slice(&(payload.len() as u16).to_be_bytes());
        } else {
            frame.push(0x80 | 127);
            frame.extend_from_slice(&(payload.len() as u64).to_be_bytes());
        }
        let mask = [0x12, 0x34, 0x56, 0x78];
        frame.extend_from_slice(&mask);
        frame.extend(
            payload
                .iter()
                .enumerate()
                .map(|(index, byte)| byte ^ mask[index % mask.len()]),
        );
        socket.get_mut().write_all(&frame).await
    }

    #[test]
    fn app_semaphore_level_uses_synced_app_capacity_and_active_reservations() {
        let pool = ConnectWorkerPool::default();
        let account_id = Uuid::parse_str("00000000-0000-4000-a000-000000000001").unwrap();
        let env_id = Uuid::parse_str("00000000-0000-4000-b000-000000000001").unwrap();
        let app_id = Uuid::parse_str("00000000-0000-4000-d000-000000000001").unwrap();
        let other_app_id = Uuid::parse_str("00000000-0000-4000-d000-000000000002").unwrap();
        let connection_id = "connection-test".to_owned();
        let request_id = "request-app".to_owned();
        let other_request_id = "request-other-app".to_owned();
        let synced_app = |name: &str| SyncedWorkerApp {
            name: name.to_owned(),
            function_slugs: HashSet::new(),
            function_ids: Vec::new(),
            group_hash: String::new(),
            app_version: None,
            sync_id: String::new(),
            feature_observations_hash: None,
            created_at: std::time::SystemTime::now(),
        };
        let (ack_tx, _ack_rx) = oneshot::channel();
        let (response_tx, _response_rx) = oneshot::channel();
        let (other_ack_tx, _other_ack_rx) = oneshot::channel();
        let (other_response_tx, _other_response_rx) = oneshot::channel();
        pool.register(WorkerConnection {
            account_id,
            env_id,
            connection_id: connection_id.clone(),
            gateway_id: "gateway-test".to_owned(),
            instance_id: "instance-test".to_owned(),
            worker_ip: "127.0.0.1".to_owned(),
            apps: HashMap::from([
                (app_id, synced_app("app")),
                (other_app_id, synced_app("other-app")),
            ]),
            sdk_language: "go".to_owned(),
            sdk_version: "test".to_owned(),
            sdk_platform: String::new(),
            attributes: None,
            max_worker_concurrency: 1,
            ready: true,
            draining: false,
            last_heartbeat: Instant::now(),
            last_heartbeat_at: std::time::SystemTime::now(),
            local_in_flight: HashSet::from([request_id.clone(), other_request_id.clone()]),
            reported_in_flight: HashSet::from([request_id.clone()]),
            outgoing: mpsc::unbounded_channel().0,
        })
        .unwrap();
        {
            let mut state = pool.state.lock().unwrap();
            state.pending.insert(
                request_id,
                PendingWorkerRequest {
                    connection_id: connection_id.clone(),
                    account_id,
                    env_id,
                    app_id,
                    function_slug: "app-function".to_owned(),
                    step_id: None,
                    run_id: "run-app".to_owned(),
                    lease_id: "lease-app".to_owned(),
                    ack: Some(ack_tx),
                    response: response_tx,
                },
            );
            state.pending.insert(
                other_request_id,
                PendingWorkerRequest {
                    connection_id,
                    account_id,
                    env_id,
                    app_id: other_app_id,
                    function_slug: "other-function".to_owned(),
                    step_id: None,
                    run_id: "run-other".to_owned(),
                    lease_id: "lease-other".to_owned(),
                    ack: Some(other_ack_tx),
                    response: other_response_tx,
                },
            );
        }

        assert_eq!(pool.app_semaphore_level(account_id, app_id), Ok((1, 1)));
        assert_eq!(
            pool.app_semaphore_level(account_id, other_app_id),
            Ok((1, 1))
        );
        assert_eq!(
            pool.app_semaphore_level(account_id, Uuid::new_v4()),
            Ok((0, 0))
        );
    }
}
