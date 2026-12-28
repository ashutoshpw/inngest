//! Development Realtime token, publish, and WebSocket subscription routes.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use axum::{
    Router,
    body::Bytes,
    extract::{
        DefaultBodyLimit, Query, Request, State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use futures_util::StreamExt;
use jsonwebtoken::{Algorithm, DecodingKey, EncodingKey, Header, Validation, decode, encode};
use serde::{Deserialize, Serialize};
use serde_json::{Value, value::RawValue};
use tokio::sync::{mpsc, watch};
use uuid::Uuid;

const DEV_REALTIME_JWT_SECRET: &[u8] = b"dev-mode-is-not-secret";
const REALTIME_ISSUER: &str = "rt.inngest.com";
const REALTIME_TOKEN_TTL_SECONDS: i64 = 60;
const MAX_PUBLISH_BODY_BYTES: usize = 512 * 1024;
const SUBSCRIPTION_QUEUE_CAPACITY: usize = 64;
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(15);

type TopicKey = (Uuid, String, String, String);

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
struct RealtimeTopic {
    #[serde(default)]
    kind: String,
    #[serde(default)]
    env_id: Uuid,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    run_id: Option<String>,
    #[serde(default)]
    channel: String,
    #[serde(default)]
    name: String,
}

impl RealtimeTopic {
    fn key(&self) -> TopicKey {
        topic_key(self.env_id, &self.kind, &self.channel, &self.name)
    }
}

fn topic_key(env_id: Uuid, kind: &str, channel: &str, name: &str) -> TopicKey {
    // Go keys run topics by environment, xxhashed channel, and topic name.
    // Event topics are environment/name scoped and do not use channel.
    let channel = if kind == "run" {
        base36(xxhash_rust::xxh64::xxh64(channel.as_bytes(), 0))
    } else {
        String::new()
    };
    (env_id, kind.to_owned(), channel, name.to_owned())
}

fn base36(mut value: u64) -> String {
    if value == 0 {
        return "0".to_owned();
    }
    let mut digits = Vec::new();
    while value > 0 {
        let digit = (value % 36) as u8;
        digits.push(if digit < 10 {
            b'0' + digit
        } else {
            b'a' + (digit - 10)
        });
        value /= 36;
    }
    digits.reverse();
    String::from_utf8(digits).expect("base36 digits are ASCII")
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct RealtimeClaims {
    iss: String,
    sub: String,
    exp: i64,
    iat: i64,
    jti: String,
    env: Uuid,
    #[serde(default)]
    topics: Vec<RealtimeTopic>,
    #[serde(default)]
    publish: bool,
}

#[derive(Clone, Default)]
pub(crate) struct DevRealtimeHub {
    inner: Arc<Mutex<HubState>>,
}

#[derive(Default)]
struct HubState {
    subscribers: HashMap<String, HubSubscriber>,
    topics: HashMap<TopicKey, HashSet<String>>,
}

struct HubSubscriber {
    sender: mpsc::Sender<Vec<u8>>,
    closed: watch::Sender<bool>,
    topics: HashSet<TopicKey>,
}

impl DevRealtimeHub {
    fn subscribe(
        &self,
        id: &str,
        topics: &[RealtimeTopic],
        sender: mpsc::Sender<Vec<u8>>,
    ) -> Result<Option<watch::Receiver<bool>>, ()> {
        let keys = topics
            .iter()
            .map(RealtimeTopic::key)
            .collect::<HashSet<_>>();
        let mut state = self.inner.lock().map_err(|_| ())?;
        let close_receiver = if state.subscribers.contains_key(id) {
            None
        } else {
            let (closed, receiver) = watch::channel(false);
            state.subscribers.insert(
                id.to_owned(),
                HubSubscriber {
                    sender,
                    closed,
                    topics: HashSet::new(),
                },
            );
            Some(receiver)
        };
        let subscriber = state.subscribers.get_mut(id).ok_or(())?;
        let added = keys
            .into_iter()
            .filter(|key| subscriber.topics.insert(key.clone()))
            .collect::<Vec<_>>();
        for key in added {
            state.topics.entry(key).or_default().insert(id.to_owned());
        }
        Ok(close_receiver)
    }

    fn unsubscribe(&self, id: &str, topics: &[RealtimeTopic]) -> Result<(), ()> {
        let keys = topics
            .iter()
            .map(RealtimeTopic::key)
            .collect::<HashSet<_>>();
        let mut state = self.inner.lock().map_err(|_| ())?;
        for key in keys {
            let removed = state
                .subscribers
                .get_mut(id)
                .is_some_and(|subscriber| subscriber.topics.remove(&key));
            if removed {
                let empty = if let Some(subscribers) = state.topics.get_mut(&key) {
                    subscribers.remove(id);
                    subscribers.is_empty()
                } else {
                    false
                };
                if empty {
                    state.topics.remove(&key);
                }
            }
        }
        Ok(())
    }

    fn remove(&self, id: &str) {
        let Ok(mut state) = self.inner.lock() else {
            return;
        };
        if let Some(subscriber) = state.subscribers.remove(id) {
            let _ = subscriber.closed.send(true);
            for key in subscriber.topics {
                let empty = if let Some(subscribers) = state.topics.get_mut(&key) {
                    subscribers.remove(id);
                    subscribers.is_empty()
                } else {
                    false
                };
                if empty {
                    state.topics.remove(&key);
                }
            }
        }
    }

    fn publish(&self, key: TopicKey, message: Vec<u8>) {
        let Ok(state) = self.inner.lock() else {
            return;
        };
        let senders = state
            .topics
            .get(&key)
            .into_iter()
            .flatten()
            .filter_map(|id| {
                state
                    .subscribers
                    .get(id)
                    .map(|subscriber| (id.clone(), subscriber.sender.clone()))
            })
            .collect::<Vec<_>>();
        drop(state);

        let stale = senders
            .into_iter()
            .filter_map(|(id, sender)| sender.try_send(message.clone()).is_err().then_some(id))
            .collect::<HashSet<_>>();
        for id in stale {
            self.remove(&id);
        }
    }

    #[cfg(test)]
    fn subscriber_count(&self) -> usize {
        self.inner
            .lock()
            .map(|state| state.subscribers.len())
            .unwrap_or_default()
    }
}

#[derive(Default)]
struct PublishQuery {
    channel: Option<String>,
    topic: Option<String>,
    run_id: Option<String>,
    metadata: Option<String>,
}

fn parse_publish_query(query: &str) -> PublishQuery {
    let mut result = PublishQuery::default();
    for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
        let value = value.into_owned();
        match key.as_ref() {
            "channel" if result.channel.is_none() => result.channel = Some(value),
            "topic" if result.topic.is_none() => result.topic = Some(value),
            "run_id" if result.run_id.is_none() => result.run_id = Some(value),
            "metadata" if result.metadata.is_none() => result.metadata = Some(value),
            _ => {}
        }
    }
    result
}

#[derive(Serialize)]
struct RealtimeMessage<'a> {
    kind: &'static str,
    data: &'a RawValue,
    #[serde(skip_serializing_if = "Option::is_none")]
    metadata: Option<&'a RawValue>,
    created_at: String,
    channel: &'a str,
    env_id: Uuid,
    topic: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    run_id: Option<String>,
}

pub(crate) fn routes() -> Router<crate::AppState> {
    Router::new()
        .route(
            "/v1/realtime/token",
            post(create_token).layer(DefaultBodyLimit::max(1024 * 1024)),
        )
        .route(
            "/v1/realtime/connect",
            get(connect).layer(DefaultBodyLimit::disable()),
        )
        .route(
            "/v1/realtime/publish",
            // Go reads at most 512 KiB and ignores any trailing request bytes.
            post(publish).layer(DefaultBodyLimit::disable()),
        )
}

async fn create_token(State(state): State<crate::AppState>, body: Bytes) -> Response {
    if state.server_kind != crate::ServerKind::Dev {
        return api_error(StatusCode::NOT_FOUND, "Not found");
    }
    let mut topics = match serde_json::from_slice::<Vec<RealtimeTopic>>(&body) {
        Ok(topics) => topics,
        Err(_) => {
            return api_error(
                StatusCode::BAD_REQUEST,
                "Invalid request: must provide a list of topics",
            );
        }
    };
    for topic in &mut topics {
        if topic
            .run_id
            .as_deref()
            .is_some_and(|run_id| run_id.parse::<ulid::Ulid>().is_err())
        {
            return api_error(
                StatusCode::BAD_REQUEST,
                "Invalid request: run_id must be a ULID",
            );
        }
        topic.env_id = dev_env_id();
    }
    let now = unix_seconds();
    let claims = RealtimeClaims {
        iss: REALTIME_ISSUER.to_owned(),
        sub: dev_account_id().to_string(),
        exp: now + REALTIME_TOKEN_TTL_SECONDS,
        iat: now,
        jti: ulid::Ulid::new().to_string(),
        env: dev_env_id(),
        topics,
        publish: false,
    };
    match encode(
        &Header::new(Algorithm::HS256),
        &claims,
        &EncodingKey::from_secret(DEV_REALTIME_JWT_SECRET),
    ) {
        Ok(jwt) => (
            StatusCode::CREATED,
            crate::Json(serde_json::json!({"jwt": jwt})),
        )
            .into_response(),
        Err(_) => api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Error creating JWT. Please try again",
        ),
    }
}

#[derive(Deserialize)]
struct ConnectQuery {
    token: Option<String>,
}

async fn connect(
    State(state): State<crate::AppState>,
    Query(query): Query<ConnectQuery>,
    headers: HeaderMap,
    upgrade: WebSocketUpgrade,
) -> Response {
    if state.server_kind != crate::ServerKind::Dev {
        return api_error(StatusCode::NOT_FOUND, "Not found");
    }
    let token = query
        .token
        .or_else(|| bearer_token(&headers).map(str::to_owned));
    let Some(token) = token else {
        return api_error(StatusCode::UNAUTHORIZED, "Not authenticated");
    };
    let claims = match validate_token(&token) {
        Ok(claims) if claims.env == dev_env_id() => claims,
        _ => return api_error(StatusCode::UNAUTHORIZED, "Not authenticated"),
    };
    upgrade.on_upgrade(move |socket| run_socket(socket, state.realtime.clone(), claims))
}

async fn run_socket(mut socket: WebSocket, hub: DevRealtimeHub, claims: RealtimeClaims) {
    let subscription_id = ulid::Ulid::new().to_string();
    let (sender, mut receiver) = mpsc::channel(SUBSCRIPTION_QUEUE_CAPACITY);
    let _guard = SubscriptionGuard {
        hub: hub.clone(),
        id: subscription_id.clone(),
    };
    let Some(mut closed) = hub
        .subscribe(&subscription_id, &claims.topics, sender.clone())
        .ok()
        .flatten()
    else {
        let _ = socket
            .send(Message::Close(Some(axum::extract::ws::CloseFrame {
                code: 1011,
                reason: "subscription unavailable".into(),
            })))
            .await;
        return;
    };
    let mut keepalive = tokio::time::interval_at(
        tokio::time::Instant::now() + KEEPALIVE_INTERVAL,
        KEEPALIVE_INTERVAL,
    );

    loop {
        tokio::select! {
            changed = closed.changed() => {
                if changed.is_ok() && *closed.borrow() {
                    let _ = socket.send(Message::Close(Some(axum::extract::ws::CloseFrame {
                        code: 1013,
                        reason: "subscriber queue exceeded capacity".into(),
                    }))).await;
                }
                break;
            }
            _ = keepalive.tick() => {
                if socket.send(Message::Ping(Bytes::new())).await.is_err() { break; }
            }
            incoming = socket.recv() => {
                match incoming {
                    Some(Ok(Message::Text(text))) => handle_client_message(
                        &hub,
                        &subscription_id,
                        &sender,
                        text.as_str(),
                    ),
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                    Some(Ok(Message::Ping(payload))) => {
                        if socket.send(Message::Pong(payload)).await.is_err() { break; }
                    }
                    _ => {}
                }
            }
            outgoing = receiver.recv() => {
                let Some(message) = outgoing else { break };
                let Ok(message) = String::from_utf8(message) else { continue };
                if socket.send(Message::Text(message.into())).await.is_err() { break; }
            }
        }
    }
}

struct SubscriptionGuard {
    hub: DevRealtimeHub,
    id: String,
}

impl Drop for SubscriptionGuard {
    fn drop(&mut self) {
        self.hub.remove(&self.id);
    }
}

#[derive(Deserialize)]
struct ClientMessage {
    kind: String,
    data: Value,
}

fn handle_client_message(
    hub: &DevRealtimeHub,
    subscription_id: &str,
    sender: &mpsc::Sender<Vec<u8>>,
    message: &str,
) {
    let Ok(message) = serde_json::from_str::<ClientMessage>(message) else {
        return;
    };
    match message.kind.as_str() {
        "sub" => {
            let Some(token) = message.data.as_str() else {
                return;
            };
            if let Ok(claims) = validate_token(token)
                && claims.env == dev_env_id()
            {
                let _ = hub.subscribe(subscription_id, &claims.topics, sender.clone());
            }
        }
        "unsub" => {
            if let Ok(topics) = serde_json::from_value::<Vec<RealtimeTopic>>(message.data) {
                let _ = hub.unsubscribe(subscription_id, &topics);
            }
        }
        _ => {}
    }
}

async fn publish(State(state): State<crate::AppState>, request: Request) -> Response {
    if state.server_kind != crate::ServerKind::Dev {
        return api_error(StatusCode::NOT_FOUND, "Not found");
    }
    let claims = match bearer_token(request.headers()).and_then(|token| validate_token(token).ok())
    {
        Some(claims) if !claims.publish => {
            return api_error(StatusCode::UNAUTHORIZED, "Not authenticated for publishing");
        }
        Some(claims) => Some(claims),
        None => None,
    };
    let env_id = if let Some(claims) = claims {
        if claims.env != dev_env_id() {
            return api_error(StatusCode::UNAUTHORIZED, "Not authenticated");
        }
        claims.env
    } else if state.is_authorized(request.headers()) {
        dev_env_id()
    } else {
        return api_error(StatusCode::UNAUTHORIZED, "Not authenticated");
    };

    let query = parse_publish_query(request.uri().query().unwrap_or_default());
    let mut stream = request.into_body().into_data_stream();
    let mut body = Vec::with_capacity(MAX_PUBLISH_BODY_BYTES);
    while body.len() < MAX_PUBLISH_BODY_BYTES {
        let Some(chunk) = stream.next().await else {
            break;
        };
        let chunk = match chunk {
            Ok(chunk) => chunk,
            Err(_) => return api_error(StatusCode::BAD_REQUEST, "could not read request body"),
        };
        let remaining = MAX_PUBLISH_BODY_BYTES - body.len();
        body.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
    }
    let data = raw_json_or_string(&body);
    let metadata = if query.metadata.as_deref().unwrap_or_default().is_empty() {
        None
    } else {
        match RawValue::from_string(query.metadata.clone().unwrap_or_default()) {
            Ok(value) => Some(value),
            Err(_) => return api_error(StatusCode::BAD_REQUEST, "invalid metadata"),
        }
    };
    let created_at = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true);
    let run_id = query
        .run_id
        .as_deref()
        .unwrap_or_default()
        .parse::<ulid::Ulid>()
        .ok()
        .filter(|id| *id != ulid::Ulid::nil())
        .map(|id| id.to_string());
    let message = RealtimeMessage {
        kind: "data",
        data: &data,
        metadata: metadata.as_deref(),
        created_at,
        channel: query.channel.as_deref().unwrap_or_default(),
        env_id,
        topic: query.topic.as_deref().unwrap_or_default(),
        run_id,
    };
    let message = match serde_json::to_vec(&message) {
        Ok(message) => message,
        Err(_) => {
            return api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "could not encode message",
            );
        }
    };
    state.realtime.publish(
        topic_key(
            env_id,
            "run",
            query.channel.as_deref().unwrap_or_default(),
            query.topic.as_deref().unwrap_or_default(),
        ),
        message,
    );
    StatusCode::OK.into_response()
}

fn raw_json_or_string(body: &[u8]) -> Box<RawValue> {
    if serde_json::from_slice::<Value>(body).is_ok()
        && let Ok(raw) = RawValue::from_string(String::from_utf8_lossy(body).into_owned())
    {
        return raw;
    }
    let string = String::from_utf8_lossy(body).into_owned();
    RawValue::from_string(serde_json::to_string(&string).expect("string JSON is serializable"))
        .expect("serialized string is valid JSON")
}

fn validate_token(token: &str) -> Result<RealtimeClaims, String> {
    let mut validation = Validation::new(Algorithm::HS256);
    validation.set_issuer(&[REALTIME_ISSUER]);
    validation.required_spec_claims = HashSet::from(["exp".to_owned(), "iss".to_owned()]);
    validation.leeway = 0;
    let claims = decode::<RealtimeClaims>(
        token,
        &DecodingKey::from_secret(DEV_REALTIME_JWT_SECRET),
        &validation,
    )
    .map(|data| data.claims)
    .map_err(|_| "invalid realtime token".to_owned())?;
    if claims.iat > unix_seconds() {
        return Err("invalid realtime token".to_owned());
    }
    Ok(claims)
}

fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    let value = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    value
        .get(..7)
        .filter(|prefix| prefix.eq_ignore_ascii_case("bearer "))?;
    value.get(7..)
}

fn unix_seconds() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

fn dev_account_id() -> Uuid {
    Uuid::parse_str("00000000-0000-4000-a000-000000000000").expect("dev account ID is valid")
}

fn dev_env_id() -> Uuid {
    Uuid::parse_str("00000000-0000-4000-b000-000000000000").expect("dev environment ID is valid")
}

fn api_error(status: StatusCode, message: &str) -> Response {
    let body = serde_json::json!({"status": status.as_u16(), "message": message});
    (status, crate::Json(body)).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{body::Body, http::Request};
    use std::time::Duration;
    use tempfile::TempDir;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
    };
    use tower::ServiceExt;

    use crate::{
        AppState, Config, ServerKind,
        tests::{SIGNING_KEY, TestValkey, VALKEY_PASSWORD},
    };

    struct TestService {
        state: AppState,
        _valkey: TestValkey,
        _directory: TempDir,
    }

    impl TestService {
        async fn start() -> Self {
            let valkey = TestValkey::start().await;
            let directory = TempDir::new().unwrap();
            let state = AppState::open(&Config {
                listen_addr: "127.0.0.1:0".parse().unwrap(),
                sqlite_path: directory.path().join("realtime.sqlite"),
                server_kind: ServerKind::Dev,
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
    }

    fn topic() -> RealtimeTopic {
        RealtimeTopic {
            kind: "run".to_owned(),
            env_id: dev_env_id(),
            run_id: None,
            channel: "01ARZ3NDEKTSV4RRFFQ69G5FAV".to_owned(),
            name: "step-1".to_owned(),
        }
    }

    #[test]
    fn subscription_token_is_dev_scoped_and_expires_after_one_minute() {
        let now = unix_seconds();
        let claims = RealtimeClaims {
            iss: REALTIME_ISSUER.to_owned(),
            sub: dev_account_id().to_string(),
            exp: now + REALTIME_TOKEN_TTL_SECONDS,
            iat: now,
            jti: ulid::Ulid::new().to_string(),
            env: dev_env_id(),
            topics: vec![topic()],
            publish: false,
        };
        let jwt = encode(
            &Header::new(Algorithm::HS256),
            &claims,
            &EncodingKey::from_secret(DEV_REALTIME_JWT_SECRET),
        )
        .unwrap();
        let decoded = validate_token(&jwt).unwrap();
        assert_eq!(decoded.iss, REALTIME_ISSUER);
        assert_eq!(decoded.sub, dev_account_id().to_string());
        assert_eq!(decoded.env, dev_env_id());
        assert_eq!(decoded.exp - decoded.iat, 60);
        assert!(!decoded.publish);
        assert_eq!(decoded.topics[0].channel, topic().channel);
    }

    #[test]
    fn expired_and_future_issued_tokens_are_rejected() {
        let now = unix_seconds();
        for (iat, exp) in [(now - 61, now - 1), (now + 5, now + 65)] {
            let claims = RealtimeClaims {
                iss: REALTIME_ISSUER.to_owned(),
                sub: dev_account_id().to_string(),
                exp,
                iat,
                jti: ulid::Ulid::new().to_string(),
                env: dev_env_id(),
                topics: vec![topic()],
                publish: false,
            };
            let jwt = encode(
                &Header::new(Algorithm::HS256),
                &claims,
                &EncodingKey::from_secret(DEV_REALTIME_JWT_SECRET),
            )
            .unwrap();
            assert!(validate_token(&jwt).is_err());
        }
    }

    #[tokio::test]
    async fn dev_token_is_issued_without_http_signing_auth_and_publish_is_authenticated() {
        use axum::body::to_bytes;

        let service = TestService::start().await;
        let request = Request::builder()
            .method("POST")
            .uri("/v1/realtime/token")
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&vec![topic()]).unwrap()))
            .unwrap();
        let response = service.state.router().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
        let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
        let jwt = serde_json::from_slice::<Value>(&body).unwrap()["jwt"]
            .as_str()
            .unwrap()
            .to_owned();
        let claims = validate_token(&jwt).unwrap();
        assert_eq!(claims.topics[0].env_id, dev_env_id());

        for authorization in [None, Some(format!("Bearer {jwt}"))] {
            let mut request = Request::builder()
                .method("POST")
                .uri("/v1/realtime/publish?channel=run-1&topic=step-1")
                .body(Body::from("step output"))
                .unwrap();
            if let Some(authorization) = authorization {
                request
                    .headers_mut()
                    .insert(header::AUTHORIZATION, authorization.parse().unwrap());
            }
            let response = service.state.router().oneshot(request).await.unwrap();
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        }

        let request = Request::builder()
            .method("POST")
            .uri("/v1/realtime/publish?channel=run-1&topic=step-1")
            .header(header::AUTHORIZATION, format!("Bearer {SIGNING_KEY}"))
            .body(Body::from("step output"))
            .unwrap();
        assert_eq!(
            service
                .state
                .router()
                .oneshot(request)
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );

        let now = unix_seconds();
        let publisher = RealtimeClaims {
            iss: REALTIME_ISSUER.to_owned(),
            sub: dev_account_id().to_string(),
            exp: now + REALTIME_TOKEN_TTL_SECONDS,
            iat: now,
            jti: ulid::Ulid::new().to_string(),
            env: dev_env_id(),
            topics: Vec::new(),
            publish: true,
        };
        let publisher_jwt = encode(
            &Header::new(Algorithm::HS256),
            &publisher,
            &EncodingKey::from_secret(DEV_REALTIME_JWT_SECRET),
        )
        .unwrap();
        let request = Request::builder()
            .method("POST")
            .uri("/v1/realtime/publish?channel=run-1&topic=step-1")
            .header(header::AUTHORIZATION, format!("Bearer {publisher_jwt}"))
            .body(Body::from("step output"))
            .unwrap();
        assert_eq!(
            service
                .state
                .router()
                .oneshot(request)
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        service.state.close().await;
    }

    #[tokio::test]
    async fn publish_truncates_large_body_to_go_limit() {
        let service = TestService::start().await;
        let target = topic();
        let (sender, mut receiver) = mpsc::channel(SUBSCRIPTION_QUEUE_CAPACITY);
        let _closed = service
            .state
            .realtime
            .subscribe("body-limit", std::slice::from_ref(&target), sender)
            .unwrap()
            .unwrap();
        let body = vec![b'a'; MAX_PUBLISH_BODY_BYTES + 32];
        let request = Request::builder()
            .method("POST")
            .uri(format!(
                "/v1/realtime/publish?channel={}&topic={}",
                target.channel, target.name
            ))
            .header(header::AUTHORIZATION, format!("Bearer {SIGNING_KEY}"))
            .body(Body::from(body.clone()))
            .unwrap();
        let response = service.state.router().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let message = receiver.try_recv().unwrap();
        let message = serde_json::from_slice::<Value>(&message).unwrap();
        assert_eq!(
            message["data"].as_str().unwrap().as_bytes(),
            &body[..MAX_PUBLISH_BODY_BYTES]
        );
        service.state.realtime.remove("body-limit");
        service.state.close().await;
    }

    #[tokio::test]
    async fn websocket_receives_published_data_and_cleans_up_on_disconnect() {
        use base64::{Engine as _, engine::general_purpose::STANDARD};

        let service = TestService::start().await;
        let request = Request::builder()
            .method("POST")
            .uri("/v1/realtime/token")
            .body(Body::from(serde_json::to_vec(&vec![topic()]).unwrap()))
            .unwrap();
        let response = service.state.router().oneshot(request).await.unwrap();
        let body = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        let token = serde_json::from_slice::<Value>(&body).unwrap()["jwt"]
            .as_str()
            .unwrap()
            .to_owned();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let app = service.state.router();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut socket = TcpStream::connect(address).await.unwrap();
        let key = STANDARD.encode([7_u8; 16]);
        let request = format!(
            "GET /v1/realtime/connect?token={token} HTTP/1.1\r\nHost: {address}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n"
        );
        socket.write_all(request.as_bytes()).await.unwrap();
        let mut headers = Vec::new();
        while !headers.ends_with(b"\r\n\r\n") {
            let mut byte = [0; 1];
            socket.read_exact(&mut byte).await.unwrap();
            headers.push(byte[0]);
        }
        assert!(
            String::from_utf8(headers)
                .unwrap()
                .starts_with("HTTP/1.1 101")
        );

        let client = reqwest::Client::new();
        let response = client
            .post(format!(
                "http://{address}/v1/realtime/publish?channel={}&topic={}",
                topic().channel,
                topic().name
            ))
            .bearer_auth(SIGNING_KEY)
            .body("step 1 data")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);

        let payload = read_server_ws_text(&mut socket).await;
        let message = serde_json::from_slice::<Value>(&payload).unwrap();
        assert_eq!(message["kind"], "data");
        assert_eq!(message["data"], "step 1 data");
        assert_eq!(message["channel"], topic().channel);
        assert_eq!(message["topic"], topic().name);
        assert_eq!(message["env_id"], dev_env_id().to_string());

        drop(socket);
        tokio::time::timeout(Duration::from_secs(2), async {
            while service.state.realtime.subscriber_count() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("disconnect removes websocket subscriber");
        server.abort();
        service.state.close().await;
    }

    #[test]
    fn hub_uses_bounded_queues_and_removes_cancelled_or_slow_subscribers() {
        let hub = DevRealtimeHub::default();
        let topic = topic();
        let (sender, _receiver) = mpsc::channel(SUBSCRIPTION_QUEUE_CAPACITY);
        let closed = hub
            .subscribe("slow", std::slice::from_ref(&topic), sender)
            .unwrap()
            .unwrap();
        for _ in 0..=SUBSCRIPTION_QUEUE_CAPACITY {
            hub.publish(topic.key(), b"{}".to_vec());
        }
        assert_eq!(hub.subscriber_count(), 0);
        assert!(*closed.borrow(), "slow subscriber is signalled closed");

        let (sender, receiver) = mpsc::channel(SUBSCRIPTION_QUEUE_CAPACITY);
        let closed = hub
            .subscribe("cancelled", &[topic], sender)
            .unwrap()
            .unwrap();
        assert_eq!(hub.subscriber_count(), 1);
        drop(receiver);
        hub.remove("cancelled");
        assert_eq!(hub.subscriber_count(), 0);
        assert!(*closed.borrow());
    }

    #[test]
    fn websocket_subscribe_and_unsubscribe_use_live_socket_queue() {
        let hub = DevRealtimeHub::default();
        let initial_topic = topic();
        let next_topic = RealtimeTopic {
            name: "step-2".to_owned(),
            ..initial_topic.clone()
        };
        let (sender, mut receiver) = mpsc::channel(SUBSCRIPTION_QUEUE_CAPACITY);
        let _closed = hub
            .subscribe("socket", &[initial_topic], sender.clone())
            .unwrap()
            .unwrap();

        let now = unix_seconds();
        let claims = RealtimeClaims {
            iss: REALTIME_ISSUER.to_owned(),
            sub: dev_account_id().to_string(),
            exp: now + REALTIME_TOKEN_TTL_SECONDS,
            iat: now,
            jti: ulid::Ulid::new().to_string(),
            env: dev_env_id(),
            topics: vec![next_topic.clone()],
            publish: false,
        };
        let token = encode(
            &Header::new(Algorithm::HS256),
            &claims,
            &EncodingKey::from_secret(DEV_REALTIME_JWT_SECRET),
        )
        .unwrap();
        let subscribe = serde_json::json!({"kind":"sub","data":token}).to_string();
        handle_client_message(&hub, "socket", &sender, &subscribe);
        hub.publish(next_topic.key(), b"subscribed".to_vec());
        assert_eq!(receiver.try_recv().unwrap(), b"subscribed");

        let unsubscribe = serde_json::json!({"kind":"unsub","data":[next_topic]}).to_string();
        handle_client_message(&hub, "socket", &sender, &unsubscribe);
        hub.publish(
            topic_key(dev_env_id(), "run", &topic().channel, "step-2"),
            b"ignored".to_vec(),
        );
        assert!(receiver.try_recv().is_err());
        hub.remove("socket");
    }

    #[test]
    fn publish_body_keeps_valid_json_and_json_encodes_text() {
        assert_eq!(raw_json_or_string(br#"{"step":1}"#).get(), r#"{"step":1}"#);
        assert_eq!(raw_json_or_string(b"step 1 data").get(), r#""step 1 data""#);
    }

    async fn read_server_ws_text(socket: &mut TcpStream) -> Vec<u8> {
        let mut frame = [0; 2];
        socket.read_exact(&mut frame).await.unwrap();
        assert_eq!(frame[0] & 0x0f, 1, "expected a text frame");
        assert_eq!(frame[1] & 0x80, 0, "server frame must not be masked");
        let mut length = usize::from(frame[1] & 0x7f);
        if length == 126 {
            let mut extended = [0; 2];
            socket.read_exact(&mut extended).await.unwrap();
            length = usize::from(u16::from_be_bytes(extended));
        } else if length == 127 {
            let mut extended = [0; 8];
            socket.read_exact(&mut extended).await.unwrap();
            length = usize::try_from(u64::from_be_bytes(extended)).unwrap();
        }
        let mut payload = vec![0; length];
        socket.read_exact(&mut payload).await.unwrap();
        payload
    }
}
