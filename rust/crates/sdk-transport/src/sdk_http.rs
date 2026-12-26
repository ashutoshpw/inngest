// Go owners: pkg/execution/driver/httpdriver (request/response handling), pkg/execution/exechttp (signing).
use crate::retry::parse_retry_after_ms;
use crate::sdk_request::{
    InitialRequest, ReplayRequest, initial_request_body, replay_request_body,
};
use hmac::{Hmac, Mac};
use reqwest::{Client, Method, StatusCode, Url, header};
use semver::Version;
use sha2::Sha256;
use std::future::Future;
use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{net::lookup_host, time::Instant};

mod diagnostics;
pub use diagnostics::*;
use diagnostics::{CaptureMode, DetailedProgress, InternalFailure};

/// Go `consts.MaxSDKResponseBodySize` (4 MiB input plus 4 MiB output).
pub const MAX_SDK_RESPONSE_BODY_SIZE: usize = 8 * 1024 * 1024;
/// Go: consts.MaxFunctionTimeout.
const MAX_EXCHANGE: Duration = Duration::from_secs(2 * 60 * 60);
/// Go: exechttp.Transport TLSHandshakeTimeout.
const MAX_DEPENDENCY: Duration = Duration::from_secs(15);
/// Go: exechttp.MaxRedirects.
const MAX_REDIRECTS: usize = 60;
const MAX_DNS_ADDRESSES: usize = 64;

/// Which SDK addresses may be called (Go exechttp.SecureDialerOpts).
#[derive(Clone, Copy)]
pub enum AddressPolicy {
    /// Go's zero options: no private, NAT64 or Docker host addresses.
    PublicOnly,
    /// Public addresses and loopback only.
    AllowLoopback,
    /// Go's dev and self-hosted server (devserver.New): every address.
    AllowPrivate,
}

/// Absolute caller deadline includes construction, DNS, connect and body read.
/// A worker must shorten it to its remaining lease authority and cancel on loss.
#[derive(Clone, Copy)]
pub struct CallBudget {
    deadline: Instant,
    dependency_timeout: Duration,
}
impl CallBudget {
    pub fn new(deadline: Instant, dependency_timeout: Duration) -> Result<Self, SdkHttpError> {
        let budget = Self {
            deadline,
            dependency_timeout,
        };
        budget.validate()?;
        Ok(budget)
    }
    fn validate(&self) -> Result<(), SdkHttpError> {
        let remaining = self
            .deadline
            .checked_duration_since(Instant::now())
            .filter(|d| !d.is_zero())
            .ok_or(SdkHttpError::DeadlineExceeded)?;
        if remaining > MAX_EXCHANGE
            || self.dependency_timeout.is_zero()
            || self.dependency_timeout > MAX_DEPENDENCY
        {
            return Err(SdkHttpError::InvalidBudget);
        }
        Ok(())
    }
}

type HmacSha256 = Hmac<Sha256>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SdkHttpError {
    InvalidRequest,
    InvalidBudget,
    DeadlineExceeded,
    Cancelled,
    UnsupportedScheme,
    PrivateAddress,
    DnsFailure,
    ClientConfiguration,
    RequestFailed,
    ResponseTooLarge,
    UnsupportedContentEncoding,
    ResponseBodyFailed,
    InvalidStreamResponse,
}

impl std::fmt::Display for SdkHttpError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "SDK transport: {self:?}")
    }
}

impl std::error::Error for SdkHttpError {}

pub struct SdkHttpClient {
    address_policy: AddressPolicy,
}

pub struct InitialSdkCall<'a> {
    pub url: &'a str,
    pub signing_key: &'a [u8],
    /// HTTP step header comes from the incoming queue edge; SDK ctx.step_id
    /// continues to identify the registered function step.
    pub edge_step_id: &'a str,
    pub request: InitialRequest<'a>,
}

pub struct ReplaySdkCall<'a> {
    pub url: &'a str,
    pub signing_key: &'a [u8],
    pub edge_step_id: &'a str,
    pub request: ReplayRequest<'a>,
}

enum SdkCall<'a> {
    Initial(InitialSdkCall<'a>),
    Replay(ReplaySdkCall<'a>),
}

struct PreparedSdkRequest<'a> {
    raw_url: &'a str,
    signing_key: &'a [u8],
    account_id: &'a str,
    run_id: &'a str,
    request_version: i64,
    edge_step_id: &'a str,
    request_id: Option<&'a str>,
    generation_id: Option<u64>,
    job_id: Option<&'a str>,
    body: Vec<u8>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct SdkHttpResponse {
    pub status: u16,
    pub body: Vec<u8>,
    pub sdk_version: Option<String>,
    pub request_version: i64,
    pub is_sdk: bool,
    pub no_retry: bool,
    /// Raw header retained alongside parsed RetryAt for diagnostics and witnesses.
    pub retry_after: Option<String>,
    pub retry_at_ms: Option<i64>,
    pub content_type: Option<String>,
}

fn prepare_call(call: SdkCall<'_>) -> Result<PreparedSdkRequest<'_>, SdkHttpError> {
    Ok(match call {
        SdkCall::Initial(call) => PreparedSdkRequest {
            raw_url: call.url,
            signing_key: call.signing_key,
            account_id: call.request.account_id,
            run_id: call.request.run_id,
            request_version: -1,
            edge_step_id: call.edge_step_id,
            request_id: call.request.request_id,
            generation_id: call.request.generation_id,
            job_id: call.request.job_id,
            body: initial_request_body(call.request).map_err(|_| SdkHttpError::InvalidRequest)?,
        },
        SdkCall::Replay(call) => PreparedSdkRequest {
            raw_url: call.url,
            signing_key: call.signing_key,
            account_id: call.request.account_id,
            run_id: call.request.run_id,
            request_version: call.request.request_version,
            edge_step_id: call.edge_step_id,
            request_id: call.request.request_id,
            generation_id: call.request.generation_id,
            job_id: call.request.job_id,
            body: replay_request_body(call.request).map_err(|_| SdkHttpError::InvalidRequest)?,
        },
    })
}

trait HttpCallGate {
    fn check(&self, cx: &mut std::task::Context<'_>) -> Result<(), SdkHttpError>;
    fn configure_builder(&self, builder: reqwest::ClientBuilder) -> reqwest::ClientBuilder;
}
struct LegacyHttpGate;
impl HttpCallGate for LegacyHttpGate {
    fn check(&self, _: &mut std::task::Context<'_>) -> Result<(), SdkHttpError> {
        Ok(())
    }
    fn configure_builder(&self, builder: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
        builder
    }
}
fn gate_failure(code: SdkHttpError) -> InternalFailure {
    match code {
        SdkHttpError::Cancelled | SdkHttpError::DeadlineExceeded => InternalFailure::Stop(code),
        _ => code.into(),
    }
}

impl SdkHttpClient {
    pub fn new(address_policy: AddressPolicy) -> Self {
        Self { address_policy }
    }

    pub async fn execute_initial(
        &self,
        call: InitialSdkCall<'_>,
        budget: CallBudget,
        cancellation: impl Future<Output = ()>,
    ) -> Result<SdkHttpResponse, SdkHttpError> {
        self.with_budget(
            SdkCall::Initial(call),
            budget,
            cancellation,
            CaptureMode::Legacy,
        )
        .await
        .map_err(SdkCallFailure::into_legacy)
    }

    pub async fn execute_replay(
        &self,
        call: ReplaySdkCall<'_>,
        budget: CallBudget,
        cancellation: impl Future<Output = ()>,
    ) -> Result<SdkHttpResponse, SdkHttpError> {
        self.with_budget(
            SdkCall::Replay(call),
            budget,
            cancellation,
            CaptureMode::Legacy,
        )
        .await
        .map_err(SdkCallFailure::into_legacy)
    }

    /// Retains bounded, private diagnostics from this actual execution only.
    pub async fn execute_initial_detailed(
        &self,
        call: InitialSdkCall<'_>,
        budget: CallBudget,
        cancellation: impl Future<Output = ()>,
    ) -> Result<SdkHttpResponse, SdkCallFailure> {
        self.with_budget(
            SdkCall::Initial(call),
            budget,
            cancellation,
            CaptureMode::Detailed,
        )
        .await
    }

    /// Uses the same replay preparation, transport and absolute budget as the legacy method.
    pub async fn execute_replay_detailed(
        &self,
        call: ReplaySdkCall<'_>,
        budget: CallBudget,
        cancellation: impl Future<Output = ()>,
    ) -> Result<SdkHttpResponse, SdkCallFailure> {
        self.with_budget(
            SdkCall::Replay(call),
            budget,
            cancellation,
            CaptureMode::Detailed,
        )
        .await
    }

    async fn with_budget(
        &self,
        call: SdkCall<'_>,
        budget: CallBudget,
        cancellation: impl Future<Output = ()>,
        mode: CaptureMode,
    ) -> Result<SdkHttpResponse, SdkCallFailure> {
        budget
            .validate()
            .map_err(|code| SdkCallFailure::finish(code.into(), None))?;
        let mut progress = match mode {
            CaptureMode::Legacy => None,
            CaptureMode::Detailed => Some(Box::new(DetailedProgress::new())),
        };
        // The operation and its borrowed body are destroyed before a stop snapshot.
        let result = {
            let operation = async {
                let request = prepare_call(call)?;
                self.execute_body(request, budget, &mut progress).await
            };
            tokio::select! {
                biased;
                _ = cancellation => Err(InternalFailure::Stop(SdkHttpError::Cancelled)),
                _ = tokio::time::sleep_until(budget.deadline) => Err(InternalFailure::Stop(SdkHttpError::DeadlineExceeded)),
                result = operation => result,
            }
        };
        result.map_err(|failure| SdkCallFailure::finish(failure, progress))
    }

    fn prepare_http_target(
        &self,
        request: &PreparedSdkRequest<'_>,
        progress: &mut Option<Box<DetailedProgress>>,
    ) -> Result<Url, SdkHttpError> {
        if request.raw_url.len() > 8192
            || request.edge_step_id.len() > 1024
            || request.signing_key.len() > 4096
        {
            return Err(SdkHttpError::InvalidRequest);
        }
        let url = prepare_url(request.raw_url, request.edge_step_id)?;
        if let Some(p) = progress.as_deref_mut() {
            p.prepared(&url, request);
        }
        Ok(url)
    }

    async fn execute_body(
        &self,
        request: PreparedSdkRequest<'_>,
        budget: CallBudget,
        progress: &mut Option<Box<DetailedProgress>>,
    ) -> Result<SdkHttpResponse, InternalFailure> {
        let url = self.prepare_http_target(&request, progress)?;
        let resolved = self.resolve_and_validate(&url, budget).await?;
        budget.validate()?;
        self.execute_resolved_body(request, url, resolved, budget, progress, LegacyHttpGate)
            .await
    }

    async fn execute_resolved_body<G: HttpCallGate>(
        &self,
        request: PreparedSdkRequest<'_>,
        url: Url,
        resolved: Option<(String, Vec<SocketAddr>)>,
        budget: CallBudget,
        progress: &mut Option<Box<DetailedProgress>>,
        gate: G,
    ) -> Result<SdkHttpResponse, InternalFailure> {
        std::future::poll_fn(|cx| std::task::Poll::Ready(gate.check(cx)))
            .await
            .map_err(gate_failure)?;
        let PreparedSdkRequest {
            raw_url: _,
            signing_key,
            account_id,
            run_id,
            request_version,
            edge_step_id,
            request_id,
            generation_id,
            job_id,
            body,
        } = request;
        let signature = if signing_key.is_empty() {
            None
        } else {
            Some(sign(signing_key, &body)?)
        };
        // Built once: a redirect resends every header, signature included.
        let request_version = request_version.to_string();
        let generation_id = generation_id
            .filter(|value| *value > 0)
            .map(|value| value.to_string());
        let mut outgoing = header::HeaderMap::new();
        for (name, value) in [
            ("content-type", Some("application/json")),
            ("user-agent", Some("Inngest")),
            // Go's transport asks for gzip only; brotli is still decoded.
            ("accept-encoding", Some("gzip")),
            ("account-id", Some(account_id)),
            ("x-run-id", Some(run_id)),
            ("x-inngest-req-version", Some(request_version.as_str())),
            ("x-inngest-step-id", Some(edge_step_id)),
            ("connection", Some("close")),
            ("x-inngest-signature", signature.as_deref()),
            ("x-request-id", request_id.filter(|value| !value.is_empty())),
            ("x-inngest-generation-id", generation_id.as_deref()),
            ("x-inngest-job-id", job_id.filter(|value| !value.is_empty())),
        ] {
            if let Some(value) = value {
                let value = header::HeaderValue::from_bytes(value.as_bytes())
                    .map_err(|_| SdkHttpError::ClientConfiguration)?;
                outgoing.insert(name, value);
            }
        }
        let body = bytes::Bytes::from(body);

        let mut target = url.clone();
        let mut resolved = resolved;
        let mut method = Method::POST;
        let mut redirects = 0;
        let mut response = loop {
            let builder = Client::builder()
                .no_proxy()
                // Followed below: Go rewrites each redirected request.
                .redirect(reqwest::redirect::Policy::none())
                .retry(reqwest::retry::never())
                .connect_timeout(budget.dependency_timeout)
                .timeout(budget.deadline.saturating_duration_since(Instant::now()))
                .pool_max_idle_per_host(0)
                .gzip(true)
                .brotli(true);
            let mut builder = gate.configure_builder(builder);
            if let Some((host, addresses)) = resolved.take() {
                builder = builder.resolve_to_addrs(&host, &addresses);
            }
            let client = builder
                .build()
                .map_err(|_| SdkHttpError::ClientConfiguration)?;

            std::future::poll_fn(|cx| std::task::Poll::Ready(gate.check(cx)))
                .await
                .map_err(gate_failure)?;
            let response = client
                .request(method.clone(), target.clone())
                .headers(outgoing.clone())
                .body(body.clone())
                .send()
                .await;
            std::future::poll_fn(|cx| std::task::Poll::Ready(gate.check(cx)))
                .await
                .map_err(gate_failure)?;
            let response = response.map_err(|error| {
                InternalFailure::engine(
                    progress,
                    SdkHttpError::RequestFailed,
                    ErrorSite::SendAwait,
                    error,
                )
            })?;
            let Some((next, next_method)) = redirect(&url, &target, &method, &response)? else {
                break response;
            };
            if redirects == MAX_REDIRECTS {
                return Err(SdkHttpError::RequestFailed.into());
            }
            redirects += 1;
            // Every hop passes the same address policy (Go: SecureDialer).
            resolved = self.resolve_and_validate(&next, budget).await?;
            // Go: refererForURL.
            outgoing.remove(header::REFERER);
            if !(target.scheme() == "https" && next.scheme() == "http") {
                let mut referer = target.clone();
                let _ = referer.set_username("");
                let _ = referer.set_password(None);
                if let Ok(value) = header::HeaderValue::from_str(referer.as_str()) {
                    outgoing.insert(header::REFERER, value);
                }
            }
            (target, method) = (next, next_method);
        };
        if let Some(p) = progress.as_deref_mut() {
            p.head(&response);
        }
        let mut status = response.status();
        let mut headers = response.headers().clone();
        if response
            .headers()
            .get(header::CONTENT_ENCODING)
            .is_some_and(|value| !value.as_bytes().is_empty())
        {
            return Err(SdkHttpError::UnsupportedContentEncoding.into());
        }

        let mut bytes = Vec::new();
        loop {
            if let Some(p) = progress.as_deref_mut() {
                p.body_await();
            }
            let chunk = response.chunk().await;
            std::future::poll_fn(|cx| std::task::Poll::Ready(gate.check(cx)))
                .await
                .map_err(gate_failure)?;
            let chunk = match chunk {
                Ok(Some(chunk)) => chunk,
                Ok(None) => break,
                Err(error) => {
                    if let Some(p) = progress.as_deref_mut() {
                        p.retain_prefix(bytes);
                    }
                    return Err(InternalFailure::engine(
                        progress,
                        SdkHttpError::ResponseBodyFailed,
                        ErrorSite::BodyAwait,
                        error,
                    ));
                }
            };
            if bytes.len().saturating_add(chunk.len()) > MAX_SDK_RESPONSE_BODY_SIZE {
                if let Some(p) = progress.as_deref_mut() {
                    p.body_limit(bytes.len(), chunk.len());
                    p.retain_prefix(bytes);
                }
                return Err(InternalFailure::BodyLimit);
            }
            bytes.extend_from_slice(&chunk);
            if let Some(p) = progress.as_deref_mut() {
                p.accepted(bytes.len());
            }
        }
        if let Some(p) = progress.as_deref_mut() {
            p.body_complete();
        }

        // Go SDKs use HTTP 201 to carry the real status/body/headers in a
        // JSON envelope. Resolve that transport metadata before retry policy.
        let normalized = (|| -> Result<Option<Vec<u8>>, SdkHttpError> {
            if status == StatusCode::CREATED {
                let stream: StreamEnvelope = serde_json::from_slice(&bytes)
                    .map_err(|_| SdkHttpError::InvalidStreamResponse)?;
                if stream.error.is_some() {
                    return Err(SdkHttpError::InvalidStreamResponse);
                }
                status = StatusCode::from_u16(stream.status)
                    .map_err(|_| SdkHttpError::InvalidStreamResponse)?;
                let normalized_body = match stream.body {
                    None => Vec::new(),
                    Some(raw) if raw.get().starts_with('"') => {
                        serde_json::from_str::<String>(raw.get())
                            .map_err(|_| SdkHttpError::InvalidStreamResponse)?
                            .into_bytes()
                    }
                    Some(raw) => raw.get().as_bytes().to_vec(),
                };
                for (key, value) in stream.headers.unwrap_or_default() {
                    let key = header::HeaderName::from_bytes(key.as_bytes())
                        .map_err(|_| SdkHttpError::InvalidStreamResponse)?;
                    let value = header::HeaderValue::from_str(&value)
                        .map_err(|_| SdkHttpError::InvalidStreamResponse)?;
                    headers.insert(key, value);
                }
                return Ok(Some(normalized_body));
            }
            Ok(None)
        })();
        std::future::poll_fn(|cx| std::task::Poll::Ready(gate.check(cx)))
            .await
            .map_err(gate_failure)?;
        match normalized {
            Ok(Some(body)) => bytes = body,
            Ok(None) => {}
            Err(code) => {
                if let Some(p) = progress.as_deref_mut() {
                    p.retain_prefix(bytes);
                }
                return Err(code.into());
            }
        }
        let sdk_version = header_string(&headers, "x-inngest-sdk");
        let is_sdk = sdk_version
            .as_deref()
            .is_some_and(|value| !value.is_empty());
        let response_version = header_string(&headers, "x-inngest-req-version")
            .and_then(|value| value.parse::<i64>().ok())
            .unwrap_or(0);
        let retry_after = header_string(&headers, header::RETRY_AFTER.as_str());
        let content_type = header_string(&headers, header::CONTENT_TYPE.as_str());
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()
            .and_then(|time| i64::try_from(time.as_millis()).ok());
        let retry_at_ms = retry_after
            .as_deref()
            .zip(now_ms)
            .and_then(|(value, now)| parse_retry_after_ms(value, now));
        let no_retry = !should_retry(
            status,
            header_string(&headers, "x-inngest-no-retry").as_deref(),
            sdk_version.as_deref(),
        );
        std::future::poll_fn(|cx| std::task::Poll::Ready(gate.check(cx)))
            .await
            .map_err(gate_failure)?;
        Ok(SdkHttpResponse {
            status: status.as_u16(),
            body: bytes,
            sdk_version,
            request_version: response_version,
            is_sdk,
            no_retry,
            retry_after,
            retry_at_ms,
            content_type,
        })
    }

    fn checked_resolution_target<'u>(
        &self,
        url: &'u Url,
    ) -> Result<(url::Host<&'u str>, u16), SdkHttpError> {
        let host = url.host().ok_or(SdkHttpError::InvalidRequest)?;
        // As Go's client: userinfo is sent as basic auth (reqwest moves it to
        // the Authorization header) and a fragment is not transmitted.
        let port = url
            .port_or_known_default()
            .ok_or(SdkHttpError::InvalidRequest)?;
        if let url::Host::Domain(host) = host
            && ((host.eq_ignore_ascii_case("host.docker.internal")
                && !matches!(self.address_policy, AddressPolicy::AllowPrivate))
                || (matches!(self.address_policy, AddressPolicy::PublicOnly)
                    && matches!(
                        host.trim_end_matches('.'),
                        "localhost" | "localhost.localdomain"
                    )))
        {
            return Err(SdkHttpError::PrivateAddress);
        }
        Ok((host, port))
    }

    async fn resolve_and_validate(
        &self,
        url: &Url,
        budget: CallBudget,
    ) -> Result<Option<(String, Vec<SocketAddr>)>, SdkHttpError> {
        let (host, port) = self.checked_resolution_target(url)?;
        let (name, addresses) = match host {
            url::Host::Ipv4(ip) => (None, vec![SocketAddr::new(ip.into(), 0)]),
            url::Host::Ipv6(ip) => (None, vec![SocketAddr::new(ip.into(), 0)]),
            url::Host::Domain(host) => {
                let addresses =
                    tokio::time::timeout(budget.dependency_timeout, lookup_host((host, port)))
                        .await
                        .map_err(|_| SdkHttpError::DnsFailure)?
                        .map_err(|_| SdkHttpError::DnsFailure)?
                        .take(MAX_DNS_ADDRESSES + 1)
                        .map(|address| SocketAddr::new(address.ip(), 0))
                        .collect::<Vec<_>>();
                (Some(host.to_owned()), addresses)
            }
        };
        self.validate_resolved_set(name, addresses)
    }

    fn validate_resolved_set(
        &self,
        name: Option<String>,
        addresses: Vec<SocketAddr>,
    ) -> Result<Option<(String, Vec<SocketAddr>)>, SdkHttpError> {
        if addresses.is_empty() || addresses.len() > MAX_DNS_ADDRESSES {
            return Err(SdkHttpError::DnsFailure);
        }
        if addresses.iter().any(|address| {
            let ip = address.ip();
            let loopback = match ip {
                IpAddr::V4(ip) => ip.is_loopback(),
                IpAddr::V6(ip) => {
                    ip.is_loopback() || ip.to_ipv4_mapped().is_some_and(|ip| ip.is_loopback())
                }
            };
            match self.address_policy {
                AddressPolicy::AllowPrivate => false,
                AddressPolicy::AllowLoopback => is_private_ip(ip) && !loopback,
                AddressPolicy::PublicOnly => is_private_ip(ip),
            }
        }) {
            return Err(SdkHttpError::PrivateAddress);
        }
        // For domains this replaces the connector resolver with exactly the
        // validated result, preventing a second lookup from rebinding the host.
        Ok(name.map(|host| (host, addresses)))
    }
}

#[derive(serde::Deserialize)]
struct StreamEnvelope {
    #[serde(default)]
    error: Option<String>,
    #[serde(default)]
    status: u16,
    #[serde(default, deserialize_with = "raw_stream_body")]
    body: Option<Box<serde_json::value::RawValue>>,
    #[serde(default)]
    headers: Option<std::collections::BTreeMap<String, String>>,
}

fn raw_stream_body<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Box<serde_json::value::RawValue>>, D::Error> {
    use serde::Deserialize;
    Box::<serde_json::value::RawValue>::deserialize(deserializer).map(Some)
}

fn prepare_url(raw: &str, step_id: &str) -> Result<Url, SdkHttpError> {
    let mut url = Url::parse(raw).map_err(|_| SdkHttpError::InvalidRequest)?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(SdkHttpError::UnsupportedScheme);
    }
    if step_id.is_empty() {
        return Err(SdkHttpError::InvalidRequest);
    }
    let mut pairs = parse_go_query(url.query());
    pairs.insert(b"stepId".to_vec(), vec![step_id.as_bytes().to_vec()]);
    set_go_query(&mut url, pairs);
    Ok(url)
}

type QueryPairs = std::collections::BTreeMap<Vec<u8>, Vec<Vec<u8>>>;

/// Go's driver ignores ParseQuery errors but retains valid fields. Work on
/// bytes: Go strings can hold invalid UTF-8, unlike query_pairs' lossy decoder.
fn parse_go_query(query: Option<&str>) -> QueryPairs {
    let mut pairs = QueryPairs::new();
    for field in query.unwrap_or_default().split('&') {
        if field.is_empty() || field.contains(';') {
            continue;
        }
        let (key, value) = field.split_once('=').unwrap_or((field, ""));
        if let (Some(key), Some(value)) = (decode_go_query(key), decode_go_query(value)) {
            pairs.entry(key).or_default().push(value);
        }
    }
    pairs
}

/// Go: url.Values.Encode.
fn set_go_query(url: &mut Url, pairs: QueryPairs) {
    let mut query = String::new();
    for (key, values) in pairs {
        for value in values {
            if !query.is_empty() {
                query.push('&');
            }
            encode_go_query(&mut query, &key);
            query.push('=');
            encode_go_query(&mut query, &value);
        }
    }
    url.set_query(Some(query.as_str()).filter(|query| !query.is_empty()));
}

/// The request Go's client and exechttp.CheckRedirect send next: the original
/// query parameters override the target's, 301, 302 and 303 become a GET, and
/// the body is sent again either way.
fn redirect(
    original: &Url,
    current: &Url,
    method: &Method,
    response: &reqwest::Response,
) -> Result<Option<(Url, Method)>, SdkHttpError> {
    let status = response.status().as_u16();
    if !matches!(status, 301 | 302 | 303 | 307 | 308) {
        return Ok(None);
    }
    let Some(location) = response
        .headers()
        .get(header::LOCATION)
        .filter(|value| !value.is_empty())
    else {
        // Go returns a 307 or 308 without a Location as the response.
        return match status {
            307 | 308 => Ok(None),
            _ => Err(SdkHttpError::RequestFailed),
        };
    };
    let mut next = location
        .to_str()
        .ok()
        .and_then(|location| current.join(location).ok())
        .filter(|next| matches!(next.scheme(), "http" | "https"))
        .ok_or(SdkHttpError::RequestFailed)?;
    let mut pairs = parse_go_query(next.query());
    for (key, mut values) in parse_go_query(original.query()) {
        values.truncate(1);
        pairs.insert(key, values);
    }
    set_go_query(&mut next, pairs);
    let method = if status < 307 && *method != Method::HEAD {
        Method::GET
    } else {
        method.clone()
    };
    Ok(Some((next, method)))
}

fn decode_go_query(value: &str) -> Option<Vec<u8>> {
    let mut decoded = Vec::with_capacity(value.len());
    let mut bytes = value.bytes();
    while let Some(byte) = bytes.next() {
        decoded.push(match byte {
            b'+' => b' ',
            b'%' => {
                let high = char::from(bytes.next()?).to_digit(16)?;
                let low = char::from(bytes.next()?).to_digit(16)?;
                (high * 16 + low) as u8
            }
            byte => byte,
        });
    }
    Some(decoded)
}

fn encode_go_query(encoded: &mut String, value: &[u8]) {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    for &byte in value {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                encoded.push(char::from(byte));
            }
            b' ' => encoded.push('+'),
            _ => {
                encoded.push('%');
                encoded.push(char::from(HEX[usize::from(byte >> 4)]));
                encoded.push(char::from(HEX[usize::from(byte & 15)]));
            }
        }
    }
}

/// The `x-inngest-signature` of a request body (Go `inngestgo.Sign`, over an
/// already canonical body).
pub fn sign(key: &[u8], body: &[u8]) -> Result<String, SdkHttpError> {
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| SdkHttpError::InvalidRequest)?
        .as_secs()
        .to_string();
    let mut mac = HmacSha256::new_from_slice(key).map_err(|_| SdkHttpError::InvalidRequest)?;
    mac.update(body);
    mac.update(timestamp.as_bytes());
    let digest = mac.finalize().into_bytes();
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write;
        write!(&mut hex, "{byte:02x}").map_err(|_| SdkHttpError::InvalidRequest)?;
    }
    Ok(format!("t={timestamp}&s={hex}"))
}

fn header_string(headers: &header::HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned)
}

fn should_retry(
    status: StatusCode,
    no_retry_header: Option<&str>,
    sdk_version: Option<&str>,
) -> bool {
    if let Some(value) = no_retry_header.filter(|value| !value.is_empty()) {
        return value != "true";
    }
    if !(400..=499).contains(&status.as_u16()) {
        return true;
    }
    let Some((language, version)) = sdk_version.and_then(|sdk| sdk.split_once(':')) else {
        return true;
    };
    let Some(version) = version.strip_prefix('v') else {
        return true;
    };
    let normalized;
    let version = if !version.contains(['-', '+']) && version.split('.').count() < 3 {
        normalized = match version.split('.').count() {
            1 => format!("{version}.0.0"),
            _ => format!("{version}.0"),
        };
        normalized.as_str()
    } else {
        version
    };
    let Ok(version) = Version::parse(version) else {
        return true;
    };
    if language == "inngest-js"
        && ((version.major == 2 && version < Version::new(2, 4, 1))
            || (version.major == 1 && version < Version::new(1, 10, 1)))
    {
        return false;
    }
    true
}

fn is_private_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            ip.is_private()
                || ip.is_loopback()
                || ip.is_unspecified()
                || ip.is_link_local()
                || ip.is_multicast()
                || ip == Ipv4Addr::BROADCAST
        }
        IpAddr::V6(ip) => {
            if let Some(mapped) = ip.to_ipv4_mapped() {
                return is_private_ip(IpAddr::V4(mapped));
            }
            ip.is_loopback()
                || ip.is_unspecified()
                || ip.is_unicast_link_local()
                || ip.is_unique_local()
                || ip.is_multicast()
                || ipv6_prefix(ip, "fec0::", 10)
                || ipv6_prefix(ip, "64:ff9b::", 96)
                || ipv6_prefix(ip, "2001:db8::", 32)
                || ipv6_prefix(ip, "2001:db8:aaaa::", 48)
        }
    }
}

fn ipv6_prefix(ip: Ipv6Addr, network: &str, bits: u32) -> bool {
    let Ok(IpAddr::V6(network)) = network.parse::<IpAddr>() else {
        return false;
    };
    let mask = if bits == 0 {
        0
    } else {
        u128::MAX << (128 - bits)
    };
    u128::from(ip) & mask == u128::from(network) & mask
}
