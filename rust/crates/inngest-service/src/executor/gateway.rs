//! Direct executor HTTP boundary for Gateway and AIGateway opcodes.
//!
//! Requests and credentials remain in memory. Errors returned to the run state
//! deliberately omit URLs, headers, and underlying transport text so provider
//! credentials cannot escape through logs or persisted user errors.

use reqwest::{Client, Method, StatusCode, Url, header};
use sdk_transport::sdk_http::AddressPolicy;
use sdk_transport::sdk_response::{GeneratorOpcode, UserError};
use serde::Deserialize;
use serde_json::value::RawValue;
use std::{
    collections::BTreeMap,
    net::{IpAddr, Ipv6Addr, SocketAddr},
    time::Duration,
};
use tokio::{net::lookup_host, time::Instant};

pub const MAX_GATEWAY_REQUEST_BYTES: usize = sdk_transport::sdk_http::MAX_SDK_RESPONSE_BODY_SIZE;
pub const MAX_GATEWAY_RESPONSE_BYTES: usize = sdk_transport::sdk_http::MAX_SDK_RESPONSE_BODY_SIZE;
pub const DIRECT_GATEWAY_REQUEST_CANCELLED: &str = "direct gateway request cancelled";
const MAX_REDIRECTS: usize = 60;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const CALL_TIMEOUT: Duration = Duration::from_secs(2 * 60 * 60);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GatewayKind {
    Gateway,
    AiGateway,
}

/// A provider request. This type intentionally does not implement `Debug`:
/// AI requests may carry API keys in either headers or the URL query.
pub struct GatewayRequest {
    pub kind: GatewayKind,
    pub method: String,
    pub url: String,
    pub headers: BTreeMap<String, String>,
    pub body: Vec<u8>,
    pub auth_key: Option<String>,
    pub format: Option<String>,
}

pub struct GatewayResponse {
    pub status: u16,
    pub headers: BTreeMap<String, String>,
    pub body: Vec<u8>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GatewayTransportError {
    InvalidRequest,
    RequestTooLarge,
    UnsupportedScheme,
    AddressDenied,
    DnsFailure,
    RequestFailed,
    ResponseTooLarge,
    ResponseBodyFailed,
    TooManyRedirects,
    CredentialRedirect,
    DeadlineExceeded,
    Cancelled,
    Unavailable,
}

impl std::fmt::Display for GatewayTransportError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::InvalidRequest => "invalid gateway request",
            Self::RequestTooLarge => "gateway request exceeded the size limit",
            Self::UnsupportedScheme => "gateway URL must use HTTP or HTTPS",
            Self::AddressDenied => "gateway URL resolved to a disallowed address",
            Self::DnsFailure => "gateway host could not be resolved",
            Self::RequestFailed => "gateway request failed",
            Self::ResponseTooLarge => "gateway response exceeded the size limit",
            Self::ResponseBodyFailed => "gateway response body could not be read",
            Self::TooManyRedirects => "gateway request exceeded the redirect limit",
            Self::CredentialRedirect => {
                "gateway redirect would forward credentials to another host"
            }
            Self::DeadlineExceeded => "gateway request exceeded its time limit",
            Self::Cancelled => "gateway request was cancelled",
            Self::Unavailable => "gateway transport is not configured",
        })
    }
}

impl std::error::Error for GatewayTransportError {}

/// An injected HTTP boundary. The cancellation future is polled during both
/// response-header and response-body reads; dropping a queue lease therefore
/// drops the provider socket as well.
#[allow(async_fn_in_trait)]
pub trait GatewayClient: Send + Sync {
    async fn send(&self, request: GatewayRequest)
    -> Result<GatewayResponse, GatewayTransportError>;
}

pub struct UnavailableGatewayClient;

impl GatewayClient for UnavailableGatewayClient {
    async fn send(
        &self,
        _request: GatewayRequest,
    ) -> Result<GatewayResponse, GatewayTransportError> {
        Err(GatewayTransportError::Unavailable)
    }
}

#[derive(Clone, Copy)]
pub struct ReqwestGatewayClient {
    address_policy: AddressPolicy,
}

impl ReqwestGatewayClient {
    pub fn new(address_policy: AddressPolicy) -> Self {
        Self { address_policy }
    }
}

impl GatewayClient for ReqwestGatewayClient {
    async fn send(
        &self,
        request: GatewayRequest,
    ) -> Result<GatewayResponse, GatewayTransportError> {
        if request.body.len() > MAX_GATEWAY_REQUEST_BYTES {
            return Err(GatewayTransportError::RequestTooLarge);
        }
        let method = Method::from_bytes(request.method.as_bytes())
            .map_err(|_| GatewayTransportError::InvalidRequest)?;
        if !matches!(
            method.as_str(),
            "GET" | "HEAD" | "POST" | "PUT" | "PATCH" | "DELETE" | "CONNECT" | "OPTIONS" | "TRACE"
        ) {
            return Err(GatewayTransportError::InvalidRequest);
        }
        let mut url = safe_url(&request.url)?;
        let mut headers = header::HeaderMap::new();
        if request.kind == GatewayKind::AiGateway {
            apply_ai_auth(&request, &mut url, &mut headers)?;
        }
        for (name, value) in &request.headers {
            let name = header::HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| GatewayTransportError::InvalidRequest)?;
            let value = header::HeaderValue::from_str(&value)
                .map_err(|_| GatewayTransportError::InvalidRequest)?;
            headers.append(name, value);
        }

        let credentialed = request.auth_key.as_ref().is_some_and(|key| !key.is_empty())
            || url.query().is_some()
            || headers.keys().any(is_sensitive_header);
        let deadline = Instant::now() + CALL_TIMEOUT;
        let mut body = request.body;
        let mut method = method;

        for redirect_count in 0..=MAX_REDIRECTS {
            let remaining = deadline
                .checked_duration_since(Instant::now())
                .filter(|remaining| !remaining.is_zero())
                .ok_or(GatewayTransportError::DeadlineExceeded)?;
            let addresses =
                resolve_and_check(&url, self.address_policy, remaining.min(CONNECT_TIMEOUT))
                    .await?;
            let host = url
                .host_str()
                .ok_or(GatewayTransportError::InvalidRequest)?
                .to_owned();
            let client = Client::builder()
                .connect_timeout(CONNECT_TIMEOUT)
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .resolve_to_addrs(&host, &addresses)
                .build()
                .map_err(|_| GatewayTransportError::RequestFailed)?;
            let remaining = deadline
                .checked_duration_since(Instant::now())
                .filter(|remaining| !remaining.is_zero())
                .ok_or(GatewayTransportError::DeadlineExceeded)?;
            let mut builder = client
                .request(method.clone(), url.clone())
                .headers(headers.clone())
                .timeout(remaining);
            if !body.is_empty() {
                builder = builder.body(body.clone());
            }
            let response = builder
                .send()
                .await
                .map_err(|_| GatewayTransportError::RequestFailed)?;

            if is_redirect(response.status())
                && let Some(location) = response.headers().get(header::LOCATION)
            {
                if redirect_count == MAX_REDIRECTS {
                    return Err(GatewayTransportError::TooManyRedirects);
                }
                let location = location
                    .to_str()
                    .map_err(|_| GatewayTransportError::InvalidRequest)?;
                let next_url = url
                    .join(location)
                    .map_err(|_| GatewayTransportError::InvalidRequest)?;
                if credentialed && url.origin() != next_url.origin() {
                    return Err(GatewayTransportError::CredentialRedirect);
                }
                if url.scheme() == "https" && next_url.scheme() != "https" {
                    return Err(GatewayTransportError::UnsupportedScheme);
                }
                match response.status() {
                    StatusCode::SEE_OTHER => {
                        method = Method::GET;
                        body.clear();
                        headers.remove(header::CONTENT_TYPE);
                        headers.remove(header::CONTENT_LENGTH);
                    }
                    StatusCode::MOVED_PERMANENTLY | StatusCode::FOUND
                        if method != Method::GET && method != Method::HEAD =>
                    {
                        method = Method::GET;
                        body.clear();
                        headers.remove(header::CONTENT_TYPE);
                        headers.remove(header::CONTENT_LENGTH);
                    }
                    _ => {}
                }
                url = safe_url(next_url.as_str())?;
                continue;
            }

            let status = response.status().as_u16();
            let response_headers = collect_headers(response.headers())?;
            let mut response = response;
            let mut response_body = Vec::new();
            loop {
                let chunk = response
                    .chunk()
                    .await
                    .map_err(|_| GatewayTransportError::ResponseBodyFailed)?;
                let Some(chunk) = chunk else {
                    break;
                };
                if response_body.len().saturating_add(chunk.len()) > MAX_GATEWAY_RESPONSE_BYTES {
                    return Err(GatewayTransportError::ResponseTooLarge);
                }
                response_body.extend_from_slice(&chunk);
            }
            return Ok(GatewayResponse {
                status,
                headers: response_headers,
                body: response_body,
            });
        }
        Err(GatewayTransportError::TooManyRedirects)
    }
}

fn safe_url(raw: &str) -> Result<Url, GatewayTransportError> {
    let mut url = Url::parse(raw).map_err(|_| GatewayTransportError::InvalidRequest)?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(GatewayTransportError::UnsupportedScheme);
    }
    if !url.username().is_empty() || url.password().is_some() || url.host_str().is_none() {
        return Err(GatewayTransportError::InvalidRequest);
    }
    url.set_fragment(None);
    Ok(url)
}

async fn resolve_and_check(
    url: &Url,
    policy: AddressPolicy,
    dns_timeout: Duration,
) -> Result<Vec<SocketAddr>, GatewayTransportError> {
    if url
        .host_str()
        .is_some_and(|host| host_disallowed(host, policy))
    {
        return Err(GatewayTransportError::AddressDenied);
    }
    let port = url
        .port_or_known_default()
        .ok_or(GatewayTransportError::InvalidRequest)?;
    let addresses = match url.host().ok_or(GatewayTransportError::InvalidRequest)? {
        url::Host::Ipv4(ip) => vec![SocketAddr::new(ip.into(), port)],
        url::Host::Ipv6(ip) => vec![SocketAddr::new(ip.into(), port)],
        url::Host::Domain(host) => {
            let addresses = tokio::time::timeout(dns_timeout, lookup_host((host, port)))
                .await
                .map_err(|_| GatewayTransportError::DnsFailure)?
                .map_err(|_| GatewayTransportError::DnsFailure)?
                .take(65)
                .collect::<Vec<_>>();
            if addresses.len() > 64 {
                return Err(GatewayTransportError::DnsFailure);
            }
            addresses
        }
    };
    if addresses.is_empty()
        || addresses
            .iter()
            .any(|address| address_disallowed(address.ip(), policy))
    {
        return Err(GatewayTransportError::AddressDenied);
    }
    Ok(addresses)
}

fn host_disallowed(host: &str, policy: AddressPolicy) -> bool {
    host.trim_end_matches('.')
        .eq_ignore_ascii_case("host.docker.internal")
        && !matches!(policy, AddressPolicy::AllowPrivate)
}

fn address_disallowed(address: IpAddr, policy: AddressPolicy) -> bool {
    let loopback = match address {
        IpAddr::V4(ip) => ip.is_loopback(),
        IpAddr::V6(ip) => {
            ip.is_loopback()
                || ip
                    .to_ipv4_mapped()
                    .is_some_and(|mapped| mapped.is_loopback())
        }
    };
    match policy {
        AddressPolicy::AllowPrivate => false,
        AddressPolicy::AllowLoopback => is_private(address) && !loopback,
        AddressPolicy::PublicOnly => is_private(address),
    }
}

fn is_private(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(ip) => {
            ip.is_private()
                || ip.is_loopback()
                || ip.is_link_local()
                || ip.is_broadcast()
                || ip.is_documentation()
                || ip.is_unspecified()
                || ip.is_multicast()
        }
        IpAddr::V6(ip) => {
            ip.to_ipv4_mapped()
                .is_some_and(|mapped| is_private(IpAddr::V4(mapped)))
                || ip.is_loopback()
                || ip.is_unique_local()
                || ip.is_unicast_link_local()
                || ip.is_unspecified()
                || ip.is_multicast()
                || is_ipv6_documentation(ip)
                || is_site_local(ip)
                || is_nat64_prefix(ip)
        }
    }
}

fn is_site_local(ip: Ipv6Addr) -> bool {
    let octets = ip.octets();
    octets[0] == 0xfe && octets[1] & 0xc0 == 0xc0
}

fn is_nat64_prefix(ip: Ipv6Addr) -> bool {
    let octets = ip.octets();
    octets[..12] == [0x00, 0x64, 0xff, 0x9b, 0, 0, 0, 0, 0, 0, 0, 0]
}

fn is_ipv6_documentation(ip: Ipv6Addr) -> bool {
    let octets = ip.octets();
    octets[0] == 0x20 && octets[1] == 0x01 && octets[2] == 0x0d && octets[3] == 0xb8
}

fn is_redirect(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::MOVED_PERMANENTLY
            | StatusCode::FOUND
            | StatusCode::SEE_OTHER
            | StatusCode::TEMPORARY_REDIRECT
            | StatusCode::PERMANENT_REDIRECT
    )
}

fn is_sensitive_header(name: &header::HeaderName) -> bool {
    !matches!(
        name.as_str(),
        "accept" | "accept-encoding" | "content-type" | "user-agent"
    )
}

fn collect_headers(
    headers: &header::HeaderMap,
) -> Result<BTreeMap<String, String>, GatewayTransportError> {
    let mut values = BTreeMap::<String, Vec<String>>::new();
    for (name, value) in headers {
        let value = value
            .to_str()
            .map_err(|_| GatewayTransportError::ResponseBodyFailed)?;
        let name = canonical_header_name(name.as_str());
        values.entry(name).or_default().push(value.to_owned());
    }
    Ok(values
        .into_iter()
        .map(|(name, values)| (name, values.join(",")))
        .collect())
}

fn canonical_header_name(name: &str) -> String {
    name.split('-')
        .map(|part| {
            let mut chars = part.chars();
            match chars.next() {
                Some(first) => first.to_ascii_uppercase().to_string() + chars.as_str(),
                None => String::new(),
            }
        })
        .collect::<Vec<_>>()
        .join("-")
}

fn apply_ai_auth(
    request: &GatewayRequest,
    url: &mut Url,
    headers: &mut header::HeaderMap,
) -> Result<(), GatewayTransportError> {
    headers.insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("application/json"),
    );
    let auth_key = request.auth_key.as_deref().unwrap_or_default();
    match request.format.as_deref().unwrap_or_default() {
        "gemini" => {
            url.query_pairs_mut().append_pair("key", auth_key);
        }
        "bedrock" => insert_header(headers, header::AUTHORIZATION, auth_key)?,
        "anthropic" => insert_header(
            headers,
            header::HeaderName::from_static("x-api-key"),
            auth_key,
        )?,
        _ => insert_header(
            headers,
            header::AUTHORIZATION,
            &format!("Bearer {auth_key}"),
        )?,
    }
    Ok(())
}

#[derive(Deserialize)]
struct GatewayOpts {
    #[serde(default)]
    url: String,
    #[serde(default)]
    method: String,
    #[serde(default)]
    headers: BTreeMap<String, String>,
    #[serde(default)]
    body: String,
}

#[derive(Deserialize)]
struct AiGatewayOpts {
    #[serde(default)]
    url: String,
    #[serde(default)]
    headers: BTreeMap<String, String>,
    #[serde(default)]
    auth_key: String,
    #[serde(default)]
    format: String,
    #[serde(default)]
    body: Option<Box<RawValue>>,
}

pub fn request_from_opcode(
    opcode: &GeneratorOpcode,
    kind: GatewayKind,
) -> Result<GatewayRequest, GatewayTransportError> {
    let opts = opcode
        .opts
        .as_ref()
        .ok_or(GatewayTransportError::InvalidRequest)?;
    match kind {
        GatewayKind::Gateway => {
            let opts: GatewayOpts = serde_json::from_str(opts.get())
                .map_err(|_| GatewayTransportError::InvalidRequest)?;
            let method = if opts.method.is_empty() {
                "POST".to_owned()
            } else {
                opts.method
            };
            let body = if opts.body.is_empty() {
                Vec::new()
            } else if serde_json::from_str::<Box<RawValue>>(&opts.body).is_ok() {
                opts.body.into_bytes()
            } else {
                let raw = serde_json::to_string(&serde_json::Value::String(opts.body))
                    .map_err(|_| GatewayTransportError::InvalidRequest)?;
                raw.into_bytes()
            };
            Ok(GatewayRequest {
                kind,
                method,
                url: opts.url,
                headers: opts.headers,
                body,
                auth_key: None,
                format: None,
            })
        }
        GatewayKind::AiGateway => {
            let opts: AiGatewayOpts = serde_json::from_str(opts.get())
                .map_err(|_| GatewayTransportError::InvalidRequest)?;
            Ok(GatewayRequest {
                kind,
                method: "POST".to_owned(),
                url: opts.url,
                headers: opts.headers,
                body: opts
                    .body
                    .map_or_else(Vec::new, |body| body.get().as_bytes().to_vec()),
                auth_key: Some(opts.auth_key),
                format: Some(opts.format),
            })
        }
    }
}

pub fn request_url(opcode: &GeneratorOpcode) -> Result<String, GatewayTransportError> {
    let opts = opcode
        .opts
        .as_ref()
        .ok_or(GatewayTransportError::InvalidRequest)?;
    let opts: GatewayOpts =
        serde_json::from_str(opts.get()).map_err(|_| GatewayTransportError::InvalidRequest)?;
    Ok(opts.url)
}

pub fn gateway_response_output(
    request_url: &str,
    response: &GatewayResponse,
) -> Result<Vec<u8>, GatewayTransportError> {
    let url =
        native_step_state::go_json::go_json(&serde_json::Value::String(request_url.to_owned()))
            .map_err(|_| GatewayTransportError::ResponseBodyFailed)?;
    let headers = if response.headers.is_empty() {
        String::new()
    } else {
        let value = native_step_state::go_json::go_json(
            &serde_json::to_value(&response.headers)
                .map_err(|_| GatewayTransportError::ResponseBodyFailed)?,
        )
        .map_err(|_| GatewayTransportError::ResponseBodyFailed)?;
        format!(",\"headers\":{value}")
    };
    let body = native_step_state::go_json::go_json(&serde_json::Value::String(
        String::from_utf8_lossy(&response.body).into_owned(),
    ))
    .map_err(|_| GatewayTransportError::ResponseBodyFailed)?;
    Ok(format!(
        "{{\"data\":{{\"url\":{url}{headers},\"body\":{body},\"status_code\":{}}}}}",
        response.status
    )
    .into_bytes())
}

pub fn ai_gateway_response_output(response_body: &[u8]) -> Result<Vec<u8>, GatewayTransportError> {
    if response_body.is_empty() {
        return Ok(b"{\"data\":null}".to_vec());
    }
    let raw = std::str::from_utf8(response_body)
        .map_err(|_| GatewayTransportError::ResponseBodyFailed)?;
    native_step_state::go_json::go_raw(raw)
        .map(|raw| format!("{{\"data\":{raw}}}").into_bytes())
        .map_err(|_| GatewayTransportError::ResponseBodyFailed)
}

pub fn gateway_error_output(
    name: &str,
    message: &str,
    response_body: Option<&[u8]>,
) -> Result<Vec<u8>, GatewayTransportError> {
    let (data, stack) = match response_body {
        Some(body) => {
            let data = std::str::from_utf8(body)
                .ok()
                .and_then(|raw| RawValue::from_string(raw.to_owned()).ok());
            let stack = String::from_utf8_lossy(body).into_owned();
            (data, stack)
        }
        None => (None, String::new()),
    };
    let error = UserError {
        name: name.to_owned(),
        message: message.to_owned(),
        stack,
        data,
        no_retry: false,
        cause: None,
    };
    let raw = serde_json::to_string(&error).map_err(|_| GatewayTransportError::InvalidRequest)?;
    let raw = native_step_state::go_json::go_raw(&raw)
        .map_err(|_| GatewayTransportError::InvalidRequest)?;
    Ok(format!("{{\"error\":{raw}}}").into_bytes())
}

fn insert_header(
    headers: &mut header::HeaderMap,
    name: header::HeaderName,
    value: &str,
) -> Result<(), GatewayTransportError> {
    let value =
        header::HeaderValue::from_str(value).map_err(|_| GatewayTransportError::InvalidRequest)?;
    headers.append(name, value);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn read_request(stream: &mut tokio::net::TcpStream) -> Vec<u8> {
        let mut request = Vec::new();
        loop {
            let mut chunk = [0; 4096];
            let read = stream.read(&mut chunk).await.unwrap();
            assert_ne!(read, 0, "provider closed before full request arrived");
            request.extend_from_slice(&chunk[..read]);

            let Some(headers_end) = request.windows(4).position(|part| part == b"\r\n\r\n") else {
                continue;
            };
            let headers = String::from_utf8_lossy(&request[..headers_end]);
            let content_length = headers.lines().find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse::<usize>().ok())
                    .flatten()
            });
            if request.len() >= headers_end + 4 + content_length.unwrap_or(0) {
                return request;
            }
        }
    }

    fn client(policy: AddressPolicy) -> ReqwestGatewayClient {
        ReqwestGatewayClient::new(policy)
    }

    #[tokio::test]
    async fn local_provider_receives_ai_auth_and_returns_wrapped_response() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let provider = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let request = read_request(&mut stream).await;
            stream
                .write_all(
                    b"HTTP/1.1 201 Created\r\nContent-Type: application/json\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"ok\":true}",
                )
                .await
                .unwrap();
            request
        });

        let response = client(AddressPolicy::AllowLoopback)
            .send(GatewayRequest {
                kind: GatewayKind::AiGateway,
                method: "POST".to_owned(),
                url: format!("http://{address}/infer"),
                headers: BTreeMap::new(),
                body: br#"{"input":"x"}"#.to_vec(),
                auth_key: Some("provider-secret".to_owned()),
                format: Some("openai-chat".to_owned()),
            })
            .await
            .unwrap();
        let raw_request = provider.await.unwrap();
        let raw_request = String::from_utf8_lossy(&raw_request).to_ascii_lowercase();

        assert!(raw_request.contains("authorization: bearer provider-secret"));
        assert!(raw_request.contains("content-type: application/json"));
        assert!(raw_request.contains("{\"input\":\"x\"}"));
        assert_eq!(response.status, 201);
        assert_eq!(
            ai_gateway_response_output(&response.body).unwrap(),
            br#"{"data":{"ok":true}}"#
        );
    }

    #[tokio::test]
    async fn credentialed_redirect_to_different_origin_is_rejected_before_second_request() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let provider = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let request = read_request(&mut stream).await;
            stream
                .write_all(
                    format!(
                        "HTTP/1.1 302 Found\r\nLocation: http://localhost:{}/next\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        address.port()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            let second_request =
                tokio::time::timeout(Duration::from_millis(100), listener.accept()).await;
            (request, second_request.is_ok())
        });

        let result = client(AddressPolicy::AllowLoopback)
            .send(GatewayRequest {
                kind: GatewayKind::Gateway,
                method: "POST".to_owned(),
                url: format!("http://{address}/start"),
                headers: BTreeMap::from([(
                    "Authorization".to_owned(),
                    "Bearer secret-that-must-not-leak".to_owned(),
                )]),
                body: Vec::new(),
                auth_key: None,
                format: None,
            })
            .await;
        let (raw_request, received_second_request) = provider.await.unwrap();
        assert!(matches!(
            &result,
            Err(GatewayTransportError::CredentialRedirect)
        ));
        assert!(!received_second_request);
        assert!(
            String::from_utf8_lossy(&raw_request)
                .to_ascii_lowercase()
                .contains("authorization: bearer secret-that-must-not-leak")
        );
        let Err(error) = result else {
            panic!("credentialed cross-origin redirect unexpectedly succeeded");
        };
        assert!(!error.to_string().contains("secret-that-must-not-leak"));
    }

    #[tokio::test]
    async fn request_and_response_limits_are_enforced() {
        let client = client(AddressPolicy::AllowLoopback);
        let request_too_large = client
            .send(GatewayRequest {
                kind: GatewayKind::Gateway,
                method: "POST".to_owned(),
                url: "http://127.0.0.1:1/unused".to_owned(),
                headers: BTreeMap::new(),
                body: vec![b'x'; MAX_GATEWAY_REQUEST_BYTES + 1],
                auth_key: None,
                format: None,
            })
            .await;
        assert!(matches!(
            request_too_large,
            Err(GatewayTransportError::RequestTooLarge)
        ));

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let provider = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let _ = read_request(&mut stream).await;
            let body = vec![b'x'; MAX_GATEWAY_RESPONSE_BYTES + 1];
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            stream.write_all(head.as_bytes()).await.unwrap();
            stream.write_all(&body).await.unwrap();
        });
        let response_too_large = client
            .send(GatewayRequest {
                kind: GatewayKind::Gateway,
                method: "GET".to_owned(),
                url: format!("http://{address}/large"),
                headers: BTreeMap::new(),
                body: Vec::new(),
                auth_key: None,
                format: None,
            })
            .await;
        assert!(matches!(
            response_too_large,
            Err(GatewayTransportError::ResponseTooLarge)
        ));
        provider.await.unwrap();
    }

    #[test]
    fn address_policy_and_response_wrappers_keep_limits_and_go_shape() {
        assert!(host_disallowed(
            "host.docker.internal",
            AddressPolicy::PublicOnly
        ));
        assert!(host_disallowed(
            "host.docker.internal.",
            AddressPolicy::AllowLoopback
        ));
        assert!(!host_disallowed(
            "host.docker.internal",
            AddressPolicy::AllowPrivate
        ));
        assert!(address_disallowed(
            "127.0.0.1".parse().unwrap(),
            AddressPolicy::PublicOnly
        ));
        assert!(!address_disallowed(
            "127.0.0.1".parse().unwrap(),
            AddressPolicy::AllowLoopback
        ));
        assert!(address_disallowed(
            "10.0.0.1".parse().unwrap(),
            AddressPolicy::AllowLoopback
        ));
        assert!(address_disallowed(
            "64:ff9b::0808:0808".parse().unwrap(),
            AddressPolicy::PublicOnly
        ));

        let output = gateway_response_output(
            "https://provider.test/v1?x=1",
            &GatewayResponse {
                status: 201,
                headers: BTreeMap::from([("Content-Type".into(), "application/json".into())]),
                body: br#"{"ok":true}"#.to_vec(),
            },
        )
        .unwrap();
        assert_eq!(
            output,
            br#"{"data":{"url":"https://provider.test/v1?x=1","headers":{"Content-Type":"application/json"},"body":"{\"ok\":true}","status_code":201}}"#
        );
        let empty_headers = gateway_response_output(
            "https://provider.test/v1",
            &GatewayResponse {
                status: 200,
                headers: BTreeMap::new(),
                body: Vec::new(),
            },
        )
        .unwrap();
        assert_eq!(
            empty_headers,
            br#"{"data":{"url":"https://provider.test/v1","body":"","status_code":200}}"#
        );
        assert_eq!(ai_gateway_response_output(&[]).unwrap(), b"{\"data\":null}");
        assert_eq!(MAX_GATEWAY_RESPONSE_BYTES, MAX_GATEWAY_REQUEST_BYTES);
        assert!(
            !GatewayTransportError::CredentialRedirect
                .to_string()
                .contains("provider-secret")
        );
    }
}
