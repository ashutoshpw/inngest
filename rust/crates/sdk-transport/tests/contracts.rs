use hmac::{Hmac, Mac};
use sdk_transport::{
    retry::{
        FailureKind, RetryDecision, decide_retry, function_max_attempts, parse_retry_after_ms,
        retry_at_ms,
    },
    sdk_http::{
        AddressPolicy, CallBudget, InitialSdkCall, MAX_SDK_RESPONSE_BODY_SIZE, ReplaySdkCall,
        SdkHttpClient, SdkHttpError,
    },
    sdk_request::{InitialRequest, MAX_SDK_REQUEST_BODY_SIZE, ReplayRequest, replay_request_body},
};
use serde::Deserialize;
use sha2::Sha256;
use std::{collections::BTreeMap, future::pending, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    time::{Instant, timeout},
};

const EMPTY_WIRE: &[u8] =
    include_bytes!("../../../../pkg/execution/driver/testdata/sdk-request-v1/empty.wire.json");
const REPLAY_WIRE: &str =
    include_str!("../../../../pkg/execution/driver/testdata/sdk-request-v1/replay.wire.json");

fn initial(event_json: &[u8]) -> InitialRequest<'_> {
    InitialRequest {
        account_id: "00000000-0000-4000-a000-000000000000",
        function_id: "11111111-2222-3333-4444-555555555555",
        run_id: "01ARZ3NDEKTSV4RRFFQ69G5FAV",
        environment: "staging",
        step_id: "run",
        attempt: 0,
        max_attempts: 3,
        queue_item_id: "queue:fixture",
        job_id: None,
        request_id: None,
        generation_id: None,
        event_json,
        later_events_json: &[],
    }
}

#[test]
fn first_request_can_carry_persisted_defer_abortability() {
    let body = sdk_transport::sdk_request::initial_request_body_with_state_and_defers(
        initial(br#"{"name":"fixture/empty","data":{}}"#),
        &BTreeMap::new(),
        &[],
        0,
        &BTreeMap::from([
            ("after-run".to_owned(), true),
            ("already-scheduled".to_owned(), false),
        ]),
    )
    .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["version"], -1);
    assert_eq!(body["defers"]["after-run"]["abortable"], true);
    assert_eq!(body["defers"]["already-scheduled"]["abortable"], false);
}

fn budget() -> CallBudget {
    CallBudget::new(
        Instant::now() + Duration::from_secs(5),
        Duration::from_secs(2),
    )
    .unwrap()
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct Input {
    events: Vec<String>,
    steps: BTreeMap<String, String>,
    stack: Option<Vec<String>>,
    stack_index: usize,
    state_size: usize,
    request_version: i64,
    attempt: u32,
    force_step_plan: bool,
    request_id: Option<String>,
    job_id: Option<String>,
    generation_id: Option<u64>,
    defers: BTreeMap<String, Defer>,
}

#[derive(Deserialize)]
struct Defer {
    schedule_status: String,
}

// Inputs and answers are the independent Go corpus, including its recipes.
// This adapter never generates an expected wire with the Rust encoder.
struct ReplaySource {
    input: Input,
    defers: BTreeMap<String, bool>,
    events: Vec<Vec<u8>>,
    steps: BTreeMap<String, Vec<u8>>,
    stack: Vec<String>,
}
impl ReplaySource {
    fn fixture(name: &str) -> Self {
        let corpus: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../pkg/execution/driver/testdata/sdk-request-v1/cases.json"
        ))
        .unwrap();
        let case = corpus["cases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["name"] == name)
            .unwrap();
        let mut raw = serde_json::to_string(&case["input"]).unwrap();
        if let Some(recipes) = case["recipes"].as_object() {
            for (key, recipe) in recipes {
                raw = raw.replace(
                    key,
                    &recipe["ascii"]
                        .as_str()
                        .unwrap()
                        .repeat(recipe["count"].as_u64().unwrap() as usize),
                );
            }
        }
        Self::from_input(serde_json::from_str(&raw).unwrap())
    }
    fn from_input(input: Input) -> Self {
        let events = input.events.iter().map(|s| s.as_bytes().to_vec()).collect();
        let steps = input
            .steps
            .iter()
            .map(|(k, v)| (k.clone(), v.as_bytes().to_vec()))
            .collect();
        let stack = input.stack.clone().unwrap_or_default();
        // Go MarshalV1: only a defer not yet enqueued can be aborted.
        let defers = input
            .defers
            .iter()
            .map(|(id, defer)| (id.clone(), defer.schedule_status == "after_run"))
            .collect();
        Self {
            input,
            defers,
            events,
            steps,
            stack,
        }
    }
    fn request(&self) -> ReplayRequest<'_> {
        let base = initial(b"");
        ReplayRequest {
            account_id: base.account_id,
            function_id: base.function_id,
            run_id: base.run_id,
            environment: base.environment,
            step_id: base.step_id,
            max_attempts: base.max_attempts,
            queue_item_id: base.queue_item_id,
            job_id: self.input.job_id.as_deref(),
            request_id: self.input.request_id.as_deref(),
            generation_id: self.input.generation_id,
            events_json: &self.events,
            steps_json: &self.steps,
            stack: &self.stack,
            stack_index: self.input.stack_index,
            attempt: self.input.attempt,
            request_version: self.input.request_version,
            disable_immediate_execution: self.input.force_step_plan,
            state_size: self.input.state_size,
            defers: &self.defers,
        }
    }
}

struct Received {
    line: String,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}
async fn receive(stream: TcpStream) -> (TcpStream, Received) {
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line).await.unwrap();
    let mut headers = BTreeMap::new();
    loop {
        let mut header = String::new();
        reader.read_line(&mut header).await.unwrap();
        if header == "\r\n" {
            break;
        }
        assert!(!header.is_empty(), "unexpected peer EOF");
        let (key, value) = header.split_once(':').unwrap();
        headers.insert(key.to_lowercase(), value.trim().to_owned());
    }
    let mut body = vec![0; headers["content-length"].parse().unwrap()];
    reader.read_exact(&mut body).await.unwrap();
    (
        reader.into_inner(),
        Received {
            line,
            headers,
            body,
        },
    )
}

async fn reply(mut stream: TcpStream, status: u16, headers: &str, body: &[u8]) {
    let head = format!(
        "HTTP/1.1 {status} Test\r\nContent-Length: {}\r\nConnection: close\r\n{headers}\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    // Body-limit tests may close the connection while it is still being sent.
    let _ = stream.write_all(body).await;
}

fn verify_signature(received: &Received) {
    let (timestamp, digest) = received.headers["x-inngest-signature"]
        .strip_prefix("t=")
        .unwrap()
        .split_once("&s=")
        .unwrap();
    let signature: Vec<_> = digest
        .as_bytes()
        .chunks_exact(2)
        .map(|p| u8::from_str_radix(std::str::from_utf8(p).unwrap(), 16).unwrap())
        .collect();
    let mut mac = Hmac::<Sha256>::new_from_slice(b"signing-secret").unwrap();
    mac.update(&received.body);
    mac.update(timestamp.as_bytes());
    mac.verify_slice(&signature).unwrap();
    let at: u64 = timestamp.parse().unwrap();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    assert!(now.abs_diff(at) < 10);
}

#[tokio::test]
async fn signed_initial_then_negotiated_replay_match_literal_go_wire_at_peer() {
    for detailed in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        // Use localhost to exercise actual DNS validation and the pinned connector.
        let url = format!(
            "http://localhost:{}/run?z=last&stepId=old&a=first&token=~*",
            listener.local_addr().unwrap().port()
        );
        let peer = tokio::spawn(async move {
            let mut requests = Vec::new();
            for _ in 0..2 {
                let (stream, _) = listener.accept().await.unwrap();
                let (stream, received) = receive(stream).await;
                requests.push(received);
                reply(stream,206,"Content-Type: application/json\r\nX-Inngest-SDK: inngest-js:v3.2.1\r\nX-Inngest-Req-Version: 1\r\nRetry-After: 2\r\n",b"[]").await;
            }
            requests
        });
        let client = SdkHttpClient::new(AddressPolicy::AllowLoopback);
        let response = initial_mode(
            &client,
            detailed,
            InitialSdkCall {
                url: &url,
                signing_key: b"signing-secret",
                edge_step_id: "$trigger",
                request: initial(br#"{"name":"fixture/empty","data":{}}"#),
            },
            budget(),
            pending(),
        )
        .await
        .unwrap();
        assert_eq!(response.status, 206);
        assert_eq!(response.body, b"[]");
        assert!(response.is_sdk);
        assert_eq!(response.request_version, 1);
        assert_eq!(response.content_type.as_deref(), Some("application/json"));
        assert_eq!(response.retry_after.as_deref(), Some("2"));
        assert!(response.retry_at_ms.is_some());
        let source = ReplaySource::fixture("replay");
        let mut request = source.request();
        request.request_version = response.request_version;
        replay_mode(
            &client,
            detailed,
            ReplaySdkCall {
                url: &url,
                signing_key: b"signing-secret",
                edge_step_id: "discovery step/雪",
                request,
            },
            budget(),
            pending(),
        )
        .await
        .unwrap();
        let requests = timeout(Duration::from_secs(2), peer)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(requests[0].body, EMPTY_WIRE);
        assert_eq!(
            requests[1].body,
            REPLAY_WIRE
                .replace("@@REPLAY@@", &"x".repeat(16384))
                .as_bytes()
        );
        assert_eq!(
            requests[0].line,
            "POST /run?a=first&stepId=%24trigger&token=~%2A&z=last HTTP/1.1\r\n"
        );
        assert_eq!(
            requests[1].line,
            "POST /run?a=first&stepId=discovery+step%2F%E9%9B%AA&token=~%2A&z=last HTTP/1.1\r\n"
        );
        for (i, received) in requests.iter().enumerate() {
            verify_signature(received);
            assert_eq!(received.headers["content-type"], "application/json");
            assert_eq!(received.headers["account-id"], initial(b"").account_id);
            assert_eq!(received.headers["x-run-id"], initial(b"").run_id);
            assert_eq!(
                received.headers["x-inngest-req-version"],
                if i == 0 { "-1" } else { "1" }
            );
        }
        assert_eq!(
            requests[1].headers["x-inngest-step-id"],
            "discovery step/雪"
        );
        assert_eq!(requests[1].headers["x-request-id"], "request:fixture");
        assert_eq!(requests[1].headers["x-inngest-job-id"], "job:fixture");
        assert_eq!(requests[1].headers["x-inngest-generation-id"], "7");
    }
    let client = SdkHttpClient::new(AddressPolicy::AllowLoopback);
    // Literal answers executed against Go 1.26.4 net/url.ParseQuery + Values.Encode.
    // The driver ignores ParseQuery errors, retaining every valid field and raw byte.
    for (query, encoded) in [
        (
            "dup=2&dup=1&step%49d=old&stepId=older&x=a+b&x=a%2Bb",
            "dup=2&dup=1&stepId=%24trigger&x=a+b&x=a%2Bb",
        ),
        (
            "good=ok&bad=%GG&%xx=drop&semi=a;b&escaped=a%3Bb&empty&=value&&",
            "=value&empty=&escaped=a%3Bb&good=ok&stepId=%24trigger",
        ),
        (
            "bytes=%FF%00%80&%FF=raw&%C3%A9=snow&punct=%21%27%28%29%2A%7E",
            "bytes=%FF%00%80&punct=%21%27%28%29%2A~&stepId=%24trigger&%C3%A9=snow&%FF=raw",
        ),
        (
            "a=1=2&bad=%&bad2=%1&stepId=%GG&safe=%252A",
            "a=1%3D2&safe=%252A&stepId=%24trigger",
        ),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/run?{query}", listener.local_addr().unwrap());
        let peer = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let (stream, received) = receive(stream).await;
            reply(stream, 200, "", b"ok").await;
            received
        });
        client
            .execute_initial(
                InitialSdkCall {
                    url: &url,
                    signing_key: b"signing-secret",
                    edge_step_id: "$trigger",
                    request: initial(br#"{"name":"fixture/empty","data":{}}"#),
                },
                budget(),
                pending(),
            )
            .await
            .unwrap();
        let received = timeout(Duration::from_secs(2), peer)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            received.line,
            format!("POST /run?{encoded} HTTP/1.1\r\n"),
            "{query}"
        );
        verify_signature(&received);
    }
}

#[tokio::test]
async fn empty_step_id_is_preserved_in_query_header_and_initial_context() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "http://{}/run?stepId=old&token=fixture",
        listener.local_addr().unwrap()
    );
    let peer = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let (stream, received) = receive(stream).await;
        reply(
            stream,
            200,
            "Content-Type: application/json\r\nX-Inngest-SDK: inngest-js:v3.2.1\r\n",
            b"[]",
        )
        .await;
        received
    });

    let mut request = initial(br#"{"name":"fixture/empty-step-id","data":{}}"#);
    request.step_id = "";
    let response = SdkHttpClient::new(AddressPolicy::AllowLoopback)
        .execute_initial(
            InitialSdkCall {
                url: &url,
                signing_key: b"signing-secret",
                edge_step_id: "",
                request,
            },
            budget(),
            pending(),
        )
        .await
        .unwrap();
    assert_eq!(response.body, b"[]");

    let received = timeout(Duration::from_secs(2), peer)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        received.line,
        "POST /run?stepId=&token=fixture HTTP/1.1\r\n"
    );
    assert_eq!(received.headers["x-inngest-step-id"], "");
    let body: serde_json::Value = serde_json::from_slice(&received.body).unwrap();
    assert_eq!(body["ctx"]["step_id"], "");
}

#[test]
fn malformed_go_corpus_is_rejected_at_source_boundary() {
    for (name, error) in [
        ("missing_stack_state", "run state and stack"),
        ("malformed_event_json", "invalid stored event JSON"),
        ("malformed_stacked_step_json", "invalid or duplicate-key"),
        (
            "duplicate_key_stacked_step_json",
            "invalid or duplicate-key",
        ),
    ] {
        assert!(
            replay_request_body(ReplaySource::fixture(name).request())
                .unwrap_err()
                .contains(error),
            "{name}"
        );
    }
}

// Every wire of the Go corpus. Its two loader errors (defers_unavailable, and
// the loader never called above the state limit) belong to state loading, not
// to this encoder; an unimplemented defer loader reads as no defers.
#[test]
fn every_go_corpus_case_matches_byte_for_byte() {
    let dir = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../pkg/execution/driver/testdata/sdk-request-v1/"
    );
    let corpus: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(format!("{dir}cases.json")).unwrap())
            .unwrap();
    let mut matched = 0;
    let mut refused = 0;
    for case in corpus["cases"].as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        if name == "defers_unavailable" {
            continue;
        }
        let source = ReplaySource::fixture(name);
        let body = replay_request_body(source.request());
        let Some(file) = case["expected_file"].as_str() else {
            assert!(body.is_err(), "{name}");
            refused += 1;
            continue;
        };
        let mut wire = std::fs::read_to_string(format!("{dir}{file}")).unwrap();
        if let Some(recipes) = case["recipes"].as_object() {
            for (token, recipe) in recipes {
                let count = recipe["count"].as_u64().unwrap() as usize;
                wire = wire.replace(token, &recipe["ascii"].as_str().unwrap().repeat(count));
            }
        }
        let body = body.unwrap_or_else(|error| panic!("{name}: {error}"));
        assert_eq!(body.len(), wire.len(), "{name}");
        assert!(body == wire.as_bytes(), "{name}");
        matched += 1;
    }
    assert_eq!((matched, refused), (12, 4));
}

#[test]
fn size_limit_measures_go_marshal_output() {
    // The independent Go state_inline wire is 455 bytes, with two-byte value 42.
    // Replacing it with a quoted string adds exactly its payload length.
    let mut source = ReplaySource::fixture("state_size_at");
    source.input.state_size = 0;
    let fill = MAX_SDK_REQUEST_BODY_SIZE - 455;
    for (data, use_api) in [
        (format!(r#""{}""#, "x".repeat(fill)), false),
        (format!(r#""{}""#, "x".repeat(fill + 1)), true),
        // Whitespace is compacted away; U+2028 is a six-byte escape.
        (format!(r#"  "{}"  "#, "x".repeat(fill)), false),
        (format!("\"{}\u{2028}\"", "x".repeat(fill - 5)), true),
    ] {
        source.steps.insert(
            "success".into(),
            format!(r#"{{"data":{data}}}"#).into_bytes(),
        );
        let body = replay_request_body(source.request()).unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["use_api"], use_api);
        assert_eq!(body["ctx"]["use_api"], use_api);
        assert_eq!(body["steps"].as_object().unwrap().is_empty(), use_api);
        assert_eq!(body["events"].as_array().unwrap().is_empty(), use_api);
        assert_eq!(body["event"]["name"], "fixture/empty");
    }
}

#[tokio::test]
async fn ssrf_rejection_uses_real_call_boundary_and_loopback_is_explicit() {
    let client = SdkHttpClient::new(AddressPolicy::PublicOnly);
    for host in [
        "127.0.0.1",
        "2130706433",
        "localhost",
        "[::1]",
        "[::ffff:127.0.0.1]",
        "10.1.2.3",
        "169.254.169.254",
        "[fc00::1]",
        "[fe80::1]",
        "[fec0::1]",
        "[64:ff9b::a9fe:a9fe]",
        "[2001:db8::1]",
    ] {
        let url = format!("http://{host}:9/run");
        assert_eq!(
            client
                .execute_initial(
                    InitialSdkCall {
                        url: &url,
                        signing_key: b"secret",
                        edge_step_id: "$trigger",
                        request: initial(br#"{"name":"e"}"#)
                    },
                    budget(),
                    pending()
                )
                .await
                .unwrap_err(),
            SdkHttpError::PrivateAddress,
            "{host}"
        );
    }
    // Explicit loopback admission is not blanket private-network admission.
    assert_eq!(
        SdkHttpClient::new(AddressPolicy::AllowLoopback)
            .execute_initial(
                InitialSdkCall {
                    url: "http://169.254.169.254/run",
                    signing_key: b"secret",
                    edge_step_id: "$trigger",
                    request: initial(br#"{"name":"e"}"#)
                },
                budget(),
                pending()
            )
            .await
            .unwrap_err(),
        SdkHttpError::PrivateAddress
    );
}

async fn call_once(
    status: u16,
    headers: &str,
    body: &[u8],
) -> Result<sdk_transport::sdk_http::SdkHttpResponse, SdkHttpError> {
    call_once_mode(false, status, headers, body).await
}

async fn initial_mode(
    client: &SdkHttpClient,
    detailed: bool,
    call: InitialSdkCall<'_>,
    budget: CallBudget,
    cancellation: impl std::future::Future<Output = ()>,
) -> Result<sdk_transport::sdk_http::SdkHttpResponse, SdkHttpError> {
    if detailed {
        client
            .execute_initial_detailed(call, budget, cancellation)
            .await
            .map_err(|e| e.into_legacy())
    } else {
        client.execute_initial(call, budget, cancellation).await
    }
}
async fn replay_mode(
    client: &SdkHttpClient,
    detailed: bool,
    call: ReplaySdkCall<'_>,
    budget: CallBudget,
    cancellation: impl std::future::Future<Output = ()>,
) -> Result<sdk_transport::sdk_http::SdkHttpResponse, SdkHttpError> {
    if detailed {
        client
            .execute_replay_detailed(call, budget, cancellation)
            .await
            .map_err(|e| e.into_legacy())
    } else {
        client.execute_replay(call, budget, cancellation).await
    }
}

async fn call_once_mode(
    detailed: bool,
    status: u16,
    headers: &str,
    body: &[u8],
) -> Result<sdk_transport::sdk_http::SdkHttpResponse, SdkHttpError> {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/run", listener.local_addr().unwrap());
    let headers = headers.to_owned();
    let body = body.to_vec();
    let peer = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let (stream, _) = receive(stream).await;
        reply(stream, status, &headers, &body).await;
        assert!(
            timeout(Duration::from_millis(25), listener.accept())
                .await
                .is_err(),
            "hidden HTTP retry"
        );
    });
    let client = SdkHttpClient::new(AddressPolicy::AllowLoopback);
    let result = initial_mode(
        &client,
        detailed,
        InitialSdkCall {
            url: &url,
            signing_key: b"secret",
            edge_step_id: "$trigger",
            request: initial(br#"{"name":"e"}"#),
        },
        budget(),
        pending(),
    )
    .await;
    timeout(Duration::from_secs(2), peer)
        .await
        .unwrap()
        .unwrap();
    result
}

#[tokio::test]
async fn go_http_retry_header_precedence_legacy_versions_and_non_sdk_metadata() {
    // Primary owner of ShouldRetry is the actual parsed HTTP response boundary.
    for (status, no_retry, sdk, expected) in [
        (400, "", "inngest-js:v1.10.0", true),
        (400, "", "inngest-js:v1.10.1", false),
        (400, "", "inngest-js:v2.4.0", true),
        (400, "", "inngest-js:v2.4.1", false),
        (400, "", "inngest-js:v2.4", true),
        (400, "", "inngest-js:v2.4.1-beta.1", true),
        (400, "", "inngest-js:garbled", false),
        (400, "", "inngest-go:v1.0.0", false),
        (400, "false", "inngest-js:v1.0.0", false),
        (503, "true", "", true),
        (503, "TRUE", "", false),
        (200, "", "", false),
    ] {
        let headers = format!(
            "X-Inngest-SDK: {sdk}\r\nX-Inngest-No-Retry: {no_retry}\r\nX-Inngest-Req-Version: nonsense\r\nRetry-After: bad-date\r\n"
        );
        let response = call_once(status, &headers, b"raw response").await.unwrap();
        assert_eq!(response.no_retry, expected, "{status} {sdk} {no_retry}");
        assert_eq!(response.request_version, 0);
        assert_eq!(response.is_sdk, !sdk.is_empty());
        assert_eq!(response.retry_at_ms, None);
        assert_eq!(response.body, b"raw response");
    }
    // Q4: completed transport values stay Ok in both APIs, including non-SDK and
    // parser-unusable (but valid UTF8) SDK header bytes. Decoder ownership is separate.
    for detailed in [false, true] {
        for (status, sdk, is_sdk, no_retry) in [
            (500, "inngest-js:v3.2.1", true, true),
            (200, "", false, true),
            (500, "é", false, true),
        ] {
            let response = call_once_mode(
                detailed,
                status,
                &format!("X-Inngest-SDK: {sdk}\r\nX-Inngest-No-Retry: true\r\n"),
                b"raw",
            )
            .await
            .unwrap();
            assert_eq!(response.status, status);
            assert_eq!(response.is_sdk, is_sdk);
            assert_eq!(response.no_retry, no_retry);
            assert_eq!(response.body, b"raw");
            if sdk == "é" {
                assert_eq!(response.sdk_version, None);
            }
        }
    }
}

#[tokio::test]
async fn response_bound_applies_after_decompression_and_unknown_encoding_rejects() {
    use std::io::Write;
    for size in [MAX_SDK_RESPONSE_BODY_SIZE, MAX_SDK_RESPONSE_BODY_SIZE + 1] {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder.write_all(&vec![b'x'; size]).unwrap();
        let result = call_once(
            200,
            "Content-Encoding: gzip\r\n",
            &encoder.finish().unwrap(),
        )
        .await;
        if size == MAX_SDK_RESPONSE_BODY_SIZE {
            assert_eq!(result.unwrap().body.len(), size);
        } else {
            assert_eq!(result.unwrap_err(), SdkHttpError::ResponseTooLarge);
        }
    }
    assert_eq!(
        call_once(200, "Content-Encoding: custom\r\n", b"raw")
            .await
            .unwrap_err(),
        SdkHttpError::UnsupportedContentEncoding
    );
}

#[tokio::test]
async fn streamed_go_status_headers_and_raw_body_are_normalized_before_retry_policy() {
    // Go httpdriver.ParseStream's literal and double-encoded body contract,
    // exercised through a real HTTP 201 peer rather than a private parser.
    for (body, expected) in [
        (r#"{"status":200,"body":"hi"}"#, &b"hi"[..]),
        (
            r#"{"status":206,"body":[{"op":"Step","data":9007199254740993}]}"#,
            &br#"[{"op":"Step","data":9007199254740993}]"#[..],
        ),
        (
            r#"{"status":206,"body":"[{\"op\":\"StepRun\"}]"}"#,
            &br#"[{"op":"StepRun"}]"#[..],
        ),
        (r#"{"status":200,"body":null}"#, &b"null"[..]),
    ] {
        assert_eq!(
            call_once(201, "", body.as_bytes()).await.unwrap().body,
            expected
        );
    }
    let response = call_once(201,"X-Inngest-Req-Version: -1\r\nX-Inngest-No-Retry: false\r\n",br#"{"status":429,"body":{"message":"retry later"},"headers":{"x-inngest-sdk":"inngest-js:v3.0.0","x-inngest-req-version":"2","x-inngest-no-retry":"true","retry-after":"2"}}"#).await.unwrap();
    assert_eq!(response.status, 429);
    assert_eq!(response.request_version, 2);
    assert!(response.is_sdk);
    assert!(response.no_retry);
    assert!(response.retry_at_ms.is_some());
    for invalid in [
        r#"{"error":"upstream failure","status":200}"#,
        r#"{"body":[]}"#,
        "not-json",
    ] {
        assert_eq!(
            call_once(201, "", invalid.as_bytes()).await.unwrap_err(),
            SdkHttpError::InvalidStreamResponse
        );
    }
}

// Go: http.Client with exechttp.CheckRedirect.
#[tokio::test]
async fn redirects_resend_the_body_headers_and_original_query_as_go() {
    for (status, method) in [
        (301, "GET"),
        (302, "GET"),
        (303, "GET"),
        (307, "POST"),
        (308, "POST"),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let url = format!("http://user:pw@{address}/run?token=a&stepId=old");
        let peer = tokio::spawn(async move {
            let mut requests = Vec::new();
            for location in [Some("/moved?token=b&extra=1&stepId=x"), None] {
                let (stream, _) = listener.accept().await.unwrap();
                let (stream, received) = receive(stream).await;
                requests.push(received);
                match location {
                    Some(to) => reply(stream, status, &format!("Location: {to}\r\n"), b"").await,
                    None => reply(stream, 200, "", b"moved").await,
                }
            }
            requests
        });
        let response = SdkHttpClient::new(AddressPolicy::AllowLoopback)
            .execute_initial(
                InitialSdkCall {
                    url: &url,
                    signing_key: b"signing-secret",
                    edge_step_id: "$trigger",
                    request: initial(br#"{"name":"e"}"#),
                },
                budget(),
                pending(),
            )
            .await
            .unwrap();
        assert_eq!(response.body, b"moved", "{status}");
        let requests = timeout(Duration::from_secs(2), peer)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            requests[1].line,
            format!("{method} /moved?extra=1&stepId=%24trigger&token=a HTTP/1.1\r\n")
        );
        assert_eq!(requests[1].body, requests[0].body);
        verify_signature(&requests[1]);
        for name in ["user-agent", "accept-encoding", "x-run-id", "authorization"] {
            assert_eq!(requests[1].headers[name], requests[0].headers[name]);
        }
        assert_eq!(requests[0].headers["user-agent"], "Inngest");
        assert_eq!(requests[0].headers["accept-encoding"], "gzip");
        assert!(!requests[0].headers.contains_key("referer"));
        assert_eq!(
            requests[1].headers["referer"],
            format!("http://{address}/run?stepId=%24trigger&token=a")
        );
    }
}

#[tokio::test]
async fn redirects_stop_after_sixty_and_stay_inside_the_address_policy() {
    // Without a Location, Go returns a 307 as it is and refuses a 302.
    let response = call_once(307, "", b"").await.unwrap();
    assert_eq!(response.status, 307);
    assert_eq!(
        call_once(302, "", b"").await.unwrap_err(),
        SdkHttpError::RequestFailed
    );
    assert_eq!(
        call_once(307, "Location: http://10.1.2.3/run\r\n", b"")
            .await
            .unwrap_err(),
        SdkHttpError::PrivateAddress
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/run", listener.local_addr().unwrap());
    let peer = tokio::spawn(async move {
        for _ in 0..61 {
            let (stream, _) = listener.accept().await.unwrap();
            let (stream, _) = receive(stream).await;
            reply(stream, 308, "Location: /run\r\n", b"").await;
        }
        assert!(
            timeout(Duration::from_millis(30), listener.accept())
                .await
                .is_err()
        );
    });
    let result = SdkHttpClient::new(AddressPolicy::AllowLoopback)
        .execute_initial(
            InitialSdkCall {
                url: &url,
                signing_key: b"secret",
                edge_step_id: "$trigger",
                request: initial(br#"{"name":"e"}"#),
            },
            budget(),
            pending(),
        )
        .await;
    assert_eq!(result.unwrap_err(), SdkHttpError::RequestFailed);
    peer.await.unwrap();
}

#[tokio::test]
async fn connection_failure_has_no_hidden_retry() {
    for truncated_body in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/run", listener.local_addr().unwrap());
        let peer = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let (mut stream, _) = receive(stream).await;
            if truncated_body {
                stream
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nx")
                    .await
                    .unwrap();
            }
            drop(stream);
            assert!(
                timeout(Duration::from_millis(50), listener.accept())
                    .await
                    .is_err()
            );
        });
        let result = SdkHttpClient::new(AddressPolicy::AllowLoopback)
            .execute_initial(
                InitialSdkCall {
                    url: &url,
                    signing_key: b"secret",
                    edge_step_id: "$trigger",
                    request: initial(br#"{"name":"e"}"#),
                },
                budget(),
                pending(),
            )
            .await;
        assert_eq!(
            result.unwrap_err(),
            if truncated_body {
                SdkHttpError::ResponseBodyFailed
            } else {
                SdkHttpError::RequestFailed
            }
        );
        peer.await.unwrap();
    }
}

#[tokio::test]
async fn caller_deadline_and_lease_cancellation_end_stalled_body_reads() {
    assert!(matches!(
        CallBudget::new(
            Instant::now() + Duration::from_secs(2 * 60 * 60 + 1),
            Duration::from_secs(2)
        ),
        Err(SdkHttpError::InvalidBudget)
    ));
    assert!(matches!(
        CallBudget::new(
            Instant::now() + Duration::from_secs(5),
            Duration::from_secs(16)
        ),
        Err(SdkHttpError::InvalidBudget)
    ));
    assert!(matches!(
        CallBudget::new(
            Instant::now() - Duration::from_secs(1),
            Duration::from_secs(1)
        ),
        Err(SdkHttpError::DeadlineExceeded)
    ));
    for cancel in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/run", listener.local_addr().unwrap());
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let peer = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let (mut stream, _) = receive(stream).await;
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nx")
                .await
                .unwrap();
            started_tx.send(()).unwrap();
            let mut byte = [0];
            assert_eq!(
                timeout(Duration::from_secs(2), stream.read(&mut byte))
                    .await
                    .unwrap()
                    .unwrap(),
                0
            );
        });
        let cancellation = async {
            if cancel {
                started_rx.await.unwrap();
            } else {
                pending::<()>().await;
            }
        };
        let budget = CallBudget::new(
            Instant::now() + Duration::from_millis(500),
            Duration::from_millis(100),
        )
        .unwrap();
        let result = SdkHttpClient::new(AddressPolicy::AllowLoopback)
            .execute_initial(
                InitialSdkCall {
                    url: &url,
                    signing_key: b"secret",
                    edge_step_id: "$trigger",
                    request: initial(br#"{"name":"e"}"#),
                },
                budget,
                cancellation,
            )
            .await;
        assert_eq!(
            result.unwrap_err(),
            if cancel {
                SdkHttpError::Cancelled
            } else {
                SdkHttpError::DeadlineExceeded
            }
        );
        peer.await.unwrap();
    }
}

#[test]
fn retry_policy_preserves_go_attempts_backoff_retry_after_and_infrastructure_separation() {
    assert_eq!(function_max_attempts(None), Some(5));
    for (retries, expected) in [
        (0, Some(1)),
        (2, Some(3)),
        (20, Some(21)),
        (-1, None),
        (21, None),
    ] {
        assert_eq!(function_max_attempts(Some(retries)), expected);
    }
    for attempt in 0..5 {
        assert_eq!(
            decide_retry(attempt, 5, FailureKind::Request { retryable: true }),
            if attempt < 4 {
                RetryDecision::RetryUser {
                    next_attempt: attempt + 1,
                }
            } else {
                RetryDecision::FailUser
            }
        );
        assert_eq!(
            decide_retry(attempt, 0, FailureKind::Infrastructure),
            RetryDecision::RecoverInfrastructure { attempt }
        );
        assert_eq!(
            decide_retry(attempt, 5, FailureKind::LostOwnership),
            RetryDecision::Stop
        );
        assert_eq!(
            decide_retry(attempt, 5, FailureKind::Request { retryable: false }),
            RetryDecision::FailUser
        );
    }
    assert_eq!(
        decide_retry(u32::MAX, u32::MAX, FailureKind::Request { retryable: true }),
        RetryDecision::FailUser
    );
    const NOW: i64 = 1_700_000_000_123;
    for (attempt, base) in [
        15_000, 30_000, 60_000, 120_000, 300_000, 600_000, 1_200_000, 2_400_000, 3_600_000,
        7_200_000,
    ]
    .into_iter()
    .enumerate()
    {
        for jitter in [0, 29_999] {
            assert_eq!(
                retry_at_ms(None, NOW, attempt as u32, jitter),
                Some(NOW + base + i64::from(jitter))
            );
        }
    }
    assert_eq!(retry_at_ms(None, NOW, u32::MAX, 0), Some(NOW + 7_200_000));
    assert_eq!(retry_at_ms(None, NOW, 0, 30_000), None);
    assert_eq!(retry_at_ms(None, i64::MAX, 0, 0), None);
    for invalid in ["0", "-1", "bad-date"] {
        assert_eq!(retry_at_ms(Some(invalid), NOW, 0, 7), Some(NOW + 15_007));
    }
    let second = NOW / 1000 * 1000;
    for (header, at) in [
        ("1", second + 1_000),
        ("+2", second + 2_000),
        ("9999999", second + 86_400_000),
        ("Tue, 14 Nov 2023 22:13:30 GMT", second + 10_000),
        ("2023-11-14T22:13:30Z", second + 10_000),
        ("2023-11-14T22:13:30", second + 10_000),
        ("2023-11-14", second + 1_000),
        ("Tue, 14 Nov 2023 22:13:30 UTC", second + 10_000),
        ("14 Nov 23 22:13 GMT", second + 1_000),
        ("14 Nov 23 22:13 +0000", second + 1_000),
        ("Tuesday, 14-Nov-23 22:13:30 GMT", second + 10_000),
        ("Tue Nov 14 22:13:30 +0000 2023", second + 10_000),
        ("Tue Nov 14 22:13:30 UTC 2023", second + 10_000),
        ("Tue Nov 14 22:13:30 2023", second + 10_000),
        ("Nov 14 22:13:30.123", second + 1_000),
        ("01 Jan 69 00:00 GMT", second + 1_000),
        ("2023-11-14T23:13:30+01:00", second + 10_000),
        ("2023-11-14 22:13:30.123456789 +0000 UTC", second + 10_123),
    ] {
        assert_eq!(parse_retry_after_ms(header, NOW), Some(at), "{header}");
        assert_eq!(retry_at_ms(Some(header), NOW, 8, 29_999), Some(at));
    }
}

#[test]
fn retry_dates_match_go_field_bounds_and_zone_grammar() {
    const NOW: i64 = 1_700_000_000_123;
    // Answers executed against the actual pkg/dateutil.ParseString with Go 1.26.4,
    // time.Local=UTC. Invalid headers must fall back to TableBackoff plus jitter.
    let invalid = [
        "Tue, 14 Nov 2023 22:13:60 GMT",
        "Tue, 14 Nov 2023 22:13:30 banana",
        "2023-11-14T22:13:60Z",
        "2023-11-14T22:13:60",
        "Tuesday, 14-Nov-23 22:13:60 GMT",
        "Tue Nov 14 22:13:60 +0000 2023",
        "Tue Nov 14 22:13:60 UTC 2023",
        "Tue Nov 14 22:13:60 2023",
        "Nov 14 22:13:60",
        "2023-11-14 22:13:60 +0000 UTC",
        "Tue, 14 Nov 2023 22:13:30 AB",
        "Tue, 14 Nov 2023 22:13:30 ABCD",
        "Tue, 14 Nov 2023 22:13:30 ABCDE",
        "Tue, 14 Nov 2023 22:13:30 ABCDEF",
        "Tue, 14 Nov 2023 22:13:30 gmt",
        "Tue, 14 Nov 2023 22:13:30 UTC+1",
        "Tue, 14 Nov 2023 22:13:30 GMT+24",
        "Tue, 14 Nov 2023 22:13:30 GMT-24",
        "Tue, 14 Nov 2023 22:13:30 +24",
        "Tue, 14 Nov 2023 22:13:30 +1",
        "Tue, 14 Nov 2023 22:13:30 GMT+",
        "Tue, 14 Nov 2023 22:13:30 GMT+banana",
        "14 Nov 23 22:13 banana",
        "Tuesday, 14-Nov-23 22:13:30 banana",
        "Tue Nov 14 22:13:30 banana 2023",
        "2023-11-14 22:13:30 +0000 banana",
        "2023-00-14T22:13:30Z",
        "2023-13-14T22:13:30Z",
        "2023-11-00T22:13:30Z",
        "2023-11-32T22:13:30Z",
        "2023-02-29T22:13:30Z",
        "2023-11-14T24:13:30Z",
        "2023-11-14T22:60:30Z",
        "2023-11-14T22:13:30+25:00",
        "2023-11-14T22:13:30+00:61",
        "14 Nov 23 22:13 +2500",
        "Tue Nov 14 22:13:30 +0061 2023",
        "2023-11-14 22:13:30 +2500 ABC",
        "10000-11-14",
        "-001-11-14",
    ];
    let actual: Vec<_> = invalid
        .iter()
        .map(|header| {
            (
                *header,
                parse_retry_after_ms(header, NOW),
                retry_at_ms(Some(header), NOW, 0, 7),
            )
        })
        .collect();
    let expected: Vec<_> = invalid
        .iter()
        .map(|header| (*header, None, Some(NOW + 15_007)))
        .collect();
    assert_eq!(actual, expected);
    for (header, at) in [
        ("Tue, 14 Nov 2023 22:13:30 GMT", 1700000010000),
        ("Tue, 14 Nov 2023 22:13:30 UTC", 1700000010000),
        ("Tue, 14 Nov 2023 22:13:30 ABC", 1700000010000),
        ("Tue, 14 Nov 2023 22:13:30 ABCT", 1700000010000),
        ("Tue, 14 Nov 2023 22:13:30 ABCDT", 1700000010000),
        ("Tue, 14 Nov 2023 22:13:30 WITA", 1700000010000),
        ("Tue, 14 Nov 2023 22:13:30 ChST", 1700000010000),
        ("Tue, 14 Nov 2023 22:13:30 MeST", 1700000010000),
        ("Tue, 14 Nov 2023 22:13:30 GMT+1", 1700000010000),
        ("Tue, 14 Nov 2023 22:13:30 GMT-23", 1700000010000),
        ("Tue, 14 Nov 2023 22:13:30 GMT+0", 1700000010000),
        ("Tue, 14 Nov 2023 22:13:30 +00", 1700000010000),
        ("Tue, 14 Nov 2023 22:13:30 +23", 1700000010000),
        ("Tue, 14 Nov 2023 22:13:30 -23", 1700000010000),
        ("Tue, 14 Nov 2023 23:13:30 GMT+1", 1700003610000),
        ("Tue, 14 Nov 2023 23:59:59 GMT", 1700006399000),
        ("Wed, 14 Nov 2023 22:13:30 GMT", 1700000010000),
        ("2024-02-29T22:13:30Z", 1700086400000),
        ("2023-11-14T22:13:30+24:60", 1700000001000),
        ("2023-11-14T22:13:30-24:60", 1700086400000),
        ("14 Nov 23 22:13 +2460", 1700000001000),
        ("Tue Nov 14 22:13:30 +2460 2023", 1700000001000),
        ("2023-11-14 22:13:30 +0100 UTC", 1700000010000),
        ("2023-11-14 23:13:30 +0100 ABC", 1700000010000),
        ("2023-11-14T22:13:30,123456789123Z", 1700000010123),
        ("Tue, 14 Nov 2023 22:13:30.123456789123 GMT", 1700000010123),
        ("0000-01-01", 1700000001000),
        ("9999-12-31", 1700086400000),
    ] {
        assert_eq!(parse_retry_after_ms(header, NOW), Some(at), "{header}");
        assert_eq!(
            retry_at_ms(Some(header), NOW, 8, 29_999),
            Some(at),
            "{header}"
        );
    }
}

// Task24's one primary diagnostics owner: actual public calls, independent peers.
use sdk_transport::sdk_http::{
    Availability, ChainTermination, Coverage, ErrorSite, FailureOrigin, HeaderState, IoKindV1,
    LengthState, MAX_SDK_DIAGNOSTICS_JSON_SIZE, NoRetryInput, SdkCallFailure, SourceNodeKind,
    Uninspected, VersionParse,
};

fn assert_private(failure: &SdkCallFailure) {
    use std::error::Error;
    let before = failure.diagnostics();
    let mut output = [0; MAX_SDK_DIAGNOSTICS_JSON_SIZE];
    let used = before.write_json(&mut output).unwrap();
    assert!(used <= 16384);
    let json = std::str::from_utf8(&output[..used]).unwrap();
    let typed = failure.diagnostics_v2();
    assert_eq!(typed.base, before);
    let mut output_v2 = [0; MAX_SDK_DIAGNOSTICS_V2_JSON_SIZE];
    let used_v2 = typed.write_json(&mut output_v2).unwrap();
    let json_v2 = std::str::from_utf8(&output_v2[..used_v2]).unwrap();
    let debug_v2 = format!("{typed:?}");
    assert_eq!(typed, failure.diagnostics_v2());
    assert_eq!(
        typed.write_json(&mut [0; 1]),
        Err(sdk_transport::sdk_http::SdkDiagnosticsWriteError::UnsupportedDtoSize)
    );
    let debug = format!("{failure:?}");
    let display = failure.to_string();
    let source = failure.source().unwrap();
    assert!(source.downcast_ref::<SdkHttpError>().is_some());
    assert!(source.source().is_none());
    for rendered in [
        json,
        json_v2,
        debug_v2.as_str(),
        debug.as_str(),
        display.as_str(),
        &source.to_string(),
    ] {
        for canary in [
            "QUERY_CANARY_24",
            "HEADER_CANARY_24",
            "BODY_CANARY_24",
            "signing-secret",
            "http://",
            "00000000-0000-4000-a000-000000000000",
        ] {
            assert!(!rendered.contains(canary), "private data escaped");
        }
    }
    assert!(debug.len() <= 256 && display.len() <= 256);
    assert_eq!(before, failure.diagnostics());
    assert_eq!(
        before.write_json(&mut [0; 1]),
        Err(sdk_transport::sdk_http::SdkDiagnosticsWriteError::UnsupportedDtoSize)
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn diagnostics_q1_actual_refusal_retains_live_source_and_legacy_unit() {
    // Bind without listen; ownership prevents another process from taking the port.
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let url = format!(
        "http://{}/run?token=QUERY_CANARY_24",
        socket.local_addr().unwrap()
    );
    let client = SdkHttpClient::new(AddressPolicy::AllowLoopback);
    let call = || InitialSdkCall {
        url: &url,
        signing_key: b"signing-secret",
        edge_step_id: "$trigger",
        request: initial(br#"{"name":"e"}"#),
    };
    assert_eq!(
        client
            .execute_initial(call(), budget(), pending())
            .await
            .unwrap_err(),
        SdkHttpError::RequestFailed
    );
    let failure = client
        .execute_initial_detailed(call(), budget(), pending())
        .await
        .unwrap_err();
    assert_eq!(failure.legacy_code(), SdkHttpError::RequestFailed);
    let facts = failure.diagnostics();
    assert_eq!(facts.origin, FailureOrigin::EngineErr);
    assert_eq!(facts.site, Some(ErrorSite::SendAwait));
    assert!(
        facts.engine.expect("actual reqwest root missing").request,
        "actual reqwest request flag missing"
    );
    assert_eq!(
        facts.engine.unwrap().connect,
        Uninspected::UnboundedPublicTraversal
    );
    assert_eq!(facts.chain.termination, ChainTermination::End);
    assert!(
        facts
            .chain
            .nodes
            .iter()
            .flatten()
            .any(|node| node.kind == SourceNodeKind::KnownStdIo
                && node.io_kind == Some(IoKindV1::ConnectionRefused)
                && node.raw_os_error == Some(111)),
        "actual Linux IO source missing"
    );
    assert_eq!(facts.request.prepared_target, Availability::ExactPrivate);
    let typed = failure.diagnostics_v2();
    assert_eq!(typed.base, facts);
    assert_eq!(
        typed.hyper_protocol.coverage,
        HyperProtocolCoverageV2::CompleteForThisV2
    );
    assert_eq!(typed.hyper_protocol.matched_nodes, 0);
    assert!(typed.hyper_protocol.nodes.iter().all(Option::is_none));
    assert_private(&failure);
    assert_eq!(failure.into_legacy(), SdkHttpError::RequestFailed);
}

async fn actual_body_failure(
    client: &SdkHttpClient,
    headers: &str,
    prefix: &[u8],
    declared: usize,
    query: &str,
    step: &str,
    detailed: bool,
) -> Result<SdkCallFailure, SdkHttpError> {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/run?{query}", listener.local_addr().unwrap());
    let headers = headers.to_owned();
    let prefix = prefix.to_vec();
    let peer = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let (mut stream, received) = receive(stream).await;
        verify_signature(&received);
        stream.write_all(format!("HTTP/1.1 500 Test\r\nContent-Length: {declared}\r\nConnection: close\r\n{headers}\r\n").as_bytes()).await.unwrap();
        stream.write_all(&prefix).await.unwrap();
        // Give the real reader a chance to return a prefix; no production barrier.
        tokio::time::sleep(Duration::from_millis(20)).await;
        drop(stream);
        assert!(
            timeout(Duration::from_millis(25), listener.accept())
                .await
                .is_err(),
            "hidden retry"
        );
    });
    let call = InitialSdkCall {
        url: &url,
        signing_key: b"signing-secret",
        edge_step_id: step,
        request: initial(br#"{"name":"e","data":"BODY_CANARY_24"}"#),
    };
    let result = if detailed {
        Ok(client
            .execute_initial_detailed(call, budget(), pending())
            .await
            .unwrap_err())
    } else {
        Err(client
            .execute_initial(call, budget(), pending())
            .await
            .unwrap_err())
    };
    timeout(Duration::from_secs(3), peer)
        .await
        .unwrap()
        .unwrap();
    result
}

#[tokio::test]
async fn diagnostics_q2_real_partial_head_empty_and_nonempty_body() {
    let client = SdkHttpClient::new(AddressPolicy::AllowLoopback);
    let headers = "X-Inngest-SDK: inngest-js:v3.2.1\r\nX-Inngest-No-Retry: true\r\nX-Inngest-Req-Version: 2\r\nRetry-After: 1\r\n";
    for prefix in [&b""[..], &b"x"[..]] {
        assert_eq!(
            actual_body_failure(&client, headers, prefix, 10, "", "$trigger", false)
                .await
                .err(),
            Some(SdkHttpError::ResponseBodyFailed)
        );
        let failure = actual_body_failure(&client, headers, prefix, 10, "", "$trigger", true)
            .await
            .unwrap();
        assert_eq!(failure.legacy_code(), SdkHttpError::ResponseBodyFailed);
        let facts = failure.diagnostics();
        assert_eq!(facts.site, Some(ErrorSite::BodyAwait));
        assert!(facts.engine.is_some());
        let head = facts.head.expect("actual pre-body head missing");
        assert_eq!(head.http_status, 500);
        assert_eq!(head.sdk_marker, HeaderState::PresentUsable);
        assert_eq!(head.request_version, Some(2));
        assert_eq!(head.version_parse, VersionParse::PresentParsed);
        assert_eq!(head.no_retry_input, NoRetryInput::ExactTrue);
        assert_eq!(head.outer_head_no_retry, Some(true));
        assert_eq!(head.retry_at_ms, None);
        assert!(!head.retry_at_computed && !head.stream_envelope_finalized);
        assert_eq!(
            head.declared_content_length.state,
            LengthState::ParsedHeader
        );
        assert_eq!(head.declared_content_length.value, Some(10));
        assert_eq!(head.selected[3].bytes, 1);
        assert_eq!(
            facts.body.accepted_prefix_bytes,
            prefix.len() as u64,
            "actual nonempty chunk must be observed"
        );
        assert_eq!(facts.body.observed_at_least, prefix.len() as u64);
        assert_eq!(facts.body.private_prefix, Availability::ExactPrivate);
        assert!(!facts.body.complete);
        assert_private(&failure);
    }
}

#[tokio::test]
async fn diagnostics_q3_actual_overcap_count_is_not_declared_length() {
    let client = SdkHttpClient::new(AddressPolicy::AllowLoopback);
    let body = vec![b'x'; MAX_SDK_RESPONSE_BODY_SIZE + 1];
    let declared_length = body.len();
    let failure = actual_body_failure(&client, "", &body, declared_length, "", "$trigger", true)
        .await
        .unwrap();
    assert_eq!(failure.legacy_code(), SdkHttpError::ResponseTooLarge);
    let facts = failure.diagnostics();
    assert_eq!(facts.origin, FailureOrigin::BodyLimit);
    assert_eq!(facts.engine, None);
    assert_eq!(
        facts.head.unwrap().declared_content_length.value,
        Some(declared_length as u64)
    );
    assert_eq!(
        facts.body.observed_at_least, declared_length as u64,
        "actual returned chunks, not declared length"
    );
    assert!(facts.body.accepted_prefix_bytes <= MAX_SDK_RESPONSE_BODY_SIZE as u64);
    assert_eq!(
        facts.body.accepted_prefix_bytes + facts.body.returned_chunk_bytes.unwrap(),
        declared_length as u64
    );
    assert!(facts.body.limit_exceeded && !facts.body.complete);
    assert_eq!(facts.body.private_prefix, Availability::OverLimit);
}

#[tokio::test]
async fn diagnostics_q5_selected_stops_have_no_engine_and_same_client_b_succeeds() {
    let client = SdkHttpClient::new(AddressPolicy::AllowLoopback);
    for cancel in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/run", listener.local_addr().unwrap());
        let (tx, rx) = tokio::sync::oneshot::channel();
        let peer = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let (mut stream, _) = receive(stream).await;
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nx")
                .await
                .unwrap();
            tx.send(()).unwrap();
            assert_eq!(
                timeout(Duration::from_secs(2), stream.read(&mut [0]))
                    .await
                    .unwrap()
                    .unwrap(),
                0
            );
            let (stream, _) = listener.accept().await.unwrap();
            let (stream, request) = receive(stream).await;
            verify_signature(&request);
            reply(stream, 200, "X-Inngest-SDK: inngest-js:v3.2.1\r\n", b"B").await;
        });
        let cancellation = async {
            if cancel {
                rx.await.unwrap();
            } else {
                pending::<()>().await;
            }
        };
        let failure = client
            .execute_initial_detailed(
                InitialSdkCall {
                    url: &url,
                    signing_key: b"signing-secret",
                    edge_step_id: "$trigger",
                    request: initial(br#"{"name":"a"}"#),
                },
                CallBudget::new(
                    Instant::now() + Duration::from_millis(500),
                    Duration::from_millis(100),
                )
                .unwrap(),
                cancellation,
            )
            .await
            .unwrap_err();
        assert_eq!(
            failure.legacy_code(),
            if cancel {
                SdkHttpError::Cancelled
            } else {
                SdkHttpError::DeadlineExceeded
            }
        );
        let facts = failure.diagnostics();
        assert_eq!(
            facts.origin,
            if cancel {
                FailureOrigin::CancellationReady
            } else {
                FailureOrigin::CallDeadlineElapsed
            }
        );
        assert_eq!(facts.engine, None);
        assert_eq!(facts.site, None);
        assert_eq!(facts.chain.termination, ChainTermination::NoEngine);
        assert_eq!(facts.body.private_prefix, Availability::Unavailable);
        let typed = failure.diagnostics_v2();
        assert_eq!(typed.base, facts);
        assert_eq!(
            typed.hyper_protocol.coverage,
            HyperProtocolCoverageV2::NoEngine
        );
        assert_eq!(typed.hyper_protocol.matched_nodes, 0);
        assert!(typed.hyper_protocol.nodes.iter().all(Option::is_none));
        assert_private(&failure);
        let response = client
            .execute_initial_detailed(
                InitialSdkCall {
                    url: &url,
                    signing_key: b"signing-secret",
                    edge_step_id: "$trigger",
                    request: initial(br#"{"name":"b"}"#),
                },
                budget(),
                pending(),
            )
            .await
            .unwrap();
        assert_eq!(response.body, b"B");
        assert!(response.is_sdk);
        timeout(Duration::from_secs(2), peer)
            .await
            .unwrap()
            .unwrap();
    }
}

#[tokio::test]
async fn diagnostics_q6_privacy_and_bounded_header_target_refusal() {
    let client = SdkHttpClient::new(AddressPolicy::AllowLoopback);
    let headers = "X-Inngest-SDK: HEADER_CANARY_24\r\n";
    let failure = actual_body_failure(
        &client,
        headers,
        b"BODY_CANARY_24",
        100,
        "token=QUERY_CANARY_24",
        "$trigger",
        true,
    )
    .await
    .unwrap();
    assert_private(&failure);
    assert_eq!(failure.diagnostics().body.accepted_prefix_bytes, 14);
    let headers = format!("X-Inngest-SDK: {}\r\n", "h".repeat(1025));
    let failure = actual_body_failure(&client, &headers, b"", 10, "", "$trigger", true)
        .await
        .unwrap();
    assert_eq!(failure.legacy_code(), SdkHttpError::ResponseBodyFailed);
    assert_eq!(
        failure.diagnostics().coverage.header,
        Coverage::UnsupportedHeaderBytes
    );
    assert_eq!(
        failure.diagnostics().head.unwrap().sdk_marker,
        HeaderState::OverLimit
    );
    assert_eq!(
        failure.diagnostics().head.unwrap().outer_head_no_retry,
        None
    );
    // prepare_url re-encodes these valid raw query brackets. Raw admission remains
    // below8192, while normalized target exceeds its independent diagnostic cap.
    // Valid UTF8 is not enough for HeaderValue::to_str: retain that actual
    // parser usability/fallback distinction in both the head and completed API.
    let failure = actual_body_failure(
        &client,
        "X-Inngest-SDK: é\r\nX-Inngest-Req-Version: é\r\nX-Inngest-No-Retry: é\r\n",
        b"",
        10,
        "",
        "$trigger",
        true,
    )
    .await
    .unwrap();
    let head = failure.diagnostics().head.unwrap();
    assert_eq!(head.sdk_marker, HeaderState::PresentUnusable);
    assert_eq!(head.version_parse, VersionParse::DefaultedInvalid);
    assert_eq!(head.request_version, Some(0));
    assert_eq!(head.no_retry_input, NoRetryInput::Unusable);
    assert_eq!(head.outer_head_no_retry, Some(false));
    let query = format!("x={}", "[".repeat(3000));
    let failure = actual_body_failure(&client, "", b"", 10, &query, "$trigger", true)
        .await
        .unwrap();
    assert_eq!(failure.legacy_code(), SdkHttpError::ResponseBodyFailed);
    assert_eq!(
        failure.diagnostics().request.prepared_target,
        Availability::OverLimit
    );
    assert_eq!(
        failure.diagnostics().coverage.request,
        Coverage::UnsupportedTargetBytes
    );
    assert_private(&failure);
}

// Task29 protocol owner: independent wire literals, actual SDK errors only.
async fn protocol_failure(
    wire: &'static [u8],
    detailed: bool,
) -> Result<SdkCallFailure, SdkHttpError> {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "http://{}/run?token=QUERY_CANARY_24",
        listener.local_addr().unwrap()
    );
    let peer = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let (mut stream, request) = receive(stream).await;
        verify_signature(&request);
        stream.write_all(wire).await.unwrap();
        drop(stream);
        assert!(
            timeout(Duration::from_millis(25), listener.accept())
                .await
                .is_err(),
            "hidden protocol retry"
        );
    });
    let client = SdkHttpClient::new(AddressPolicy::AllowLoopback);
    let call = InitialSdkCall {
        url: &url,
        signing_key: b"signing-secret",
        edge_step_id: "$trigger",
        request: initial(br#"{"name":"e"}"#),
    };
    let result = if detailed {
        Ok(client
            .execute_initial_detailed(call, budget(), pending())
            .await
            .unwrap_err())
    } else {
        Err(client
            .execute_initial(call, budget(), pending())
            .await
            .unwrap_err())
    };
    timeout(Duration::from_secs(2), peer)
        .await
        .unwrap()
        .unwrap();
    result
}

const PROTOCOL_V1_JSON: &str = r#"{"v":1,"legacy_code":"RequestFailed","origin":"EngineErr","site":"SendAwait","last_observed":"BeforeHead","engine":{"builder":false,"redirect":false,"status_error":false,"request":true,"body":false,"decode":false,"upgrade":false,"status":null,"error_url_present":true,"connect":"UnboundedPublicTraversal","timeout":"UnboundedPublicTraversal","dns":"UnboundedPublicTraversal"},"chain":{"nodes":[{"kind":"ReqwestRoot","io_kind":null,"raw_os_error":null},{"kind":"OtherSource","io_kind":null,"raw_os_error":null},{"kind":"OtherSource","io_kind":null,"raw_os_error":null},null,null,null,null,null],"len":3,"termination":"End"},"reported_tls":"NotInspectedV1","reported_protocol":"NotInspectedV1","request":{"method":"Post","prepared_target":"ExactPrivate","request_binding":"ExactPrivate"},"head":null,"body":{"accepted_prefix_bytes":0,"returned_chunk_bytes":null,"observed_at_least":0,"complete":false,"response_limit":8388608,"limit_exceeded":false,"private_prefix":"Unavailable"},"coverage":{"request":"CompleteForThisV1","header":"Unavailable","source_chain":"CompleteForThisV1","body_prefix":"Unavailable"},"response_err":"NotProducedByThisOwner"}"#;

use sdk_transport::sdk_http::{
    HyperProtocolCoverageV2, HyperProtocolFactsV2, MAX_SDK_DIAGNOSTICS_V2_JSON_SIZE,
    SdkFailureDiagnosticsV2,
};

fn protocol_context(failure: &SdkCallFailure, id: &str) -> SdkFailureDiagnosticsV2 {
    assert_eq!(failure.legacy_code(), SdkHttpError::RequestFailed);
    let before = failure.diagnostics();
    let mut output = [0; MAX_SDK_DIAGNOSTICS_JSON_SIZE];
    let used = before.write_json(&mut output).unwrap();
    assert_eq!(
        std::str::from_utf8(&output[..used]).unwrap(),
        PROTOCOL_V1_JSON,
        "literal pre-typed V1 changed"
    );
    let typed = failure.diagnostics_v2();
    assert_eq!(typed.v, 2);
    assert_eq!(typed.base, before);
    assert_eq!(before, failure.diagnostics());
    println!("LEGACY_V1_OK {id}");
    assert_eq!(
        typed.hyper_protocol.coverage,
        HyperProtocolCoverageV2::CompleteForThisV2
    );
    assert!(
        typed.hyper_protocol.matched_nodes > 0,
        "actual Hyper protocol node missing"
    );
    let matches = typed.hyper_protocol.nodes.iter().flatten().count();
    assert_eq!(matches, usize::from(typed.hyper_protocol.matched_nodes));
    for (index, slot) in typed.hyper_protocol.nodes.iter().enumerate() {
        if slot.is_some() {
            assert!(index < usize::from(before.chain.len));
            assert!(before.chain.nodes[index].is_some());
        }
    }
    let mut serialized = [0; MAX_SDK_DIAGNOSTICS_V2_JSON_SIZE];
    typed.write_json(&mut serialized).unwrap();
    assert_eq!(typed, failure.diagnostics_v2());
    assert_private(failure);
    typed
}

#[tokio::test]
async fn diagnostics_v2_t1_actual_parse_and_status_categories() {
    for (id, wire, status) in [
        (
            "header",
            &b"HTTP/1.1 200 OK\r\nMalformed Header Without Colon\r\n\r\n"[..],
            false,
        ),
        ("status", &b"HTTP/1.1 abc Broken\r\n\r\n"[..], true),
    ] {
        assert_eq!(
            protocol_failure(wire, false).await.err(),
            Some(SdkHttpError::RequestFailed)
        );
        let failure = protocol_failure(wire, true).await.unwrap();
        let typed = protocol_context(&failure, id);
        let expected = HyperProtocolFactsV2 {
            is_parse: true,
            is_parse_status: status,
            is_incomplete_message: false,
        };
        assert!(
            typed
                .hyper_protocol
                .nodes
                .iter()
                .flatten()
                .any(|actual| *actual == expected),
            "protocol predicate mismatch for {id}"
        );
        if id == "header" {
            assert_public_data_bound(typed);
        }
    }
}

#[tokio::test]
async fn diagnostics_v2_t2_actual_prestatus_incomplete_message() {
    assert_eq!(
        protocol_failure(b"", false).await.err(),
        Some(SdkHttpError::RequestFailed)
    );
    let failure = protocol_failure(b"", true).await.unwrap();
    let typed = protocol_context(&failure, "eof");
    let expected = HyperProtocolFactsV2 {
        is_parse: false,
        is_parse_status: false,
        is_incomplete_message: true,
    };
    assert!(
        typed
            .hyper_protocol
            .nodes
            .iter()
            .flatten()
            .any(|actual| *actual == expected),
        "actual incomplete-message predicate missing"
    );
}

// Harmless public DATA serialization only. This does not manufacture an engine
// error, exercise a source category or claim valid capture/authority for this DTO.
fn assert_public_data_bound(mut dto: SdkFailureDiagnosticsV2) {
    use sdk_transport::sdk_http as d;
    dto.v = u8::MAX;
    let base = &mut dto.base;
    base.v = u8::MAX;
    base.legacy_code = d::LegacySdkCodeV1::UnsupportedContentEncoding;
    base.origin = FailureOrigin::CallDeadlineElapsed;
    base.site = Some(ErrorSite::BodyLimit);
    base.chain.nodes = [Some(d::SourceNodeV1 {
        kind: SourceNodeKind::KnownStdIo,
        io_kind: Some(IoKindV1::ConnectionAborted),
        raw_os_error: Some(i32::MIN),
    }); 8];
    base.chain.len = 8;
    base.chain.termination = ChainTermination::DepthLimit;
    if let Some(engine) = &mut base.engine {
        engine.status = Some(u16::MAX);
    }
    base.head = Some(d::ResponseHeadV1 {
        http_status: u16::MAX,
        observed_http_version: d::ObservedHttpVersion::Other,
        stage: d::HeadStage::OuterHttpAfterReqwestProcessing,
        stream_envelope_finalized: false,
        selected: [d::SelectedHeaderV1 {
            state: HeaderState::AbsentAtSdkBoundary,
            bytes: u64::MAX,
            second_value_present: false,
        }; 7],
        sdk_marker: HeaderState::AbsentAtSdkBoundary,
        request_version: Some(i64::MIN),
        version_parse: VersionParse::DefaultedInvalid,
        no_retry_input: NoRetryInput::OtherUsable,
        outer_head_no_retry: Some(false),
        retry_at_ms: Some(i64::MIN),
        retry_at_computed: false,
        declared_content_length: d::DeclaredLengthV1 {
            state: LengthState::MissingAtSdk,
            value: Some(u64::MAX),
            source: d::LengthSource::UntrustedSdkVisibleHeader,
        },
        decoded_length_hint: Some(u64::MAX),
    });
    base.body.accepted_prefix_bytes = u64::MAX;
    base.body.returned_chunk_bytes = Some(u64::MAX);
    base.body.observed_at_least = u64::MAX;
    base.body.response_limit = u64::MAX;
    base.body.private_prefix = Availability::ExactPrivate;
    base.coverage = d::DiagnosticCoverageV1 {
        request: Coverage::UnsupportedPrefixCapacity,
        header: Coverage::UnsupportedPrefixCapacity,
        source_chain: Coverage::UnsupportedPrefixCapacity,
        body_prefix: Coverage::UnsupportedPrefixCapacity,
    };
    dto.hyper_protocol.nodes = [Some(HyperProtocolFactsV2 {
        is_parse: false,
        is_parse_status: false,
        is_incomplete_message: false,
    }); 8];
    dto.hyper_protocol.matched_nodes = 8;
    dto.hyper_protocol.coverage = HyperProtocolCoverageV2::UnsupportedSourceDepth;
    let mut output = [0xA5; 16416];
    let used = dto.write_json(&mut output).unwrap();
    assert!(used <= 15488, "public DTO static reservation exceeded");
    assert!(output[used..].iter().all(|byte| *byte == 0xA5));
    assert_eq!(
        dto.write_json(&mut [0; 1]),
        Err(d::SdkDiagnosticsWriteError::UnsupportedDtoSize)
    );
}

#[test]
fn a_batched_initial_request_carries_every_event_with_the_first_as_event() {
    let later = vec![
        br#"{"id":"b","name":"fixture/batch","data":{"n":2},"ts":2}"#.to_vec(),
        br#"{"id":"c","name":"fixture/batch","data":{"n":3},"ts":3}"#.to_vec(),
    ];
    let request = InitialRequest {
        later_events_json: &later,
        ..initial(br#"{"id":"a","name":"fixture/batch","data":{"n":1},"ts":1}"#)
    };
    let body = sdk_transport::sdk_request::initial_request_body(request).unwrap();
    let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["event"]["id"], "a");
    let ids: Vec<&str> = body["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|event| event["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["a", "b", "c"]);
    // Go sends numbers as float64: the data of every event is normalized alike.
    assert_eq!(body["events"][2]["data"]["n"], 3.0);
}

#[test]
fn initial_request_can_include_prepopulated_from_step_state() {
    let steps = BTreeMap::from([
        (
            "finished".to_owned(),
            br#"{"data":{"value":"replayed"}}"#.to_vec(),
        ),
        (
            "target".to_owned(),
            br#"{"input":[{"override":true}]}"#.to_vec(),
        ),
    ]);
    let stack = vec!["finished".to_owned()];
    let request = sdk_transport::sdk_request::initial_request_body_with_state(
        initial(br#"{"id":"a","name":"fixture/replay","data":{}}"#),
        &steps,
        &stack,
        1024,
    )
    .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&request).unwrap();

    assert_eq!(body["version"], -1);
    assert_eq!(
        body["ctx"]["stack"]["stack"],
        serde_json::json!(["finished"])
    );
    assert_eq!(body["ctx"]["stack"]["current"], 0);
    assert_eq!(
        body["steps"]["finished"],
        serde_json::json!({"data":{"value":"replayed"}})
    );
    assert_eq!(
        body["steps"]["target"],
        serde_json::json!({"input":[{"override":true}]})
    );
}
