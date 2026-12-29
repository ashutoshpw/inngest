use sdk_transport::{
    sdk_http::{MAX_SDK_RESPONSE_BODY_SIZE, SdkHttpResponse},
    sdk_response::{
        FailureClass, MAX_M2_OUTPUT_SIZE, ParsedOutput, SdkDisposition, SdkResponseError,
        StepErrorAction, decode, decode_direct,
    },
};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Oracles {
    generators: Vec<Generator>,
    outputs: Vec<Output>,
    responses: Vec<Response>,
}
#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Generator {
    name: String,
    body: String,
    no_retry: bool,
    error: String,
    ops: Option<Vec<Op>>,
}
#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Op {
    op: String,
    #[serde(rename = "ID")]
    id: String,
    name: String,
    data: Option<String>,
    #[serde(rename = "ErrorJSON")]
    error_json: Option<String>,
}
#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Output {
    name: String,
    body: String,
    kind: String,
    #[serde(rename = "JSON")]
    json: String,
}
#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Response {
    name: String,
    status: u16,
    #[serde(rename = "SDK")]
    sdk: bool,
    no_retry: bool,
    body: String,
    content_type: String,
    #[serde(rename = "RetryAtMS")]
    retry_at_ms: Option<i64>,
    error: String,
    kind: String,
    #[serde(rename = "JSON")]
    json: String,
}
fn oracles() -> Oracles {
    serde_json::from_str(include_str!("fixtures/response-v1/go-oracles.json")).unwrap()
}
fn response(status: u16, body: &[u8]) -> SdkHttpResponse {
    SdkHttpResponse {
        status,
        body: body.to_vec(),
        sdk_version: Some("inngest-js:v3.0.0".into()),
        request_version: 2,
        is_sdk: true,
        no_retry: false,
        retry_after: Some("17".into()),
        retry_at_ms: None,
        content_type: Some("application/json".into()),
    }
}
fn kind(output: &ParsedOutput) -> &str {
    match output {
        ParsedOutput::Empty => "<nil>",
        ParsedOutput::Object(_) => "map[string]interface {}",
        ParsedOutput::RawJson(_) => "json.RawMessage",
        ParsedOutput::Text(_) => "string",
    }
}

// Independent Go output literals protect float64-vs-RawMessage semantics,
// framing, string fallback, compaction and HTML escapes at the real API.
#[test]
fn final_outputs_match_actual_go_representation_and_marshal() {
    for c in oracles().outputs {
        let result = decode(response(200, c.body.as_bytes()));
        if matches!(c.name.as_str(), "duplicate-object" | "object-surrogate") {
            assert_eq!(
                result.unwrap_err().error,
                SdkResponseError::UnsupportedJsonRepresentation
            );
            continue;
        }
        let decoded = result.unwrap_or_else(|e| panic!("{}: {e:?}", c.name));
        let SdkDisposition::RunComplete(output) = decoded.disposition else {
            panic!("{}", c.name)
        };
        assert_eq!(output.json(), c.json.as_bytes(), "{}", c.name);
        assert_eq!(kind(&output), c.kind, "{}", c.name);
    }
}

// Includes every accepted baseline parser case, supplemented by the actual Go
// oracle's malformed, error, raw-data and unsupported-operation answers.
#[test]
fn generators_validate_before_profile_admission_and_preserve_raw_facts() {
    for c in oracles().generators {
        let mut source = response(206, c.body.as_bytes());
        source.no_retry = c.no_retry;
        let result = decode(source);
        if !c.error.is_empty() {
            let failed = result.unwrap_err();
            assert!(
                matches!(
                    failed.error,
                    SdkResponseError::InvalidGenerator | SdkResponseError::MissingStepError
                ),
                "{}: {failed:?}; Go: {}",
                c.name,
                c.error
            );
            assert_eq!(failed.retryable(), !c.no_retry, "{}", c.name);
            continue;
        }
        let expected = c.ops.unwrap();
        if matches!(
            c.name.as_str(),
            "duplicate-envelope" | "unicode-field-alias" | "surrogate-name"
        ) {
            assert_eq!(
                result.unwrap_err().error,
                SdkResponseError::UnsupportedJsonRepresentation
            );
            continue;
        }
        // Batches carrying results stay refused.
        if expected.len() > 1 {
            assert_eq!(
                result.unwrap_err().error,
                SdkResponseError::UnsupportedParallel,
                "{}",
                c.name
            );
            continue;
        }
        if c.name == "metadata" {
            assert_eq!(
                result.unwrap_err().error,
                SdkResponseError::UnsupportedMetadata
            );
            continue;
        }
        let expected = &expected[0];
        if expected.op == "StepPlanned" {
            let SdkDisposition::Parallel(ops) = result.unwrap().disposition else {
                panic!("{}", c.name)
            };
            assert_eq!(ops.len(), 1, "{}", c.name);
            assert_eq!(ops[0].id, expected.id, "{}", c.name);
            continue;
        }
        if !matches!(
            expected.op.as_str(),
            "StepRun" | "StepError" | "StepFailed" | "Sleep"
        ) {
            let failed = result.unwrap_err();
            assert_eq!(
                failed.error,
                SdkResponseError::UnsupportedOpcode(expected.op.clone()),
                "{}",
                c.name
            );
            assert!(!failed.retryable());
            continue;
        }
        let decoded = result.unwrap_or_else(|e| panic!("{}: {e:?}", c.name));
        let (SdkDisposition::StepRun(op)
        | SdkDisposition::StepError(op)
        | SdkDisposition::StepFailed(op)
        | SdkDisposition::Sleep(op)) = decoded.disposition
        else {
            panic!("{}", c.name)
        };
        assert_eq!(op.op, expected.op, "{}", c.name);
        assert_eq!(op.id, expected.id, "{}", c.name);
        assert_eq!(
            op.display_name.as_deref().unwrap_or(if op.name.is_empty() {
                &op.id
            } else {
                &op.name
            }),
            expected.name,
            "{}",
            c.name
        );
        assert_eq!(
            op.data.as_ref().map(|v| v.get()),
            expected.data.as_deref(),
            "{} raw data",
            c.name
        );
        let actual_error = op.error.as_ref().map(|e| serde_json::to_value(e).unwrap());
        let expected_error = expected
            .error_json
            .as_ref()
            .map(|e| serde_json::from_str::<serde_json::Value>(e).unwrap());
        assert_eq!(actual_error, expected_error, "{}", c.name);
        if let (Some(error), Some(expected)) = (&op.error, &expected.error_json) {
            let raw: std::collections::BTreeMap<String, Box<serde_json::value::RawValue>> =
                serde_json::from_str(expected).unwrap();
            for (field, value) in [("data", &error.data), ("cause", &error.cause)] {
                assert_eq!(
                    value.as_ref().map(|v| v.get()),
                    raw.get(field).map(|v| v.get()),
                    "{} raw error {field}",
                    c.name
                );
            }
        }
    }
}

#[test]
fn request_errors_keep_actual_go_output_and_transport_metadata() {
    for c in oracles().responses {
        let mut source = response(c.status, c.body.as_bytes());
        source.is_sdk = c.sdk;
        source.no_retry = c.no_retry;
        source.content_type = Some(c.content_type);
        source.retry_at_ms = c.retry_at_ms;
        let result = decode(source);
        if c.error.is_empty() {
            let d = result.unwrap();
            let SdkDisposition::RunComplete(output) = d.disposition else {
                panic!("{}", c.name)
            };
            assert_eq!(output.json(), c.json.as_bytes(), "{}", c.name);
            assert_eq!(kind(&output), c.kind, "{}", c.name);
            continue;
        }
        let failed = result.unwrap_err();
        let output = failed.output.as_ref().unwrap();
        assert_eq!(output.json(), c.json.as_bytes(), "{}", c.name);
        assert_eq!(kind(output), c.kind, "{}", c.name);
        assert_eq!(failed.retryable(), !c.no_retry, "{}", c.name);
        assert_eq!(failed.source.retry_at_ms, c.retry_at_ms);
        assert_eq!(failed.source.retry_after.as_deref(), Some("17"));
    }
    for (status, body, is_sdk) in [
        (200, b"null".as_slice(), false),
        (206, b"[]", false),
        (206, b"[null]", true),
        (200, b"true", true),
        (206, br#"{"op":"StepRun","id":"s"}"#, true),
    ] {
        for no_retry in [false, true] {
            let mut source = response(status, body);
            source.is_sdk = is_sdk;
            source.no_retry = no_retry;
            source.request_version = 9_007_199_254_740_993;
            source.retry_at_ms = Some(1_700_000_017_000);
            let expected = response(status, body);
            let result = decode(source);
            let source = match result {
                Ok(d) => d.source,
                Err(e) => *e.source,
            };
            assert_eq!(source.body, expected.body);
            assert_eq!(source.status, status);
            assert_eq!(source.request_version, 9_007_199_254_740_993);
            assert_eq!(source.no_retry, no_retry);
            assert_eq!(source.retry_after, expected.retry_after);
            assert_eq!(source.retry_at_ms, Some(1_700_000_017_000));
            assert_eq!(source.sdk_version, expected.sdk_version);
            assert_eq!(source.content_type, expected.content_type);
        }
    }
    let failed = decode({
        let mut r = response(200, b"null");
        r.is_sdk = false;
        r
    })
    .unwrap_err();
    assert_eq!(failed.error, SdkResponseError::NotSdk);
    assert!(failed.retryable());
}

#[test]
fn step_error_retries_or_discovers_error_without_becoming_function_failure() {
    for op in ["StepError", "StepFailed"] {
        for no_retry in [false, true] {
            // Wire noRetry is deliberately opposite to the header. StepError
            // overwrites it; explicit StepFailed retains the wire field in Go.
            let body = format!(
                r#"{{"op":"{op}","id":"s","error":{{"message":"bad","noRetry":{}}}}}"#,
                !no_retry
            );
            let mut r = response(206, body.as_bytes());
            r.no_retry = no_retry;
            let d = decode(r).unwrap();
            let (SdkDisposition::StepError(decoded) | SdkDisposition::StepFailed(decoded)) =
                d.disposition
            else {
                panic!()
            };
            assert_eq!(
                decoded.error.as_ref().unwrap().no_retry,
                if op == "StepError" {
                    no_retry
                } else {
                    !no_retry
                }
            );
            for (attempt, max_attempts, exhausted) in [
                (0, 5, false),
                (3, 5, false),
                (4, 5, true),
                (0, 1, true),
                (u32::MAX, u32::MAX, true),
            ] {
                assert_eq!(
                    decoded.step_error_action(attempt, max_attempts),
                    Some(if op == "StepFailed" || no_retry || exhausted {
                        StepErrorAction::DiscoverError
                    } else {
                        StepErrorAction::RetryCurrent
                    })
                );
            }
        }
    }
    let d = decode(response(206, br#"{"op":"StepFailed"}"#)).unwrap();
    assert!(matches!(d.disposition, SdkDisposition::StepFailed(_))); // Go allows Error=nil.
}

#[test]
fn profile_limits_and_unqualified_shapes_fail_closed() {
    // Includes the Go Output wrapper and HTML escaping, not only data length.
    for (data, admitted) in [
        ("x".repeat(MAX_M2_OUTPUT_SIZE - 11), true),
        ("x".repeat(MAX_M2_OUTPUT_SIZE - 10), false),
        ("<".repeat(MAX_M2_OUTPUT_SIZE / 6), false),
    ] {
        let body = format!(r#"{{"op":"StepRun","id":"s","data":"{data}"}}"#);
        let result = decode(response(206, body.as_bytes()));
        if admitted {
            assert!(result.is_ok());
        } else {
            assert_eq!(
                result.unwrap_err().error,
                SdkResponseError::ProfileSizeLimit
            );
        }
    }
    for body in [
        br#"{"op":"StepRun","opts":{"type":"step.ai.wrap"}}"#.as_slice(),
        br#"{"op":"StepRun","metadata":[{}]}"#,
        br#"{"op":"StepRun","opts":{"input":{"a":1,"a":2}}}"#,
    ] {
        let failed = decode(response(206, body)).unwrap_err();
        assert!(!failed.retryable());
    }
    let failed = decode(response(200, &[0xff, 0xfe])).unwrap_err();
    assert_eq!(
        failed.error,
        SdkResponseError::UnsupportedJsonRepresentation
    );
    let failed = decode(response(206, &vec![b' '; MAX_SDK_RESPONSE_BODY_SIZE + 1])).unwrap_err();
    assert_eq!(failed.error, SdkResponseError::ProfileSizeLimit);
    assert_eq!(failed.class(), FailureClass::Unrepresentable);
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct RepairOracles {
    generators: Vec<Generator>,
    outputs: Vec<RepairOutput>,
    responses: Vec<Response>,
}
#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct RepairOutput {
    name: String,
    body: String,
    kind: String,
    #[serde(rename = "JSON")]
    json: String,
    marshal_error: String,
    #[serde(rename = "JSONValid")]
    json_valid: bool,
    wrapped_valid: bool,
}
fn repair_oracles() -> RepairOracles {
    serde_json::from_str(include_str!("fixtures/response-v1/repair4-go-oracles.json")).unwrap()
}
fn blocked(
    result: Result<
        sdk_transport::sdk_response::DecodedSdkResponse,
        sdk_transport::sdk_response::SdkResponseFailure,
    >,
    body: &str,
    name: &str,
) {
    let Err(failed) = result else {
        panic!("{name}: unexpectedly admitted")
    };
    assert_eq!(
        failed.error,
        SdkResponseError::UnsupportedJsonRepresentation,
        "{name}"
    );
    assert_eq!(failed.class(), FailureClass::Unrepresentable, "{name}");
    assert!(!failed.retryable(), "{name}");
    assert_eq!(failed.source.body, body.as_bytes(), "{name}: source body");
}
// Real Go parser results protect whole-input depth, including opcode/array and
// error wrappers. RawValue comparisons preserve tokens without recursive Value.
#[test]
fn repair4_generator_depth_limits_match_go_input() {
    for c in repair_oracles()
        .generators
        .into_iter()
        .filter(|c| c.name.starts_with("depth-"))
    {
        let result = decode(response(206, c.body.as_bytes()));
        if !c.error.is_empty() {
            let Err(failed) = result else {
                panic!("{}: Go rejected depth; Rust admitted", c.name)
            };
            assert_eq!(
                failed.error,
                SdkResponseError::InvalidGenerator,
                "{}",
                c.name
            );
            assert_eq!(failed.class(), FailureClass::Request);
            assert_eq!(failed.source.body, c.body.as_bytes());
            continue;
        }
        let decoded = result.unwrap_or_else(|_| panic!("{}: Go-valid raw depth refused", c.name));
        let (SdkDisposition::StepRun(op) | SdkDisposition::StepError(op)) = decoded.disposition
        else {
            panic!("{}", c.name)
        };
        let expected = &c.ops.unwrap()[0];
        assert_eq!(
            op.data.as_ref().map(|v| v.get()),
            expected.data.as_deref(),
            "{}",
            c.name
        );
        if let Some(error) = op.error {
            let fields: std::collections::BTreeMap<String, Box<serde_json::value::RawValue>> =
                serde_json::from_str(expected.error_json.as_ref().unwrap()).unwrap();
            for (key, raw) in [("data", error.data), ("cause", error.cause)] {
                assert_eq!(
                    raw.as_ref().map(|v| v.get()),
                    fields.get(key).map(|v| v.get()),
                    "{}: {key}",
                    c.name
                );
            }
        }
        assert_eq!(
            op.raw.get(),
            c.body.trim_matches(|c| c == '[' || c == ']'),
            "{}: raw opcode",
            c.name
        );
        assert_eq!(decoded.source.body, c.body.as_bytes());
    }
}

#[test]
fn repair4_final_depth_limits_match_go_marshal() {
    for c in repair_oracles().outputs {
        let result = decode(response(200, c.body.as_bytes()));
        if !c.marshal_error.is_empty() || c.kind == "map[string]interface {}" {
            // Go maps beyond serde's representation limit remain explicitly
            // BLOCKED. This is not a claim of complete Go map-depth support.
            blocked(result, &c.body, &c.name);
        } else {
            assert!(c.json_valid, "{}: actual Go encoding", c.name);
            let decoded =
                result.unwrap_or_else(|_| panic!("{}: Go-valid raw depth refused", c.name));
            let SdkDisposition::RunComplete(output) = decoded.disposition else {
                panic!("{}", c.name)
            };
            assert_eq!(kind(&output), c.kind);
            assert_eq!(output.json(), c.json.as_bytes(), "{}", c.name);
            if c.name.ends_with("10000") {
                // Actual Go Marshal accepts the raw value at depth 10000,
                // while validating that encoding in a wrapper fails.
                assert!(!c.wrapped_valid, "{}", c.name);
            }
        }
    }
}

#[test]
fn repair4_unicode_keys_block_but_malformed_json_remains_request_failure() {
    for c in repair_oracles()
        .generators
        .into_iter()
        .filter(|c| c.name.starts_with("unicode-") || c.name.starts_with("malformed-"))
    {
        let result = decode(response(206, c.body.as_bytes()));
        if !c.error.is_empty() {
            let Err(failed) = result else {
                panic!("{}: malformed JSON admitted", c.name)
            };
            assert_eq!(
                failed.error,
                SdkResponseError::InvalidGenerator,
                "{}",
                c.name
            );
            assert_eq!(failed.class(), FailureClass::Request);
            assert!(failed.retryable());
        } else if matches!(
            c.name.as_str(),
            "unicode-raw-data" | "unicode-raw-error-data" | "unicode-ascii-escape-key"
        ) {
            let decoded =
                result.unwrap_or_else(|_| panic!("{}: raw/ASCII control refused", c.name));
            let (SdkDisposition::StepRun(op) | SdkDisposition::StepError(op)) = decoded.disposition
            else {
                panic!("{}", c.name)
            };
            let expected = &c.ops.unwrap()[0];
            assert_eq!(op.raw.get(), c.body);
            assert_eq!(op.data.as_ref().map(|v| v.get()), expected.data.as_deref());
            if let Some(error) = op.error {
                let fields: std::collections::BTreeMap<String, Box<serde_json::value::RawValue>> =
                    serde_json::from_str(expected.error_json.as_ref().unwrap()).unwrap();
                for (key, raw) in [("data", error.data), ("cause", error.cause)] {
                    assert_eq!(
                        raw.as_ref().map(|v| v.get()),
                        fields.get(key).map(|v| v.get())
                    );
                }
            }
        } else {
            blocked(result, &c.body, &c.name);
        }
    }
}

#[test]
fn repair4_opts_duplicate_guard_covers_array_and_scalar_roots() {
    for c in repair_oracles()
        .generators
        .into_iter()
        .filter(|c| c.name.starts_with("opts-"))
    {
        assert!(c.error.is_empty(), "{}: Go control: {}", c.name, c.error);
        let result = decode(response(206, c.body.as_bytes()));
        if c.name.contains("duplicate")
            || c.name.contains("surrogate")
            || c.name.contains("representation")
        {
            blocked(result, &c.body, &c.name);
        } else {
            let decoded =
                result.unwrap_or_else(|_| panic!("{}: unique/scalar opts refused", c.name));
            let SdkDisposition::StepRun(op) = decoded.disposition else {
                panic!("{}", c.name)
            };
            let fields: std::collections::BTreeMap<String, Box<serde_json::value::RawValue>> =
                serde_json::from_str(&c.body).unwrap();
            assert_eq!(
                op.opts.as_ref().map(|v| v.get()),
                fields.get("opts").map(|v| v.get())
            );
        }
    }
}

#[test]
fn repair4_upstream_truncation_matches_go_byte_replacement_and_escaping() {
    for c in repair_oracles().responses {
        let mut source = response(c.status, c.body.as_bytes());
        source.is_sdk = c.sdk;
        source.content_type = Some(c.content_type);
        source.request_version = 9_007_199_254_740_993;
        source.retry_at_ms = Some(1_700_000_017_000);
        let failed = decode(source).unwrap_err();
        assert!(!c.error.is_empty(), "{}: actual Go error", c.name);
        assert_eq!(failed.error, SdkResponseError::HttpStatus(c.status));
        assert_eq!(failed.class(), FailureClass::Request);
        assert!(failed.retryable());
        let output = failed.output.unwrap();
        assert_eq!(kind(&output), c.kind);
        let actual = output.json();
        assert!(
            actual == c.json.as_bytes(),
            "{}: Go/Rust JSON bytes differ ({} vs {})",
            c.name,
            c.json.len(),
            actual.len()
        );
        assert_eq!(failed.source.body, c.body.as_bytes());
        assert_eq!(failed.source.request_version, 9_007_199_254_740_993);
        assert_eq!(failed.source.retry_at_ms, Some(1_700_000_017_000));
        assert_eq!(failed.source.retry_after.as_deref(), Some("17"));
    }
}

// TS SDK 4.x returns the function result as a 206 RunComplete opcode; Go
// handleGeneratorFunctionFinished finalizes the run with the opcode data.
#[test]
fn run_complete_opcode_is_the_function_output() {
    let d = decode(response(
        206,
        br#"[{"op":"RunComplete","id":"abc","data":{"done":true,"n":[1,2]}}]"#,
    ))
    .unwrap();
    match d.disposition {
        SdkDisposition::RunComplete(output) => {
            assert_eq!(output.json(), br#"{"done":true,"n":[1,2]}"#)
        }
        other => panic!("{other:?}"),
    }
    let d = decode(response(206, br#"[{"op":"RunComplete","id":"abc"}]"#)).unwrap();
    assert!(matches!(
        d.disposition,
        SdkDisposition::RunComplete(ParsedOutput::Empty)
    ));
}

#[test]
fn parallel_batches_admit_planned_sleep_wait_signal_and_invoke_opcodes_only() {
    let body = br#"[{"op":"StepPlanned","id":"a","name":"a"},{"op":"Sleep","id":"b","opts":{"duration":"1s"}},{"op":"WaitForEvent","id":"c","opts":{"event":"x/y","timeout":"1m","parallelMode":"wait"}},{"op":"InvokeFunction","id":"d","opts":{"function_id":"app-child","payload":{"data":{}},"timeout":"1m"}},{"op":"WaitForSignal","id":"e","opts":{"signal":"approve","timeout":"1m"}}]"#;
    let SdkDisposition::Parallel(ops) = decode(response(206, body)).unwrap().disposition else {
        panic!("expected a parallel batch")
    };
    assert_eq!(
        ops.iter().map(|op| op.id.as_str()).collect::<Vec<_>>(),
        ["a", "b", "c", "d", "e"]
    );
    for refused in [
        br#"[{"op":"StepPlanned","id":"a"},{"op":"StepPlanned","id":"a"}]"#.as_slice(),
        br#"[{"op":"StepPlanned","id":"a"},{"op":"StepPlanned"}]"#,
        br#"[{"op":"StepPlanned","id":"a"},{"op":"Gateway","id":"b"}]"#,
        br#"[{"op":"StepPlanned","id":"a","opts":{"parallelMode":"race"}}]"#,
    ] {
        assert_eq!(
            decode(response(206, refused)).unwrap_err().error,
            SdkResponseError::UnsupportedParallel
        );
    }
    assert_eq!(
        decode(response(
            206,
            br#"[{"op":"StepPlanned","id":"a"},{"op":"Sleep","id":"b","opts":{"duration":"soon"}}]"#
        ))
        .unwrap_err()
        .error,
        SdkResponseError::InvalidSleep
    );
    assert_eq!(
        decode(response(
            206,
            br#"[{"op":"StepPlanned","id":"a"},{"op":"InvokeFunction","id":"b","opts":{"function_id":"f","timeout":"soon"}}]"#
        ))
        .unwrap_err()
        .error,
        SdkResponseError::InvalidInvokeFunction
    );
}

#[test]
fn direct_gateway_requests_keep_legacy_rejection_and_parallel_in_direct_mode() {
    for op in ["Gateway", "AIGateway"] {
        let body = format!(
            "{{\"op\":\"{op}\",\"id\":\"gateway-step\",\"opts\":{{\"url\":\"https://provider.test\",\"body\":\"{{}}\"}}}}"
        );
        assert_eq!(
            decode(response(206, body.as_bytes())).unwrap_err().error,
            SdkResponseError::UnsupportedOpcode(op.to_owned())
        );
        let decoded = decode_direct(response(206, body.as_bytes())).unwrap();
        let SdkDisposition::Parallel(ops) = decoded.disposition else {
            panic!("direct {op} response did not route as a single operation");
        };
        assert_eq!(ops.len(), 1);
        assert_eq!(ops[0].op, op);
    }

    let parallel_body = br#"[{"op":"Gateway","id":"gateway-step","opts":{"url":"https://provider.test"}},{"op":"AIGateway","id":"ai-step","opts":{"url":"https://provider.test"}},{"op":"StepPlanned","id":"next"}]"#;
    assert_eq!(
        decode(response(206, parallel_body)).unwrap_err().error,
        SdkResponseError::UnsupportedParallel
    );
    let SdkDisposition::Parallel(ops) = decode_direct(response(206, parallel_body))
        .unwrap()
        .disposition
    else {
        panic!("expected direct parallel Gateway operations");
    };
    assert_eq!(
        ops.iter().map(|op| op.op.as_str()).collect::<Vec<_>>(),
        ["Gateway", "AIGateway", "StepPlanned",]
    );
}

// Go handleGeneratorWaitForSignal: a single WaitForSignal opcode; an empty
// signal, bad opts or a bad timeout fail the request (retried).
#[test]
fn wait_for_signal_opcode_is_admitted_with_valid_opts() {
    let d = decode(response(
        206,
        br#"[{"op":"WaitForSignal","id":"sig","name":"approve","opts":{"signal":"approve","timeout":"1h","conflict":"replace"}}]"#,
    ))
    .unwrap();
    let SdkDisposition::WaitForSignal(op) = d.disposition else {
        panic!("{:?}", d.disposition)
    };
    let wait = op.wait_for_signal(0).unwrap();
    assert_eq!(wait.signal, "approve");
    assert!(wait.replace_on_conflict);
    for refused in [
        br#"[{"op":"WaitForSignal","id":"sig","opts":{"signal":""}}]"#.as_slice(),
        br#"[{"op":"WaitForSignal","id":"sig"}]"#,
        br#"[{"op":"WaitForSignal","id":"sig","opts":{"signal":"s","timeout":"soon"}}]"#,
    ] {
        let failed = decode(response(206, refused)).unwrap_err();
        assert_eq!(failed.error, SdkResponseError::InvalidWaitForSignal);
        assert!(failed.retryable());
    }
}

#[test]
fn wait_for_event_beyond_limit_reaches_executor_failed_early_handling() {
    let decoded = decode(response(
        206,
        br#"[{"op":"WaitForEvent","id":"wait","name":"svc/continue","opts":{"timeout":"367d"}}]"#,
    ))
    .unwrap();
    let SdkDisposition::WaitForEvent(op) = decoded.disposition else {
        panic!("{:?}", decoded.disposition)
    };
    assert!(matches!(
        op.wait_for_event(0),
        Err(sdk_transport::wait_for_event::WaitForEventError::TimeoutTooLong(_))
    ));

    let invalid = decode(response(
        206,
        br#"[{"op":"WaitForEvent","id":"wait","name":"svc/continue","opts":{"timeout":"soon"}}]"#,
    ))
    .unwrap_err();
    assert_eq!(invalid.error, SdkResponseError::InvalidWaitForEvent);
    assert!(invalid.retryable());
}

// The TS SDK sends `opts.type = "step.sendSignal"` for a step it runs itself;
// the executor treats it as an ordinary planned step.
#[test]
fn send_signal_step_type_is_admitted_as_a_planned_step() {
    let d = decode(response(
        206,
        br#"[{"op":"StepPlanned","id":"s","name":"send","opts":{"type":"step.sendSignal","signal":"x"}}]"#,
    ))
    .unwrap();
    assert!(
        matches!(d.disposition, SdkDisposition::Parallel(_)),
        "{:?}",
        d.disposition
    );
}

// Go handleGeneratorInvokeFunction: a single InvokeFunction opcode; bad opts
// or timeout fail the request (retried).
#[test]
fn invoke_function_opcode_is_admitted_with_valid_opts() {
    let d = decode(response(
        206,
        br#"[{"op":"InvokeFunction","id":"inv","name":"inv","opts":{"function_id":"app-child","payload":{"data":{"n":1}},"timeout":"1h"}}]"#,
    ))
    .unwrap();
    let SdkDisposition::InvokeFunction(op) = d.disposition else {
        panic!("{:?}", d.disposition)
    };
    assert_eq!(op.invoke_function(0).unwrap().function_id, "app-child");
    let failed = decode(response(
        206,
        br#"[{"op":"InvokeFunction","id":"inv","opts":{"function_id":"f","timeout":"soon"}}]"#,
    ))
    .unwrap_err();
    assert_eq!(failed.error, SdkResponseError::InvalidInvokeFunction);
    assert!(failed.retryable());
}

// Go checkpoint SDKs can yield discovery and fall back to buffered outputs in
// a 206 response. Only the direct worker enables this profile; legacy decoding
// keeps its existing unsupported-op behavior.
#[test]
fn direct_checkpoint_decoder_admits_yield_and_fallback_results_only() {
    let response_body = br#"[{"op":"DiscoveryRequest"}]"#;
    assert_eq!(
        decode(response(206, response_body)).unwrap_err().error,
        SdkResponseError::UnsupportedOpcode("DiscoveryRequest".into())
    );

    let decoded = sdk_transport::sdk_response::decode_direct(response(206, response_body)).unwrap();
    let SdkDisposition::Parallel(ops) = decoded.disposition else {
        panic!("expected a discovery request")
    };
    assert_eq!(ops.len(), 1);
    assert_eq!(ops[0].op, "DiscoveryRequest");
    assert!(ops[0].id.is_empty());

    let fallback_body = br#"[{"op":"StepRun","id":"saved","data":{"ok":true}},{"op":"StepError","id":"failed","error":{"name":"Error","message":"retry"}},{"op":"DiscoveryRequest","id":"discover"}]"#;
    assert_eq!(
        decode(response(206, fallback_body)).unwrap_err().error,
        SdkResponseError::UnsupportedParallel
    );
    let SdkDisposition::Parallel(ops) =
        sdk_transport::sdk_response::decode_direct(response(206, fallback_body))
            .unwrap()
            .disposition
    else {
        panic!("expected checkpoint fallback batch")
    };
    assert_eq!(
        ops.iter().map(|op| op.op.as_str()).collect::<Vec<_>>(),
        ["StepRun", "StepError", "DiscoveryRequest"]
    );
    assert_eq!(ops[0].output(), br#"{"data":{"ok":true}}"#);

    let too_many = format!(
        "[{}]",
        (0..=sdk_transport::sdk_response::MAX_PARALLEL_OPS)
            .map(|index| format!(r#"{{"op":"StepPlanned","id":"{index}"}}"#))
            .collect::<Vec<_>>()
            .join(",")
    );
    assert_eq!(
        sdk_transport::sdk_response::decode_direct(response(206, too_many.as_bytes()))
            .unwrap_err()
            .error,
        SdkResponseError::ProfileSizeLimit
    );

    let wrapper_bytes = br#"{"data":""}"#.len();
    let payload_at_limit = "x".repeat(MAX_M2_OUTPUT_SIZE - wrapper_bytes);
    let exact_limit = format!(r#"[{{"op":"StepRun","id":"large","data":"{payload_at_limit}"}}]"#);
    let decoded =
        sdk_transport::sdk_response::decode_direct(response(206, exact_limit.as_bytes())).unwrap();
    let SdkDisposition::StepRun(op) = decoded.disposition else {
        panic!("expected a single direct step result")
    };
    assert_eq!(op.output().len(), MAX_M2_OUTPUT_SIZE);

    let payload_over_limit = format!("{payload_at_limit}x");
    let over_limit = format!(r#"[{{"op":"StepRun","id":"large","data":"{payload_over_limit}"}}]"#);
    assert_eq!(
        sdk_transport::sdk_response::decode_direct(response(206, over_limit.as_bytes()))
            .unwrap_err()
            .error,
        SdkResponseError::ProfileSizeLimit
    );
}

#[test]
fn direct_parallel_decoder_admits_go_race_mode_and_dedupes_identical_plans() {
    let race = br#"[{"op":"StepPlanned","id":"branch-a","name":"a","opts":{"parallelMode":"race"}},{"op":"StepPlanned","id":"branch-b","name":"b","opts":{"parallelMode":"race"}}]"#;
    assert_eq!(
        decode(response(206, race)).unwrap_err().error,
        SdkResponseError::UnsupportedParallel
    );
    let SdkDisposition::Parallel(ops) =
        sdk_transport::sdk_response::decode_direct(response(206, race))
            .unwrap()
            .disposition
    else {
        panic!("expected direct race-mode plan batch")
    };
    assert_eq!(ops.len(), 2);

    let duplicate = br#"[{"op":"StepPlanned","id":"same","name":"same","opts":{"parallelMode":"race"}},{"op":"StepPlanned","id":"same","name":"same","opts":{"parallelMode":"race"}}]"#;
    assert_eq!(
        decode(response(206, duplicate)).unwrap_err().error,
        SdkResponseError::UnsupportedParallel
    );
    let SdkDisposition::Parallel(ops) =
        sdk_transport::sdk_response::decode_direct(response(206, duplicate))
            .unwrap()
            .disposition
    else {
        panic!("expected an identical duplicate plan to be admitted")
    };
    assert_eq!(ops.len(), 2);

    let ambiguous = br#"[{"op":"StepPlanned","id":"same","name":"first"},{"op":"StepPlanned","id":"same","name":"second"}]"#;
    assert_eq!(
        sdk_transport::sdk_response::decode_direct(response(206, ambiguous))
            .unwrap_err()
            .error,
        SdkResponseError::UnsupportedParallel
    );
}

#[test]
fn direct_decoder_admits_legacy_step_opcode_without_changing_legacy_profile() {
    let single = br#"{"op":"Step","id":"step-1","name":"first","data":{"ok":true}}"#;
    assert_eq!(
        decode(response(206, single)).unwrap_err().error,
        SdkResponseError::UnsupportedOpcode("Step".into())
    );
    let SdkDisposition::StepRun(op) =
        sdk_transport::sdk_response::decode_direct(response(206, single))
            .unwrap()
            .disposition
    else {
        panic!("expected direct Step to use the completed-step disposition")
    };
    assert_eq!(op.op, "Step");
    assert_eq!(op.output(), br#"{"data":{"ok":true}}"#);

    let parallel = br#"[{"op":"Step","id":"step-1","name":"first","data":{"ok":true}},{"op":"StepPlanned","id":"step-2","name":"second"}]"#;
    assert_eq!(
        decode(response(206, parallel)).unwrap_err().error,
        SdkResponseError::UnsupportedParallel
    );
    let SdkDisposition::Parallel(ops) =
        sdk_transport::sdk_response::decode_direct(response(206, parallel))
            .unwrap()
            .disposition
    else {
        panic!("expected a direct mixed Step/StepPlanned batch")
    };
    assert_eq!(
        ops.iter().map(|op| op.op.as_str()).collect::<Vec<_>>(),
        ["Step", "StepPlanned"]
    );
    assert_eq!(ops[0].output(), br#"{"data":{"ok":true}}"#);
}

#[test]
fn defer_lazy_ops_are_preserved_before_host_and_terminal_ops() {
    let response_body = br#"[{"op":"DeferAdd","id":"defer-a","opts":{"fn_slug":"app-child","input":{"value":1}}},{"op":"RunComplete","data":{"done":true}},{"op":"DeferAbort","id":"abort-a","opts":{"target_hashed_id":"defer-a","fn_slug":"app-child"}}]"#;
    let decoded = decode_direct(response(206, response_body)).unwrap();
    assert_eq!(decoded.lazy_ops.len(), 2);
    assert_eq!(decoded.lazy_ops[0].op, "DeferAdd");
    assert_eq!(decoded.lazy_ops[0].id, "defer-a");
    assert_eq!(decoded.lazy_ops[1].op, "DeferAbort");
    assert_eq!(decoded.lazy_ops[1].id, "abort-a");
    assert!(matches!(
        decoded.disposition,
        SdkDisposition::RunComplete(_)
    ));
    assert_eq!(
        decode(response(206, response_body)).unwrap_err().error,
        SdkResponseError::UnsupportedOpcode("DeferAdd".into())
    );

    let only_lazy =
        br#"[{"op":"DeferAdd","id":"defer-a","opts":{"fn_slug":"app-child","input":{}}}]"#;
    let decoded = decode_direct(response(206, only_lazy)).unwrap();
    assert_eq!(decoded.lazy_ops.len(), 1);
    assert!(matches!(decoded.disposition, SdkDisposition::Parallel(ops) if ops.is_empty()));

    let mixed = br#"[{"op":"DeferAdd","id":"defer-a","opts":{"fn_slug":"app-child","input":{}}},{"op":"StepPlanned","id":"step-a"},{"op":"DeferAbort","id":"abort-a","opts":{"target_hashed_id":"defer-a"}}]"#;
    let decoded = decode_direct(response(206, mixed)).unwrap();
    assert_eq!(decoded.lazy_ops.len(), 2);
    let SdkDisposition::Parallel(ops) = decoded.disposition else {
        panic!("expected host operations to remain in the parallel disposition");
    };
    assert_eq!(ops.len(), 1);
    assert_eq!(ops[0].op, "StepPlanned");
}
