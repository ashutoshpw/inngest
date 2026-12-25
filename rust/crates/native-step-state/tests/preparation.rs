use native_step_state::*;
use serde::Deserialize;

#[derive(Deserialize)]
struct Fixture {
    cases: Vec<Case>,
}
#[derive(Deserialize)]
struct Case {
    name: String,
    data: String,
    prepared: String,
    bytes: usize,
}
fn limits(state_limit: usize) -> StepOutputLimits {
    StepOutputLimits {
        max_step_output_bytes: MAX_STEP_OUTPUT,
        loaded_state_bytes: 34,
        state_limit: Some(state_limit),
    }
}
/// Empty `data` stands for a StepRun without a data field.
fn prepare(data: &[u8], limits: StepOutputLimits) -> Result<PreparedStep, PreparationError> {
    prepare_step_run_output("s", (!data.is_empty()).then_some(data), limits)
}
#[test]
fn shared_go_literal_preparation() {
    let f: Fixture =
        serde_json::from_slice(include_bytes!("fixtures/native-step-preparation-v1.json")).unwrap();
    for case in f.cases {
        let prepared = prepare(case.data.as_bytes(), limits(0)).unwrap();
        assert_eq!(prepared.output(), case.prepared.as_bytes(), "{}", case.name);
        assert_eq!(prepared.output().len(), case.bytes, "{}", case.name);
    }
}
#[test]
fn size_limits_match_go() {
    assert_eq!(
        prepare(b"", limits(47)).unwrap().output(),
        b"{\"data\":null}"
    );
    assert!(matches!(
        prepare(b"", limits(46)),
        Err(PreparationError::ErrStateOverflowed { limit: 46 })
    ));
    let mut data = vec![b'"'];
    data.resize(MAX_STEP_OUTPUT - 10, b'x');
    data.push(b'"');
    assert_eq!(
        prepare(&data, limits(0)).unwrap().output().len(),
        MAX_STEP_OUTPUT
    );
    data.insert(1, b'x');
    assert!(matches!(
        prepare(&data, limits(0)),
        Err(PreparationError::ErrStepOutputTooLarge)
    ));
}
#[test]
fn go_raw_message_scanner_edges() {
    for (data, output) in [
        (b"1e9999".as_slice(), b"{\"data\":1e9999}".as_slice()),
        (b"{\"a\":1,\"a\":2}", b"{\"data\":{\"a\":1,\"a\":2}}"),
        (b"\"\xff\\ud800\"", b"{\"data\":\"\xff\\ud800\"}"),
        (
            "\"<>&\u{2028}\u{2029}\"".as_bytes(),
            b"{\"data\":\"\\u003c\\u003e\\u0026\\u2028\\u2029\"}",
        ),
    ] {
        assert_eq!(prepare(data, limits(0)).unwrap().output(), output);
    }
    for data in [
        b"01".as_slice(),
        b"1.",
        b"+1",
        b"--1",
        b"[1,]",
        b"{\"a\":1,}",
        b"\"\n\"",
        b"null true",
        b"\"\\u000x\"",
    ] {
        assert!(matches!(
            prepare(data, limits(0)),
            Err(PreparationError::InvalidJson)
        ));
    }
    // Go's nesting cap is 10,000, and the data wrapper takes one level.
    let data = format!("{}0{}", "[".repeat(9999), "]".repeat(9999));
    assert!(prepare(data.as_bytes(), limits(0)).is_ok());
    let data = format!("[{data}]");
    assert!(matches!(
        prepare(data.as_bytes(), limits(0)),
        Err(PreparationError::InvalidJson)
    ));
}
