//! Cases of Go `pkg/event/{inbound,sessions}_test.go`.

use super::*;
use serde_json::json;

fn parse_event(body: &str) -> Result<EventInput, IntakeError> {
    normalize(decode(body.as_bytes()).map_err(|message| error(400, message))?)
}

fn event(body: &str) -> EventInput {
    parse_event(body).unwrap()
}

fn failure(body: &str) -> (u16, String) {
    let failed = parse_event(body).err().unwrap();
    (failed.status, failed.message.into_owned())
}

fn sessions(meta: &str) -> Value {
    json!(event(&format!(r#"{{"name":"x","meta":{meta}}}"#)).sessions)
}

#[test]
fn normalization_strips_internal_data_and_fills_defaults() {
    let first = event(r#"{"name":"x","data":{"_inngest":{"invoke":true},"b":2,"a":1}}"#);
    let retry = event(r#"{"data":{"a":1,"b":2},"name":"x","ts":0,"user":null}"#);
    assert_eq!(first.data, json!({"a": 1.0, "b": 2.0}));
    assert_eq!(first.data, retry.data);
    assert_eq!(first.user, json!({}));
    assert_eq!(first.user, retry.user);
    assert_eq!((first.timestamp_ms, retry.timestamp_ms), (0, 0));
    assert!(first.timestamp_was_defaulted);
    assert!(retry.timestamp_was_defaulted);
    assert!(!event(r#"{"name":"x","ts":1700000000000}"#).timestamp_was_defaulted);
    // Data is optional.
    assert_eq!(event(r#"{"name":"x"}"#).data, json!({}));
    assert_eq!(event(r#"{"name":"x","data":null}"#).data, json!({}));
}

#[test]
fn reserved_names_are_rejected_case_insensitively() {
    assert_eq!(
        failure(r#"{"name":"INNGEST/function.finished"}"#),
        (
            400,
            "event name is reserved for internal use: INNGEST/function.finished".to_owned()
        )
    );
    assert_eq!(failure(r#"{"name":"İnngest/x"}"#).0, 400);
}

#[test]
fn validation_is_406_and_decoding_is_an_error() {
    for (body, message) in [
        ("{}", "event name is empty"),
        ("null", "event name is empty"),
        (r#"{"name":""}"#, "event name is empty"),
        (
            r#"{"name":"a\u0000b"}"#,
            "event name contains a NUL character",
        ),
        (
            r#"{"name":"x","ts":315532799999}"#,
            "timestamp is before Jan 1, 1980",
        ),
        (
            r#"{"name":"x","ts":4102444800001}"#,
            "timestamp is after Jan 1, 2100",
        ),
    ] {
        assert_eq!(failure(body), (406, message.to_owned()), "{body}");
    }
    for body in [
        "1",
        "[]",
        r#"{"name":1}"#,
        r#"{"name":["x"]}"#,
        r#"{"name":"x","data":1}"#,
        r#"{"name":"x","ts":1.5}"#,
        r#"{"name":"x","ts":"1"}"#,
        r#"{"name":"x","id":1}"#,
        r#"{"name":"x","meta":1}"#,
        r#"{"name":"x"} trailing"#,
    ] {
        assert!(decode(body.as_bytes()).is_err(), "{body}");
    }
}

#[test]
fn invocation_replaces_the_name_and_metadata_and_reads_one_json_value() {
    let event = invocation(
        br#"{"name":"inngest/reserved","data":{"n":1,"_inngest":{"fn_id":"untrusted"}},"meta":{"sessions":{"manual":"m"},"propagated_sessions":{"manual":"p","org":"42"}}}{"ignored":true}"#,
        "target-function",
        1_700_000_000_000,
        None,
        None,
    )
    .unwrap();

    assert_eq!(event.name, native_step_state::schedule::INVOKE_EVENT_NAME);
    assert_eq!(event.data["_inngest"]["fn_id"], "target-function");
    assert_eq!(event.data["n"], 1.0);
    assert_eq!(
        event.sessions,
        BTreeMap::from([
            ("manual".to_owned(), "m".to_owned()),
            ("org".to_owned(), "42".to_owned()),
        ])
    );
    assert_eq!(event.timestamp_ms, 1_700_000_000_000);
    assert!(event.timestamp_was_defaulted);
    assert_eq!(event.external_id.len(), 26);
}

#[test]
fn fields_match_as_go_decodes_them() {
    let decoded = event(
        r#"{"NAME":"first","name":"last","Data":{"a":1},"data":{"b":2},"ID":"id","V":"2","unknown":[]}"#,
    );
    assert_eq!(decoded.name, "last");
    assert_eq!(decoded.data, json!({"a": 1.0, "b": 2.0}));
    assert_eq!(decoded.external_id, "id");
    assert_eq!(decoded.version.as_deref(), Some("2"));
    let cleared = event(r#"{"name":"x","data":{"a":1},"data":null,"name":null}"#);
    assert_eq!((cleared.name.as_str(), &cleared.data), ("x", &json!({})));
}

#[test]
fn event_numbers_use_go_float64_semantics() {
    let data = |n: &str| event(&format!(r#"{{"name":"x","data":{{"n":{n}}}}}"#)).data;
    assert_eq!(data("1"), data("1.0"));
    assert_eq!(data("9007199254740992"), data("9007199254740993"));
    assert_eq!(data("9007199254740993"), data("9007199254740993.0"));
}

#[test]
fn sessions_merge_the_propagated_layer_under_the_manual_one() {
    for (meta, expected) in [
        ("{}", json!({})),
        ("null", json!({})),
        (r#"{"sessions":{}}"#, json!({})),
        (
            r#"{"sessions":{"a":"1","n":1.50}}"#,
            json!({"a": "1", "n": "1.50"}),
        ),
        (r#"{"ſessions":{"a":"1"}}"#, json!({"a": "1"})),
        (r#"{"PROPAGATED_SESSIONS":{"a":2}}"#, json!({"a": "2"})),
        (
            r#"{"sessions":{"c":"manual"},"propagated_sessions":{"c":"inherited","o":"42"}}"#,
            json!({"c": "manual", "o": "42"}),
        ),
        (
            r#"{"sessions":{"a":"2","f":"9"},"propagated_sessions":{"a":"1","b":"1","c":"1","d":"1","e":"1"}}"#,
            json!({"a": "2", "f": "9", "b": "1", "c": "1", "d": "1"}),
        ),
        (
            r#"{"sessions":null,"propagated_sessions":{"a":"1"}}"#,
            json!({}),
        ),
        (
            r#"{"sessions":{"a":null},"propagated_sessions":{"a":"1","b":"2"}}"#,
            json!({"b": "2"}),
        ),
    ] {
        assert_eq!(sessions(meta), expected, "{meta}");
    }
}

#[test]
fn session_limits() {
    let six = r#"{"a":"1","b":"1","c":"1","d":"1","e":"1","f":"1"}"#;
    let long = "k".repeat(MAX_SESSION_KEY_BYTES + 1);
    let id = "i".repeat(MAX_SESSION_ID_BYTES + 1);
    for (sessions, message) in [
        (six.to_owned(), "at most 5 entries"),
        (r#"{"":"1"}"#.to_owned(), "keys cannot be empty"),
        (format!(r#"{{"{long}":"1"}}"#), "exceeds 128 bytes"),
        (r#"{"a":""}"#.to_owned(), "cannot have an empty ID"),
        (format!(r#"{{"a":"{id}"}}"#), "exceeds 512 bytes"),
    ] {
        let (status, error) = failure(&format!(
            r#"{{"name":"x","meta":{{"sessions":{sessions}}}}}"#
        ));
        assert_eq!(status, 406, "{sessions}");
        assert!(error.contains(message), "{error}");
    }
    for meta in [
        r#"{"sessions":{"a":true}}"#,
        r#"{"sessions":[]}"#,
        r#"{"propagated_sessions":{"a":null}}"#,
    ] {
        assert!(
            decode(format!(r#"{{"name":"x","meta":{meta}}}"#).as_bytes()).is_err(),
            "{meta}"
        );
    }
}
