//! The cases of Go `pkg/eventstream/eventstream_test.go`.

use super::*;
use serde_json::{Value, json};

const KIB: usize = 1024;
const JSON: &str = "application/json";
const URLENCODED: &str = "application/x-www-form-urlencoded";
const BOUNDARY: &str = "boundary-0123456789";

async fn run(body: impl Into<Bytes>, content_type: &str, max_size: usize) -> Parsed {
    parse(&body.into(), content_type, max_size).await
}

fn values(parsed: &Parsed) -> Vec<Value> {
    parsed
        .items
        .iter()
        .map(|item| serde_json::from_slice(item).unwrap())
        .collect()
}

/// Go `multipart.Writer.WriteField`.
fn multipart(fields: &[(&str, &[u8])]) -> (Vec<u8>, String) {
    let mut body = Vec::new();
    for (name, value) in fields {
        body.extend_from_slice(
            format!("--{BOUNDARY}\r\nContent-Disposition: form-data; name=\"{name}\"\r\n\r\n")
                .as_bytes(),
        );
        body.extend_from_slice(value);
        body.extend_from_slice(b"\r\n");
    }
    body.extend_from_slice(format!("--{BOUNDARY}--\r\n").as_bytes());
    (body, format!("multipart/form-data; boundary={BOUNDARY}"))
}

fn assert_too_large(parsed: Parsed) {
    assert!(parsed.items.is_empty());
    assert!(parsed.error.unwrap().contains("Event is over the max size"));
}

#[tokio::test]
async fn json_single_and_multiple() {
    let single = json!({"name": "1", "data": {"order": 1, "string": "ab".repeat(200 * KIB)}});
    let parsed = run(single.to_string(), JSON, 512 * KIB).await;
    assert_eq!(values(&parsed), vec![single]);
    assert_eq!(parsed.error, None);

    let multiple = json!([{"name": "1"}, {"name": "2"}, {"name": "3"}]);
    let parsed = run(format!(" \n{multiple}"), JSON, 512 * KIB).await;
    assert_eq!(values(&parsed), multiple.as_array().unwrap().clone());
    assert_eq!(parsed.error, None);
}

#[tokio::test]
async fn json_over_the_max_size() {
    let large = json!([{"name": "large", "data": {"large": "ab".repeat(512 * KIB)}}]);
    assert_too_large(run(large.to_string(), JSON, 256 * KIB).await);
    assert_too_large(run(large[0].to_string(), JSON, 256 * KIB).await);
}

#[tokio::test]
async fn array_edges_follow_the_go_decoder() {
    for body in ["", "  ", "[]", "[ ]"] {
        let parsed = run(body, JSON, KIB).await;
        assert_eq!((parsed.items.len(), parsed.error), (0, None), "{body:?}");
    }
    // What follows the last element is not read.
    for body in ["[{},{}", "[{},{}}", "[{},{}]trailing"] {
        let parsed = run(body, JSON, KIB).await;
        assert_eq!((parsed.items.len(), parsed.error), (2, None), "{body:?}");
    }
    // Elements before a syntax error are handled.
    for body in ["[{},]", "[{} {}]", "[{},{bad", "[{},nul]"] {
        let parsed = run(body, JSON, KIB).await;
        assert_eq!(parsed.items.len(), 1, "{body:?}");
        assert!(parsed.error.is_some(), "{body:?}");
    }
    for body in ["1", "\"a\"", "nope"] {
        let parsed = run(body, JSON, KIB).await;
        assert_eq!(parsed.error.as_deref(), Some(INVALID_BODY), "{body:?}");
    }
    assert_eq!(
        run("name=a", "text/plain", KIB).await.error.as_deref(),
        Some(INVALID_BODY)
    );
}

#[tokio::test]
async fn at_most_max_events() {
    let body = |count: usize| format!("[{}]", vec!["{}"; count].join(","));
    let parsed = run(body(MAX_EVENTS), JSON, KIB).await;
    assert_eq!((parsed.items.len(), parsed.error), (MAX_EVENTS, None));
    let parsed = run(body(MAX_EVENTS + 1), JSON, KIB).await;
    assert_eq!(parsed.items.len(), MAX_EVENTS);
    assert_eq!(
        parsed.error.as_deref(),
        Some("Cannot have more than 5000 events in a batch")
    );
}

#[tokio::test]
async fn multipart_forms() {
    type Fields = &'static [(&'static str, &'static [u8])];
    let cases: [(Fields, Value); 4] = [
        (&[("name", b"Alice")], json!({"name": ["Alice"]})),
        (
            &[
                ("name", b"Alice"),
                ("messages", b"hello"),
                ("messages", b"world"),
            ],
            json!({"name": ["Alice"], "messages": ["hello", "world"]}),
        ),
        (
            &[("empty1", b""), ("valid", b"value"), ("empty2", b"")],
            json!({"empty1": [""], "empty2": [""], "valid": ["value"]}),
        ),
        (&[], json!({})),
    ];
    for (fields, expected) in cases {
        let (body, content_type) = multipart(fields);
        let parsed = run(body, &content_type, 512 * KIB).await;
        assert_eq!(parsed.error, None);
        assert_eq!(values(&parsed), vec![expected]);
    }
    let (body, content_type) = multipart(&[("large_field", &vec![b'x'; 300 * KIB])]);
    assert_too_large(run(body, &content_type, 256 * KIB).await);
    // Arbitrary bytes are not supported in form fields.
    let (body, content_type) = multipart(&[("bytes", &[0, 0xFF, 0xDE, 0xAD, 0xBE, 0xEF, 0, 0x42])]);
    let parsed = run(body, &content_type, 512 * KIB).await;
    assert_eq!(
        values(&parsed),
        vec![json!({"bytes": ["\u{0}\u{FFFD}\u{7AD}\u{FFFD}\u{FFFD}\u{0}B"]})]
    );
}

#[tokio::test]
async fn urlencoded_forms() {
    let long = "x".repeat(10 * KIB);
    for (body, expected) in [
        (format!("msg={long}"), json!({"msg": [long]})),
        (
            "messages=hello&messages=world&name=Alice".to_owned(),
            json!({"name": ["Alice"], "messages": ["hello", "world"]}),
        ),
        (
            "empty1=&empty2=&valid=value".to_owned(),
            json!({"empty1": [""], "empty2": [""], "valid": ["value"]}),
        ),
        // curl sends JSON as a form unless told otherwise.
        (
            r#"{"name": "my-event", "data": {"name": "Alice"}}"#.to_owned(),
            json!({"name": "my-event", "data": {"name": "Alice"}}),
        ),
    ] {
        let parsed = run(body, URLENCODED, 512 * KIB).await;
        assert_eq!(parsed.error, None);
        assert_eq!(values(&parsed), vec![expected]);
    }
    let parsed = run("", URLENCODED, 512 * KIB).await;
    assert_eq!((parsed.items.len(), parsed.error), (0, None));
    let large = format!("large_field={}", "x".repeat(300 * KIB));
    assert_too_large(run(large, URLENCODED, 256 * KIB).await);
    for body in ["a=%zz", "a=1;b=2", "a=%2"] {
        assert!(run(body, URLENCODED, KIB).await.error.is_some(), "{body:?}");
    }
}
