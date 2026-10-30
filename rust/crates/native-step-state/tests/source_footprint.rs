//! Source serialization is the admission boundary used before intake commits.
//! Byte lengths below come from actual Go encoding/json + event.Event, not the
//! native encoder. RawMessage qualification remains with the raw scalar owner.
use native_step_state::schedule::*;
use serde_json::{Value, json};

fn source() -> ScheduleSourceV1 {
    serde_json::from_value(json!({"v":1,"identity":{"runId":"01HF7YAT000000000000000001","functionId":"00000000-0000-0000-0000-000000000001","accountId":"00000000-0000-4000-a000-000000000000","envId":"00000000-0000-4000-b000-000000000000","appId":"00000000-0000-4000-c000-000000000000"},"internal_event_id":"01HF7YAT000000000000000002","function":{"version":1,"name":"test","slug":"test/function","step_id":"step","step_name":"step","step_uri":"http://127.0.0.1:9999/step","retries":3},"event":{"id":"plain","name":"prepare/event","data":{},"ts":1700000000000_i64,"user":{}},"received_at_ms":1700000000000_i64,"scheduled_at_ms":1700000000000_i64})).unwrap()
}
fn cases() -> Vec<(&'static str, String, Value)> {
    vec![
        (
            "plain_control",
            "plain".into(),
            json!({"v":"x".repeat(60000)}),
        ),
        (
            "html_data_43000",
            "h43".into(),
            json!({"v":"<".repeat(43000)}),
        ),
        (
            "html_data_44000",
            "h44".into(),
            json!({"v":"<".repeat(44000)}),
        ),
        ("html_id_15000", "<".repeat(15000), json!({})),
        ("html_id_30000", ">".repeat(30000), json!({})),
        (
            "numeric_normalization",
            "numbers".into(),
            json!({"v":vec![1e-6;9000]}),
        ),
        (
            "bulk_boundary_in",
            "h44".into(),
            json!({"v":"<".repeat(43678)}),
        ),
        (
            "bulk_boundary_out",
            "h44".into(),
            json!({"v":"<".repeat(43679)}),
        ),
        ("html_id_control", "<".repeat(9000), json!({})),
        (
            "unicode_escape_control",
            "unicode".into(),
            json!({"<>&\u{2028}\u{2029}":"<>&\u{2028}\u{2029}/\n\t\\\""}),
        ),
    ]
}
#[test]
fn admission_accounts_for_go_encoding_and_preserves_preparable_boundary_controls() {
    let oracle: Value =
        serde_json::from_str(include_str!("fixtures/source-footprint-go-v1.json")).unwrap();
    let mut failures = vec![];
    for (name, id, data) in cases() {
        let expected = oracle["cases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["name"] == name)
            .unwrap();
        assert_eq!(expected["go_valid"], true, "{name}");
        let mut s = source();
        s.event.id = id;
        s.event.data = data;
        let bytes = serde_json::to_vec(&s).unwrap();
        let admitted = expected["native_admitted"].as_bool().unwrap();
        let serialize = s.to_bytes();
        let load = ScheduleSourceV1::from_bytes(&bytes);
        if serialize.is_ok() != admitted || load.is_ok() != admitted {
            failures.push(format!(
                "{name}: serialize/load admitted {:?}/{:?}, expected {admitted}",
                serialize.is_ok(),
                load.is_ok()
            ));
        }
        if admitted {
            // Both ends of the documented preparation clock, fresh UUIDs,
            // and canonical reload must fit without relaxing any existing cap.
            for clock in [s.received_at_ms, (1_i64 << 53) - 1] {
                let w = prepare(&s, clock).unwrap();
                assert_eq!(
                    w.events().len() as u64,
                    expected["events_bytes"].as_u64().unwrap(),
                    "{name}"
                );
                assert!(w.as_bytes().len() <= MAX_WITNESS_BYTES);
                assert!(w.metadata().values().all(|v| v.len() <= 65536));
                PreparedScheduleV1::from_bytes(w.as_bytes(), w.digest()).unwrap();
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn source_serialization_refuses_unsupported_start_inputs() {
    let mut failures = vec![];
    for field in [
        "event_id",
        "internal_id",
        "run_id",
        "version",
        "uri",
        "depth",
        "source_size",
    ] {
        let mut s = source();
        match field {
            "event_id" => s.event.id = "x".repeat(65537),
            "internal_id" => s.internal_event_id = "bad".into(),
            "run_id" => s.identity.run_id = "8".repeat(26),
            "version" => s.function.version = i32::MAX as u32 + 1,
            "uri" => s.function.step_uri = "ftp://localhost/step".into(),
            "depth" => {
                for _ in 0..66 {
                    s.event.data = json!({"x":s.event.data});
                }
            }
            "source_size" => s.event.v = Some("x".repeat(65537)),
            _ => unreachable!(),
        }
        if s.to_bytes().is_ok() {
            failures.push(field);
        }
    }
    assert!(
        failures.is_empty(),
        "admitted unsupported source fields: {failures:?}"
    );
}
