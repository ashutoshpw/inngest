//! InvokeFunction opcode options. Go: state.GeneratorOpcode.InvokeFunctionOpts
//! and InvokeFunctionOpts.Expires (pkg/execution/state/opcode.go).
use crate::{sdk_response::GeneratorOpcode, wait_for_event::parse_timeout_ms};
use chrono::{DateTime, Months};
use serde::Deserialize;
use serde_json::{Map, Value};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InvokeFunctionError {
    /// The opts do not decode into Go's InvokeFunctionOpts.
    InvalidOpts,
    InvalidTimeout(String),
    /// Payload sessions metadata, which the M2 event profile does not admit
    /// (Go: InvokeFunctionOpts.Validate checks Meta.Sessions).
    UnsupportedMeta,
}

/// What an InvokeFunction opcode asks for. The TS SDK sends
/// `opts {function_id, payload: {data, v, meta}, timeout}`.
#[derive(Debug, Clone, PartialEq)]
pub struct InvokeFunction {
    /// The target function's ID or slug (TS SDK: `<appId>-<fnId>`).
    pub function_id: String,
    /// The payload event's fields; Go overwrites its name with
    /// `inngest/function.invoked`.
    pub payload: InvokePayload,
    pub expires_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct InvokePayload {
    pub id: Option<String>,
    pub data: Map<String, Value>,
    pub user: Option<Map<String, Value>>,
    pub ts: Option<i64>,
    pub v: Option<String>,
}

#[derive(Deserialize, Default)]
struct Opts {
    #[serde(default)]
    function_id: Option<String>,
    #[serde(default)]
    payload: Option<Payload>,
    #[serde(default)]
    timeout: Option<String>,
}

#[derive(Deserialize, Default)]
struct Payload {
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    data: Option<Map<String, Value>>,
    #[serde(default)]
    user: Option<Map<String, Value>>,
    #[serde(default)]
    ts: Option<i64>,
    #[serde(default)]
    v: Option<String>,
    #[serde(default)]
    meta: Option<Map<String, Value>>,
}

impl GeneratorOpcode {
    /// Parses the opcode's options. `now_ms` is Unix milliseconds.
    pub fn invoke_function(&self, now_ms: i64) -> Result<InvokeFunction, InvokeFunctionError> {
        let opts: Opts = match &self.opts {
            None => Opts::default(),
            Some(raw) => match raw.get() {
                "null" => Opts::default(),
                text => serde_json::from_str(text).map_err(|_| InvokeFunctionError::InvalidOpts)?,
            },
        };
        let payload = opts.payload.unwrap_or_default();
        // Go: InvokeFunctionOpts.Validate -> Meta.Sessions.Validate. Public
        // intake admits no sessions either.
        if let Some(meta) = &payload.meta
            && meta
                .iter()
                .any(|(_, v)| !v.is_null() && v.as_object().is_none_or(|m| !m.is_empty()))
        {
            return Err(InvokeFunctionError::UnsupportedMeta);
        }
        Ok(InvokeFunction {
            function_id: opts.function_id.unwrap_or_default(),
            payload: InvokePayload {
                id: payload.id.filter(|id| !id.is_empty()),
                data: payload.data.unwrap_or_default(),
                user: payload.user,
                ts: payload.ts.filter(|ts| *ts != 0),
                v: payload.v.filter(|v| !v.is_empty()),
            },
            expires_at_ms: expires_at_ms(opts.timeout.as_deref().unwrap_or(""), now_ms)?,
        })
    }
}

/// Go: InvokeFunctionOpts.Expires. No timeout waits one calendar year
/// (`time.Now().AddDate(1, 0, 0)`); unlike waitForEvent there is no maximum.
fn expires_at_ms(timeout: &str, now_ms: i64) -> Result<i64, InvokeFunctionError> {
    if timeout.is_empty() {
        return DateTime::from_timestamp_millis(now_ms)
            .and_then(|now| now.checked_add_months(Months::new(12)))
            .map(|at| at.timestamp_millis())
            .ok_or_else(|| InvokeFunctionError::InvalidTimeout(String::new()));
    }
    parse_timeout_ms(timeout, now_ms)
        .ok_or_else(|| InvokeFunctionError::InvalidTimeout(timeout.to_owned()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    // 2027-01-15T08:00:00Z
    const NOW: i64 = 1_800_000_000_000;

    fn opcode(opts: Option<&str>) -> GeneratorOpcode {
        GeneratorOpcode {
            op: "InvokeFunction".into(),
            id: "inv".into(),
            name: "inv".into(),
            display_name: None,
            data: None,
            opts: opts.map(|o| serde_json::value::RawValue::from_string(o.into()).unwrap()),
            error: None,
            raw: serde_json::value::RawValue::from_string(r#"{"op":"InvokeFunction"}"#.into())
                .unwrap(),
        }
    }

    #[test]
    fn ts_sdk_shape() {
        let op = opcode(Some(
            r#"{"payload":{"data":{"n":1},"v":"2"},"function_id":"app-child","timeout":"30s"}"#,
        ));
        let invoke = op.invoke_function(NOW).unwrap();
        assert_eq!(invoke.function_id, "app-child");
        assert_eq!(invoke.expires_at_ms, NOW + 30_000);
        assert_eq!(Value::Object(invoke.payload.data), json!({"n":1}));
        assert_eq!(invoke.payload.v.as_deref(), Some("2"));
        assert_eq!(invoke.payload.id, None);
    }

    #[test]
    fn missing_timeout_waits_one_calendar_year() {
        let invoke = opcode(Some(r#"{"function_id":"f","payload":{}}"#))
            .invoke_function(NOW)
            .unwrap();
        let expected = DateTime::from_timestamp_millis(NOW)
            .unwrap()
            .checked_add_months(Months::new(12))
            .unwrap()
            .timestamp_millis();
        assert_eq!(invoke.expires_at_ms, expected);
        // No payload at all is an empty event.
        let invoke = opcode(Some(r#"{"function_id":"f"}"#))
            .invoke_function(NOW)
            .unwrap();
        assert!(invoke.payload.data.is_empty());
    }

    #[test]
    fn invalid_opts_timeout_and_sessions_are_rejected() {
        assert_eq!(
            opcode(Some(r#"{"function_id":5}"#)).invoke_function(NOW),
            Err(InvokeFunctionError::InvalidOpts)
        );
        assert_eq!(
            opcode(Some(r#"{"function_id":"f","timeout":"soon"}"#)).invoke_function(NOW),
            Err(InvokeFunctionError::InvalidTimeout("soon".into()))
        );
        // Longer than waitForEvent's 366d maximum is fine for invoke.
        assert_eq!(
            opcode(Some(r#"{"function_id":"f","timeout":"400d"}"#))
                .invoke_function(NOW)
                .unwrap()
                .expires_at_ms,
            NOW + 400 * 86_400_000
        );
        assert_eq!(
            opcode(Some(
                r#"{"function_id":"f","payload":{"meta":{"sessions":{"a":"b"}}}}"#
            ))
            .invoke_function(NOW),
            Err(InvokeFunctionError::UnsupportedMeta)
        );
        assert!(
            opcode(Some(
                r#"{"function_id":"f","payload":{"meta":{"sessions":{}}}}"#
            ))
            .invoke_function(NOW)
            .is_ok()
        );
    }
}
