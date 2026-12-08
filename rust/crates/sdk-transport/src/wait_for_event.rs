//! WaitForEvent opcode options. Go: state.GeneratorOpcode.WaitForEventOpts and
//! WaitForEventOpts.Expires (pkg/execution/state/opcode.go) with
//! pkg/util/strtimeout.ParseTimeout.
use crate::{sdk_response::GeneratorOpcode, sleep::parse_duration_ns};
use chrono::DateTime;
use serde::Deserialize;

/// consts.MaxWaitForEventTimeout: 366 days.
const MAX_TIMEOUT_MS: i64 = 366 * 24 * 60 * 60 * 1000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WaitForEventError {
    InvalidOpts,
    /// Go: "An event name must be provided when waiting for an event".
    MissingEvent,
    InvalidTimeout(String),
    /// Go: ErrTimeoutTooLong.
    TimeoutTooLong(String),
}

/// What a WaitForEvent opcode asks for, with the timeout resolved to a time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaitForEvent {
    pub event: String,
    /// The `if` expression, evaluated with `event` (the run's trigger event)
    /// and `async` (the incoming event).
    pub expression: Option<String>,
    pub expires_at_ms: i64,
}

#[derive(Deserialize, Default)]
struct Opts {
    #[serde(default)]
    timeout: Option<String>,
    #[serde(default, rename = "if")]
    expression: Option<String>,
    #[serde(default)]
    event: Option<String>,
}

impl GeneratorOpcode {
    /// Parses the opcode's options. The TS SDK sends the event name as the
    /// opcode name and `{timeout, if}` as opts; other SDKs may send
    /// `opts.event`. `now_ms` is Unix milliseconds.
    pub fn wait_for_event(&self, now_ms: i64) -> Result<WaitForEvent, WaitForEventError> {
        let opts: Opts = match &self.opts {
            None => Opts::default(),
            Some(raw) => match raw.get() {
                "null" => Opts::default(),
                text => serde_json::from_str(text).map_err(|_| WaitForEventError::InvalidOpts)?,
            },
        };
        // Go: the step name is the event for v1/v2 of the TS SDK.
        let event = opts
            .event
            .filter(|event| !event.is_empty())
            .unwrap_or_else(|| self.name.clone());
        if event.is_empty() {
            return Err(WaitForEventError::MissingEvent);
        }
        let expires_at_ms = expires_at_ms(opts.timeout.as_deref().unwrap_or(""), now_ms)?;
        Ok(WaitForEvent {
            event,
            expression: opts.expression.filter(|expression| !expression.is_empty()),
            expires_at_ms,
        })
    }
}

/// Go: WaitForEventOpts.Expires. An empty timeout (the TS SDK's encoding of a
/// negative duration) expires immediately.
fn expires_at_ms(timeout: &str, now_ms: i64) -> Result<i64, WaitForEventError> {
    if timeout.is_empty() {
        return Ok(now_ms);
    }
    let expires = parse_timeout_ms(timeout, now_ms)
        .ok_or_else(|| WaitForEventError::InvalidTimeout(timeout.to_owned()))?;
    if expires.saturating_sub(now_ms) > MAX_TIMEOUT_MS {
        return Err(WaitForEventError::TimeoutTooLong(timeout.to_owned()));
    }
    Ok(expires)
}

/// Go: strtimeout.ParseTimeout. A str2duration duration from `now_ms`, else
/// an RFC 3339 time. Returns Unix milliseconds.
pub(crate) fn parse_timeout_ms(timeout: &str, now_ms: i64) -> Option<i64> {
    if let Some(nanos) = parse_duration_ns(timeout) {
        Some(now_ms.saturating_add(i64::try_from(nanos / 1_000_000).unwrap_or(i64::MAX)))
    } else {
        DateTime::parse_from_rfc3339(timeout)
            .ok()
            .map(|at| at.timestamp_millis())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_800_000_000_000;

    fn opcode(name: &str, opts: Option<&str>) -> GeneratorOpcode {
        GeneratorOpcode {
            op: "WaitForEvent".into(),
            id: "w".into(),
            name: name.into(),
            display_name: None,
            data: None,
            opts: opts.map(|o| serde_json::value::RawValue::from_string(o.into()).unwrap()),
            error: None,
            raw: serde_json::value::RawValue::from_string(r#"{"op":"WaitForEvent"}"#.into())
                .unwrap(),
        }
    }

    #[test]
    fn ts_sdk_shape_uses_the_name_as_event() {
        let op = opcode(
            "e2e/continue",
            Some(r#"{"timeout":"30s","if":"event.data.id == async.data.id"}"#),
        );
        assert_eq!(
            op.wait_for_event(NOW),
            Ok(WaitForEvent {
                event: "e2e/continue".into(),
                expression: Some("event.data.id == async.data.id".into()),
                expires_at_ms: NOW + 30_000,
            })
        );
    }

    #[test]
    fn opts_event_wins_and_missing_event_is_rejected() {
        let op = opcode("name", Some(r#"{"event":"x/y","timeout":"1m"}"#));
        let parsed = op.wait_for_event(NOW).unwrap();
        assert_eq!(
            (parsed.event.as_str(), parsed.expires_at_ms),
            ("x/y", NOW + 60_000)
        );
        assert_eq!(
            opcode("", None).wait_for_event(NOW),
            Err(WaitForEventError::MissingEvent)
        );
        assert_eq!(
            opcode("e", Some(r#"{"timeout":5}"#)).wait_for_event(NOW),
            Err(WaitForEventError::InvalidOpts)
        );
    }

    #[test]
    fn timeout_forms_follow_parse_timeout() {
        let at =
            |t: &str| opcode("e", Some(&format!(r#"{{"timeout":"{t}"}}"#))).wait_for_event(NOW);
        assert_eq!(at("").unwrap().expires_at_ms, NOW);
        assert_eq!(at("2d").unwrap().expires_at_ms, NOW + 2 * 86_400_000);
        assert_eq!(at("-5s").unwrap().expires_at_ms, NOW - 5_000);
        let iso = DateTime::from_timestamp_millis(NOW + 90_000)
            .unwrap()
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        assert_eq!(at(&iso).unwrap().expires_at_ms, NOW + 90_000);
        assert!(matches!(
            at("soon"),
            Err(WaitForEventError::InvalidTimeout(_))
        ));
        assert!(matches!(
            at("367d"),
            Err(WaitForEventError::TimeoutTooLong(_))
        ));
        assert_eq!(at("366d").unwrap().expires_at_ms, NOW + MAX_TIMEOUT_MS);
    }
}
