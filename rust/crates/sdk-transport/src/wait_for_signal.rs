//! WaitForSignal opcode options. Go: state.GeneratorOpcode.SignalOpts and
//! SignalOpts.Expires (pkg/execution/state/opcode.go).
use crate::{sdk_response::GeneratorOpcode, wait_for_event::parse_timeout_ms};
use chrono::{DateTime, Months};
use serde::Deserialize;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WaitForSignalError {
    /// The opts do not decode into Go's SignalOpts.
    InvalidOpts,
    /// Go: "signal name is empty".
    EmptySignal,
    InvalidTimeout(String),
}

/// What a WaitForSignal opcode asks for. The TS SDK sends the signal as the
/// opcode name and `opts {signal, timeout, conflict}`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaitForSignal {
    pub signal: String,
    pub expires_at_ms: i64,
    /// Go: `conflict == "replace"` supersedes a wait that already exists for
    /// the signal; otherwise a conflict fails the run.
    pub replace_on_conflict: bool,
}

#[derive(Deserialize, Default)]
struct Opts {
    #[serde(default)]
    signal: String,
    #[serde(default)]
    timeout: String,
    #[serde(default)]
    conflict: String,
}

impl GeneratorOpcode {
    /// Parses the opcode's options. `now_ms` is Unix milliseconds.
    pub fn wait_for_signal(&self, now_ms: i64) -> Result<WaitForSignal, WaitForSignalError> {
        let opts: Opts = match &self.opts {
            None => Opts::default(),
            Some(raw) => match raw.get() {
                "null" => Opts::default(),
                text => serde_json::from_str(text).map_err(|_| WaitForSignalError::InvalidOpts)?,
            },
        };
        if opts.signal.is_empty() {
            return Err(WaitForSignalError::EmptySignal);
        }
        Ok(WaitForSignal {
            expires_at_ms: expires_at_ms(&opts.timeout, now_ms)?,
            replace_on_conflict: opts.conflict == "replace",
            signal: opts.signal,
        })
    }
}

/// Go: SignalOpts.Expires. No timeout waits one calendar year
/// (`time.Now().AddDate(1, 0, 0)`); there is no maximum and, unlike
/// waitForEvent, no immediate expiry for an empty value.
fn expires_at_ms(timeout: &str, now_ms: i64) -> Result<i64, WaitForSignalError> {
    if timeout.is_empty() {
        return DateTime::from_timestamp_millis(now_ms)
            .and_then(|now| now.checked_add_months(Months::new(12)))
            .map(|at| at.timestamp_millis())
            .ok_or_else(|| WaitForSignalError::InvalidTimeout(String::new()));
    }
    parse_timeout_ms(timeout, now_ms)
        .ok_or_else(|| WaitForSignalError::InvalidTimeout(timeout.to_owned()))
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_800_000_000_000;

    fn opcode(opts: Option<&str>) -> GeneratorOpcode {
        GeneratorOpcode {
            op: "WaitForSignal".into(),
            id: "s".into(),
            name: "approve".into(),
            display_name: None,
            data: None,
            opts: opts.map(|o| serde_json::value::RawValue::from_string(o.into()).unwrap()),
            error: None,
            raw: serde_json::value::RawValue::from_string(r#"{"op":"WaitForSignal"}"#.into())
                .unwrap(),
        }
    }

    #[test]
    fn ts_sdk_shape_reads_signal_timeout_and_conflict() {
        let wait = opcode(Some(
            r#"{"signal":"approve","timeout":"30s","conflict":"replace"}"#,
        ))
        .wait_for_signal(NOW)
        .unwrap();
        assert_eq!(wait.signal, "approve");
        assert_eq!(wait.expires_at_ms, NOW + 30_000);
        assert!(wait.replace_on_conflict);
    }

    #[test]
    fn other_conflict_values_fail_the_run_on_conflict() {
        for conflict in ["", "fail", "REPLACE"] {
            let wait = opcode(Some(&format!(
                r#"{{"signal":"s","conflict":"{conflict}"}}"#
            )))
            .wait_for_signal(NOW)
            .unwrap();
            assert!(!wait.replace_on_conflict, "{conflict}");
        }
    }

    #[test]
    fn no_timeout_waits_one_calendar_year() {
        // 2027-01-15T08:00:00Z + 1 year.
        let now = 1_800_000_000_000;
        let wait = opcode(Some(r#"{"signal":"s"}"#))
            .wait_for_signal(now)
            .unwrap();
        assert_eq!(wait.expires_at_ms, now + 365 * 86_400_000);
    }

    #[test]
    fn timeouts_may_be_a_timestamp_and_have_no_maximum() {
        let wait = opcode(Some(r#"{"signal":"s","timeout":"2100-01-01T00:00:00Z"}"#))
            .wait_for_signal(NOW)
            .unwrap();
        assert_eq!(wait.expires_at_ms, 4_102_444_800_000);
        let long = opcode(Some(r#"{"signal":"s","timeout":"1000d"}"#))
            .wait_for_signal(NOW)
            .unwrap();
        assert_eq!(long.expires_at_ms, NOW + 1000 * 86_400_000);
    }

    #[test]
    fn go_rejections() {
        assert_eq!(
            opcode(None).wait_for_signal(NOW),
            Err(WaitForSignalError::EmptySignal)
        );
        assert_eq!(
            opcode(Some(r#"{"signal":""}"#)).wait_for_signal(NOW),
            Err(WaitForSignalError::EmptySignal)
        );
        assert_eq!(
            opcode(Some(r#"{"signal":"s","timeout":"soon"}"#)).wait_for_signal(NOW),
            Err(WaitForSignalError::InvalidTimeout("soon".into()))
        );
        assert_eq!(
            opcode(Some(r#"{"signal":5}"#)).wait_for_signal(NOW),
            Err(WaitForSignalError::InvalidOpts)
        );
    }
}
