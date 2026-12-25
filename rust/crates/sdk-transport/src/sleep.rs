//! Sleep opcode duration. Go: state.GeneratorOpcode.SleepDuration
//! (pkg/execution/state/opcode.go) with xhit/go-str2duration and
//! pkg/dateutil.ParseString.
use crate::sdk_response::GeneratorOpcode;
use chrono::{DateTime, NaiveDate, NaiveDateTime};
use serde_json::Value;
use std::time::Duration;

/// consts.MaxSleepDuration: 366 days.
const MAX_SLEEP: Duration = Duration::from_secs(60 * 60 * 24 * 366);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SleepError {
    InvalidOpts,
    InvalidDuration(String),
    TooLong(String),
}

impl SleepError {
    /// Go: the `InngestErrTimeoutTooLong` message. This is the one sleep error
    /// that fails the run at once; the others are retried.
    pub fn too_long_message(&self) -> Option<String> {
        match self {
            Self::TooLong(raw) => Some(format!(
                "The sleep {raw:?} ends more than one year in the future; \
                 sleeps may last at most one year."
            )),
            _ => None,
        }
    }
}

impl GeneratorOpcode {
    /// How long the Sleep opcode asks to sleep, measured from `now_ms` (Unix
    /// milliseconds). The TS SDK sends the duration (`"1w2d3h4m5s"`) or, for
    /// `step.sleepUntil`, an ISO date as the opcode name; other SDKs send
    /// `opts.duration`. A negative or past value sleeps for zero.
    pub fn sleep_duration(&self, now_ms: i64) -> Result<Duration, SleepError> {
        let mut text = match &self.opts {
            None => String::new(),
            Some(raw) => match serde_json::from_str::<Value>(raw.get()) {
                Ok(Value::Null) => String::new(),
                Ok(Value::Object(map)) => match map.get("duration") {
                    None | Some(Value::Null) => String::new(),
                    Some(Value::String(s)) => s.clone(),
                    Some(_) => return Err(SleepError::InvalidOpts),
                },
                _ => return Err(SleepError::InvalidOpts),
            },
        };
        if text.is_empty() {
            // Go: the step name is the duration for v1/v2 of the TS SDK.
            text = self.name.clone();
        }
        if text.is_empty() {
            return Ok(Duration::ZERO);
        }
        // Go: quick heuristic that this is likely a date layout.
        if text.len() >= 10
            && let Some(at_ms) = parse_date_ms(&text)
        {
            // time.Until(parsed).Round(time.Second)
            let until = at_ms - now_ms;
            let rounded = (until + if until >= 0 { 500 } else { -500 }) / 1000 * 1000;
            return bounded(Duration::from_millis(rounded.max(0) as u64), &text);
        }
        let nanos =
            parse_duration_ns(&text).ok_or_else(|| SleepError::InvalidDuration(text.clone()))?;
        let dur = Duration::from_nanos(nanos.clamp(0, i128::from(u64::MAX)) as u64);
        bounded(dur, &text)
    }
}

fn bounded(dur: Duration, raw: &str) -> Result<Duration, SleepError> {
    if dur > MAX_SLEEP {
        return Err(SleepError::TooLong(raw.to_owned()));
    }
    Ok(dur)
}

/// The dateutil.ParseString layouts a TS SDK or user can plausibly send:
/// RFC3339, "2006-01-02T15:04:05" and "2006-01-02" (both UTC).
fn parse_date_ms(text: &str) -> Option<i64> {
    if let Ok(t) = DateTime::parse_from_rfc3339(text) {
        return Some(t.timestamp_millis());
    }
    if let Ok(t) = NaiveDateTime::parse_from_str(text, "%Y-%m-%dT%H:%M:%S") {
        return Some(t.and_utc().timestamp_millis());
    }
    NaiveDate::parse_from_str(text, "%Y-%m-%d")
        .ok()
        .and_then(|d| d.and_hms_opt(0, 0, 0))
        .map(|t| t.and_utc().timestamp_millis())
}

/// Port of str2duration.ParseDuration, returning nanoseconds. Units: ns, us,
/// µs, μs, ms, s, m, h, d, w; optional sign; decimal fractions.
pub fn parse_duration_ns(orig: &str) -> Option<i128> {
    let mut s = orig;
    let mut neg = false;
    if let Some(rest) = s.strip_prefix(['-', '+']) {
        neg = s.starts_with('-');
        s = rest;
    }
    if s == "0" {
        return Some(0);
    }
    if s.is_empty() {
        return None;
    }
    let mut total: i128 = 0;
    while !s.is_empty() {
        let first = s.as_bytes()[0];
        if !(first == b'.' || first.is_ascii_digit()) {
            return None;
        }
        let int_len = s.bytes().take_while(u8::is_ascii_digit).count();
        let whole: i128 = if int_len == 0 {
            0
        } else {
            s[..int_len].parse().ok()?
        };
        let pre = int_len > 0;
        s = &s[int_len..];
        let (mut frac, mut scale, mut post) = (0_f64, 1_f64, false);
        if let Some(rest) = s.strip_prefix('.') {
            let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
            post = digits > 0;
            for b in rest.bytes().take(digits) {
                frac = frac * 10.0 + f64::from(b - b'0');
                scale *= 10.0;
            }
            s = &rest[digits..];
        }
        if !pre && !post {
            return None;
        }
        let unit_len = s
            .bytes()
            .take_while(|b| *b != b'.' && !b.is_ascii_digit())
            .count();
        if unit_len == 0 {
            return None;
        }
        let unit: i128 = match &s[..unit_len] {
            "ns" => 1,
            "us" | "µs" | "μs" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60 * 1_000_000_000,
            "h" => 3_600 * 1_000_000_000,
            "d" => 86_400 * 1_000_000_000,
            "w" => 604_800 * 1_000_000_000,
            _ => return None,
        };
        s = &s[unit_len..];
        total = total
            .checked_add(whole.checked_mul(unit)?)?
            .checked_add((frac * (unit as f64 / scale)) as i128)?;
        if total > i128::from(i64::MAX) {
            return None;
        }
    }
    Some(if neg { -total } else { total })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn opcode(name: &str, opts: Option<&str>) -> GeneratorOpcode {
        let raw = format!(r#"{{"op":"Sleep","id":"s","name":"{name}"}}"#);
        GeneratorOpcode {
            op: "Sleep".into(),
            id: "s".into(),
            name: name.into(),
            display_name: None,
            data: None,
            opts: opts.map(|o| serde_json::value::RawValue::from_string(o.into()).unwrap()),
            error: None,
            raw: serde_json::value::RawValue::from_string(raw).unwrap(),
        }
    }

    const NOW: i64 = 1_800_000_000_000;

    #[test]
    fn parses_ts_sdk_duration_strings() {
        let d = |text: &str| opcode(text, None).sleep_duration(NOW);
        assert_eq!(d("1s"), Ok(Duration::from_secs(1)));
        assert_eq!(
            d("2h30m10s"),
            Ok(Duration::from_secs(2 * 3600 + 30 * 60 + 10))
        );
        assert_eq!(d("1w2d"), Ok(Duration::from_secs(9 * 86_400)));
        assert_eq!(d("1.5h"), Ok(Duration::from_secs(5400)));
        assert_eq!(d("300ms"), Ok(Duration::from_millis(300)));
        assert_eq!(d("0"), Ok(Duration::ZERO));
        assert_eq!(d(""), Ok(Duration::ZERO));
        assert_eq!(d("-5s"), Ok(Duration::ZERO));
        assert!(matches!(
            d("2 minutes"),
            Err(SleepError::InvalidDuration(_))
        ));
        assert!(matches!(d("5"), Err(SleepError::InvalidDuration(_))));
        assert!(matches!(d("1x"), Err(SleepError::InvalidDuration(_))));
        assert!(matches!(d("367d"), Err(SleepError::TooLong(_))));
    }

    #[test]
    fn opts_duration_wins_over_name() {
        let op = opcode("1s", Some(r#"{"duration":"10s"}"#));
        assert_eq!(op.sleep_duration(NOW), Ok(Duration::from_secs(10)));
        let op = opcode("1s", Some(r#"{"duration":3}"#));
        assert_eq!(op.sleep_duration(NOW), Err(SleepError::InvalidOpts));
    }

    #[test]
    fn sleep_until_dates_are_relative_to_now_rounded_to_seconds() {
        let at = chrono::DateTime::from_timestamp_millis(NOW + 90_400).unwrap();
        let iso = at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        assert_eq!(
            opcode(&iso, None).sleep_duration(NOW),
            Ok(Duration::from_secs(90))
        );
        let past = chrono::DateTime::from_timestamp_millis(NOW - 5_000).unwrap();
        let iso = past.to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        assert_eq!(opcode(&iso, None).sleep_duration(NOW), Ok(Duration::ZERO));
        // A bare date is midnight UTC.
        assert_eq!(
            opcode("2027-01-15", None).sleep_duration(1799971200000 - 60_000),
            Ok(Duration::from_secs(60))
        );
    }
}
