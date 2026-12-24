//! Go `pkg/expressions/exprenv` custom functions (`CELOverloads`), the date
//! layouts of `pkg/dateutil`, and the `%v` formatting that Go's loose `+` uses.

use base64::Engine as _;
use cel::Value;
use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime, TimeZone, Utc};
use icu_casemap::{CaseMapper, CaseMapperBorrowed};
use std::collections::HashMap;
use std::sync::Arc;

/// What a custom function produced.
pub(super) enum Outcome {
    Value(Value),
    /// The Go overload returned a nil `ref.Val`.
    Nil,
    /// No overload for this arity.
    NoOverload,
}

pub(super) const NAMES: &[&str] = &[
    "date",
    "lowercase",
    "uppercase",
    "b64decode",
    "json_parse",
    "now",
    "now_plus",
    "now_minus",
];

/// Calls a custom function. A member call passes its target as the first
/// argument, as cel-go does when it dispatches by operator name.
pub(super) fn call(name: &str, args: &[Value]) -> Outcome {
    if name == "now" {
        return Outcome::Value(Value::Timestamp(Utc::now().fixed_offset()));
    }
    let [argument] = args else {
        return Outcome::NoOverload;
    };
    // Go reads a non-string as the empty string.
    let text = || match argument {
        Value::String(text) => text.as_str(),
        _ => "",
    };
    let string = |value: String| Outcome::Value(Value::String(Arc::new(value)));
    match name {
        "date" => match argument {
            Value::String(text) => timestamp(parse_date(text)),
            Value::Int(number) => timestamp(unix_date(*number)),
            _ => Outcome::Nil,
        },
        // Go's strings.ToLower/ToUpper map rune by rune: 'ß' stays 'ß'.
        "lowercase" => string(map_case(text(), CaseMapper::new(), false)),
        "uppercase" => string(map_case(text(), CaseMapper::new(), true)),
        "b64decode" => string(String::from_utf8_lossy(&decode_base64(text())).into_owned()),
        "json_parse" => Outcome::Value(json_parse(text())),
        "now_plus" | "now_minus" => {
            let duration = match argument {
                Value::String(text) => parse_duration_ns(text),
                _ => None,
            };
            let Some(duration) = duration else {
                return Outcome::Nil;
            };
            let duration = chrono::Duration::nanoseconds(duration);
            let now = Utc::now().fixed_offset();
            timestamp(if name == "now_plus" {
                now.checked_add_signed(duration)
            } else {
                now.checked_sub_signed(duration)
            })
        }
        _ => Outcome::NoOverload,
    }
}

fn map_case(text: &str, mapper: CaseMapperBorrowed<'_>, upper: bool) -> String {
    text.chars()
        .map(|c| {
            if upper {
                mapper.simple_uppercase(c)
            } else {
                mapper.simple_lowercase(c)
            }
        })
        .collect()
}

fn timestamp(value: Option<DateTime<FixedOffset>>) -> Outcome {
    value.map_or(Outcome::Nil, |value| {
        Outcome::Value(Value::Timestamp(value))
    })
}

/// Go `dateutil.ParseString`. Zone abbreviations are read as UTC, which is what
/// Go does for a name the server's zone does not know.
fn parse_date(text: &str) -> Option<DateTime<FixedOffset>> {
    if let Ok(parsed) = DateTime::parse_from_rfc3339(text)
        && text.as_bytes().get(10) == Some(&b'T')
    {
        return Some(parsed);
    }
    let utc = |naive: NaiveDateTime| Utc.from_utc_datetime(&naive).fixed_offset();
    let naive = |text: &str, format: &str| NaiveDateTime::parse_from_str(text, format).ok();
    if let Some(parsed) = naive(text, "%Y-%m-%dT%H:%M:%S%.f") {
        return Some(utc(parsed));
    }
    // RFC1123, RFC822 and RFC850 end in a zone name; UnixDate has one before
    // the year.
    let words: Vec<&str> = text.split_whitespace().collect();
    let zone = |word: &str| word.len() >= 3 && word.bytes().all(|b| b.is_ascii_uppercase());
    if let Some((last, rest)) = words.split_last()
        && zone(last)
    {
        let rest = rest.join(" ");
        for format in [
            "%a, %d %b %Y %H:%M:%S",
            "%d %b %y %H:%M",
            "%A, %d-%b-%y %H:%M:%S",
        ] {
            if let Some(parsed) = naive(&rest, format) {
                return Some(utc(parsed));
            }
        }
    }
    if words.len() == 6 && zone(words[4]) {
        let rest = [&words[..4], &words[5..]].concat().join(" ");
        if let Some(parsed) = naive(&rest, "%a %b %d %H:%M:%S %Y") {
            return Some(utc(parsed));
        }
    }
    for format in ["%d %b %y %H:%M %z", "%a %b %d %H:%M:%S %z %Y"] {
        if let Ok(parsed) = DateTime::parse_from_str(text, format) {
            return Some(parsed);
        }
    }
    if let Some(parsed) = naive(text, "%a %b %e %H:%M:%S %Y") {
        return Some(utc(parsed));
    }
    // Stamp and StampMilli carry no year, which Go reads as year 0.
    if let Some(parsed) = naive(&format!("0000 {text}"), "%Y %b %e %H:%M:%S%.f") {
        return Some(utc(parsed));
    }
    if let Ok(date) = NaiveDate::parse_from_str(text, "%Y-%m-%d") {
        return date.and_hms_opt(0, 0, 0).map(utc);
    }
    // Go's time.Time String() layout.
    let (stamp, name) = text.rsplit_once(' ')?;
    if !zone(name) {
        return None;
    }
    DateTime::parse_from_str(stamp, "%Y-%m-%d %H:%M:%S%.f %z").ok()
}

/// Go `dateutil.ParseInt`: seconds, milliseconds or nanoseconds since 1970,
/// nothing before the year 2000.
fn unix_date(number: i64) -> Option<DateTime<FixedOffset>> {
    if number < 946_684_800 {
        return None;
    }
    let nanos = if number < 9_999_999_999 {
        number.checked_mul(1_000_000_000)?
    } else if number < 9_999_999_999_999 {
        number.wrapping_mul(1_000_000)
    } else {
        number
    };
    Some(DateTime::from_timestamp_nanos(nanos).fixed_offset())
}

/// Go `str2duration.ParseDuration`, in nanoseconds.
fn parse_duration_ns(text: &str) -> Option<i64> {
    let (negative, mut rest) = match text.strip_prefix(['-', '+']) {
        Some(rest) => (text.starts_with('-'), rest),
        None => (false, text),
    };
    if rest == "0" {
        return Some(0);
    }
    if rest.is_empty() {
        return None;
    }
    let mut total = 0_i64;
    while !rest.is_empty() {
        let number_end = rest
            .find(|c: char| !(c.is_ascii_digit() || c == '.'))
            .unwrap_or(rest.len());
        let (number, tail) = rest.split_at(number_end);
        let unit_end = tail
            .find(|c: char| c.is_ascii_digit() || c == '.')
            .unwrap_or(tail.len());
        let (unit, tail) = tail.split_at(unit_end);
        rest = tail;
        let unit: i64 = match unit {
            "ns" => 1,
            "us" | "µs" | "μs" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60 * 1_000_000_000,
            "h" => 3_600 * 1_000_000_000,
            "d" => 24 * 3_600 * 1_000_000_000,
            "w" => 168 * 3_600 * 1_000_000_000,
            _ => return None,
        };
        let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
        if (whole.is_empty() && fraction.is_empty()) || fraction.contains('.') {
            return None;
        }
        let whole: i64 = if whole.is_empty() {
            0
        } else {
            whole.parse().ok()?
        };
        let mut value = whole.checked_mul(unit)?;
        if !fraction.is_empty() {
            let part: f64 = format!("0.{fraction}").parse().ok()?;
            value = value.checked_add((part * unit as f64) as i64)?;
        }
        total = total.checked_add(value)?;
    }
    Some(if negative { -total } else { total })
}

/// Go `base64.StdEncoding.DecodeString` ignoring its error: the bytes of the
/// quanta decoded before the first bad one.
fn decode_base64(text: &str) -> Vec<u8> {
    let cleaned: Vec<u8> = text
        .bytes()
        .filter(|b| !matches!(b, b'\r' | b'\n'))
        .collect();
    let mut out = Vec::new();
    for quantum in cleaned.chunks(4) {
        match base64::engine::general_purpose::STANDARD.decode(quantum) {
            Ok(bytes) => out.extend(bytes),
            Err(_) => break,
        }
        // Nothing may follow padding.
        if quantum.contains(&b'=') {
            break;
        }
    }
    out
}

/// Go unmarshals into `map[string]interface{}` and ignores the error, so
/// anything but an object is an empty map.
fn json_parse(text: &str) -> Value {
    match serde_json::from_str::<serde_json::Value>(text) {
        Ok(value @ serde_json::Value::Object(_)) => super::bind(&value),
        _ => Value::Map(HashMap::<String, Value>::new().into()),
    }
}

/// Go `fmt.Sprintf("%v", value)` for an expression's JSON result: flow-control
/// keys are this text. A CEL int keeps its digits; a double prints as Go's.
pub(crate) fn display_value(value: &serde_json::Value) -> String {
    use serde_json::Value as Json;
    let element = |value: &Json| match value {
        Json::Null => "<nil>".to_owned(),
        other => display_value(other),
    };
    match value {
        // A null result is Go's structpb.NullValue.
        Json::Null => "NULL_VALUE".to_owned(),
        Json::String(text) => text.clone(),
        Json::Number(number) => match number.as_f64() {
            Some(float) if number.is_f64() => go_float(float),
            _ => number.to_string(),
        },
        Json::Bool(value) => value.to_string(),
        Json::Array(items) => bracketed(items.iter().map(element)),
        Json::Object(fields) => {
            let mut entries: Vec<_> = fields.iter().collect();
            entries.sort_by_key(|(key, _)| *key);
            let entries = entries
                .into_iter()
                .map(|(key, value)| format!("{key}:{}", element(value)));
            format!("map{}", bracketed(entries))
        }
    }
}

/// Go `fmt.Sprintf("%v", value)`.
pub(super) fn go_format(value: &Value) -> String {
    match value {
        Value::String(text) => text.as_str().to_owned(),
        Value::Int(number) => number.to_string(),
        Value::UInt(number) => number.to_string(),
        Value::Float(number) => go_float(*number),
        Value::Bool(value) => value.to_string(),
        // structpb.NullValue_NULL_VALUE
        Value::Null => "NULL_VALUE".to_owned(),
        Value::Bytes(bytes) => bracketed(bytes.iter().map(u8::to_string)),
        Value::List(items) => bracketed(items.iter().map(go_element)),
        Value::Map(map) => {
            let mut entries: Vec<(String, String)> = map
                .map
                .iter()
                .map(|(key, value)| (go_format(&Value::from(key)), go_element(value)))
                .collect();
            entries.sort();
            let entries = entries.iter().map(|(k, v)| format!("{k}:{v}"));
            format!("map{}", bracketed(entries))
        }
        Value::Timestamp(time) => {
            // Go `time.Time.String`: a zone without a name prints its offset.
            let zone = match time.offset().local_minus_utc() {
                0 => "UTC".to_owned(),
                _ => time.format("%z").to_string(),
            };
            let local = time.format("%Y-%m-%d %H:%M:%S%.9f").to_string();
            let local = local.trim_end_matches('0').trim_end_matches('.');
            format!("{local} {} {zone}", time.format("%z"))
        }
        Value::Duration(duration) => go_duration(duration.num_nanoseconds().unwrap_or(i64::MAX)),
        other => format!("{other:?}"),
    }
}

/// Inside a Go slice or map decoded from JSON a null prints as `<nil>`.
fn go_element(value: &Value) -> String {
    match value {
        Value::Null => "<nil>".to_owned(),
        other => go_format(other),
    }
}

fn bracketed(items: impl Iterator<Item = String>) -> String {
    format!("[{}]", items.collect::<Vec<_>>().join(" "))
}

/// Go's `%v` for a float64: the shortest digits, with an exponent below 1e-4
/// and from 1e6.
pub(super) fn go_float(number: f64) -> String {
    if number.is_nan() {
        return "NaN".to_owned();
    }
    if number.is_infinite() {
        return if number > 0.0 { "+Inf" } else { "-Inf" }.to_owned();
    }
    let scientific = format!("{number:e}");
    let (mantissa, exponent) = scientific.split_once('e').unwrap_or((&scientific, "0"));
    let exponent: i32 = exponent.parse().unwrap_or(0);
    if number != 0.0 && !(-4..6).contains(&exponent) {
        let sign = if exponent < 0 { '-' } else { '+' };
        format!("{mantissa}e{sign}{:02}", exponent.abs())
    } else {
        number.to_string()
    }
}

/// Go `time.Duration.String`.
fn go_duration(nanos: i64) -> String {
    let sign = if nanos < 0 { "-" } else { "" };
    let nanos = nanos.unsigned_abs();
    let decimal = |scale: u64, unit: &str| format!("{sign}{}{unit}", nanos as f64 / scale as f64);
    if nanos == 0 {
        "0s".to_owned()
    } else if nanos < 1_000 {
        format!("{sign}{nanos}ns")
    } else if nanos < 1_000_000 {
        decimal(1_000, "µs")
    } else if nanos < 1_000_000_000 {
        decimal(1_000_000, "ms")
    } else {
        let minutes = nanos / 60_000_000_000;
        let seconds = (nanos % 60_000_000_000) as f64 / 1e9;
        match (minutes / 60, minutes % 60) {
            (0, 0) => format!("{sign}{seconds}s"),
            (0, minutes) => format!("{sign}{minutes}m{seconds}s"),
            (hours, minutes) => format!("{sign}{hours}h{minutes}m{seconds}s"),
        }
    }
}

/// cel-go's `string()` of the types whose text differs from the crate's.
pub(super) fn cel_string(value: &Value) -> Option<String> {
    Some(match value {
        Value::Float(number) => go_float(*number),
        Value::Timestamp(time) => rfc3339(time),
        Value::Duration(duration) => format!(
            "{}s",
            duration.num_nanoseconds().unwrap_or(i64::MAX) as f64 / 1e9
        ),
        _ => return None,
    })
}

/// Go `time.RFC3339Nano`, as `json.Marshal` writes a `time.Time`.
pub(super) fn rfc3339(time: &DateTime<FixedOffset>) -> String {
    let whole = time.format("%Y-%m-%dT%H:%M:%S%.9f").to_string();
    let whole = whole.trim_end_matches('0').trim_end_matches('.');
    match time.offset().local_minus_utc() {
        0 => format!("{whole}Z"),
        _ => format!("{whole}{}", time.format("%:z")),
    }
}
