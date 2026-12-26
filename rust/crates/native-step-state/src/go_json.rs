//! Shared existing Go float64/map/escaping encoder; data formatting only.
use crate::schedule::ScheduleError;
use serde_json::Value;
fn invalid<T>(_: T) -> ScheduleError {
    ScheduleError::InvalidSource
}
/// Go `json.Marshal` of a `json.RawMessage`: the same tokens, compacted and
/// HTML-escaped.
pub fn go_raw(raw: &str) -> Result<String, ScheduleError> {
    String::from_utf8(crate::json::compact(raw.as_bytes()).map_err(invalid)?).map_err(invalid)
}

/// Validate stored raw JSON with Go's 10,000-level nesting allowance.
///
/// The byte scanner deliberately accepts invalid UTF-8 and unpaired escaped
/// surrogates inside strings; Go's decoder replaces those with U+FFFD when it
/// materializes an interface value.
pub fn validate_go_json(raw: &[u8]) -> Result<(), ScheduleError> {
    let start = crate::json::skip(raw, 0);
    let end = crate::json::end(raw, start).map_err(invalid)?;
    if crate::json::skip(raw, end) != raw.len() {
        return Err(ScheduleError::InvalidSource);
    }
    Ok(())
}

pub fn go_json(value: &Value) -> Result<String, ScheduleError> {
    stacker::maybe_grow(128 * 1024, 2 * 1024 * 1024, || go_json_inner(value))
}

fn go_json_inner(value: &Value) -> Result<String, ScheduleError> {
    Ok(match value {
        Value::Number(n) => {
            let n = n.as_f64().ok_or(ScheduleError::InvalidSource)?;
            let raw = serde_json::to_string(&n).map_err(invalid)?;
            if n == 0.0 {
                if n.is_sign_negative() {
                    "-0".into()
                } else {
                    "0".into()
                }
            } else {
                let (mant, exp) = raw
                    .split_once(['e', 'E'])
                    .map_or((raw.as_str(), 0), |(m, e)| (m, e.parse::<i32>().unwrap()));
                let negative = mant.starts_with('-');
                let mant = mant.trim_start_matches('-');
                let decimal = mant.find('.').unwrap_or(mant.len()) as i32 + exp;
                let mut digits = mant.replace('.', "");
                while digits.len() > 1 && digits.ends_with('0') {
                    digits.pop();
                }
                let prefix = if negative { "-" } else { "" };
                if n.abs() >= 1e21 || n.abs() < 1e-6 {
                    let tail = if digits.len() > 1 {
                        format!(".{}", &digits[1..])
                    } else {
                        String::new()
                    };
                    let e = decimal - 1;
                    format!(
                        "{prefix}{}{tail}e{}{e}",
                        &digits[..1],
                        if e >= 0 { "+" } else { "" }
                    )
                } else if decimal <= 0 {
                    format!("{prefix}0.{}{digits}", "0".repeat((-decimal) as usize))
                } else if decimal as usize >= digits.len() {
                    format!(
                        "{prefix}{digits}{}",
                        "0".repeat(decimal as usize - digits.len())
                    )
                } else {
                    format!(
                        "{prefix}{}.{}",
                        &digits[..decimal as usize],
                        &digits[decimal as usize..]
                    )
                }
            }
        }
        Value::Array(a) => format!(
            "[{}]",
            a.iter()
                .map(go_json)
                .collect::<Result<Vec<_>, _>>()?
                .join(",")
        ),
        Value::Object(o) => format!(
            "{{{}}}",
            o.iter()
                .map(|(k, v)| Ok(format!(
                    "{}:{}",
                    go_json(&Value::String(k.clone()))?,
                    go_json(v)?
                )))
                .collect::<Result<Vec<_>, ScheduleError>>()?
                .join(",")
        ),
        _ => String::from_utf8(
            crate::json::compact(&serde_json::to_vec(value).map_err(invalid)?).map_err(invalid)?,
        )
        .map_err(invalid)?,
    })
}
