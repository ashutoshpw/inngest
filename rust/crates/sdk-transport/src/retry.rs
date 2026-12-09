// Adapted from the preserved inactive runtime, HEAD 5a451ff9362f252be22461d00ad57c9d98775501.
// Source SHA-256: c9355c541c7727d30e4879c1d58e1f14cb126ebece5afa74fed052ecae9008a9
// See SOURCE-INVENTORY.json for provenance; old test receipts do not qualify this source.
const BACKOFF_MS: [i64; 10] = [
    15_000, 30_000, 60_000, 120_000, 300_000, 600_000, 1_200_000, 2_400_000, 3_600_000, 7_200_000,
];
const RETRY_AFTER_MIN_MS: i64 = 1_000;
const RETRY_AFTER_MAX_MS: i64 = 24 * 60 * 60 * 1_000;
const BACKOFF_JITTER_MAX_MS: u32 = 30_000;

pub const DEFAULT_RETRY_COUNT: u32 = 4;
pub const MAX_CONFIGURED_RETRIES: u32 = 20;
pub const DEFAULT_FUNCTION_MAX_ATTEMPTS: u32 = DEFAULT_RETRY_COUNT + 1;
/// Go scheduling budget before trigger dispatch resolves effective step retries.
pub const INITIAL_QUEUE_MAX_ATTEMPTS: u32 = MAX_CONFIGURED_RETRIES + 1;

pub fn function_max_attempts(retries: Option<i64>) -> Option<u32> {
    let retries = retries.unwrap_or(i64::from(DEFAULT_RETRY_COUNT));
    let retries = u32::try_from(retries).ok()?;
    if retries > MAX_CONFIGURED_RETRIES {
        return None;
    }
    retries.checked_add(1)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureKind {
    /// HTTP/protocol/user errors consume the user attempt budget.
    Request { retryable: bool },
    /// SQL, Valkey, enqueue, and renewal errors do not consume user attempts.
    Infrastructure,
    /// The old owner must cease all retry and terminal mutations.
    LostOwnership,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryDecision {
    RetryUser { next_attempt: u32 },
    FailUser,
    RecoverInfrastructure { attempt: u32 },
    Stop,
}

pub fn decide_retry(attempt: u32, max_attempts: u32, failure: FailureKind) -> RetryDecision {
    match failure {
        FailureKind::Infrastructure => RetryDecision::RecoverInfrastructure { attempt },
        FailureKind::LostOwnership => RetryDecision::Stop,
        FailureKind::Request { retryable } => {
            match attempt
                .checked_add(1)
                .filter(|next| retryable && *next < max_attempts)
            {
                Some(next_attempt) => RetryDecision::RetryUser { next_attempt },
                None => RetryDecision::FailUser,
            }
        }
    }
}

/// Go TableBackoff with caller-sampled uniform integer jitter in 0..30_000.
/// The worker must sample once and persist the chosen time in its retry witness;
/// recomputing after a lost reply would change the operation's meaning.
pub fn retry_at_ms(
    retry_after: Option<&str>,
    now_ms: i64,
    attempt: u32,
    jitter_ms: u32,
) -> Option<i64> {
    if jitter_ms >= BACKOFF_JITTER_MAX_MS || now_ms <= 0 {
        return None;
    }
    if let Some(at) = retry_after.and_then(|value| parse_retry_after_ms(value, now_ms)) {
        return Some(at);
    }
    let default_ms = BACKOFF_MS[usize::try_from(attempt).unwrap_or(usize::MAX).min(9)];
    now_ms
        .checked_add(default_ms)?
        .checked_add(i64::from(jitter_ms))
}

/// ParseRetry: valid Retry-After replaces backoff, independently of NoRetry.
/// Go truncates its reference clock to whole seconds for numeric delays and clamps.
pub fn parse_retry_after_ms(value: &str, now_ms: i64) -> Option<i64> {
    if now_ms <= 0 || value.is_empty() {
        return None;
    }
    let now_seconds = now_ms.div_euclid(1000).checked_mul(1000)?;
    let requested = if value.len() <= 7
        && !value.bytes().any(|b| b.is_ascii_whitespace())
        && let Ok(seconds) = value.parse::<i64>()
        && seconds > 0
    {
        now_seconds.checked_add(seconds.checked_mul(1000)?)?
    } else {
        parse_go_date_ms(value)?
    };
    let min = now_seconds.checked_add(RETRY_AFTER_MIN_MS)?;
    let max = now_seconds.checked_add(RETRY_AFTER_MAX_MS)?;
    if requested.saturating_sub(now_ms) < RETRY_AFTER_MIN_MS {
        return Some(min);
    }
    if requested.saturating_sub(now_ms) > RETRY_AFTER_MAX_MS {
        return Some(max);
    }
    Some(requested)
}

fn parse_go_date_ms(value: &str) -> Option<i64> {
    // Keep these layouts aligned with pkg/dateutil/dateutil.go. Chrono's date
    // parser accepts leap seconds and arbitrary zone names; Go's parser does not.
    // Parse Go's field grammar here and use Chrono only for calendar validation.
    for format in [
        "%Y-%m-%dT%H:%M:%S%:z", // RFC3339, including Z
        "%Y-%m-%dT%H:%M:%S",
        "%a, %d %b %Y %H:%M:%S %Z", // RFC1123
        "%d %b %y %H:%M %Z",        // RFC822
        "%d %b %y %H:%M %z",        // RFC822Z
        "%A, %d-%b-%y %H:%M:%S %Z", // RFC850
        "%a %b %e %H:%M:%S %z %Y",  // RubyDate
        "%a %b %e %H:%M:%S %Z %Y",  // UnixDate
        "%a %b %e %H:%M:%S %Y",     // ANSIC
        "%b %e %H:%M:%S",           // Stamp / StampMilli
        "%Y-%m-%d",
        "%Y-%m-%d %H:%M:%S %z %Z", // Go Time.String
    ] {
        if let Some(at) = parse_go_layout_ms(value, format) {
            return Some(at);
        }
    }
    None
}

fn parse_go_layout_ms(mut value: &str, format: &str) -> Option<i64> {
    let (mut year, mut month, mut day) = (0, 1, 1);
    let (mut hour, mut minute, mut second, mut nanos) = (0, 0, 0, 0);
    let (mut offset, mut utc) = (0, false);
    let mut format = format.bytes();
    while let Some(token) = format.next() {
        if token == b' ' {
            // Go permits runs of ASCII spaces, including an absent trailing run.
            if !value.is_empty() && !value.starts_with(' ') {
                return None;
            }
            value = value.trim_start_matches(' ');
            continue;
        }
        if token != b'%' {
            value = value.strip_prefix(char::from(token))?;
            continue;
        }
        match format.next()? {
            b'Y' => year = go_date_number(&mut value, 4, 4)? as i32,
            b'y' => {
                let digits = value.get(..2)?;
                year = digits.parse::<i32>().ok()?;
                year += if year >= 69 { 1900 } else { 2000 };
                value = &value[2..];
            }
            b'm' => month = go_date_number(&mut value, 2, 2)?,
            b'd' => day = go_date_number(&mut value, 2, 2)?,
            b'e' => {
                value = value.strip_prefix(' ').unwrap_or(value);
                day = go_date_number(&mut value, 1, 2)?;
            }
            b'H' => hour = go_date_number(&mut value, 1, 2)?,
            b'M' => minute = go_date_number(&mut value, 2, 2)?,
            b'S' => {
                second = go_date_number(&mut value, 2, 2)?;
                // Every Go layout with seconds accepts an optional comma/period
                // fraction, truncating any extra digits to nanosecond precision.
                if matches!(value.as_bytes().first(), Some(b'.' | b','))
                    && value.as_bytes().get(1).is_some_and(u8::is_ascii_digit)
                {
                    value = &value[1..];
                    let len = value.bytes().take_while(u8::is_ascii_digit).count();
                    let used = len.min(9);
                    nanos = value[..used].parse::<u32>().ok()? * 10u32.pow(9 - used as u32);
                    value = &value[len..];
                }
            }
            b'a' => {
                go_date_name(
                    &mut value,
                    &["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"],
                )?;
            }
            b'A' => {
                go_date_name(
                    &mut value,
                    &[
                        "Sunday",
                        "Monday",
                        "Tuesday",
                        "Wednesday",
                        "Thursday",
                        "Friday",
                        "Saturday",
                    ],
                )?;
                // Go checks weekday syntax but ignores its calendar consistency.
            }
            b'b' => {
                month = go_date_name(
                    &mut value,
                    &[
                        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct",
                        "Nov", "Dec",
                    ],
                )?;
            }
            b':' => {
                if format.next()? != b'z' {
                    return None;
                }
                if let Some(rest) = value.strip_prefix('Z') {
                    value = rest;
                    utc = true;
                } else {
                    offset = go_date_offset(&mut value, true)?;
                }
            }
            b'z' => offset = go_date_offset(&mut value, false)?,
            b'Z' => {
                let len = go_named_zone_len(value)?;
                utc |= &value[..len] == "UTC";
                value = &value[len..];
                // Unknown names (including GMT+N) preserve the UTC instant in
                // Go's UTC local profile. Only a numeric offset shifts it.
            }
            _ => return None,
        }
    }
    if !value.is_empty() || hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let date = chrono::NaiveDate::from_ymd_opt(year, month, day)?
        .and_hms_nano_opt(hour, minute, second, nanos)?;
    date.and_utc()
        .timestamp_millis()
        .checked_sub(if utc { 0 } else { offset * 1000 })
}

fn go_date_name(value: &mut &str, names: &[&str]) -> Option<u32> {
    let index = names.iter().position(|name| {
        value
            .get(..name.len())
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(name))
    })?;
    *value = &value[names[index].len()..];
    Some(index as u32 + 1)
}

fn go_date_number(value: &mut &str, min: usize, max: usize) -> Option<u32> {
    let len = value
        .bytes()
        .take(max)
        .take_while(u8::is_ascii_digit)
        .count();
    if len < min {
        return None;
    }
    let number = value[..len].parse().ok()?;
    *value = &value[len..];
    Some(number)
}

fn go_date_offset(value: &mut &str, colon: bool) -> Option<i64> {
    let sign = match value.as_bytes().first()? {
        b'+' => 1,
        b'-' => -1,
        _ => return None,
    };
    *value = &value[1..];
    let hour = go_date_number(value, 2, 2)?;
    if colon {
        *value = value.strip_prefix(':')?;
    }
    let minute = go_date_number(value, 2, 2)?;
    // Go intentionally accepts the endpoints 24 and 60 for numeric offsets.
    if hour > 24 || minute > 60 {
        return None;
    }
    Some(sign * i64::from(hour * 3600 + minute * 60))
}

fn go_named_zone_len(value: &str) -> Option<usize> {
    if value.len() < 3 {
        return None;
    }
    if value.starts_with("UTC") {
        return Some(3);
    }
    if value.starts_with("ChST") || value.starts_with("MeST") {
        return Some(4);
    }
    let (prefix, rest) = if let Some(rest) = value.strip_prefix("GMT") {
        (3, rest)
    } else {
        (0, value)
    };
    if rest.starts_with(['+', '-']) {
        let len = rest[1..].bytes().take_while(u8::is_ascii_digit).count();
        if len > 0 && rest[1..1 + len].parse::<u64>().ok()? <= 23 {
            return Some(prefix + 1 + len);
        }
        return None;
    }
    if prefix == 3 {
        return Some(3);
    }
    let len = value.bytes().take_while(u8::is_ascii_uppercase).count();
    match len {
        3 => Some(3),
        4 if value.starts_with("WITA") || value.as_bytes()[3] == b'T' => Some(4),
        5 if value.as_bytes()[4] == b'T' => Some(5),
        _ => None,
    }
}
