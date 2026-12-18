//! Generic cell rate algorithm behind rate limits and throttles.
//!
//! Port of the `rateLimit` function of Go `pkg/execution/ratelimit/lua/ratelimit.lua`
//! (nanosecond units, function rate limits) and of `throttle` in
//! `pkg/constraintapi/lua/helper/gcra.lua` (millisecond units, function
//! throttles). The arithmetic is identical; Lua numbers are doubles, so this
//! uses `f64` as well. Go keeps each key's theoretical arrival time (TAT) in
//! Redis with an expiry; here it is a row of `native_gcra`, which lets a rate
//! limit commit in the same SQLite transaction as the run it admits.
use sqlx::SqliteConnection;

/// The result of one GCRA evaluation.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Evaluation {
    /// Requests that can still be admitted (Go `remaining`).
    pub remaining: f64,
    /// When the next request would be accepted (Go `retry_at`).
    pub retry_at: f64,
    /// The TAT to store when `quantity > 0` and the request was admitted.
    pub new_tat: Option<f64>,
    /// Seconds the TAT row has to live (Go: the Redis `EX`).
    pub expiry_seconds: f64,
}

/// Go `rateLimit(key, now, period, limit, burst, quantity)` with the stored
/// TAT passed in. `quantity == 0` only reports capacity, as Go does before it
/// consumes. `unit_per_second` is 1e9 for nanoseconds, 1e3 for milliseconds
/// (the only place the two Go copies differ: the key expiry).
pub fn evaluate(
    tat: Option<f64>,
    now: f64,
    period: f64,
    limit: f64,
    burst: f64,
    quantity: f64,
    unit_per_second: f64,
) -> Evaluation {
    // Ensure limit is always >= 1.
    let limit = limit.max(1.0);
    // emission defines the window size.
    let emission = period / limit;
    // retry_at is computed under the assumption that all remaining capacity
    // is consumed.
    let mut retry_at = now + emission;
    // dvt determines how many requests can be admitted.
    let dvt = emission * (burst + 1.0);
    let tat = tat.unwrap_or(now);
    // A call with quantity 0 simulates quantity 1 to compute retry_at,
    // remaining and so on.
    let requested = quantity;
    let quantity = if quantity == 0.0 { 1.0 } else { quantity };
    let increment = quantity * emission;
    // If the existing TAT is in the past, increment from now.
    let mut new_tat = tat + increment;
    if now > tat {
        new_tat = now + increment;
    }
    // ttl is the time until the full limit is allowed again.
    let mut ttl = tat - now;
    // Requests are allowed from new_tat on; burst decreases the time to
    // allowing a new request.
    let allow_at = new_tat - dvt;
    // allow_at must be in the past to admit the request (diff >= 0).
    let diff = now - allow_at;
    if diff < 0.0 {
        if increment <= dvt {
            retry_at = now - diff;
        }
        if requested > 0.0 {
            // Limited.
            return Evaluation {
                remaining: 0.0,
                retry_at,
                new_tat: None,
                expiry_seconds: 0.0,
            };
        }
    }
    let mut stored = None;
    let mut expiry_seconds = 0.0;
    if requested > 0.0 {
        // Update the state to new_tat.
        ttl = new_tat - now;
        stored = Some(new_tat);
        expiry_seconds = (ttl / unit_per_second).max(1.0);
    }
    let next = dvt - ttl;
    let remaining = if next > -emission {
        (next / emission).floor()
    } else {
        0.0
    };
    Evaluation {
        remaining,
        retry_at,
        new_tat: stored,
        expiry_seconds,
    }
}

/// A limit's parameters, in one time unit.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Params {
    /// The period, in `unit_per_second` units.
    pub period: f64,
    pub limit: f64,
    pub burst: f64,
    /// 1e9 for the nanosecond rate limit script, 1e3 for the millisecond
    /// throttle script.
    pub unit_per_second: f64,
}

/// Reads, evaluates and (when admitted) updates the TAT of `key`: Go
/// `ratelimit.lua`'s main body without the idempotency key (a duplicate event
/// is dropped earlier by the function's event-ID dedupe in the same
/// transaction) and `acquire.lua`'s throttle update. Returns whether the
/// request was admitted.
pub(crate) async fn admit(
    connection: &mut SqliteConnection,
    key: &str,
    now: f64,
    now_ms: i64,
    params: Params,
) -> Result<bool, sqlx::Error> {
    let Params {
        period,
        limit,
        burst,
        unit_per_second,
    } = params;
    let tat: Option<f64> =
        sqlx::query_scalar("SELECT tat FROM native_gcra WHERE key = ? AND expires_at_ms >= ?")
            .bind(key)
            .bind(now_ms)
            .fetch_optional(&mut *connection)
            .await?;
    // Check capacity first (quantity 0), then consume one.
    let capacity = evaluate(tat, now, period, limit, burst, 0.0, unit_per_second);
    if capacity.remaining <= 0.0 {
        return Ok(false);
    }
    let consumed = evaluate(tat, now, period, limit, burst, 1.0, unit_per_second);
    let Some(new_tat) = consumed.new_tat else {
        return Ok(false);
    };
    let expires_at_ms = now_ms.saturating_add((consumed.expiry_seconds * 1_000.0).ceil() as i64);
    sqlx::query("DELETE FROM native_gcra WHERE expires_at_ms < ?")
        .bind(now_ms)
        .execute(&mut *connection)
        .await?;
    sqlx::query(
        "INSERT INTO native_gcra (key, tat, expires_at_ms) VALUES (?, ?, ?)
         ON CONFLICT (key) DO UPDATE SET tat = excluded.tat, expires_at_ms = excluded.expires_at_ms",
    )
    .bind(key)
    .bind(new_tat)
    .bind(expires_at_ms)
    .execute(&mut *connection)
    .await?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    const NS: f64 = 1e9;

    /// limit 2 per 10s, burst limit/10 = 0: one request every 5s.
    #[test]
    fn admits_one_per_emission_interval_without_burst() {
        let now = 1_800_000_000.0 * NS;
        let period = 10.0 * NS;
        let first = evaluate(None, now, period, 2.0, 0.0, 1.0, NS);
        let tat = first.new_tat.unwrap();
        assert_eq!(tat, now + 5.0 * NS);
        // The same instant again is limited and told when to retry.
        let second = evaluate(Some(tat), now, period, 2.0, 0.0, 1.0, NS);
        assert!(second.new_tat.is_none());
        assert_eq!(second.retry_at, now + 5.0 * NS);
        // After one emission interval it is admitted.
        let later = evaluate(Some(tat), now + 5.0 * NS, period, 2.0, 0.0, 1.0, NS);
        assert!(later.new_tat.is_some());
    }

    #[test]
    fn burst_admits_extra_requests_at_once() {
        // limit 10 per 10s with burst 1: two requests may arrive together.
        let now = 1_800_000_000.0 * NS;
        let period = 10.0 * NS;
        let first = evaluate(None, now, period, 10.0, 1.0, 1.0, NS);
        let second = evaluate(first.new_tat, now, period, 10.0, 1.0, 1.0, NS);
        assert!(second.new_tat.is_some());
        let third = evaluate(second.new_tat, now, period, 10.0, 1.0, 1.0, NS);
        assert!(third.new_tat.is_none());
    }

    #[test]
    fn quantity_zero_reports_capacity_without_a_new_tat() {
        let now = 1_800_000_000_000.0;
        let capacity = evaluate(None, now, 60_000.0, 1.0, 0.0, 0.0, 1e3);
        assert!(capacity.new_tat.is_none());
        assert!(capacity.remaining > 0.0);
        // After the one allowed request there is no capacity left.
        let used = evaluate(None, now, 60_000.0, 1.0, 0.0, 1.0, 1e3);
        let exhausted = evaluate(used.new_tat, now, 60_000.0, 1.0, 0.0, 0.0, 1e3);
        assert_eq!(exhausted.remaining, 0.0);
        assert_eq!(exhausted.retry_at, now + 60_000.0);
    }
}
