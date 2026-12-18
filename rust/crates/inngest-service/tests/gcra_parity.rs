//! The Rust GCRA matches the Go Lua it ports, run in a real Valkey: the
//! function rate limit script (nanoseconds) and the constraint API's throttle
//! helper (milliseconds).
use inngest_service::gcra::evaluate;

mod support;
use support::Store;

const RATE_LIMIT: &str = include_str!("../../../../pkg/execution/ratelimit/lua/ratelimit.lua");
const GCRA_HELPER: &str = include_str!("../../../../pkg/constraintapi/lua/helper/gcra.lua");
/// Drives the helper's `throttle` the way acquire.lua does: check capacity with
/// quantity 0, consume one when there is some.
const THROTTLE_DRIVER: &str = r#"
local key, now, period, limit, burst = KEYS[1], tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3]), tonumber(ARGV[4])
local capacity = throttle(key, now, period, limit, burst, 0)
if capacity["remaining"] > 0 then
  throttle(key, now, period, limit, burst, 1)
  return {1, 0}
end
return {0, capacity["retry_at"]}
"#;

/// Deterministic pseudo-random sequence.
fn lcg(state: &mut u64) -> u64 {
    *state = state
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    *state >> 33
}

struct Case {
    limit: u64,
    period: f64,
    burst: u64,
}

const CASES: [Case; 5] = [
    Case {
        limit: 1,
        period: 60.0,
        burst: 0,
    },
    Case {
        limit: 2,
        period: 10.0,
        burst: 0,
    },
    Case {
        limit: 10,
        period: 10.0,
        burst: 1,
    },
    Case {
        limit: 5,
        period: 3.0,
        burst: 4,
    },
    Case {
        limit: 20,
        period: 20.0,
        burst: 2,
    },
];

#[tokio::test]
async fn rate_limit_matches_the_go_lua_script() {
    let store = Store::start().await;
    let mut connection = store.connection().await;
    let script = redis::Script::new(RATE_LIMIT);
    let mut seed = 7;
    for (index, case) in CASES.iter().enumerate() {
        let period_ns = case.period * 1e9;
        let burst = (case.limit / 10) as f64;
        let key = format!("rl-{index}");
        let mut now = 1_800_000_000.0 * 1e9;
        let mut tat: Option<f64> = None;
        let (mut admitted, mut limited) = (0, 0);
        for _ in 0..300 {
            now += (lcg(&mut seed) % 1_000) as f64 / 1_000.0 * 1.5 * period_ns / case.limit as f64;
            let (status, retry): (i64, i64) = script
                .key(&key)
                .key("-")
                .arg(format!("{}", now as i64))
                .arg(format!("{}", period_ns as i64))
                .arg(case.limit)
                .arg(burst as i64)
                .arg(0)
                .invoke_async(&mut connection)
                .await
                .unwrap();
            let capacity = evaluate(
                tat,
                now.trunc(),
                period_ns,
                case.limit as f64,
                burst,
                0.0,
                1e9,
            );
            let ours = capacity.remaining > 0.0;
            if ours {
                tat = evaluate(
                    tat,
                    now.trunc(),
                    period_ns,
                    case.limit as f64,
                    burst,
                    1.0,
                    1e9,
                )
                .new_tat;
            }
            assert_eq!(status == 1, ours, "case {index}: now={now}");
            if status == 1 {
                admitted += 1;
            } else {
                limited += 1;
                assert!(
                    (retry as f64 - capacity.retry_at).abs() <= 512.0,
                    "case {index}: retry {retry} vs {}",
                    capacity.retry_at
                );
            }
        }
        assert!(
            admitted > 0 && limited > 0,
            "case {index} never exercised both outcomes: {admitted} admitted, {limited} limited"
        );
    }
}

#[tokio::test]
async fn throttle_matches_the_go_constraint_api_helper() {
    let store = Store::start().await;
    let mut connection = store.connection().await;
    let script = redis::Script::new(&format!("{GCRA_HELPER}\n{THROTTLE_DRIVER}"));
    let mut seed = 11;
    for (index, case) in CASES.iter().enumerate() {
        let period_ms = case.period * 1e3;
        // Go: maxBurst = limit + burst - 1.
        let burst = (case.limit + case.burst) as f64 - 1.0;
        let key = format!("th-{index}");
        let mut now = 1_800_000_000_000.0;
        let mut tat: Option<f64> = None;
        let (mut admitted, mut limited) = (0, 0);
        for _ in 0..300 {
            now += (lcg(&mut seed) % 1_000) as f64 / 1_000.0 * 1.5 * period_ms / case.limit as f64;
            now = now.trunc();
            let (status, retry): (i64, i64) = script
                .key(&key)
                .arg(format!("{}", now as i64))
                .arg(format!("{}", period_ms as i64))
                .arg(case.limit)
                .arg(burst as i64)
                .invoke_async(&mut connection)
                .await
                .unwrap();
            let capacity = evaluate(tat, now, period_ms, case.limit as f64, burst, 0.0, 1e3);
            let ours = capacity.remaining > 0.0;
            if ours {
                tat = evaluate(tat, now, period_ms, case.limit as f64, burst, 1.0, 1e3).new_tat;
            }
            assert_eq!(status == 1, ours, "case {index}: now={now}");
            if status == 1 {
                admitted += 1;
            } else {
                limited += 1;
                assert!(
                    (retry as f64 - capacity.retry_at).abs() <= 1.0,
                    "case {index}: retry {retry} vs {}",
                    capacity.retry_at
                );
            }
        }
        assert!(
            admitted > 0 && limited > 0,
            "case {index} never exercised both outcomes: {admitted} admitted, {limited} limited"
        );
    }
}
