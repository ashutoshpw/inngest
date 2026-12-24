//! Results recorded from Go `pkg/expressions` (`Evaluate`, `Validate` and
//! `Validate` with the restrictive policy) for the inputs of its own table
//! tests and further edge cases. `data` holds the variables; a case names one
//! by index, and has Go's JSON result `r` or `err`, plus `invalid` and
//! `refused` for the two validations.

use super::{Expression, ExpressionError, Policy, validate};
use serde_json::Value;

fn same(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::Number(a), Value::Number(b)) => a.as_f64() == b.as_f64(),
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| same(a, b))
        }
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len() && a.iter().all(|(k, v)| b.get(k).is_some_and(|w| same(v, w)))
        }
        _ => left == right,
    }
}

#[test]
fn go_table_cases() {
    let fixture: Value = serde_json::from_str(include_str!("../../testdata/go_expressions.json"))
        .expect("fixture is JSON");
    let mut failures = Vec::new();
    for case in fixture["cases"].as_array().expect("cases") {
        let text = case["e"].as_str().expect("expression");
        let data = &fixture["data"][case["d"].as_u64().expect("data") as usize];
        let result = Expression::parse(text).and_then(|parsed| {
            let none = Value::Null;
            let event = data.get("event").unwrap_or(&none);
            let value = parsed.evaluate(event, data.get("async"))?;
            parsed.json_result(value)
        });
        match (&result, case.get("r")) {
            (Ok(_), None) if case.get("err").is_none() => {}
            (Ok(actual), Some(expected)) if same(actual, expected) => {}
            (Err(ExpressionError::Eval(_) | ExpressionError::Compile(_)), None)
                if case["err"] == true => {}
            _ => failures.push(format!("{text}: got {result:?}, Go {case}")),
        }
        let valid = validate(text, None);
        if valid.is_ok() == (case["invalid"] == true) {
            failures.push(format!("validate {text}: got {valid:?}, Go {case}"));
        }
        let restricted = validate(text, Some(&Policy::RESTRICTIVE));
        if restricted.is_ok() == (case["refused"] == true) {
            failures.push(format!("policy {text}: got {restricted:?}, Go {case}"));
        }
    }
    assert!(
        failures.is_empty(),
        "{} differ from Go:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// cel-go allows 250 levels; they must evaluate on a worker thread's stack, and
/// more must be refused rather than overflow it.
#[test]
fn nesting_is_limited() {
    let nested = |depth: usize| format!("{}1{}", "size([".repeat(depth), "])".repeat(depth));
    let parsed = Expression::parse(&nested(100)).expect("within the limit");
    assert_eq!(parsed.value(&Value::Null), Ok(serde_json::json!(1)));
    assert!(Expression::parse(&nested(300)).is_err());
    let chain = vec!["event.a == 1"; 2_000].join(" || ");
    let parsed = Expression::parse(&chain).expect("a long chain is balanced");
    assert_eq!(parsed.value(&Value::Null), Ok(Value::Bool(false)));
    assert!(validate(&chain, None).is_ok());
}
