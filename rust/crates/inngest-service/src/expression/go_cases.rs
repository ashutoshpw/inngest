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

/// Go counts 250 operators, selections, indexes and member calls along a path:
/// `n` terms of each shape are accepted up to Go's maximum and refused above it,
/// and a chain as long as an expression may be does not overflow the stack.
#[test]
fn chains_are_limited() {
    let chain =
        |head: &str, unit: &str, tail: &str, n: usize| format!("{head}{}{tail}", unit.repeat(n));
    // Recorded from Go: the longest accepted chain of each shape.
    for (head, unit, tail, most) in [
        ("event.a", " + 1", "", 249),
        ("event", " * event", "", 250),
        ("event", " == event", "", 250),
        ("event", ".a", "", 250),
        ("event", "[0]", "", 250),
        ("event.a", ".size()", "", 249),
        ("event", ".map(x, x)", "", 250),
        ("has(event", ".a", ")", 250),
    ] {
        let accepted = chain(head, unit, tail, most);
        let parsed = Expression::parse(&accepted).unwrap_or_else(|e| panic!("{accepted}: {e}"));
        let _ = parsed.value(&Value::Null);
        let _ = validate(&accepted, Some(&Policy::RESTRICTIVE));
        for n in [most + 1, 20_000 / unit.len().max(1) * 4] {
            let refused = chain(head, unit, tail, n);
            assert!(
                matches!(
                    Expression::parse(&refused),
                    Err(ExpressionError::Compile(_))
                ),
                "{n} of {unit:?}"
            );
            assert!(matches!(
                validate(&refused, None),
                Err(ExpressionError::Compile(_))
            ));
        }
    }
    let ternary = |n| chain("", "event.a ? 1 : ", "1", n);
    assert!(Expression::parse(&ternary(249)).is_ok());
    for refused in [
        ternary(7_000),
        // A syntax error after a long chain drops the partial tree.
        chain("1", "+1", " +", 49_000),
        chain("event", ".a", "", 49_000),
    ] {
        assert!(matches!(
            Expression::parse(&refused),
            Err(ExpressionError::Compile(_))
        ));
    }
    // Logical and unary operators do not count.
    for long in [
        chain("", "!", "true", 10_000),
        chain("", "-", "1", 10_000),
        chain("true", " && true", "", 5_000),
    ] {
        let parsed = Expression::parse(&long).expect("accepted, as in Go");
        assert!(parsed.value(&Value::Null).is_ok());
    }
    let oversized = format!("'{}'", "x".repeat(100_000));
    assert!(validate(&oversized, None).is_err());
}

/// cel-go appends to the list `map` and `filter` build; copying it every step
/// would take minutes here.
#[test]
fn map_and_filter_are_linear() {
    let event = serde_json::json!({ "l": vec![1; 100_000] });
    let value = |text: &str| Expression::parse(text).expect(text).value(&event);
    let started = std::time::Instant::now();
    assert_eq!(
        value("size(event.l.map(x, x).filter(x, x == 1))"),
        Ok(serde_json::json!(100_000))
    );
    assert!(started.elapsed() < std::time::Duration::from_secs(30));
}

/// Recorded from Go: simple case mapping, and `%v` of non-finite doubles.
#[test]
fn case_mapping_and_non_finite_results_match_go() {
    let value = |text: &str| Expression::parse(text).expect(text).value(&Value::Null);
    assert_eq!(
        value("uppercase('straße İ ǅ ŉ ﬁ ΰ')"),
        Ok(serde_json::json!("STRAßE İ Ǆ ŉ ﬁ ΰ"))
    );
    assert_eq!(
        value("lowercase('İ ǅ ΣΑΣ Σ K Å ẞ')"),
        Ok(serde_json::json!("i ǆ σασ σ k å ß"))
    );
    for (text, expected) in [
        ("1.0/0.0", "+Inf"),
        ("-1.0/0.0", "-Inf"),
        ("0.0/0.0", "NaN"),
    ] {
        assert_eq!(
            value(text).map(|v| super::display_value(&v)),
            Ok(expected.to_owned())
        );
    }
}
