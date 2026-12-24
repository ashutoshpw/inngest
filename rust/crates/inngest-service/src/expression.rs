//! CEL expressions over the run's trigger event (`event`) and, for pauses, the
//! incoming event (`async`), as Go pkg/expressions evaluates them with cel-go.
//! Evaluation is the `cel` crate; this file only binds the data and keeps Go's
//! variable set (pkg/expressions/exprenv `defaultKeys`).
//!
//! Go's loose typing on top of standard CEL (missing attributes and null as
//! values, mixed-type `+`, truthy `&&`/`||`) and its custom functions (`date`,
//! `lowercase`, ...) are not ported yet: here a missing attribute or a type
//! mismatch is an evaluation error, so nothing matches.
use cel::{Context, Program, Value as CelValue};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ExpressionError {
    /// Malformed, or it names a variable or function that does not exist.
    Compile(String),
    /// A missing field, a type mismatch and the like. CEL reports these as
    /// evaluation errors, which Go treats as no match.
    Eval(String),
}

impl std::fmt::Display for ExpressionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Compile(what) => write!(f, "error compiling expression: {what}"),
            Self::Eval(what) => write!(f, "expression evaluation error: {what}"),
        }
    }
}

/// Go `exprenv.defaultKeys`, and CEL's type names, which parse as identifiers.
const VARIABLES: &[&str] = &[
    "event",
    "async",
    "vars",
    "bool",
    "bytes",
    "double",
    "int",
    "list",
    "map",
    "null_type",
    "string",
    "type",
    "uint",
];

/// cel-go's standard functions. Operators are not listed: their names do not
/// start with a letter.
const FUNCTIONS: &[&str] = &[
    "bool",
    "bytes",
    "contains",
    "double",
    "duration",
    "dyn",
    "endsWith",
    "getDate",
    "getDayOfMonth",
    "getDayOfWeek",
    "getDayOfYear",
    "getFullYear",
    "getHours",
    "getMilliseconds",
    "getMinutes",
    "getMonth",
    "getSeconds",
    "int",
    "matches",
    "size",
    "startsWith",
    "string",
    "timestamp",
    "type",
    "uint",
];

/// A compiled expression.
#[derive(Debug, Clone)]
pub(crate) struct Expression(Arc<Program>);

impl Expression {
    /// Go registration compiles against the environment, so unknown variables
    /// and functions are refused here rather than at evaluation.
    pub(crate) fn parse(text: &str) -> Result<Self, ExpressionError> {
        let program =
            Program::compile(text).map_err(|error| ExpressionError::Compile(error.to_string()))?;
        {
            let references = program.references();
            if let Some(name) = references
                .variables()
                .into_iter()
                .find(|name| !VARIABLES.contains(name))
            {
                return Err(ExpressionError::Compile(format!(
                    "undeclared reference to '{name}'"
                )));
            }
            if let Some(name) = references.functions().into_iter().find(|name| {
                name.starts_with(|c: char| c.is_ascii_alphabetic()) && !FUNCTIONS.contains(name)
            }) {
                return Err(ExpressionError::Compile(format!(
                    "undeclared function '{name}'"
                )));
            }
        }
        Ok(Self(Arc::new(program)))
    }

    /// Evaluates against the run's trigger event and the incoming event. Go
    /// matches only when the result is boolean true.
    pub(crate) fn matches(
        &self,
        event: &Value,
        async_event: &Value,
    ) -> Result<bool, ExpressionError> {
        Ok(self.evaluate(event, Some(async_event))? == CelValue::Bool(true))
    }

    /// The expression's value over the trigger event alone, as Go
    /// `expressions.Evaluate(ctx, expr, {"event": evt})` computes flow-control
    /// keys (concurrency, rate limit, throttle) and the priority factor. A CEL
    /// int stays a JSON integer and a double a JSON float.
    pub(crate) fn value(&self, event: &Value) -> Result<Value, ExpressionError> {
        self.evaluate(event, None)?
            .json()
            .map_err(|error| ExpressionError::Eval(error.to_string()))
    }

    /// The result when the expression reads only the run's trigger event:
    /// Go's expressions.Interpolate then reduces it to a literal, and
    /// createCancellationPauses skips a cancel pause whose expression is
    /// `false`. None when it reads `async` or does not evaluate to a boolean.
    pub(crate) fn constant(&self, event: &Value) -> Option<bool> {
        if self.0.references().has_variable("async") {
            return None;
        }
        match self.evaluate(event, None) {
            Ok(CelValue::Bool(result)) => Some(result),
            _ => None,
        }
    }

    fn evaluate(
        &self,
        event: &Value,
        async_event: Option<&Value>,
    ) -> Result<CelValue, ExpressionError> {
        let mut context = Context::default();
        context.add_variable_from_value("event", bind(event));
        if let Some(async_event) = async_event {
            context.add_variable_from_value("async", bind(async_event));
        }
        self.0
            .execute(&context)
            .map_err(|error| ExpressionError::Eval(error.to_string()))
    }
}

/// Event data as cel-go sees Go's decoded JSON: every number is a float64,
/// including `ts` (Go `Event.Map`).
fn bind(value: &Value) -> CelValue {
    match value {
        Value::Null => CelValue::Null,
        Value::Bool(value) => CelValue::Bool(*value),
        Value::Number(number) => number.as_f64().map_or(CelValue::Null, CelValue::Float),
        Value::String(text) => CelValue::from(text.as_str()),
        Value::Array(items) => CelValue::List(Arc::new(items.iter().map(bind).collect())),
        Value::Object(fields) => CelValue::Map(
            fields
                .iter()
                .map(|(key, value)| (key.clone(), bind(value)))
                .collect::<HashMap<_, _>>()
                .into(),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn run(text: &str, event: Value, incoming: Value) -> Result<bool, ExpressionError> {
        Expression::parse(text)?.matches(&event, &incoming)
    }

    fn pair() -> (Value, Value) {
        (
            json!({"name":"app/start","data":{"id":"u1","n":3,"nested":{"ok":true}}}),
            json!({"name":"app/done","data":{"id":"u1","n":3.0,"status":"ok","nested":{"ok":true}}}),
        )
    }

    #[test]
    fn ts_sdk_match_expression() {
        let (event, incoming) = pair();
        assert_eq!(
            run(
                "event.data.id == async.data.id",
                event.clone(),
                incoming.clone()
            ),
            Ok(true)
        );
        let other = json!({"data":{"id":"u2"}});
        assert_eq!(
            run("event.data.id == async.data.id", event, other),
            Ok(false)
        );
    }

    #[test]
    fn literals_comparisons_and_logic() {
        let (event, incoming) = pair();
        let t = |text: &str| run(text, event.clone(), incoming.clone());
        assert_eq!(t("async.data.status == 'ok'"), Ok(true));
        assert_eq!(t(r#"async.data.status != "ok""#), Ok(false));
        assert_eq!(t("event.data.n == async.data.n"), Ok(true));
        assert_eq!(t("async.data.n >= 3 && async.data.n < 4"), Ok(true));
        assert_eq!(t("async.data.n > 3 || async.data.status == 'ok'"), Ok(true));
        assert_eq!(
            t("!(async.data.status == 'bad') && async.data.nested.ok == true"),
            Ok(true)
        );
        assert_eq!(t("async.data['status'] == 'ok'"), Ok(true));
        assert_eq!(t("async.data.status == 3"), Ok(false));
        assert_eq!(t("async.data.nested == event.data.nested"), Ok(true));
        assert_eq!(
            t("event.data.id == async.data.id && async.data.status == 'no'"),
            Ok(false)
        );
    }

    #[test]
    fn missing_fields_are_errors_unless_the_other_side_decides() {
        let (event, incoming) = pair();
        let t = |text: &str| run(text, event.clone(), incoming.clone());
        assert!(matches!(
            t("async.data.missing == 'x'"),
            Err(ExpressionError::Eval(_))
        ));
        // CEL absorbs the error when the other operand settles the result.
        assert_eq!(t("async.data.missing == 'x' && false"), Ok(false));
        assert_eq!(t("async.data.missing == 'x' || true"), Ok(true));
        assert!(matches!(
            t("async.data.status < 3"),
            Err(ExpressionError::Eval(_))
        ));
    }

    #[test]
    fn invalid_expressions_do_not_compile() {
        for text in [
            "async.data.n == 3 ? true",
            "async.data.n == 3 ? true :",
            "other.data.id == 'x'",
            "nope(event.data.id)",
            "event.data.id.nope()",
            "async.data.id == 'unterminated",
            "async.data.id ==",
            "(async.data.id == 'u1'",
            "",
        ] {
            assert!(
                matches!(Expression::parse(text), Err(ExpressionError::Compile(_))),
                "{text:?} should not compile"
            );
        }
    }

    #[test]
    fn conditionals_evaluate_only_the_chosen_branch() {
        let (event, _) = pair();
        let value = |text: &str| Expression::parse(text).unwrap().value(&event);
        assert_eq!(value("event.data.n == 3 ? 120 : 0"), Ok(json!(120)));
        assert_eq!(value("event.data.n == 4 ? 120 : -5"), Ok(json!(-5)));
        // The unchosen branch is never evaluated, so its missing field is fine.
        assert_eq!(
            value("event.data.id == 'u1' ? 7 : event.data.missing"),
            Ok(json!(7))
        );
        // Nested and right associative.
        assert_eq!(
            value("event.data.id == 'x' ? 1 : event.data.n == 3 ? 2 : 3"),
            Ok(json!(2))
        );
        assert!(matches!(
            value("event.data.id ? 1 : 2"),
            Err(ExpressionError::Eval(_))
        ));
    }

    #[test]
    fn expressions_without_async_reduce_to_a_constant() {
        let (event, _) = pair();
        let constant = |text: &str| Expression::parse(text).unwrap().constant(&event);
        assert_eq!(constant("event.data.id == 'nope'"), Some(false));
        assert_eq!(constant("event.data.id == event.data.id"), Some(true));
        assert_eq!(constant("event.data.id == async.data.id"), None);
        assert_eq!(constant("event.data.missing == 1"), None);
    }

    #[test]
    fn non_boolean_results_do_not_match() {
        let (event, incoming) = pair();
        assert_eq!(run("async.data.status", event, incoming), Ok(false));
    }

    /// Go pkg/expressions/expressions_test.go `TestEvaluateExpression` cases
    /// that need only standard CEL.
    #[test]
    fn go_evaluate_cases() {
        let event = json!({"data": {
            "action": "opened", "tags": ["a", "b", "c"], "issue": "Bug",
            "int": 8, "float": 1.111, "status": "400", "error": true,
            "a": {"eval": "ok", "num": 9}, "b": {"eval": "ok", "num": 1.161},
            "f": false, "t": true,
        }});
        let incoming = json!({"status": "200"});
        for (text, expected) in [
            ("event.data.action == 'opened'", true),
            ("'hello'.contains('llo')", true),
            ("'hello'.contains('what')", false),
            ("size(event.data.action) > 0", true),
            ("size(event.data.action) == 6", true),
            ("int(async.status) == 200", true),
            ("async.status == 200", false),
            (
                "int(event.data.status) >= 400 &&\n\t event.data.error == true",
                true,
            ),
            ("size(event.data.tags) > 2", true),
            ("event.data.tags.exists(x, x == 'a')", true),
            ("event.data.tags.exists(x, x == 'd' || x == 'a')", true),
            ("event.data.tags.exists(x, x == 'd')", false),
            ("event.data.tags.exists(x, x == 'd') == false", true),
            ("event.data.issue in ['Bug', 'Issue', 'Epic'] == true", true),
            (
                "event.data.issue in ['LOL', 'Issue', 'Epic'] == false",
                true,
            ),
            (
                "[1, 2, 3].all(x, x > 0) && event.data.status == '400'",
                true,
            ),
            ("event.data.int > 3.141 && event.data.float <= 2", true),
            ("event.data == event.data", true),
            ("event.data.a == event.data.b", false),
            (
                "!((has(event.data.f) && event.data.f) || (has(event.data.zz) && event.data.zz))",
                true,
            ),
            ("!(has(event.data.t) && event.data.t)", false),
        ] {
            assert_eq!(
                run(text, event.clone(), incoming.clone()),
                Ok(expected),
                "{text}"
            );
        }
    }

    #[test]
    fn macros_arithmetic_and_string_functions() {
        let event = json!({
            "id": "01", "name": "app/start", "ts": 1000,
            "data": {"ingressId": "IN_1", "userId": "u-2", "n": 3, "tags": ["a", "b"]},
        });
        let value = |text: &str| Expression::parse(text).unwrap().value(&event);
        assert_eq!(value("5 + 4"), Ok(json!(9)));
        assert_eq!(value("(7 - 1) * 3 / 2 % 5"), Ok(json!(4)));
        assert_eq!(value("event.data.n * 2.0 + 0.5"), Ok(json!(6.5)));
        assert_eq!(value("int(event.data.n) % 2"), Ok(json!(1)));
        assert_eq!(value("-event.data.n"), Ok(json!(-3.0)));
        assert_eq!(value("event.ts"), Ok(json!(1000.0)));
        assert_eq!(
            value("event.data.ingressId + '-' + event.data.userId"),
            Ok(json!("IN_1-u-2"))
        );
        assert_eq!(value("event.id"), Ok(json!("01")));
        assert_eq!(value("event.name"), Ok(json!("app/start")));
        assert_eq!(value("event.name.startsWith('app/')"), Ok(json!(true)));
        assert_eq!(value("event.name.endsWith('stop')"), Ok(json!(false)));
        assert_eq!(value("event.name.matches('^app/s.a')"), Ok(json!(true)));
        assert_eq!(
            value("event.data.tags.map(t, t + '!')"),
            Ok(json!(["a!", "b!"]))
        );
        assert_eq!(
            value("event.data.tags.filter(t, t != 'a')"),
            Ok(json!(["b"]))
        );
        assert_eq!(
            value("event.data.tags.exists_one(t, t == 'b')"),
            Ok(json!(true))
        );
        assert_eq!(value("event.data.tags[1]"), Ok(json!("b")));
        assert_eq!(value("has(event.data.zz)"), Ok(json!(false)));
        assert!(matches!(value("1 / 0"), Err(ExpressionError::Eval(_))));
    }
}
