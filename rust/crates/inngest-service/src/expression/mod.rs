//! CEL expressions over the run's trigger event (`event`) and, for pauses, the
//! incoming event (`async`), as Go pkg/expressions evaluates them: cel-go plus
//! Go's loose typing, where missing attributes and null act as values.
//!
//! [`Expression`] is Go `NewExpressionEvaluator` (literals lifted, no checks);
//! [`validate`] is Go `Validate`.

mod eval;
mod functions;
mod lift;
mod validate;

#[cfg(test)]
mod go_cases;

pub(crate) use functions::display_value;
pub(crate) use validate::{Policy, validate};

use cel::common::ast::Expr;
use cel::parser::PrattParser;
use cel::{IdedExpr, Value as CelValue};
use eval::{Evaluator, NoResult, Term};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ExpressionError {
    /// Malformed, or refused by [`validate`].
    Compile(String),
    /// The evaluation failed (Go `ErrInvalidResult` and `ErrNoResult`), which
    /// Go treats as no match.
    Eval(String),
    /// Refused by the [`Policy`] given to [`validate`] (Go
    /// `ErrValidationFailed`).
    Policy(String),
}

impl std::fmt::Display for ExpressionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Compile(what) => write!(f, "error compiling expression: {what}"),
            Self::Eval(what) => write!(f, "expression evaluation error: {what}"),
            Self::Policy(what) => write!(f, "validation failed: {what}"),
        }
    }
}

/// cel-go's parser limit on nesting.
const MAX_RECURSION: u16 = 250;

/// cel-go's limit on the size of an expression.
const MAX_CODE_POINTS: usize = 100_000;

/// The crate's parser takes quadratic time over a chain of macro calls, which
/// cel-go refuses at 250. Each call opens a parenthesis, so this bounds the
/// chain before it is parsed; no written expression comes close.
const MAX_PARENTHESES: usize = 4_000;

fn syntax_tree(text: &str) -> Result<IdedExpr, ExpressionError> {
    let size = text.chars().count();
    if size > MAX_CODE_POINTS {
        return Err(ExpressionError::Compile(format!(
            "expression code point size exceeds limit: size: {size}, limit {MAX_CODE_POINTS}"
        )));
    }
    if text.bytes().filter(|b| *b == b'(').count() > MAX_PARENTHESES {
        return Err(ExpressionError::Compile(
            "max recursion depth exceeded".to_owned(),
        ));
    }
    // The parser builds a tree with a level for every term of a chain, and
    // dropping it recurses once per level, so a long expression needs a stack to
    // match even when it is refused.
    let stack = 512 * 1024 + size * 1024;
    stacker::maybe_grow(stack, stack, || {
        // The standard macros are built in. The Pratt parser needs far less
        // stack per level than the crate's default one.
        let tree = PrattParser::new()
            .max_recursion_depth(MAX_RECURSION)
            .parse(text)
            .map_err(|errors| ExpressionError::Compile(syntax_errors(&errors)))?;
        if too_deep(&tree) {
            return Err(ExpressionError::Compile(
                "max recursion depth exceeded".to_owned(),
            ));
        }
        Ok(tree)
    })
}

/// The crate's message, without the source snippet when a column is too wide for
/// it to format (it panics from 65,536).
fn syntax_errors(errors: &cel::ParseErrors) -> String {
    if errors.errors.iter().all(|error| error.pos.1 < 1_000) {
        return errors.to_string();
    }
    errors
        .errors
        .iter()
        .map(|e| format!("ERROR: <input>:{}:{}: {}", e.pos.0, e.pos.1, e.msg))
        .collect::<Vec<_>>()
        .join("\n")
}

/// cel-go's visitor refuses a path with more than 250 operators, selections,
/// indexes and member calls (the logical operators and `!`/`-` do not count).
fn too_deep(root: &IdedExpr) -> bool {
    let mut stack = vec![(root, 0)];
    while let Some((node, outer)) = stack.pop() {
        let depth = outer + u16::from(eval::counts_towards_depth(&node.expr));
        if depth > MAX_RECURSION {
            return true;
        }
        let mut push = |child| stack.push((child, depth));
        match &node.expr {
            Expr::Select(select) => push(&select.operand),
            Expr::Call(call) => call
                .target
                .as_deref()
                .into_iter()
                .chain(&call.args)
                .for_each(push),
            Expr::List(list) => list.elements.iter().for_each(push),
            Expr::Map(map) => {
                for entry in &map.entries {
                    if let cel::common::ast::EntryExpr::MapEntry(entry) = &entry.expr {
                        push(&entry.key);
                        push(&entry.value);
                    }
                }
            }
            Expr::Comprehension(c) => [
                &c.iter_range,
                &c.accu_init,
                &c.loop_cond,
                &c.loop_step,
                &c.result,
            ]
            .into_iter()
            .for_each(push),
            _ => {}
        }
    }
    false
}

#[derive(Debug)]
struct Parsed {
    tree: IdedExpr,
    /// The lifted literals.
    vars: CelValue,
    paths: Vec<Vec<String>>,
}

/// A compiled expression.
#[derive(Debug, Clone)]
pub(crate) struct Expression(Arc<Parsed>);

impl Expression {
    /// Go `NewExpressionEvaluator`: only the syntax is checked.
    pub(crate) fn parse(text: &str) -> Result<Self, ExpressionError> {
        let (lifted, vars) = lift::lift(text);
        let tree = syntax_tree(&lifted)?;
        let paths = eval::used_paths(&tree);
        Ok(Self(Arc::new(Parsed {
            tree,
            vars: CelValue::Map(vars.into()),
            paths,
        })))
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
        self.json_result(self.evaluate(event, None)?)
    }

    /// Go builds a `map`/`filter` result as a slice that stays nil, hence JSON
    /// null, when nothing is appended.
    fn json_result(&self, value: CelValue) -> Result<Value, ExpressionError> {
        match (&self.0.tree.expr, &value) {
            (Expr::Comprehension(_), CelValue::List(items)) if items.is_empty() => Ok(Value::Null),
            _ => to_json(&value),
        }
    }

    /// The result when the expression reads only the run's trigger event:
    /// Go's expressions.Interpolate then reduces it to a literal, and
    /// createCancellationPauses skips a cancel pause whose expression is
    /// `false`. None when it reads `async`, reads a missing attribute, or does
    /// not evaluate to a boolean.
    pub(crate) fn constant(&self, event: &Value) -> Option<bool> {
        let data = self.data(event, None);
        if reads(&self.0.tree, "async") || !self.missing(&data).is_empty() {
            return None;
        }
        match self.evaluate(event, None) {
            Ok(CelValue::Bool(result)) => Some(result),
            _ => None,
        }
    }

    fn data(&self, event: &Value, async_event: Option<&Value>) -> BTreeMap<&'static str, CelValue> {
        let mut data = BTreeMap::from([("event", bind(event)), ("vars", self.0.vars.clone())]);
        if let Some(async_event) = async_event {
            data.insert("async", bind(async_event));
        }
        data
    }

    fn missing(&self, data: &BTreeMap<&'static str, CelValue>) -> eval::Missing {
        let exists = |path: &[String]| {
            let mut current = data.get(path[0].as_str());
            for name in &path[1..] {
                current = match current {
                    Some(CelValue::Map(map)) => map
                        .map
                        .get(&cel::objects::Key::String(Arc::new(name.clone()))),
                    _ => None,
                };
            }
            current.is_some()
        };
        self.0
            .paths
            .iter()
            .filter(|path| !exists(path))
            .cloned()
            .collect()
    }

    /// Go `expressionEvaluator.Evaluate`.
    fn evaluate(
        &self,
        event: &Value,
        async_event: Option<&Value>,
    ) -> Result<CelValue, ExpressionError> {
        let data = self.data(event, async_event);
        let missing = self.missing(&data);
        let mut evaluator = Evaluator {
            data: &data,
            missing: &missing,
            locals: Vec::new(),
        };
        match evaluator.eval(&self.0.tree) {
            Ok(Term::Value(result)) => Ok(result),
            Ok(Term::Unknown) => Ok(CelValue::Bool(false)),
            Ok(Term::Error(failure)) => Err(ExpressionError::Eval(format!(
                "invalid type comparison: {}: expression errored",
                failure.message
            ))),
            Ok(Term::Nil) | Err(NoResult) => Err(ExpressionError::Eval(
                "expression did not return true or false".to_owned(),
            )),
        }
    }
}

/// Whether the tree names the variable anywhere.
fn reads(node: &IdedExpr, variable: &str) -> bool {
    let any = |nodes: &[&IdedExpr]| nodes.iter().any(|node| reads(node, variable));
    match &node.expr {
        Expr::Ident(name) => name == variable,
        Expr::Select(select) => reads(&select.operand, variable),
        Expr::Call(call) => call
            .target
            .as_deref()
            .into_iter()
            .chain(&call.args)
            .any(|node| reads(node, variable)),
        Expr::List(list) => list.elements.iter().any(|node| reads(node, variable)),
        Expr::Map(map) => map.entries.iter().any(|entry| match &entry.expr {
            cel::common::ast::EntryExpr::MapEntry(entry) => any(&[&entry.key, &entry.value]),
            cel::common::ast::EntryExpr::StructField(field) => reads(&field.value, variable),
        }),
        Expr::Comprehension(c) => any(&[
            &c.iter_range,
            &c.accu_init,
            &c.loop_cond,
            &c.loop_step,
            &c.result,
        ]),
        _ => false,
    }
}

/// The result as Go's `json.Marshal` writes it.
fn to_json(value: &CelValue) -> Result<Value, ExpressionError> {
    Ok(match value {
        CelValue::Timestamp(time) => Value::String(functions::rfc3339(time)),
        CelValue::Duration(duration) => duration.num_nanoseconds().map_or(Value::Null, Value::from),
        CelValue::List(items) => Value::Array(items.iter().map(to_json).collect::<Result<_, _>>()?),
        // JSON has no infinity or NaN. Go's flow-control keys are the `%v` text
        // of the result ("+Inf"), not null.
        CelValue::Float(number) if !number.is_finite() => {
            Value::String(functions::go_float(*number))
        }
        other => other
            .json()
            .map_err(|error| ExpressionError::Eval(error.to_string()))?,
    })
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
    fn missing_fields_are_values_and_type_mismatches_are_errors() {
        let (event, incoming) = pair();
        let t = |text: &str| run(text, event.clone(), incoming.clone());
        assert_eq!(t("async.data.missing == 'x'"), Ok(false));
        assert_eq!(t("async.data.missing == null"), Ok(true));
        assert_eq!(t("async.data.missing != 'x'"), Ok(true));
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
            "async.data.id ==",
            "(async.data.id == 'u1'",
            "",
        ] {
            assert!(
                matches!(Expression::parse(text), Err(ExpressionError::Compile(_))),
                "{text:?} should not compile"
            );
        }
        // Only `validate` resolves names (Go `Validate`).
        for text in [
            "other.data.id == 'x'",
            "nope(event.data.id)",
            "event.data.id.nope()",
            "event.data.id.lowercase()",
            // The literal lifter closes the string that cel-go refuses.
            "async.data.id == 'unterminated",
        ] {
            assert!(Expression::parse(text).is_ok(), "{text}");
            assert!(
                matches!(validate(text, None), Err(ExpressionError::Compile(_))),
                "{text} should not validate"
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
        // A condition is truthy, not necessarily boolean.
        assert_eq!(value("event.data.id ? 1 : 2"), Ok(json!(1)));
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
