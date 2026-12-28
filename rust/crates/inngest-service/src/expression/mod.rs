//! CEL expressions over the run's trigger event (`event`) and, for pauses, the
//! incoming event (`async`), as Go pkg/expressions evaluates them: cel-go plus
//! Go's loose typing, where missing attributes and null act as values.
//!
//! [`Expression`] is Go `NewExpressionEvaluator` (literals lifted, no checks);
//! [`validate`] is Go `Validate`.

mod eval;
mod functions;
mod interpolate;
mod lift;
mod validate;

#[cfg(test)]
mod go_cases;

pub(crate) use functions::display_value;
pub(crate) use interpolate::interpolate;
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

/// Go cel-go reports unsupported source characters through its lexer, while
/// this parser can also surface those bytes as a parser-level unexpected
/// token. Rebuild that general lexical diagnostic for the persisted
/// StandardError stack. The original parser error remains available in the
/// caller's log and is used unchanged for non-lexical syntax failures.
pub(crate) fn go_compile_error_stack(source: &str, error: &ExpressionError) -> String {
    let native = error.to_string();
    let ExpressionError::Compile(details) = error else {
        return native;
    };
    let diagnostics = details
        .lines()
        .filter_map(parse_diagnostic_header)
        .collect::<Vec<_>>();
    if diagnostics.is_empty()
        || !diagnostics.iter().any(|(line, column, diagnostic)| {
            is_lexical_diagnostic(source, *line, *column, diagnostic)
        })
    {
        return native;
    }

    let recoverable_lexical = diagnostics
        .get(..diagnostics.len().saturating_sub(1))
        .and_then(|preceding| {
            preceding.iter().position(|(line, column, diagnostic)| {
                is_lexical_diagnostic(source, *line, *column, diagnostic)
                    && source_without_lexical_rune_parses(source, *line, *column)
            })
        });
    let diagnostics = recoverable_lexical
        .map(|last| &diagnostics[..=last])
        .unwrap_or(&diagnostics);
    let rendered = diagnostics
        .iter()
        .filter_map(|(line, column, diagnostic)| {
            format_go_diagnostic(source, *line, *column, diagnostic)
        })
        .collect::<Vec<_>>();
    if rendered.is_empty() {
        native
    } else {
        format!("error compiling expression: {}", rendered.join("\n"))
    }
}

/// The Rust parser may report syntax errors after a character that cel-go
/// reports as a lexer error. When deleting that one invalid rune makes the
/// source parse, those later errors are recovery artifacts rather than errors
/// in the input that cel-go parsed. Keep diagnostics through the lexical
/// error, but omit only those later recovery artifacts.
fn source_without_lexical_rune_parses(source: &str, line: usize, column: usize) -> bool {
    let mut line_start = 0;
    for _ in 1..line {
        let Some(newline) = source[line_start..].find('\n') else {
            return false;
        };
        line_start += newline + 1;
    }
    let line_with_newline = source[line_start..]
        .split_once('\n')
        .map_or(&source[line_start..], |(line, _)| line);
    let source_line = line_with_newline
        .strip_suffix('\r')
        .unwrap_or(line_with_newline);
    let byte_offset = column.saturating_sub(1);
    let Some(offending) = source_line
        .get(byte_offset..)
        .and_then(|tail| tail.chars().next())
    else {
        return false;
    };
    let absolute_offset = line_start + byte_offset;
    let mut repaired = String::with_capacity(source.len() - offending.len_utf8());
    repaired.push_str(&source[..absolute_offset]);
    repaired.push_str(&source[absolute_offset + offending.len_utf8()..]);
    syntax_tree(&repaired).is_ok()
}

fn is_lexical_diagnostic(source: &str, line: usize, column: usize, diagnostic: &str) -> bool {
    let Some(source_line) = source.split('\n').nth(line.saturating_sub(1)) else {
        return false;
    };
    let source_line = source_line.strip_suffix('\r').unwrap_or(source_line);
    let byte_offset = column.saturating_sub(1);
    if source_line.get(..byte_offset).is_none() {
        return false;
    }
    let Some(offending) = source_line[byte_offset..].chars().next() else {
        return false;
    };
    diagnostic == "unexpected character"
        || diagnostic.starts_with("unexpected single '&'")
        || diagnostic.starts_with("unexpected single '|'")
        || (diagnostic == "unexpected token" && offending == '=')
}

fn format_go_diagnostic(
    source: &str,
    line: usize,
    column: usize,
    diagnostic: &str,
) -> Option<String> {
    let source_line = source.split('\n').nth(line.saturating_sub(1))?;
    let source_line = source_line.strip_suffix('\r').unwrap_or(source_line);
    let byte_offset = column.saturating_sub(1);
    let prefix = source_line.get(..byte_offset)?;
    let offending = source_line[byte_offset..].chars().next();
    let go_column = prefix.chars().count() + 1;

    let message = if is_lexical_diagnostic(source, line, column, diagnostic) {
        let offending = offending?;
        let mut token = String::new();
        token.push(offending);
        if matches!(offending, '=' | '&' | '|')
            && let Some(next) = source_line[byte_offset + offending.len_utf8()..]
                .chars()
                .next()
        {
            token.push(next);
        }
        format!("Syntax error: token recognition error at: '{token}'")
    } else {
        diagnostic.to_owned()
    };

    let mut rendered = format!("ERROR: <input>:{line}:{go_column}: {message}");
    let snippet = source_line.replace('\t', " ");
    if snippet.len() <= 16_384 {
        let caret_prefix = prefix
            .chars()
            .map(|character| if character.len_utf8() > 1 { "．" } else { "." })
            .collect::<String>();
        let caret = if offending.is_some_and(|character| character.len_utf8() > 1) {
            "＾"
        } else {
            "^"
        };
        rendered.push_str(&format!("\n | {snippet}\n | {caret_prefix}{caret}"));
    }
    Some(rendered)
}

fn parse_diagnostic_header(header: &str) -> Option<(usize, usize, &str)> {
    let rest = header.strip_prefix("ERROR: <input>:")?;
    let (line, rest) = rest.split_once(':')?;
    let (column, diagnostic) = rest.split_once(": ")?;
    Some((line.parse().ok()?, column.parse().ok()?, diagnostic))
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
            plain: false,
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

    #[test]
    fn go_compile_stack_formats_lexical_errors_by_source_position() {
        for (source, line, column, token) in [
            ("event.data.userId === async.data.userId", 1, 21, "= "),
            ("a === b", 1, 5, "= "),
            ("a &", 1, 3, "&"),
            ("a == b &&\nx === y", 2, 5, "= "),
            ("a @", 1, 3, "@"),
        ] {
            let error = validate(source, None).unwrap_err();
            assert!(
                matches!(&error, ExpressionError::Compile(_)),
                "expected compile error for {source:?}: {error}"
            );
            let native_cause = error.to_string();
            assert!(native_cause.contains("unexpected"), "{native_cause}");
            let line_text = source.split('\n').nth(line - 1).unwrap();
            let expected = format!(
                "error compiling expression: ERROR: <input>:{line}:{column}: Syntax error: token recognition error at: '{token}'\n | {line_text}\n | {}^",
                ".".repeat(column - 1)
            );
            assert_eq!(
                go_compile_error_stack(source, &error),
                expected,
                "{source:?}"
            );
        }
    }

    #[test]
    fn go_compile_stack_keeps_nonlexical_native_parser_diagnostics() {
        let source = "event.data.id ==";
        let error = validate(source, None).unwrap_err();
        assert!(matches!(&error, ExpressionError::Compile(_)));
        let native_cause = error.to_string();
        assert_eq!(go_compile_error_stack(source, &error), native_cause);
    }

    #[test]
    fn go_compile_stack_converts_utf8_offsets_to_go_columns_and_carets() {
        for (source, expected) in [
            (
                "\"é\" === \"é\"",
                "error compiling expression: ERROR: <input>:1:7: Syntax error: token recognition error at: '= '\n | \"é\" === \"é\"\n | .．....^",
            ),
            (
                "\"🙂\" === \"🙂\"",
                "error compiling expression: ERROR: <input>:1:7: Syntax error: token recognition error at: '= '\n | \"🙂\" === \"🙂\"\n | .．....^",
            ),
            (
                "é",
                "error compiling expression: ERROR: <input>:1:1: Syntax error: token recognition error at: 'é'\n | é\n | ＾",
            ),
        ] {
            let error = validate(source, None).unwrap_err();
            assert_eq!(
                go_compile_error_stack(source, &error),
                expected,
                "{source:?}"
            );
        }
    }

    #[test]
    fn go_compile_stack_renders_tabs_and_long_snippets_like_cel_go() {
        let source = "a\t=== b";
        let error = validate(source, None).unwrap_err();
        assert_eq!(
            go_compile_error_stack(source, &error),
            "error compiling expression: ERROR: <input>:1:5: Syntax error: token recognition error at: '= '\n | a === b\n | ....^"
        );

        let source = format!("a @{}", " ".repeat(16_384));
        let error = ExpressionError::Compile("ERROR: <input>:1:3: unexpected character".to_owned());
        assert_eq!(
            go_compile_error_stack(&source, &error),
            "error compiling expression: ERROR: <input>:1:3: Syntax error: token recognition error at: '@'"
        );
    }

    #[test]
    fn go_compile_stack_keeps_later_diagnostics_after_a_lexical_error() {
        let source = "a @ b";
        let error = ExpressionError::Compile(
            "ERROR: <input>:1:3: unexpected character\nERROR: <input>:1:5: mismatched input 'b' expecting <EOF>"
                .to_owned(),
        );
        let stack = go_compile_error_stack(source, &error);
        assert_eq!(stack.matches("ERROR: <input>").count(), 2, "{stack}");
        assert!(
            stack.contains("ERROR: <input>:1:3: Syntax error: token recognition error at: '@'"),
            "{stack}"
        );
        assert!(
            stack.contains("ERROR: <input>:1:5: mismatched input 'b' expecting <EOF>"),
            "{stack}"
        );
    }

    #[test]
    fn go_compile_stack_omits_recovery_errors_after_repairable_lexical_errors() {
        for source in ["a === b", "event.data.userId === async.data.userId"] {
            let error = validate(source, None).unwrap_err();
            let stack = go_compile_error_stack(source, &error);
            assert_eq!(stack.matches("ERROR: <input>").count(), 1, "{stack}");
            assert!(
                stack.contains("Syntax error: token recognition error at: '= '")
                    || stack.contains("Syntax error: token recognition error at: '='"),
                "{stack}"
            );
        }
    }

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
