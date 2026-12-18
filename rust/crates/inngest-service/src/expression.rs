//! Minimal evaluator for the `if` expressions of `step.waitForEvent`.
//!
//! Go evaluates these with CEL (pkg/expressions) over `event` (the run's
//! trigger event) and `async` (the incoming event). No CEL engine is available
//! offline, so this supports the forms the TypeScript SDK emits
//! (`event.data.id == async.data.id` from `match`) and the common hand-written
//! ones:
//!
//! * variables `event` and `async` with `.field` / `["field"]` access;
//! * string (`'x'`, `"x"`), number, `true`, `false` and `null` literals;
//! * `==`, `!=`, `<`, `<=`, `>`, `>=`, `&&`, `||`, `!` and parentheses.
//!
//! * negative number literals;
//! * the conditional `cond ? a : b` (the form priority expressions use).
//!
//! Anything else (function calls, `in`, arithmetic, lists, ...) is
//! rejected with [`ExpressionError::Unsupported`]; a pause whose expression is
//! unsupported never matches. This is deliberately not a general CEL engine.
use serde_json::Value;
use std::cmp::Ordering;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ExpressionError {
    /// Syntax outside the supported subset (or malformed expressions).
    Unsupported(String),
    /// A field that does not exist or a comparison between unrelated types.
    /// CEL reports these as evaluation errors, which Go treats as no match.
    Eval(String),
}

impl std::fmt::Display for ExpressionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unsupported(what) => write!(f, "unsupported expression: {what}"),
            Self::Eval(what) => write!(f, "expression evaluation error: {what}"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Cmp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

#[derive(Debug, Clone, PartialEq)]
enum Expr {
    Literal(Value),
    /// A root variable followed by field names.
    Path(String, Vec<String>),
    Not(Box<Expr>),
    And(Box<Expr>, Box<Expr>),
    Or(Box<Expr>, Box<Expr>),
    Compare(Cmp, Box<Expr>, Box<Expr>),
    /// `cond ? then : otherwise`; only the chosen branch is evaluated.
    If(Box<Expr>, Box<Expr>, Box<Expr>),
}

/// A parsed expression, checked to use only the supported subset.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Expression(Expr);

impl Expression {
    pub(crate) fn parse(text: &str) -> Result<Self, ExpressionError> {
        let tokens = tokenize(text)?;
        let mut parser = Parser { tokens, at: 0 };
        let expr = parser.conditional()?;
        if parser.at != parser.tokens.len() {
            return Err(unsupported(format!(
                "unexpected {:?}",
                parser.tokens[parser.at]
            )));
        }
        Ok(Self(expr))
    }

    /// Evaluates against the run's trigger event and the incoming event. Go
    /// matches only when the result is boolean true.
    pub(crate) fn matches(
        &self,
        event: &Value,
        async_event: &Value,
    ) -> Result<bool, ExpressionError> {
        match eval(&self.0, event, async_event)? {
            Value::Bool(result) => Ok(result),
            _ => Ok(false),
        }
    }
}

impl Expression {
    /// The expression's value over the trigger event alone, as Go
    /// `expressions.Evaluate(ctx, expr, {"event": evt})` computes flow-control
    /// keys (concurrency, rate limit, throttle) and the priority factor.
    pub(crate) fn value(&self, event: &Value) -> Result<Value, ExpressionError> {
        eval(&self.0, event, &Value::Null)
    }

    /// The result when the expression reads only the run's trigger event:
    /// Go's expressions.Interpolate then reduces it to a literal, and
    /// createCancellationPauses skips a cancel pause whose expression is
    /// `false`. None when it reads `async` or does not evaluate to a boolean.
    pub(crate) fn constant(&self, event: &Value) -> Option<bool> {
        if reads_async(&self.0) {
            return None;
        }
        match eval(&self.0, event, &Value::Null) {
            Ok(Value::Bool(result)) => Some(result),
            _ => None,
        }
    }
}

fn reads_async(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(_) => false,
        Expr::Path(root, _) => root == "async",
        Expr::Not(inner) => reads_async(inner),
        Expr::If(c, a, b) => reads_async(c) || reads_async(a) || reads_async(b),
        Expr::And(left, right) | Expr::Or(left, right) | Expr::Compare(_, left, right) => {
            reads_async(left) || reads_async(right)
        }
    }
}

fn unsupported(what: impl Into<String>) -> ExpressionError {
    ExpressionError::Unsupported(what.into())
}

#[derive(Debug, Clone, PartialEq)]
enum Token {
    Ident(String),
    Str(String),
    Num(f64),
    Dot,
    LBracket,
    RBracket,
    LParen,
    RParen,
    Not,
    And,
    Or,
    Question,
    Colon,
    Minus,
    Cmp(Cmp),
}

fn tokenize(text: &str) -> Result<Vec<Token>, ExpressionError> {
    let chars: Vec<char> = text.chars().collect();
    let mut tokens = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        let next = chars.get(i + 1).copied();
        match c {
            c if c.is_whitespace() => i += 1,
            '.' => {
                tokens.push(Token::Dot);
                i += 1;
            }
            '[' => {
                tokens.push(Token::LBracket);
                i += 1;
            }
            ']' => {
                tokens.push(Token::RBracket);
                i += 1;
            }
            '(' => {
                tokens.push(Token::LParen);
                i += 1;
            }
            ')' => {
                tokens.push(Token::RParen);
                i += 1;
            }
            '-' => {
                tokens.push(Token::Minus);
                i += 1;
            }
            '?' => {
                tokens.push(Token::Question);
                i += 1;
            }
            ':' => {
                tokens.push(Token::Colon);
                i += 1;
            }
            '&' if next == Some('&') => {
                tokens.push(Token::And);
                i += 2;
            }
            '|' if next == Some('|') => {
                tokens.push(Token::Or);
                i += 2;
            }
            '=' if next == Some('=') => {
                tokens.push(Token::Cmp(Cmp::Eq));
                i += 2;
            }
            '!' if next == Some('=') => {
                tokens.push(Token::Cmp(Cmp::Ne));
                i += 2;
            }
            '!' => {
                tokens.push(Token::Not);
                i += 1;
            }
            '<' | '>' => {
                let (cmp, width) = match (c, next) {
                    ('<', Some('=')) => (Cmp::Le, 2),
                    ('>', Some('=')) => (Cmp::Ge, 2),
                    ('<', _) => (Cmp::Lt, 1),
                    _ => (Cmp::Gt, 1),
                };
                tokens.push(Token::Cmp(cmp));
                i += width;
            }
            '\'' | '"' => {
                let (value, end) = string_literal(&chars, i)?;
                tokens.push(Token::Str(value));
                i = end;
            }
            c if c.is_ascii_digit() => {
                let start = i;
                while i < chars.len() && (chars[i].is_ascii_digit() || chars[i] == '.') {
                    // `1.field` is not valid; a dot must be followed by a digit.
                    if chars[i] == '.' && !chars.get(i + 1).is_some_and(char::is_ascii_digit) {
                        break;
                    }
                    i += 1;
                }
                let literal: String = chars[start..i].iter().collect();
                let number = literal
                    .parse::<f64>()
                    .map_err(|_| unsupported(format!("number {literal}")))?;
                tokens.push(Token::Num(number));
            }
            c if c.is_alphabetic() || c == '_' => {
                let start = i;
                while i < chars.len() && (chars[i].is_alphanumeric() || chars[i] == '_') {
                    i += 1;
                }
                tokens.push(Token::Ident(chars[start..i].iter().collect()));
            }
            other => return Err(unsupported(format!("character {other:?}"))),
        }
    }
    Ok(tokens)
}

fn string_literal(chars: &[char], start: usize) -> Result<(String, usize), ExpressionError> {
    let quote = chars[start];
    let mut value = String::new();
    let mut i = start + 1;
    while i < chars.len() {
        match chars[i] {
            c if c == quote => return Ok((value, i + 1)),
            '\\' => {
                i += 1;
                value.push(match chars.get(i) {
                    Some('n') => '\n',
                    Some('t') => '\t',
                    Some('r') => '\r',
                    Some(c @ ('\\' | '\'' | '"')) => *c,
                    other => return Err(unsupported(format!("string escape {other:?}"))),
                });
                i += 1;
            }
            c => {
                value.push(c);
                i += 1;
            }
        }
    }
    Err(unsupported("unterminated string"))
}

struct Parser {
    tokens: Vec<Token>,
    at: usize,
}

impl Parser {
    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.at)
    }

    fn eat(&mut self, token: &Token) -> bool {
        if self.peek() == Some(token) {
            self.at += 1;
            true
        } else {
            false
        }
    }

    fn conditional(&mut self) -> Result<Expr, ExpressionError> {
        let condition = self.or()?;
        if !self.eat(&Token::Question) {
            return Ok(condition);
        }
        let then = self.conditional()?;
        if !self.eat(&Token::Colon) {
            return Err(unsupported("missing : in conditional"));
        }
        let otherwise = self.conditional()?;
        Ok(Expr::If(
            Box::new(condition),
            Box::new(then),
            Box::new(otherwise),
        ))
    }

    fn or(&mut self) -> Result<Expr, ExpressionError> {
        let mut left = self.and()?;
        while self.eat(&Token::Or) {
            left = Expr::Or(Box::new(left), Box::new(self.and()?));
        }
        Ok(left)
    }

    fn and(&mut self) -> Result<Expr, ExpressionError> {
        let mut left = self.comparison()?;
        while self.eat(&Token::And) {
            left = Expr::And(Box::new(left), Box::new(self.comparison()?));
        }
        Ok(left)
    }

    fn comparison(&mut self) -> Result<Expr, ExpressionError> {
        let left = self.unary()?;
        if let Some(Token::Cmp(cmp)) = self.peek().cloned() {
            self.at += 1;
            let right = self.unary()?;
            return Ok(Expr::Compare(cmp, Box::new(left), Box::new(right)));
        }
        Ok(left)
    }

    fn unary(&mut self) -> Result<Expr, ExpressionError> {
        if self.eat(&Token::Not) {
            return Ok(Expr::Not(Box::new(self.unary()?)));
        }
        // A negative number literal (`-60`); general negation is not supported.
        if self.eat(&Token::Minus) {
            return match self.peek().cloned() {
                Some(Token::Num(number)) => {
                    self.at += 1;
                    Ok(Expr::Literal(
                        serde_json::Number::from_f64(-number).map_or(Value::Null, Value::Number),
                    ))
                }
                _ => Err(unsupported("negation of a non-literal")),
            };
        }
        self.primary()
    }

    fn primary(&mut self) -> Result<Expr, ExpressionError> {
        let Some(token) = self.peek().cloned() else {
            return Err(unsupported("unexpected end of expression"));
        };
        self.at += 1;
        match token {
            Token::Str(value) => Ok(Expr::Literal(Value::String(value))),
            Token::Num(number) => Ok(Expr::Literal(
                serde_json::Number::from_f64(number).map_or(Value::Null, Value::Number),
            )),
            Token::LParen => {
                let inner = self.conditional()?;
                if !self.eat(&Token::RParen) {
                    return Err(unsupported("missing )"));
                }
                Ok(inner)
            }
            Token::Ident(name) => match name.as_str() {
                "true" => Ok(Expr::Literal(Value::Bool(true))),
                "false" => Ok(Expr::Literal(Value::Bool(false))),
                "null" => Ok(Expr::Literal(Value::Null)),
                "event" | "async" => self.path(name),
                _ => Err(unsupported(format!("identifier {name}"))),
            },
            other => Err(unsupported(format!("unexpected {other:?}"))),
        }
    }

    fn path(&mut self, root: String) -> Result<Expr, ExpressionError> {
        let mut fields = Vec::new();
        loop {
            if self.eat(&Token::Dot) {
                match self.peek().cloned() {
                    Some(Token::Ident(field)) => {
                        self.at += 1;
                        // A call such as `event.name.startsWith(...)`.
                        if self.peek() == Some(&Token::LParen) {
                            return Err(unsupported(format!("function call {field}()")));
                        }
                        fields.push(field);
                    }
                    other => return Err(unsupported(format!("field name {other:?}"))),
                }
            } else if self.eat(&Token::LBracket) {
                match self.peek().cloned() {
                    Some(Token::Str(field)) => {
                        self.at += 1;
                        fields.push(field);
                    }
                    other => return Err(unsupported(format!("index {other:?}"))),
                }
                if !self.eat(&Token::RBracket) {
                    return Err(unsupported("missing ]"));
                }
            } else {
                return Ok(Expr::Path(root, fields));
            }
        }
    }
}

fn eval(expr: &Expr, event: &Value, async_event: &Value) -> Result<Value, ExpressionError> {
    match expr {
        Expr::Literal(value) => Ok(value.clone()),
        Expr::Path(root, fields) => {
            let mut value = if root == "event" { event } else { async_event };
            for field in fields {
                value = value
                    .get(field)
                    .ok_or_else(|| ExpressionError::Eval(format!("no such key: {field}")))?;
            }
            Ok(value.clone())
        }
        Expr::Not(inner) => match eval(inner, event, async_event)? {
            Value::Bool(value) => Ok(Value::Bool(!value)),
            _ => Err(ExpressionError::Eval("! needs a boolean".into())),
        },
        // CEL logical operators absorb an error on one side when the other
        // side decides the result (`false && error` is false).
        Expr::And(left, right) => logical(left, right, false, event, async_event),
        Expr::Or(left, right) => logical(left, right, true, event, async_event),
        Expr::If(condition, then, otherwise) => match eval(condition, event, async_event)? {
            Value::Bool(true) => eval(then, event, async_event),
            Value::Bool(false) => eval(otherwise, event, async_event),
            _ => Err(ExpressionError::Eval("conditional needs a boolean".into())),
        },
        Expr::Compare(cmp, left, right) => {
            let left = eval(left, event, async_event)?;
            let right = eval(right, event, async_event)?;
            compare(*cmp, &left, &right).map(Value::Bool)
        }
    }
}

/// `decisive` is the operand value that settles the operator: `false` for
/// `&&`, `true` for `||`.
fn logical(
    left: &Expr,
    right: &Expr,
    decisive: bool,
    event: &Value,
    async_event: &Value,
) -> Result<Value, ExpressionError> {
    let operand = |expr: &Expr| match eval(expr, event, async_event) {
        Ok(Value::Bool(value)) => Ok(value),
        Ok(_) => Err(ExpressionError::Eval(
            "logical operand is not boolean".into(),
        )),
        Err(error) => Err(error),
    };
    let (left, right) = (operand(left), operand(right));
    match (left, right) {
        (Ok(l), _) if l == decisive => Ok(Value::Bool(decisive)),
        (_, Ok(r)) if r == decisive => Ok(Value::Bool(decisive)),
        (Ok(_), Ok(_)) => Ok(Value::Bool(!decisive)),
        (Err(error), _) | (_, Err(error)) => Err(error),
    }
}

fn compare(cmp: Cmp, left: &Value, right: &Value) -> Result<bool, ExpressionError> {
    match cmp {
        Cmp::Eq => Ok(equal(left, right)),
        Cmp::Ne => Ok(!equal(left, right)),
        _ => {
            let ordering = match (left, right) {
                (Value::Number(a), Value::Number(b)) => a
                    .as_f64()
                    .partial_cmp(&b.as_f64())
                    .ok_or_else(|| ExpressionError::Eval("NaN comparison".into()))?,
                (Value::String(a), Value::String(b)) => a.cmp(b),
                _ => return Err(ExpressionError::Eval("ordering of unrelated types".into())),
            };
            Ok(match cmp {
                Cmp::Lt => ordering == Ordering::Less,
                Cmp::Le => ordering != Ordering::Greater,
                Cmp::Gt => ordering == Ordering::Greater,
                _ => ordering != Ordering::Less,
            })
        }
    }
}

/// CEL heterogeneous equality over decoded JSON: numbers compare by value
/// (event data is float64 in Go), other types never equal each other.
fn equal(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::Number(a), Value::Number(b)) => a.as_f64() == b.as_f64(),
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| equal(a, b))
        }
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len()
                && a.iter()
                    .all(|(key, a)| b.get(key).is_some_and(|b| equal(a, b)))
        }
        _ => left == right,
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
    fn unsupported_syntax_is_rejected() {
        for text in [
            "event.data.id.startsWith('u')",
            "async.data.id in ['u1']",
            "async.data.n + 1 == 4",
            "size(async.data.id) > 1",
            "async.data.n == 3 ? true",
            "async.data.n == 3 ? true :",
            "other.data.id == 'x'",
            "async.data.id == 'unterminated",
            "async.data.id ==",
            "(async.data.id == 'u1'",
            "",
        ] {
            assert!(
                matches!(
                    Expression::parse(text),
                    Err(ExpressionError::Unsupported(_))
                ),
                "{text:?} should be unsupported"
            );
        }
    }

    #[test]
    fn conditionals_evaluate_only_the_chosen_branch() {
        let (event, _) = pair();
        let value = |text: &str| Expression::parse(text).unwrap().value(&event);
        assert_eq!(value("event.data.n == 3 ? 120 : 0"), Ok(json!(120.0)));
        assert_eq!(value("event.data.n == 4 ? 120 : -5"), Ok(json!(-5.0)));
        // The unchosen branch is never evaluated, so its missing field is fine.
        assert_eq!(
            value("event.data.id == 'u1' ? 7 : event.data.missing"),
            Ok(json!(7.0))
        );
        // Nested and right associative.
        assert_eq!(
            value("event.data.id == 'x' ? 1 : event.data.n == 3 ? 2 : 3"),
            Ok(json!(2.0))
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
}
