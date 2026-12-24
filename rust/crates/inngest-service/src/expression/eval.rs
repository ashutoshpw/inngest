//! Evaluation with Go's loose semantics. cel-go lets Go wrap every node of the
//! plan in a decorator (`pkg/expressions/unknown.go`) that treats missing
//! attributes and nulls as values; the `cel` crate has no such hook, so this
//! walks its AST. Parsing, macro expansion, value types and the standard
//! operators and functions stay the crate's: an operation whose operands are
//! ordinary is handed back to it unchanged.

use super::functions::{self, Outcome};
use cel::common::ast::{CallExpr, ComprehensionExpr, EntryExpr, Expr, operators};
use cel::objects::Key;
use cel::{Context, IdedExpr, Value};
use std::cell::OnceCell;
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

/// The result of one node.
#[derive(Debug, Clone)]
pub(super) enum Term {
    Value(Value),
    /// cel-go's unknown: an attribute the data does not have.
    Unknown,
    /// A nil `ref.Val` from a custom function.
    Nil,
    Error(Failure),
}

#[derive(Debug, Clone)]
pub(super) struct Failure {
    /// cel-go's message.
    pub message: String,
}

impl Failure {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    fn overload(function: &str) -> Self {
        Self::new(match function {
            operators::LOGICAL_NOT | operators::INDEX => "no such overload".to_owned(),
            other => format!("no such overload: {other}"),
        })
    }

    /// cel-go's "missing path" errors, which `has()` reads as absent.
    fn missing(&self) -> bool {
        self.message.starts_with("no such key:") || self.unbound()
    }

    fn unbound(&self) -> bool {
        self.message.starts_with("no such attribute")
    }
}

/// A recovered Go panic or a nil result: the whole evaluation has no result.
#[derive(Debug)]
pub(super) struct NoResult;

type Step = Result<Term, NoResult>;

fn error(message: impl Into<String>) -> Step {
    Ok(Term::Error(Failure::new(message)))
}

fn value(value: Value) -> Step {
    Ok(Term::Value(value))
}

/// The attribute paths the data lacks (Go `Data.Partial`): a reference whose
/// path is a prefix of one, or extends one, is unknown.
pub(super) type Missing = Vec<Vec<String>>;

/// The stack kept free by the walks that recurse over a tree, and the size of
/// each segment added when less is left.
pub(super) const RED_ZONE: usize = 128 * 1024;
pub(super) const STACK_SIZE: usize = 2 * 1024 * 1024;

/// Whether cel-go's visitor counts the node towards its recursion limit. The
/// calls a macro expands to, which all read its accumulator, are not written.
pub(super) fn counts_towards_depth(node: &Expr) -> bool {
    match node {
        Expr::Select(_) | Expr::Comprehension(_) => true,
        Expr::Call(call) => {
            let synthetic = call
                .args
                .iter()
                .any(|arg| matches!(&arg.expr, Expr::Ident(name) if name.starts_with('@')));
            let operator = [
                operators::CONDITIONAL,
                operators::EQUALS,
                operators::NOT_EQUALS,
                operators::LESS,
                operators::LESS_EQUALS,
                operators::GREATER,
                operators::GREATER_EQUALS,
                operators::IN,
                operators::INDEX,
                operators::ADD,
                operators::SUBSTRACT,
                operators::MULTIPLY,
                operators::DIVIDE,
                operators::MODULO,
            ]
            .contains(&call.func_name.as_str());
            call.target.is_some() || (operator && !synthetic)
        }
        _ => false,
    }
}

/// The condition and element of a `map` or `filter` step: `accu + [element]`,
/// possibly as `condition ? accu + [element] : accu`.
fn append_step<'a>(
    step: &'a IdedExpr,
    accumulator: &str,
) -> Option<(Option<&'a IdedExpr>, &'a IdedExpr)> {
    let is_accumulator =
        |node: &IdedExpr| matches!(&node.expr, Expr::Ident(name) if name == accumulator);
    let Expr::Call(call) = &step.expr else {
        return None;
    };
    match (call.func_name.as_str(), call.args.as_slice()) {
        (operators::ADD, [accu, list]) if is_accumulator(accu) => match &list.expr {
            Expr::List(list) if list.elements.len() == 1 => Some((None, &list.elements[0])),
            _ => None,
        },
        (operators::CONDITIONAL, [condition, yes, no]) if is_accumulator(no) => {
            match append_step(yes, accumulator)? {
                (None, element) => Some((Some(condition), element)),
                _ => None,
            }
        }
        _ => None,
    }
}

enum Qualifier<'a> {
    Field(&'a str),
    Index(&'a IdedExpr),
}

pub(super) struct Evaluator<'a> {
    pub data: &'a BTreeMap<&'static str, Value>,
    pub missing: &'a Missing,
    /// Comprehension variables, innermost last.
    pub locals: Vec<(String, Term)>,
    /// cel-go without Go's decorator, as the residual evaluation behind
    /// interpolation runs it: unknowns and errors stay what they are.
    pub plain: bool,
}

/// A child of the standard library context, for delegating one operation.
fn with_standard<T>(run: impl FnOnce(&Context) -> T) -> T {
    thread_local!(static CONTEXT: OnceCell<Context<'static, 'static>> = const { OnceCell::new() });
    CONTEXT.with(|cell| run(cell.get_or_init(Context::default)))
}

fn expression(id: u64, expr: Expr) -> IdedExpr {
    IdedExpr { id, expr }
}

/// The crate's own implementation of an operator or function over values.
fn standard(function: &str, member: bool, args: &[Value]) -> Term {
    with_standard(|root| {
        let mut context = root.new_inner_scope();
        let mut names = Vec::with_capacity(args.len());
        for (index, argument) in args.iter().enumerate() {
            let name = format!("@{index}");
            context.add_variable_from_value(name.clone(), argument.clone());
            names.push(expression(index as u64 + 2, Expr::Ident(name)));
        }
        let target = (member && !names.is_empty()).then(|| Box::new(names.remove(0)));
        let call = expression(
            1,
            Expr::Call(CallExpr {
                func_name: function.to_owned(),
                target,
                args: names,
            }),
        );
        match Value::resolve(&call, &context) {
            Ok(result) => Term::Value(result),
            Err(failure) => Term::Error(Failure::new(message(function, &failure))),
        }
    })
}

/// The crate's errors in cel-go's words.
fn message(function: &str, failure: &cel::ExecutionError) -> String {
    use cel::ExecutionError as E;
    match failure {
        E::DivisionByZero(_) => "division by zero".to_owned(),
        E::RemainderByZero(_) => "modulus by zero".to_owned(),
        E::Overflow(..) => "integer overflow".to_owned(),
        // cel-go's arithmetic traits report no operator name.
        E::NoSuchOverload(_) | E::UnsupportedBinaryOperator(..)
            if matches!(
                function,
                operators::ADD | operators::SUBSTRACT | operators::MULTIPLY | operators::DIVIDE
            ) =>
        {
            "no such overload".to_owned()
        }
        E::NoSuchOverload(_)
        | E::UnsupportedBinaryOperator(..)
        | E::ValuesNotComparable(..)
        | E::InvalidArgumentCount { .. }
        | E::UnexpectedType { .. }
        | E::NotSupportedAsMethod { .. }
        | E::UnsupportedTargetType { .. }
        | E::MissingArgumentOrTarget
        | E::UndeclaredReference(_) => Failure::overload(function).message,
        other => other.to_string(),
    }
}

/// Go `isTruthy`: JavaScript-like.
fn truthy(term: &Term) -> bool {
    match term {
        Term::Unknown | Term::Error(_) | Term::Nil => false,
        Term::Value(value) => match value {
            Value::Null => false,
            Value::Bool(value) => *value,
            Value::String(text) => !text.is_empty(),
            Value::Int(number) => *number != 0,
            Value::UInt(number) => *number != 0,
            Value::Float(number) => *number != 0.0,
            _ => true,
        },
    }
}

/// The runtime type of a term, as Go's `argColl` counts them.
fn kind(term: &Term) -> Option<&'static str> {
    Some(match term {
        Term::Nil => return None,
        Term::Unknown => "unknown",
        Term::Error(_) => "error",
        Term::Value(value) => match value {
            Value::Null => "null",
            Value::Bool(_) => "bool",
            Value::Int(_) => "int",
            Value::UInt(_) => "uint",
            Value::Float(_) => "double",
            Value::String(_) => "string",
            Value::Bytes(_) => "bytes",
            Value::List(_) => "list",
            Value::Map(_) => "map",
            Value::Timestamp(_) => "timestamp",
            Value::Duration(_) => "duration",
            _ => "other",
        },
    })
}

/// The first operand a strict cel-go node would return instead of running.
fn strict(args: &[Term]) -> Result<Result<Vec<Value>, Term>, NoResult> {
    let mut values = Vec::with_capacity(args.len());
    for term in args {
        match term {
            Term::Value(value) => values.push(value.clone()),
            Term::Unknown | Term::Error(_) => return Ok(Err(term.clone())),
            Term::Nil => return Err(NoResult),
        }
    }
    Ok(Ok(values))
}

impl Evaluator<'_> {
    pub(super) fn eval(&mut self, node: &IdedExpr) -> Step {
        // One level per node, up to the depth cel-go accepts.
        stacker::maybe_grow(RED_ZONE, STACK_SIZE, || self.eval_node(node))
    }

    fn eval_node(&mut self, node: &IdedExpr) -> Step {
        match &node.expr {
            Expr::Literal(literal) => {
                let literal = literal.to_val();
                match Value::try_from(literal.as_ref()) {
                    Ok(literal) => value(literal),
                    Err(failure) => error(failure.to_string()),
                }
            }
            Expr::Ident(_) => self.attribute(node, true),
            Expr::Select(select) if select.test => {
                if self.plain && self.unknown_field(&select.operand, &select.field) {
                    return Ok(Term::Unknown);
                }
                self.presence(&select.operand, &select.field)
            }
            Expr::Select(_) => self.attribute(node, true),
            Expr::Call(call) => self.call(node, call),
            Expr::List(list) => {
                let mut items = Vec::with_capacity(list.elements.len());
                for element in &list.elements {
                    match self.eval(element)? {
                        Term::Value(item) => items.push(item),
                        Term::Nil => return Err(NoResult),
                        other => return Ok(other),
                    }
                }
                value(Value::List(Arc::new(items)))
            }
            Expr::Map(map) => {
                let mut entries: HashMap<Key, Value> = HashMap::new();
                for entry in &map.entries {
                    let EntryExpr::MapEntry(entry) = &entry.expr else {
                        return error("unsupported map entry");
                    };
                    let key = match self.eval(&entry.key)? {
                        Term::Value(Value::Int(key)) => Key::Int(key),
                        Term::Value(Value::UInt(key)) => Key::Uint(key),
                        Term::Value(Value::Bool(key)) => Key::Bool(key),
                        Term::Value(Value::String(key)) => Key::String(key),
                        Term::Value(_) => return error("unsupported key type"),
                        Term::Nil => return Err(NoResult),
                        other => return Ok(other),
                    };
                    match self.eval(&entry.value)? {
                        Term::Value(item) => entries.insert(key, item),
                        Term::Nil => return Err(NoResult),
                        other => return Ok(other),
                    };
                }
                value(Value::Map(entries.into()))
            }
            Expr::Comprehension(comprehension) => self.comprehension(comprehension),
            Expr::Struct(_) | Expr::Unspecified => error("unsupported expression"),
        }
    }

    /// A variable with its field selections and indexes, which cel-go resolves
    /// as one attribute. `partial` applies the missing paths.
    fn attribute(&mut self, node: &IdedExpr, partial: bool) -> Step {
        let mut chain = Vec::new();
        let mut base = node;
        loop {
            match &base.expr {
                Expr::Select(select) if !select.test => {
                    chain.push(Qualifier::Field(&select.field));
                    base = &select.operand;
                }
                Expr::Call(call) if call.func_name == operators::INDEX && call.args.len() == 2 => {
                    chain.push(Qualifier::Index(&call.args[1]));
                    base = &call.args[0];
                }
                _ => break,
            }
        }
        chain.reverse();
        let mut qualifiers = Vec::with_capacity(chain.len());
        for qualifier in chain {
            qualifiers.push(match qualifier {
                Qualifier::Field(field) => Value::String(Arc::new(field.to_owned())),
                Qualifier::Index(index) => match self.eval(index)? {
                    Term::Value(
                        index @ (Value::Int(_)
                        | Value::UInt(_)
                        | Value::Float(_)
                        | Value::Bool(_)
                        | Value::String(_)),
                    ) => index,
                    Term::Value(_) => return error("unsupported index type"),
                    Term::Nil => return Err(NoResult),
                    other => return Ok(other),
                },
            });
        }
        let mut current = match &base.expr {
            Expr::Ident(name) => {
                if let Some((_, local)) = self.locals.iter().rev().find(|(local, _)| local == name)
                {
                    local.clone()
                } else if partial && self.unknown(name, &qualifiers) {
                    return Ok(Term::Unknown);
                } else if let Some(root) = self.data.get(name.as_str()) {
                    Term::Value(root.clone())
                } else if let Ok(builtin) = with_standard(|context| Value::resolve(base, context)) {
                    Term::Value(builtin)
                } else {
                    Term::Error(Failure::new(format!("no such attribute(s): {name}")))
                }
            }
            _ => self.eval(base)?,
        };
        for qualifier in qualifiers {
            let Term::Value(target) = current else {
                return Ok(current);
            };
            current = qualify(&target, &qualifier);
        }
        Ok(current)
    }

    /// Whether the attribute is one the data does not have, so that cel-go
    /// returns unknown without resolving any of its prefixes. An index that is
    /// not a constant value is not.
    pub(super) fn pattern_unknown(&mut self, node: &IdedExpr) -> bool {
        match &node.expr {
            Expr::Ident(name) => self.unknown(name, &[]),
            Expr::Select(_) | Expr::Call(_) => {
                let mut qualifiers = Vec::new();
                let mut base = node;
                loop {
                    match &base.expr {
                        Expr::Select(select) => {
                            qualifiers.push(Value::String(Arc::new(select.field.clone())));
                            base = &select.operand;
                        }
                        Expr::Call(call)
                            if call.func_name == operators::INDEX && call.args.len() == 2 =>
                        {
                            let Ok(Term::Value(index)) = self.eval(&call.args[1]) else {
                                return false;
                            };
                            qualifiers.push(index);
                            base = &call.args[0];
                        }
                        _ => break,
                    }
                }
                qualifiers.reverse();
                matches!(&base.expr, Expr::Ident(name) if self.unknown(name, &qualifiers))
            }
            _ => false,
        }
    }

    fn unknown(&self, root: &str, qualifiers: &[Value]) -> bool {
        self.missing.iter().any(|path| {
            path[0] == root
                && path[1..].iter().zip(qualifiers).all(|(name, qualifier)| {
                    matches!(qualifier, Value::String(text) if text.as_str() == name)
                })
        })
    }

    /// Whether `operand.field` is a path the data does not have.
    fn unknown_field(&mut self, operand: &IdedExpr, field: &str) -> bool {
        let select = IdedExpr {
            id: 0,
            expr: Expr::Select(cel::common::ast::SelectExpr {
                operand: Box::new(operand.clone()),
                field: field.to_owned(),
                test: false,
            }),
        };
        self.pattern_unknown(&select)
    }

    /// Go `evalPresenceTest`: `has()` reads the data itself, and a path that
    /// cannot be traversed is absent.
    fn presence(&mut self, operand: &IdedExpr, field: &str) -> Step {
        let target = if matches!(operand.expr, Expr::Select(_) | Expr::Ident(_)) {
            self.attribute(operand, false)?
        } else {
            self.eval(operand)?
        };
        match target {
            Term::Value(Value::Map(map)) => value(Value::Bool(
                map.map
                    .contains_key(&Key::String(Arc::new(field.to_owned()))),
            )),
            Term::Value(Value::List(_)) => error("unsupported index type 'string' in list"),
            Term::Value(_) => value(Value::Bool(false)),
            Term::Error(failure) if failure.missing() => value(Value::Bool(false)),
            other => Ok(other),
        }
    }

    fn call(&mut self, node: &IdedExpr, call: &CallExpr) -> Step {
        let name = call.func_name.as_str();
        match (name, call.args.as_slice()) {
            (operators::INDEX, [_, _]) if call.target.is_none() => {
                return self.attribute(node, true);
            }
            (operators::CONDITIONAL, [condition, yes, no]) if self.plain => {
                // cel-go's exhaustive evaluation runs both branches.
                let condition = self.eval(condition)?;
                let (yes, no) = (self.eval(yes)?, self.eval(no)?);
                return Ok(match condition {
                    Term::Value(Value::Bool(condition)) => {
                        if condition {
                            yes
                        } else {
                            no
                        }
                    }
                    Term::Value(_) => Term::Error(Failure::overload(name)),
                    Term::Nil => return Err(NoResult),
                    other => other,
                });
            }
            // Conditions are truthy, so a missing field picks the else branch.
            (operators::CONDITIONAL, [condition, yes, no]) => {
                let condition = self.eval(condition)?;
                return self.eval(if truthy(&condition) { yes } else { no });
            }
            (operators::LOGICAL_AND | operators::LOGICAL_OR, [left, right]) => {
                let left = self.eval(left)?;
                let right = self.eval(right)?;
                let or = name == operators::LOGICAL_OR;
                return Ok(if self.plain {
                    plain_logical(or, left, right)
                } else {
                    logical(or, left, right)
                });
            }
            _ => {}
        }
        let mut args = Vec::with_capacity(call.args.len() + 1);
        if let Some(target) = &call.target {
            args.push(self.eval(target)?);
        }
        for argument in &call.args {
            args.push(self.eval(argument)?);
        }
        self.apply(name, call.target.is_some(), &args)
    }

    fn apply(&self, function: &str, member: bool, args: &[Term]) -> Step {
        if !self.plain {
            decorated(function, member, args)
        } else if matches!(function, operators::EQUALS | operators::NOT_EQUALS) {
            native_equality(function, args)
        } else {
            native(function, member, args)
        }
    }

    fn comprehension(&mut self, comprehension: &ComprehensionExpr) -> Step {
        let range = match self.eval(&comprehension.iter_range)? {
            Term::Value(Value::List(items)) => items.as_ref().clone(),
            Term::Value(Value::Map(map)) => {
                let mut keys: Vec<Value> = map.map.keys().map(Value::from).collect();
                keys.sort_by(|a, b| a.partial_cmp(b).unwrap_or(Ordering::Equal));
                keys
            }
            Term::Value(_) => return error("got a non-iterable value, expected iterable type"),
            Term::Nil => return Err(NoResult),
            other => return Ok(other),
        };
        let accumulator = self.eval(&comprehension.accu_init)?;
        let depth = self.locals.len();
        self.locals
            .push((comprehension.accu_var.clone(), accumulator));
        self.locals
            .push((comprehension.iter_var.clone(), Term::Unknown));
        let append = append_step(&comprehension.loop_step, &comprehension.accu_var);
        let mut result = (|| {
            for item in range {
                self.locals[depth + 1].1 = Term::Value(item);
                if matches!(
                    self.eval(&comprehension.loop_cond)?,
                    Term::Value(Value::Bool(false))
                ) {
                    break;
                }
                match append {
                    Some((condition, element)) => self.append(depth, condition, element)?,
                    None => self.locals[depth].1 = self.eval(&comprehension.loop_step)?,
                }
            }
            self.eval(&comprehension.result)
        })();
        self.locals.truncate(depth);
        if matches!(result, Ok(Term::Nil)) {
            result = Err(NoResult);
        }
        result
    }
}

impl Evaluator<'_> {
    /// One `map` or `filter` step. cel-go appends to a mutable list; adding
    /// `[element]` through the crate would copy the accumulator every time.
    fn append(
        &mut self,
        accumulator: usize,
        condition: Option<&IdedExpr>,
        element: &IdedExpr,
    ) -> Result<(), NoResult> {
        if let Some(condition) = condition
            && !truthy(&self.eval(condition)?)
        {
            return Ok(());
        }
        let element = self.eval(element)?;
        let slot = &mut self.locals[accumulator].1;
        let list = match element {
            Term::Value(element) => {
                if let Term::Value(Value::List(items)) = slot {
                    Arc::make_mut(items).push(element);
                    return Ok(());
                }
                Term::Value(Value::List(Arc::new(vec![element])))
            }
            Term::Nil => return Err(NoResult),
            other => other,
        };
        // An unknown or failed element, or an accumulator an earlier one turned
        // into text, goes through the loose `+`.
        let operands = [slot.clone(), list];
        self.locals[accumulator].1 = self.apply(operators::ADD, false, &operands)?;
        Ok(())
    }
}

/// cel-go's own `&&` and `||`: the deciding boolean wins over unknowns and
/// errors, and unknowns over errors.
fn plain_logical(or: bool, left: Term, right: Term) -> Term {
    let is =
        |term: &Term, wanted| matches!(term, Term::Value(Value::Bool(value)) if *value == wanted);
    if is(&left, or) || is(&right, or) {
        return Term::Value(Value::Bool(or));
    }
    if is(&left, !or) && is(&right, !or) {
        return Term::Value(Value::Bool(!or));
    }
    match (left, right) {
        (Term::Unknown, _) | (_, Term::Unknown) => Term::Unknown,
        (error @ Term::Error(_), _) | (_, error @ Term::Error(_)) => error,
        _ => Term::Error(Failure::new("no such overload")),
    }
}

/// Go `evalTruthyLogical`: booleans behave as CEL; anything else returns the
/// deciding operand.
fn logical(or: bool, left: Term, right: Term) -> Term {
    match (&left, &right) {
        (Term::Value(Value::Bool(a)), Term::Value(Value::Bool(b))) => {
            Term::Value(Value::Bool(if or { *a || *b } else { *a && *b }))
        }
        _ if truthy(&left) == or => left,
        _ => right,
    }
}

fn qualify(target: &Value, qualifier: &Value) -> Term {
    let missing = || {
        Term::Error(Failure::new(format!(
            "no such key: {}",
            functions::go_format(qualifier)
        )))
    };
    let integer = match qualifier {
        Value::Int(number) => Some(*number),
        Value::UInt(number) => i64::try_from(*number).ok(),
        Value::Float(number) if number.fract() == 0.0 => Some(*number as i64),
        _ => None,
    };
    match target {
        Value::Map(map) => {
            let key = match qualifier {
                Value::String(text) => Some(Key::String(text.clone())),
                Value::Bool(value) => Some(Key::Bool(*value)),
                _ => integer.map(Key::Int),
            };
            key.and_then(|key| map.map.get(&key))
                .map_or_else(missing, |found| Term::Value(found.clone()))
        }
        Value::List(items) => match integer {
            Some(index) => usize::try_from(index)
                .ok()
                .and_then(|index| items.get(index))
                .map_or_else(
                    || Term::Error(Failure::new(format!("index out of bounds: {index}"))),
                    |item| Term::Value(item.clone()),
                ),
            None => Term::Error(Failure::new("unsupported index type in list")),
        },
        _ => missing(),
    }
}

/// The plain cel-go node for a call: unknown and error operands short-circuit.
fn native(function: &str, member: bool, args: &[Term]) -> Step {
    let values = match strict(args)? {
        Ok(values) => values,
        Err(term) => return Ok(term),
    };
    if functions::NAMES.contains(&function) {
        return Ok(match functions::call(function, &values) {
            Outcome::Value(result) => Term::Value(result),
            Outcome::Nil => Term::Nil,
            Outcome::NoOverload => Term::Error(Failure::overload(function)),
        });
    }
    // cel-go has these two over durations; the crate does not.
    if !member && let [Value::Duration(duration)] = values.as_slice() {
        let nanos = duration.num_nanoseconds().unwrap_or(i64::MAX);
        match function {
            "int" => return value(Value::Int(nanos)),
            operators::NEGATE => return value(Value::Duration(-*duration)),
            _ => {}
        }
    }
    if function == "string"
        && !member
        && let [argument] = values.as_slice()
        && let Some(text) = functions::cel_string(argument)
    {
        return value(Value::String(Arc::new(text)));
    }
    let mut result = standard(function, member, &values);
    if let Term::Error(failure) = &mut result
        && matches!(
            function,
            "int" | "uint" | "double" | "bool" | "timestamp" | "duration"
        )
        && let [argument] = args
        && let Some(from) = kind(argument)
        && !failure.message.ends_with("overflow")
    {
        failure.message = format!("type conversion error from '{from}' to '{function}'");
    }
    Ok(result)
}

/// `native` for the operators that may see a nil operand: cel-go's equality
/// treats it as unequal to null.
fn native_equality(function: &str, args: &[Term]) -> Step {
    let null = |term: &Term| matches!(term, Term::Value(Value::Null));
    if let [left, right] = args
        && (matches!(left, Term::Nil) && null(right) || matches!(right, Term::Nil) && null(left))
    {
        return value(Value::Bool(function == operators::NOT_EQUALS));
    }
    native(function, false, args)
}

/// Go `runtimeUnknownCall.Eval`: the decorator around every call.
fn decorated(function: &str, member: bool, args: &[Term]) -> Step {
    let equality = matches!(function, operators::EQUALS | operators::NOT_EQUALS);
    let run = || {
        if equality {
            native_equality(function, args)
        } else {
            native(function, member, args)
        }
    };
    // Only the first two operands are looked at.
    let head = &args[..args.len().min(2)];
    let mut kinds: Vec<&str> = head.iter().filter_map(kind).collect();
    kinds.dedup();
    let has = |wanted: &str| kinds.contains(&wanted);
    let loose = has("unknown") || has("error");
    if kinds.len() == 1 && !loose {
        return run();
    }
    if kinds.len() == 2 && !has("unknown") {
        // A Go panic propagates; a returned error falls through.
        let result = run()?;
        if !matches!(result, Term::Error(_) | Term::Unknown) {
            return Ok(result);
        }
        if function == operators::ADD
            && let [left, right] = head
        {
            let text = |term: &Term| match term {
                Term::Value(value) => functions::go_format(value),
                Term::Error(failure) => failure.message.clone(),
                Term::Unknown | Term::Nil => "<nil>".to_owned(),
            };
            return value(Value::String(Arc::new(text(left) + &text(right))));
        }
    }
    if loose || has("error") {
        // An unbound comprehension variable is an ordinary error.
        if head
            .iter()
            .any(|term| matches!(term, Term::Error(failure) if failure.unbound()))
        {
            return run();
        }
        return Ok(missing_operand(function, head));
    }
    if has("null") && args.len() == 2 {
        match function {
            operators::EQUALS => return value(Value::Bool(false)),
            operators::NOT_EQUALS => return value(Value::Bool(true)),
            operators::LESS
            | operators::LESS_EQUALS
            | operators::GREATER
            | operators::GREATER_EQUALS => return null_comparison(function, args),
            _ => {}
        }
    }
    run()
}

/// Go `handleUnknownCall`: the fixed answer when an operand is unknown or an
/// error.
fn missing_operand(function: &str, head: &[Term]) -> Term {
    let boolean = |value| Term::Value(Value::Bool(value));
    let absent = |term: Option<&Term>| matches!(term, Some(Term::Unknown | Term::Error(_)));
    let null = head
        .iter()
        .any(|term| matches!(term, Term::Value(Value::Null)));
    match function {
        operators::ADD => head
            .iter()
            .find(|term| !matches!(term, Term::Unknown))
            .cloned()
            .unwrap_or_else(|| boolean(false)),
        operators::EQUALS => boolean(null),
        operators::NOT_EQUALS => boolean(!null),
        operators::LESS | operators::LESS_EQUALS => boolean(absent(head.first())),
        operators::GREATER | operators::GREATER_EQUALS => boolean(!absent(head.first())),
        "size" => Term::Value(Value::Int(0)),
        _ => boolean(false),
    }
}

/// An ordered comparison with null: null becomes the other operand's zero.
fn null_comparison(function: &str, args: &[Term]) -> Step {
    let other = args
        .iter()
        .find(|term| !matches!(term, Term::Value(Value::Null)));
    let zero = match other {
        Some(Term::Value(Value::Int(_))) => Value::Int(0),
        Some(Term::Value(Value::UInt(_))) => Value::UInt(0),
        Some(Term::Value(Value::Float(_))) => Value::Float(0.0),
        Some(Term::Value(Value::String(_))) => Value::String(Arc::new(String::new())),
        _ => Value::Null,
    };
    let mut values = Vec::with_capacity(2);
    for term in args {
        match term {
            Term::Value(Value::Null) => values.push(zero.clone()),
            Term::Value(value) => values.push(value.clone()),
            _ => return native(function, false, args),
        }
    }
    match values[0] {
        // Go's binding asserts the left operand is comparable, and panics.
        Value::Null | Value::List(_) | Value::Map(_) => Err(NoResult),
        _ if matches!(values[1], Value::Null) => Ok(Term::Error(Failure::overload(function))),
        _ => Ok(standard(function, false, &values)),
    }
}

/// Go `parseUsedAttributes` (attrs.go): the variable paths an expression reads.
/// Only call arguments, selections and comprehension ranges are searched.
pub(super) fn used_paths(root: &IdedExpr) -> Vec<Vec<String>> {
    let mut paths = Vec::new();
    let mut stack = vec![root];
    while let Some(node) = stack.pop() {
        match &node.expr {
            Expr::Comprehension(comprehension) => stack.push(&comprehension.iter_range),
            Expr::Call(call) => stack.extend(&call.args),
            Expr::Select(_) => {
                let mut path = Vec::new();
                let mut base = node;
                while let Expr::Select(select) = &base.expr {
                    path.push(select.field.clone());
                    base = &select.operand;
                }
                match &base.expr {
                    Expr::Ident(name) => path.push(name.clone()),
                    Expr::Call(call)
                        if call.func_name == operators::INDEX && call.args.len() == 2 =>
                    {
                        // A non-constant key reads as an empty segment.
                        path.push(constant_string(&call.args[1]));
                        path.push(match &call.args[0].expr {
                            Expr::Ident(name) => name.clone(),
                            _ => String::new(),
                        });
                    }
                    _ => {}
                }
                path.reverse();
                if path.len() > 1 {
                    paths.push(path);
                }
            }
            _ => {}
        }
    }
    paths
}

fn constant_string(node: &IdedExpr) -> String {
    match &node.expr {
        Expr::Literal(cel::common::ast::LiteralValue::String(text)) => text.inner().to_owned(),
        _ => String::new(),
    }
}
