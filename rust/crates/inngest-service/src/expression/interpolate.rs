//! Go `expressions.Interpolate` (pkg/expressions/residual.go): freezes the
//! `event` values into a pause expression when the pause is written.
//!
//! Three steps, as in Go:
//! 1. cel-go's residual: evaluate with the trigger event, replace every node
//!    that has a value by its literal and drop the decided side of `&&`, `||`
//!    and `?:` (`interpreter.PruneAst`), then print it (`parser.Unparse`).
//! 2. When the text still reads `event.`, parse it into `github.com/inngest/expr`'s
//!    tree of predicates.
//! 3. Replace the remaining `event` operands by `null` and print that tree.
//!
//! The results are Go's, its quirks included: step 3 can drop or reorder terms.

use super::eval::{Evaluator, Term};
use super::lift::lift;
use super::{ExpressionError, bind, syntax_tree};
use cel::Value as CelValue;
use cel::common::ast::{EntryExpr, Expr, LiteralValue, operators};
use cel::{IdedExpr, objects::Key};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt::Write as _;
use unicode_general_category::{GeneralCategory, get_general_category};

/// The expression with the trigger event's values written into it. An error
/// is Go's: the caller keeps (cancellation) or refuses (wait) the original.
pub(crate) fn interpolate(text: &str, event: &Value) -> Result<String, ExpressionError> {
    if !text.contains("event.") {
        return Ok(text.to_owned());
    }
    let tree = syntax_tree(text)?;
    let residual = residual(&tree, event)?;
    let mut printer = Printer::default();
    printer.visit(&residual)?;
    let printed = printer.out;
    // Go parses the residual again, and fails on text such as `1e+21.0`.
    syntax_tree(&printed)?;
    if !printed.contains("event.") {
        return Ok(printed);
    }
    Ok(without_event(&printed).unwrap_or(printed))
}

/// The pruned syntax tree.
enum Node {
    Literal(CelValue),
    Ident(String),
    Select {
        operand: Box<Node>,
        field: String,
        test: bool,
    },
    Call {
        function: String,
        target: Option<Box<Node>>,
        args: Vec<Node>,
    },
    List(Vec<Node>),
    Map(Vec<(Node, Node)>),
    /// A macro that did not reduce to a value, which cel-go cannot print.
    Macro,
}

/// A pruned node with the value cel-go tracked for it, if it is known.
struct Pruned {
    node: Node,
    known: Option<CelValue>,
}

fn residual(tree: &IdedExpr, event: &Value) -> Result<Node, ExpressionError> {
    let data = BTreeMap::from([("event", bind(event))]);
    let paths = super::eval::used_paths(tree);
    let missing = paths
        .into_iter()
        .filter(|path| !exists(&data, path))
        .collect();
    let mut evaluator = Evaluator {
        data: &data,
        missing: &missing,
        locals: Vec::new(),
        plain: true,
    };
    match evaluator.eval(tree) {
        Ok(Term::Value(_) | Term::Unknown) => {}
        Ok(Term::Error(failure)) => return Err(ExpressionError::Eval(failure.message)),
        Ok(Term::Nil) | Err(_) => {
            return Err(ExpressionError::Eval("no result".to_owned()));
        }
    }
    Ok(prune(&mut evaluator, tree, true).node)
}

fn exists(data: &BTreeMap<&'static str, CelValue>, path: &[String]) -> bool {
    let mut current = data.get(path[0].as_str());
    for name in &path[1..] {
        current = match current {
            Some(CelValue::Map(map)) => map.map.get(&Key::String(name.clone().into())),
            _ => None,
        };
    }
    current.is_some()
}

/// cel-go's `maybeCreateLiteral`.
fn literal(value: &CelValue) -> Option<Node> {
    let call = |function: &str, text: String| Node::Call {
        function: function.to_owned(),
        target: None,
        args: vec![Node::Literal(CelValue::String(text.into()))],
    };
    Some(match value {
        CelValue::Bool(_)
        | CelValue::Bytes(_)
        | CelValue::Float(_)
        | CelValue::Int(_)
        | CelValue::UInt(_)
        | CelValue::Null
        | CelValue::String(_) => Node::Literal(value.clone()),
        CelValue::Duration(_) => call("duration", super::functions::cel_string(value)?),
        CelValue::Timestamp(_) => call("timestamp", super::functions::cel_string(value)?),
        CelValue::List(items) => Node::List(items.iter().map(literal).collect::<Option<_>>()?),
        CelValue::Map(map) => {
            // Go's map order is random; sorted keys are one of its outputs.
            let mut entries: Vec<_> = map.map.iter().collect();
            entries.sort_by_key(|(key, _)| key.to_string());
            Node::Map(
                entries
                    .into_iter()
                    .map(|(key, value)| Some((literal(&CelValue::from(key))?, literal(value)?)))
                    .collect::<Option<_>>()?,
            )
        }
        _ => return None,
    })
}

/// cel-go's `PruneAst`. `replace` is false where cel-go tracked no value: the
/// prefixes of an attribute the data does not have, and computed indexes.
fn prune(evaluator: &mut Evaluator, node: &IdedExpr, replace: bool) -> Pruned {
    let value = if replace || matches!(node.expr, Expr::Literal(_)) {
        match evaluator.eval(node) {
            Ok(Term::Value(value)) => Some(value),
            _ => None,
        }
    } else {
        None
    };
    if let Some(literal) = value.as_ref().and_then(literal) {
        return Pruned {
            node: literal,
            known: value,
        };
    }
    let resolves = replace && !evaluator.pattern_unknown(node);
    let node = match &node.expr {
        Expr::Ident(name) => Node::Ident(name.clone()),
        Expr::Literal(value) => literal_node(value),
        Expr::Select(select) => Node::Select {
            operand: Box::new(prune(evaluator, &select.operand, resolves).node),
            field: select.field.clone(),
            test: select.test,
        },
        Expr::Call(call) => {
            let index = call.func_name == operators::INDEX && call.args.len() == 2;
            let target = call
                .target
                .as_deref()
                .map(|target| Box::new(prune(evaluator, target, replace).node));
            let mut args: Vec<Pruned> = call
                .args
                .iter()
                .enumerate()
                .map(|(i, arg)| match i {
                    0 if index => prune(evaluator, arg, resolves),
                    // cel-go records no value to replace a computed index with.
                    1 if index => prune(evaluator, arg, false),
                    _ => prune(evaluator, arg, replace),
                })
                .collect();
            if let Some(pruned) = prune_operator(&call.func_name, &mut args) {
                return pruned;
            }
            Node::Call {
                function: call.func_name.clone(),
                target,
                args: args.into_iter().map(|arg| arg.node).collect(),
            }
        }
        Expr::List(list) => Node::List(
            list.elements
                .iter()
                .map(|element| prune(evaluator, element, true).node)
                .collect(),
        ),
        Expr::Map(map) => Node::Map(
            map.entries
                .iter()
                .filter_map(|entry| match &entry.expr {
                    EntryExpr::MapEntry(entry) => Some((
                        prune(evaluator, &entry.key, true).node,
                        prune(evaluator, &entry.value, true).node,
                    )),
                    EntryExpr::StructField(_) => None,
                })
                .collect(),
        ),
        Expr::Comprehension(_) | Expr::Struct(_) | Expr::Unspecified => Node::Macro,
    };
    Pruned { node, known: value }
}

fn literal_node(value: &LiteralValue) -> Node {
    CelValue::try_from(value.to_val().as_ref()).map_or(Node::Macro, Node::Literal)
}

/// cel-go's `maybePruneFunction`.
fn prune_operator(function: &str, args: &mut Vec<Pruned>) -> Option<Pruned> {
    let decided = |value: bool| Pruned {
        node: Node::Literal(CelValue::Bool(value)),
        known: Some(CelValue::Bool(value)),
    };
    let boolean = |arg: &Pruned| match arg.known {
        Some(CelValue::Bool(value)) => Some(value),
        _ => None,
    };
    match function {
        operators::LOGICAL_AND | operators::LOGICAL_OR if args.len() == 2 => {
            let or = function == operators::LOGICAL_OR;
            let side = args.iter().position(|arg| arg.known.is_some())?;
            Some(if boolean(&args[side]) == Some(or) {
                decided(or)
            } else {
                args.swap_remove(1 - side)
            })
        }
        operators::CONDITIONAL if args.len() == 3 => {
            let condition = boolean(&args[0])?;
            Some(args.swap_remove(if condition { 1 } else { 2 }))
        }
        operators::IN if args.len() == 2 => {
            let empty = match &args[1].known {
                Some(CelValue::List(items)) => items.is_empty(),
                Some(CelValue::Map(map)) => map.map.is_empty(),
                _ => false,
            };
            empty.then(|| decided(false))
        }
        operators::LOGICAL_NOT if args.len() == 1 => boolean(&args[0]).map(|value| decided(!value)),
        _ => None,
    }
}

/// cel-go's operator precedence: higher binds looser. 0 is not an operator.
fn precedence(node: &Node) -> u8 {
    match node {
        Node::Call { function, .. } => operator_precedence(function),
        _ => 0,
    }
}

fn operator_precedence(function: &str) -> u8 {
    match function {
        operators::CONDITIONAL => 8,
        operators::LOGICAL_OR => 7,
        operators::LOGICAL_AND => 6,
        operators::EQUALS
        | operators::NOT_EQUALS
        | operators::LESS
        | operators::LESS_EQUALS
        | operators::GREATER
        | operators::GREATER_EQUALS
        | operators::IN => 5,
        operators::ADD | operators::SUBSTRACT => 4,
        operators::MULTIPLY | operators::DIVIDE | operators::MODULO => 3,
        operators::LOGICAL_NOT | operators::NEGATE => 2,
        operators::INDEX => 1,
        _ => 0,
    }
}

fn binary_symbol(function: &str) -> Option<&'static str> {
    Some(match function {
        operators::LOGICAL_OR => "||",
        operators::LOGICAL_AND => "&&",
        operators::EQUALS => "==",
        operators::NOT_EQUALS => "!=",
        operators::LESS => "<",
        operators::LESS_EQUALS => "<=",
        operators::GREATER => ">",
        operators::GREATER_EQUALS => ">=",
        operators::IN => "in",
        operators::ADD => "+",
        operators::SUBSTRACT => "-",
        operators::MULTIPLY => "*",
        operators::DIVIDE => "/",
        operators::MODULO => "%",
        _ => return None,
    })
}

/// A call with two or more arguments.
fn complex(node: &Node) -> bool {
    matches!(node, Node::Call { args, .. } if args.len() >= 2)
}

fn binary_or_ternary(node: &Node) -> bool {
    complex(node)
        && matches!(node, Node::Call { function, .. }
            if binary_symbol(function).is_some() || function == operators::CONDITIONAL)
}

/// cel-go's `parser.Unparse`, with its default line wrapping of `&&` and `||`.
#[derive(Default)]
struct Printer {
    out: String,
    wrapped_at: usize,
}

impl Printer {
    fn nested(&mut self, node: &Node, parentheses: bool) -> Result<(), ExpressionError> {
        if parentheses {
            self.out.push('(');
        }
        self.visit(node)?;
        if parentheses {
            self.out.push(')');
        }
        Ok(())
    }

    fn separated(&mut self, nodes: &[Node]) -> Result<(), ExpressionError> {
        for (index, node) in nodes.iter().enumerate() {
            if index > 0 {
                self.out.push_str(", ");
            }
            self.visit(node)?;
        }
        Ok(())
    }

    fn visit(&mut self, node: &Node) -> Result<(), ExpressionError> {
        // One level per node, as deep as cel-go accepts.
        stacker::maybe_grow(super::eval::RED_ZONE, super::eval::STACK_SIZE, || {
            self.visit_node(node)
        })
    }

    fn visit_node(&mut self, node: &Node) -> Result<(), ExpressionError> {
        match node {
            Node::Literal(value) => self.literal(value)?,
            Node::Ident(name) => self.out.push_str(name),
            Node::Select {
                operand,
                field,
                test,
            } => {
                if *test {
                    self.out.push_str("has(");
                }
                self.nested(operand, !test && binary_or_ternary(operand))?;
                self.out.push('.');
                let plain = field != "in"
                    && field.bytes().enumerate().all(|(i, b)| {
                        b == b'_' || b.is_ascii_alphabetic() || i > 0 && b.is_ascii_digit()
                    });
                if plain {
                    self.out.push_str(field);
                } else {
                    let _ = write!(self.out, "`{field}`");
                }
                if *test {
                    self.out.push(')');
                }
            }
            Node::Call {
                function,
                target,
                args,
            } => self.call(function, target.as_deref(), args)?,
            Node::List(items) => {
                self.out.push('[');
                self.separated(items)?;
                self.out.push(']');
            }
            Node::Map(entries) => {
                self.out.push('{');
                for (index, (key, value)) in entries.iter().enumerate() {
                    if index > 0 {
                        self.out.push_str(", ");
                    }
                    self.visit(key)?;
                    self.out.push_str(": ");
                    self.visit(value)?;
                }
                self.out.push('}');
            }
            Node::Macro => {
                return Err(ExpressionError::Eval("unsupported expression".to_owned()));
            }
        }
        Ok(())
    }

    fn call(
        &mut self,
        function: &str,
        target: Option<&Node>,
        args: &[Node],
    ) -> Result<(), ExpressionError> {
        let own = operator_precedence(function);
        match (function, args) {
            (operators::CONDITIONAL, [condition, yes, no]) => {
                let parentheses = |node: &Node| precedence(node) == own || complex(node);
                self.nested(condition, parentheses(condition))?;
                self.out.push_str(" ? ");
                self.nested(yes, parentheses(yes))?;
                self.out.push_str(" : ");
                self.nested(no, parentheses(no))
            }
            (operators::INDEX, [operand, index]) => {
                self.nested(operand, binary_or_ternary(operand))?;
                self.out.push('[');
                self.visit(index)?;
                self.out.push(']');
                Ok(())
            }
            (operators::LOGICAL_NOT | operators::NEGATE, [operand]) => {
                self.out.push(if function == operators::NEGATE {
                    '-'
                } else {
                    '!'
                });
                self.nested(operand, complex(operand))
            }
            (_, [left, right]) if binary_symbol(function).is_some() => {
                let looser = |node: &Node| complex(node) && own < precedence(node);
                let chain = matches!(function, operators::LOGICAL_AND | operators::LOGICAL_OR);
                self.nested(left, looser(left))?;
                let symbol = binary_symbol(function).unwrap_or_default();
                // Go measures the internal name, `_&&_`.
                if chain && self.out.len() - self.wrapped_at + 4 >= 80 {
                    self.wrapped_at = self.out.len();
                    let _ = writeln!(self.out, " {symbol}");
                } else {
                    let _ = write!(self.out, " {symbol} ");
                }
                self.nested(right, looser(right) || !chain && precedence(right) == own)
            }
            _ => {
                if let Some(target) = target {
                    self.nested(target, binary_or_ternary(target))?;
                    self.out.push('.');
                }
                self.out.push_str(function);
                self.out.push('(');
                self.separated(args)?;
                self.out.push(')');
                Ok(())
            }
        }
    }

    fn literal(&mut self, value: &CelValue) -> Result<(), ExpressionError> {
        match value {
            CelValue::Bool(value) => {
                let _ = write!(self.out, "{value}");
            }
            CelValue::Int(value) => {
                let _ = write!(self.out, "{value}");
            }
            CelValue::UInt(value) => {
                let _ = write!(self.out, "{value}u");
            }
            CelValue::Float(value) => {
                let text = super::functions::go_float(*value);
                self.out.push_str(&text);
                if !text.contains('.') {
                    self.out.push_str(".0");
                }
            }
            CelValue::Null => self.out.push_str("null"),
            CelValue::String(text) => self.out.push_str(&go_quote(text)),
            CelValue::Bytes(bytes) => {
                self.out.push_str("b\"");
                for byte in bytes.iter() {
                    let _ = write!(self.out, "\\{byte:03o}");
                }
                self.out.push('"');
            }
            _ => return Err(ExpressionError::Eval("unsupported constant".to_owned())),
        }
        Ok(())
    }
}

/// Go `strconv.Quote`.
fn go_quote(text: &str) -> String {
    use GeneralCategory as C;
    let mut out = String::from("\"");
    for c in text.chars() {
        match c {
            '"' | '\\' => {
                out.push('\\');
                out.push(c);
            }
            '\u{7}' => out.push_str("\\a"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{b}' => out.push_str("\\v"),
            ' ' => out.push(c),
            // Go `unicode.IsPrint`: letters, marks, numbers, punctuation and
            // symbols.
            _ if !matches!(
                get_general_category(c),
                C::Control
                    | C::Format
                    | C::Unassigned
                    | C::PrivateUse
                    | C::Surrogate
                    | C::SpaceSeparator
                    | C::LineSeparator
                    | C::ParagraphSeparator
            ) =>
            {
                out.push(c);
            }
            _ if c < ' ' || c == '\u{7f}' => {
                let _ = write!(out, "\\x{:02x}", u32::from(c));
            }
            _ if u32::from(c) < 0x1_0000 => {
                let _ = write!(out, "\\u{:04x}", u32::from(c));
            }
            _ => {
                let _ = write!(out, "\\U{:08x}", u32::from(c));
            }
        }
    }
    out.push('"');
    out
}

// Go `github.com/inngest/expr` parser.go from here on.

#[derive(Default)]
struct Group {
    ands: Vec<Group>,
    ors: Vec<Group>,
    predicate: Option<Predicate>,
}

struct Predicate {
    ident: String,
    literal: Option<CelValue>,
    literal_ident: Option<String>,
    operator: String,
}

/// Go's walk of the parsed residual: `event` operands that are left could not
/// be resolved, and read as null. None when the text does not parse.
fn without_event(printed: &str) -> Option<String> {
    let (lifted, vars) = lift(printed);
    let tree = syntax_tree(&lifted).ok()?;
    let mut root = Group::default();
    navigate(&tree, false, &mut root, &vars);
    root.normalize();
    root.nullify();
    let mut out = String::new();
    root.print(0, &mut out);
    Some(out)
}

/// The operands of a chain of one operator, breadth first.
fn peek<'a>(node: &'a IdedExpr, operator: &str) -> Vec<&'a IdedExpr> {
    let mut queue = VecDeque::from([node]);
    let mut result = Vec::new();
    while let Some(node) = queue.pop_front() {
        match &node.expr {
            Expr::Call(call) if call.func_name == operator => queue.extend(&call.args),
            _ => result.push(node),
        }
    }
    result
}

fn navigate(node: &IdedExpr, negated: bool, parent: &mut Group, vars: &HashMap<String, CelValue>) {
    let mut queue = VecDeque::from([(node, negated)]);
    let mut ands = Vec::new();
    let leaf = |ident: &str, operator: &str| Group {
        predicate: Some(Predicate {
            ident: ident.to_owned(),
            literal: None,
            literal_ident: None,
            operator: operator.to_owned(),
        }),
        ..Group::default()
    };
    while let Some((node, negated)) = queue.pop_front() {
        match &node.expr {
            Expr::Select(select) => ands.push(leaf(&select.field, "select")),
            Expr::Comprehension(c) => ands.push(leaf(&c.iter_var, "comprehension")),
            Expr::Call(call) => match call.func_name.as_str() {
                operators::LOGICAL_NOT => {
                    queue.extend(call.args.first().map(|arg| (arg, !negated)));
                }
                operators::LOGICAL_OR => {
                    for or in peek(node, operators::LOGICAL_OR) {
                        let mut group = Group::default();
                        stacker::maybe_grow(super::eval::RED_ZONE, super::eval::STACK_SIZE, || {
                            navigate(or, negated, &mut group, vars)
                        });
                        group.normalize();
                        parent.ors.push(group);
                    }
                }
                operators::LOGICAL_AND => queue.extend(
                    peek(node, operators::LOGICAL_AND)
                        .into_iter()
                        .map(|and| (and, negated)),
                ),
                _ => {
                    if let Some(predicate) = predicate(call, negated, vars) {
                        ands.push(Group {
                            predicate: Some(predicate),
                            ..Group::default()
                        });
                    }
                }
            },
            _ => {}
        }
    }
    parent.ands = ands;
}

/// Go `callToPredicate`.
fn predicate(
    call: &cel::common::ast::CallExpr,
    negated: bool,
    vars: &HashMap<String, CelValue>,
) -> Option<Predicate> {
    let mut function = call.func_name.as_str();
    if negated {
        function = match function {
            operators::EQUALS => operators::NOT_EQUALS,
            operators::NOT_EQUALS => operators::EQUALS,
            operators::GREATER => operators::LESS_EQUALS,
            operators::GREATER_EQUALS => operators::LESS,
            operators::LESS => operators::GREATER_EQUALS,
            operators::LESS_EQUALS => operators::GREATER,
            other => other,
        };
    }
    if call.args.len() != 2 {
        return None;
    }
    let (mut first, mut second) = (String::new(), String::new());
    let mut literal = None;
    for arg in &call.args {
        let ident = match &arg.expr {
            Expr::Call(call) => {
                let path = index_path(call);
                if path.is_empty() {
                    return None;
                }
                path
            }
            Expr::Ident(name) => name.clone(),
            Expr::Literal(value) => {
                literal = match literal_node(value) {
                    Node::Literal(CelValue::Null) => None,
                    Node::Literal(value) => Some(value),
                    _ => None,
                };
                continue;
            }
            // Go keeps the AST node, which prints as a pointer. It never
            // parses again, so the pause never matches either way.
            Expr::Map(_) => {
                literal = Some(CelValue::String("&{}".to_owned().into()));
                continue;
            }
            Expr::Select(_) => select_path(arg),
            _ => continue,
        };
        if first.is_empty() {
            first = ident;
        } else if !ident.is_empty() {
            second = ident;
        }
    }
    let two = |ident: String, other: String| Predicate {
        ident,
        literal: None,
        literal_ident: Some(other),
        operator: function.to_owned(),
    };
    if !first.is_empty() && !second.is_empty() {
        let lifted = |ident: &str| {
            ident
                .starts_with("vars")
                .then(|| vars.get(ident.strip_prefix("vars.").unwrap_or(ident)))
                .flatten()
        };
        if first.starts_with("vars") && second.starts_with("vars") {
            return Some(two(first, second));
        }
        if let Some(value) = lifted(&first) {
            literal = Some(value.clone());
            first = std::mem::take(&mut second);
        }
        if let Some(value) = lifted(&second) {
            literal = Some(value.clone());
            second = String::new();
        }
        if !first.is_empty() && !second.is_empty() {
            return Some(two(first, second));
        }
    }
    let mut operator = function;
    match function {
        operators::EQUALS | operators::NOT_EQUALS => {}
        operators::GREATER
        | operators::GREATER_EQUALS
        | operators::LESS
        | operators::LESS_EQUALS => {
            if !matches!(
                literal,
                Some(CelValue::Int(_) | CelValue::Float(_) | CelValue::String(_))
            ) {
                return None;
            }
            // Only a literal still written on the left swaps the operator; a
            // lifted one does not.
            if matches!(call.args[0].expr, Expr::Literal(_)) {
                operator = match function {
                    operators::GREATER => operators::LESS,
                    operators::GREATER_EQUALS => operators::LESS_EQUALS,
                    operators::LESS => operators::GREATER,
                    _ => operators::GREATER_EQUALS,
                };
            }
        }
        operators::IN => {
            if !matches!(
                literal,
                Some(CelValue::Int(_) | CelValue::Float(_) | CelValue::String(_))
            ) {
                return None;
            }
        }
        _ => return None,
    }
    Some(Predicate {
        ident: first,
        literal,
        literal_ident: None,
        operator: operator.to_owned(),
    })
}

/// Go `walkSelect`.
fn select_path(node: &IdedExpr) -> String {
    let mut walked = String::new();
    let mut item = node;
    while let Expr::Select(select) = &item.expr {
        walked = if walked.is_empty() {
            select.field.clone()
        } else {
            format!("{}.{walked}", select.field)
        };
        item = &select.operand;
        if let Expr::Call(call) = &item.expr {
            walked = format!("{}.{walked}", index_path(call));
        }
    }
    let root = match &item.expr {
        Expr::Ident(name) => name.as_str(),
        _ => "",
    };
    let path = format!("{root}.{walked}");
    path.strip_prefix('.').unwrap_or(&path).to_owned()
}

/// Go `parseArrayAccess`: only a literal index is supported.
fn index_path(call: &cel::common::ast::CallExpr) -> String {
    let [operand, index] = call.args.as_slice() else {
        return String::new();
    };
    let Expr::Literal(index) = &index.expr else {
        return String::new();
    };
    if call.func_name != operators::INDEX {
        return String::new();
    }
    let Node::Literal(index) = literal_node(index) else {
        return String::new();
    };
    // `walkSelect` of an identifier is its name.
    let operand = match &operand.expr {
        Expr::Ident(name) => name.clone(),
        _ => select_path(operand),
    };
    format!("{operand}[{}]", super::functions::go_format(&index))
}

impl Group {
    fn normalize(&mut self) {
        let lone = self.predicate.is_none()
            && self.ors.is_empty()
            && matches!(self.ands.as_slice(), [child]
                if child.ands.is_empty() && child.ors.is_empty() && child.predicate.is_some());
        if lone {
            self.predicate = self.ands.pop().and_then(|child| child.predicate);
        }
    }

    fn nullify(&mut self) {
        for group in self.ands.iter_mut().chain(&mut self.ors) {
            group.nullify();
        }
        let Some(predicate) = &mut self.predicate else {
            return;
        };
        if !predicate.ident.starts_with("event.") {
            return;
        }
        match predicate.literal_ident.take() {
            Some(other) if predicate.literal.is_none() => predicate.ident = other,
            Some(other) => predicate.literal_ident = Some(other),
            None => predicate.ident = "null".to_owned(),
        }
    }

    fn print(&self, depth: usize, out: &mut String) {
        let outer =
            depth > 0 && (!self.ands.is_empty() && !self.ors.is_empty() || self.ands.len() > 1);
        if outer {
            out.push('(');
        }
        for (index, and) in self.ands.iter().enumerate() {
            if index > 0 {
                out.push_str(" && ");
            }
            and.print(depth + 1, out);
        }
        if !self.ands.is_empty() && !self.ors.is_empty() {
            out.push_str(" && ");
        }
        let inner = self.ors.len() > 1 && (depth > 0 || !self.ands.is_empty());
        if inner {
            out.push('(');
        }
        for (index, or) in self.ors.iter().enumerate() {
            if index > 0 {
                out.push_str(" || ");
            }
            or.print(depth + 1, out);
        }
        if inner {
            out.push(')');
        }
        if let Some(predicate) = &self.predicate {
            predicate.print(out);
        }
        if outer {
            out.push(')');
        }
    }
}

impl Predicate {
    fn print(&self, out: &mut String) {
        let operator = self.operator.replace('_', "");
        let value = match (&self.literal, &self.literal_ident) {
            (Some(CelValue::String(text)), _) => go_quote(text),
            (_, Some(ident)) => ident.clone(),
            (Some(value), None) => super::functions::go_format(value),
            (None, None) => "null".to_owned(),
        };
        let _ = write!(out, "{} {operator} {value}", self.ident);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// Results recorded from Go `expressions.Interpolate` for the inputs of
    /// residual_test.go and further cases; `events` holds the trigger events
    /// as `Event.Map()` writes them, and a case names one by index.
    #[test]
    fn go_interpolate_cases() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../testdata/go_interpolate.json"))
                .expect("fixture is JSON");
        let mut failures = Vec::new();
        for case in fixture["cases"].as_array().expect("cases") {
            let text = case["e"].as_str().expect("expression");
            let event = &fixture["events"][case["d"].as_u64().expect("event") as usize];
            let want = case["o"].as_str().expect("output");
            let result = interpolate(text, event);
            let same = match &result {
                Ok(actual) => actual == want && case.get("err").is_none(),
                Err(_) => case["err"] == true,
            };
            if !same {
                failures.push(format!("{}: {text}: got {result:?}, Go {case}", case["d"]));
            }
        }
        assert!(
            failures.is_empty(),
            "{} differ from Go:\n{}",
            failures.len(),
            failures.join("\n")
        );
    }

    /// Go createCancellationPauses skips a pause whose interpolation is
    /// `false`; `async` terms stay.
    #[test]
    fn trigger_only_expressions_reduce_to_a_literal() {
        let event = json!({"data": {"id": "u1"}});
        let run = |text| interpolate(text, &event).unwrap();
        assert_eq!(run("event.data.id == 'nope'"), "false");
        assert_eq!(run("event.data.id == event.data.id"), "true");
        assert_eq!(
            run("event.data.id == async.data.id"),
            "\"u1\" == async.data.id"
        );
    }
}
