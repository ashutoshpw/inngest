//! Go `expressions.Validate` (validation.go): cel-go's compile checks against
//! the environment of `exprenv`, then the optional [`Policy`].
//!
//! The `cel` crate has no type checker, so cel-go's is ported for the types an
//! expression can have here; event data is `dyn`.

use super::eval::{RED_ZONE, STACK_SIZE};
use super::{ExpressionError, syntax_tree};
use cel::IdedExpr;
use cel::common::ast::{CallExpr, EntryExpr, Expr, LiteralValue, operators};
use std::sync::LazyLock;

/// Go `ValidationPolicy`.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Policy {
    pub disallow_macros: bool,
    pub disallow_non_logic_functions: bool,
    pub allow_date_time_functions: bool,
    pub allow_math_functions: bool,
}

impl Policy {
    /// Go `DefaultRestrictiveValidationPolicy`.
    pub(crate) const RESTRICTIVE: Self = Self {
        disallow_macros: true,
        disallow_non_logic_functions: true,
        allow_date_time_functions: false,
        allow_math_functions: false,
    };
}

/// Go `Validate`: `ErrCompileFailed` is [`ExpressionError::Compile`]; a policy
/// violation, Go's `ErrValidationFailed`, is [`ExpressionError::Policy`].
pub(crate) fn validate(text: &str, policy: Option<&Policy>) -> Result<(), ExpressionError> {
    let tree = syntax_tree(text)?;
    check(&tree, &mut Vec::new()).map_err(ExpressionError::Compile)?;
    if let Some(policy) = policy {
        let mut violations = Vec::new();
        restrict(policy, &tree, &mut violations);
        if !violations.is_empty() {
            return Err(ExpressionError::Policy(violations.join("; ")));
        }
    }
    Ok(())
}

/// CEL's type names, which parse as identifiers.
const TYPE_NAMES: &[&str] = &[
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

/// The static types cel-go's checker tells apart here.
#[derive(Debug, Clone, PartialEq)]
enum Type {
    Dyn,
    /// The element type of an empty literal: whatever it is joined with.
    Unset,
    Null,
    Bool,
    Int,
    Uint,
    Double,
    Str,
    Bytes,
    Timestamp,
    Duration,
    Meta,
    List(Box<Type>),
    Map(Box<Type>, Box<Type>),
}

impl Type {
    /// Whether a value of this type may fill a parameter of type `parameter`.
    fn fits(&self, parameter: &Type) -> bool {
        match (self, parameter) {
            (Type::Dyn | Type::Unset, _) | (_, Type::Dyn | Type::Unset) => true,
            (Type::Null, Type::Timestamp | Type::Duration) => true,
            (Type::List(a), Type::List(b)) => a.fits(b),
            (Type::Map(a, b), Type::Map(c, d)) => a.fits(c) && b.fits(d),
            _ => self == parameter,
        }
    }

    /// The element type of a literal or the result of two branches.
    fn join(self, other: Type) -> Type {
        match (self, other) {
            (a, b) if a == b => a,
            (Type::Unset, other) | (other, Type::Unset) => other,
            (Type::Null, other @ (Type::Timestamp | Type::Duration))
            | (other @ (Type::Timestamp | Type::Duration), Type::Null) => other,
            (Type::List(a), Type::List(b)) if a.fits(&b) => Type::List(Box::new(a.join(*b))),
            (Type::Map(a, b), Type::Map(c, d)) if a.fits(&c) && b.fits(&d) => {
                Type::Map(Box::new(a.join(*c)), Box::new(b.join(*d)))
            }
            _ => Type::Dyn,
        }
    }
}

/// A function or operator overload: whether it is a member call (the target is
/// the first parameter), its parameters and its result.
type Overload = (&'static str, bool, &'static [Type], Type);

/// cel-go's standard declarations and `exprenv`'s, minus the generic ones,
/// which [`check_call`] handles. `Type::Dyn` also stands for `any`.
static OVERLOADS: LazyLock<Vec<Overload>> = LazyLock::new(overloads);

fn overloads() -> Vec<Overload> {
    use Type::{Bool, Bytes, Double, Duration, Dyn, Int, Str, Timestamp, Uint};
    let mut all: Vec<Overload> = vec![
        (operators::LOGICAL_NOT, false, &[Bool], Bool),
        (operators::NOT_STRICTLY_FALSE, false, &[Bool], Bool),
        (operators::LOGICAL_AND, false, &[Bool, Bool], Bool),
        (operators::LOGICAL_OR, false, &[Bool, Bool], Bool),
        // Go redeclares these over any two types.
        (operators::EQUALS, false, &[Dyn, Dyn], Bool),
        (operators::NOT_EQUALS, false, &[Dyn, Dyn], Bool),
        (operators::LESS, false, &[Dyn, Dyn], Bool),
        (operators::LESS_EQUALS, false, &[Dyn, Dyn], Bool),
        (operators::GREATER, false, &[Dyn, Dyn], Bool),
        (operators::GREATER_EQUALS, false, &[Dyn, Dyn], Bool),
        (operators::ADD, false, &[Dyn, Dyn], Dyn),
        (operators::NEGATE, false, &[Int], Int),
        (operators::NEGATE, false, &[Double], Double),
        (operators::SUBSTRACT, false, &[Int, Int], Int),
        (operators::SUBSTRACT, false, &[Uint, Uint], Uint),
        (operators::SUBSTRACT, false, &[Double, Double], Double),
        (
            operators::SUBSTRACT,
            false,
            &[Timestamp, Timestamp],
            Duration,
        ),
        (
            operators::SUBSTRACT,
            false,
            &[Timestamp, Duration],
            Timestamp,
        ),
        (operators::SUBSTRACT, false, &[Duration, Duration], Duration),
        (operators::MODULO, false, &[Int, Int], Int),
        (operators::MODULO, false, &[Uint, Uint], Uint),
        ("contains", true, &[Str, Str], Bool),
        ("endsWith", true, &[Str, Str], Bool),
        ("startsWith", true, &[Str, Str], Bool),
        ("matches", true, &[Str, Str], Bool),
        ("matches", false, &[Str, Str], Bool),
        ("date", false, &[Dyn], Timestamp),
        ("lowercase", false, &[Str], Str),
        ("uppercase", false, &[Str], Str),
        ("b64decode", false, &[Str], Str),
        ("json_parse", false, &[Str], Dyn),
        ("now", false, &[], Timestamp),
        ("now_plus", false, &[Str], Timestamp),
        ("now_minus", false, &[Str], Timestamp),
    ];
    for operator in [operators::MULTIPLY, operators::DIVIDE] {
        all.push((operator, false, &[Int, Int], Int));
        all.push((operator, false, &[Uint, Uint], Uint));
        all.push((operator, false, &[Double, Double], Double));
    }
    let conversions: [(&'static str, Type, &[&'static [Type]]); 8] = [
        (
            "int",
            Int,
            &[
                &[Int],
                &[Uint],
                &[Double],
                &[Str],
                &[Timestamp],
                &[Duration],
            ],
        ),
        ("uint", Uint, &[&[Int], &[Uint], &[Double], &[Str]]),
        ("double", Double, &[&[Int], &[Uint], &[Double], &[Str]]),
        (
            "string",
            Str,
            &[
                &[Str],
                &[Int],
                &[Uint],
                &[Double],
                &[Bool],
                &[Bytes],
                &[Timestamp],
                &[Duration],
            ],
        ),
        ("bytes", Bytes, &[&[Str], &[Bytes]]),
        ("bool", Bool, &[&[Bool], &[Str]]),
        ("timestamp", Timestamp, &[&[Timestamp], &[Str], &[Int]]),
        ("duration", Duration, &[&[Duration], &[Str], &[Int]]),
    ];
    for (name, result, parameters) in conversions {
        for parameters in parameters {
            all.push((name, false, parameters, result.clone()));
        }
    }
    for name in [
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
    ] {
        all.push((name, true, &[Timestamp], Int));
        all.push((name, true, &[Timestamp, Str], Int));
    }
    for name in ["getHours", "getMilliseconds", "getMinutes", "getSeconds"] {
        all.push((name, true, &[Duration], Int));
    }
    all
}

fn mismatch(name: &str) -> String {
    format!("found no matching overload for '{name}'")
}

/// cel-go's checker: the type of the node, or the first error.
fn check(node: &IdedExpr, locals: &mut Vec<(String, Type)>) -> Result<Type, String> {
    stacker::maybe_grow(RED_ZONE, STACK_SIZE, || check_node(node, locals))
}

fn check_node(node: &IdedExpr, locals: &mut Vec<(String, Type)>) -> Result<Type, String> {
    Ok(match &node.expr {
        Expr::Literal(literal) => match literal {
            LiteralValue::Boolean(_) => Type::Bool,
            LiteralValue::Bytes(_) => Type::Bytes,
            LiteralValue::Double(_) => Type::Double,
            LiteralValue::Int(_) => Type::Int,
            LiteralValue::Null => Type::Null,
            LiteralValue::String(_) => Type::Str,
            LiteralValue::UInt(_) => Type::Uint,
        },
        Expr::Ident(name) => {
            if let Some((_, local)) = locals.iter().rev().find(|(local, _)| local == name) {
                local.clone()
            } else if ["event", "async", "vars"].contains(&name.as_str()) {
                // Go `exprenv.defaultKeys`, declared as `map(string, dyn)`.
                Type::Map(Box::new(Type::Str), Box::new(Type::Dyn))
            } else if TYPE_NAMES.contains(&name.as_str()) {
                Type::Meta
            } else {
                return Err(format!("undeclared reference to '{name}'"));
            }
        }
        Expr::Select(select) => {
            let field = match check(&select.operand, locals)? {
                Type::Dyn | Type::Unset => Type::Dyn,
                Type::Map(key, value) if Type::Str.fits(&key) => *value,
                other => {
                    return Err(format!("type '{other:?}' does not support field selection"));
                }
            };
            if select.test { Type::Bool } else { field }
        }
        Expr::Call(call) => check_call(call, locals)?,
        Expr::List(list) => {
            let mut element: Option<Type> = None;
            for item in &list.elements {
                let item = check(item, locals)?;
                element = Some(match element {
                    Some(element) => element.join(item),
                    None => item,
                });
            }
            Type::List(Box::new(element.unwrap_or(Type::Unset)))
        }
        Expr::Map(map) => {
            let mut types: Option<(Type, Type)> = None;
            for entry in &map.entries {
                if let EntryExpr::MapEntry(entry) = &entry.expr {
                    let key = check(&entry.key, locals)?;
                    let value = check(&entry.value, locals)?;
                    types = Some(match types {
                        Some((k, v)) => (k.join(key), v.join(value)),
                        None => (key, value),
                    });
                }
            }
            let (key, value) = types.unwrap_or((Type::Unset, Type::Unset));
            Type::Map(Box::new(key), Box::new(value))
        }
        Expr::Comprehension(comprehension) => {
            let item = match check(&comprehension.iter_range, locals)? {
                Type::Dyn | Type::Unset => Type::Dyn,
                Type::List(item) | Type::Map(item, _) => *item,
                _ => return Err("expression is not a range".to_owned()),
            };
            let initial = check(&comprehension.accu_init, locals)?;
            let depth = locals.len();
            locals.push((comprehension.accu_var.clone(), initial));
            locals.push((comprehension.iter_var.clone(), item));
            let result = check(&comprehension.loop_cond, locals)
                .and_then(|_| check(&comprehension.loop_step, locals))
                .and_then(|step| {
                    // `map` and `filter` start from an empty, untyped list.
                    locals[depth].1 = step;
                    check(&comprehension.result, locals)
                });
            locals.truncate(depth);
            result?
        }
        Expr::Struct(structure) => {
            return Err(format!("undeclared reference to '{}'", structure.type_name));
        }
        Expr::Unspecified => Type::Dyn,
    })
}

fn check_call(call: &CallExpr, locals: &mut Vec<(String, Type)>) -> Result<Type, String> {
    let name = call.func_name.as_str();
    let member = call.target.is_some();
    let mut args = Vec::with_capacity(call.args.len() + 1);
    for node in call.target.as_deref().into_iter().chain(&call.args) {
        args.push(check(node, locals)?);
    }
    // The overloads with type parameters.
    let generic = match (name, args.as_slice()) {
        (operators::CONDITIONAL, [condition, yes, no]) => Some(
            (condition.fits(&Type::Bool) && (yes.fits(no) || no.fits(yes)))
                .then(|| yes.clone().join(no.clone())),
        ),
        (operators::IN, [item, container]) => Some(match container {
            Type::Dyn => Some(Type::Bool),
            Type::List(element) | Type::Map(element, _) => item.fits(element).then_some(Type::Bool),
            _ => None,
        }),
        (operators::INDEX, [container, index]) => Some(match container {
            Type::Dyn => Some(Type::Dyn),
            Type::List(element) => index.fits(&Type::Int).then(|| (**element).clone()),
            Type::Map(key, value) => index.fits(key).then(|| (**value).clone()),
            _ => None,
        }),
        ("size", [sized]) => Some(
            matches!(
                sized,
                Type::Dyn | Type::Str | Type::Bytes | Type::List(_) | Type::Map(..)
            )
            .then_some(Type::Int),
        ),
        ("dyn", [_]) if !member => Some(Some(Type::Dyn)),
        ("type", [_]) if !member => Some(Some(Type::Meta)),
        _ => None,
    };
    if let Some(result) = generic {
        return result.ok_or_else(|| mismatch(name));
    }
    let mut result: Option<Type> = None;
    let mut known = false;
    for (candidate, style, parameters, output) in OVERLOADS.iter() {
        if *candidate != name {
            continue;
        }
        known = true;
        if *style == member
            && parameters.len() == args.len()
            && args.iter().zip(*parameters).all(|(a, p)| a.fits(p))
        {
            result = Some(match result {
                Some(result) => result.join(output.clone()),
                None => output.clone(),
            });
        }
    }
    result.ok_or_else(|| {
        if known || matches!(name, "size" | "dyn" | "type") {
            mismatch(name)
        } else {
            format!("undeclared reference to '{name}'")
        }
    })
}

/// Go `validateAST`: every violation, without looking inside macros, lists,
/// maps or a member call's target.
fn restrict(policy: &Policy, node: &IdedExpr, violations: &mut Vec<String>) {
    stacker::maybe_grow(RED_ZONE, STACK_SIZE, || {
        restrict_node(policy, node, violations)
    });
}

fn restrict_node(policy: &Policy, node: &IdedExpr, violations: &mut Vec<String>) {
    match &node.expr {
        Expr::Comprehension(_) => {
            if policy.disallow_macros {
                violations.push("macros are disallowed".to_owned());
            }
        }
        Expr::Select(select) => {
            if policy.disallow_macros && select.test {
                violations.push("macros are disallowed (uses 'has')".to_owned());
            }
            restrict(policy, &select.operand, violations);
        }
        Expr::Call(call) => {
            if policy.disallow_non_logic_functions && !allowed(policy, &call.func_name) {
                violations.push(format!(
                    "function calls are disallowed (uses '{}')",
                    call.func_name
                ));
            }
            for argument in &call.args {
                restrict(policy, argument, violations);
            }
        }
        _ => {}
    }
}

fn allowed(policy: &Policy, name: &str) -> bool {
    let logic = [
        operators::CONDITIONAL,
        operators::LOGICAL_AND,
        operators::LOGICAL_OR,
        operators::LOGICAL_NOT,
        operators::EQUALS,
        operators::NOT_EQUALS,
        operators::LESS,
        operators::LESS_EQUALS,
        operators::GREATER,
        operators::GREATER_EQUALS,
        operators::INDEX,
        operators::OPT_INDEX,
        operators::OPT_SELECT,
        operators::IN,
        // Type conversions.
        "int",
        "uint",
        "double",
    ];
    let date_time = ["date", "now_plus", "now_minus", "duration"];
    let math = [
        operators::ADD,
        operators::SUBSTRACT,
        operators::MULTIPLY,
        operators::DIVIDE,
        operators::MODULO,
        operators::NEGATE,
    ];
    logic.contains(&name)
        || (policy.allow_date_time_functions && date_time.contains(&name))
        || (policy.allow_math_functions && math.contains(&name))
}
